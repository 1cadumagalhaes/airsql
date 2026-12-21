"""Tests for the DuckDB vs DataFusion local engine benchmark harness (#87)."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from benchmarks._metrics import extract_table_payload
from benchmarks.local_engines_benchmark import (
    DQ_CHECKS_SQL,
    WORKLOAD_SQL,
    SpillDirectoryGuard,
    _parse_args,
    build_datafusion_security_config,
    build_duckdb_hardening_statements,
    build_duckdb_security_config,
    compare_engine_results,
    configure_duckdb_connection,
    create_datafusion_context,
    generate_dataset,
    measure_directory_usage,
    parse_vm_hwm_mib,
    render_markdown_summary,
    validate_approved_path,
)

_REPO_ROOT = Path(__file__).resolve().parent.parent
_LATEST_REPORT_PATH = _REPO_ROOT / 'benchmarks' / 'results' / 'latest.json'

_EXPECTED_ORDERS_SCHEMA = pa.schema([
    pa.field('order_id', pa.int64()),
    pa.field('customer_id', pa.int64()),
    pa.field('amount', pa.decimal128(18, 2)),
    pa.field('discount', pa.decimal128(10, 2)),
    pa.field('region', pa.utf8()),
    pa.field('status', pa.utf8()),
    pa.field('created_at_utc', pa.timestamp('us', tz='UTC')),
    pa.field('created_at_naive', pa.timestamp('us')),
    pa.field('payload_note', pa.utf8()),
])

_EXPECTED_CUSTOMERS_SCHEMA = pa.schema([
    pa.field('customer_id', pa.int64()),
    pa.field('segment', pa.utf8()),
    pa.field('country', pa.utf8()),
    pa.field('signup_ts_utc', pa.timestamp('us', tz='UTC')),
    pa.field('credit_limit', pa.decimal128(18, 2)),
])


def _read_parquet_files(files: tuple[Path, ...]) -> pa.Table:
    """Read and concatenate Parquet part files into one Arrow table."""
    return pa.concat_tables([pq.read_table(path) for path in files])


def _assert_dq_matches_manifest(
    dq_results: dict[str, list[dict[str, object]]],
    expected_dq,
) -> None:
    """Assert all 4 dq_checks query outputs match manifest.expected_dq exactly."""
    null_row = dq_results['null_rate'][0]
    assert int(str(null_row['total_rows'])) == expected_dq.total_rows
    assert int(str(null_row['null_amount_rows'])) == expected_dq.null_amount_rows

    neg_row = dq_results['negative_amount'][0]
    assert int(str(neg_row['violation_count'])) == expected_dq.negative_amount_rows

    orphan_row = dq_results['orphan_fk'][0]
    assert int(str(orphan_row['orphan_count'])) == expected_dq.orphan_fk_rows

    dup_row = dq_results['duplicate_keys'][0]
    assert int(str(dup_row['duplicate_key_count'])) == expected_dq.duplicate_key_groups


def _write_dummy_parquet(path: Path) -> Path:
    """Write a minimal valid Parquet file for outside-root security probes."""
    table = pa.table({'id': pa.array([1], type=pa.int64())})
    pq.write_table(table, path)
    return path


def _make_mini_dataset(tmp_path: Path):
    """Generate a small deterministic dataset for unit and live tests."""
    return generate_dataset(
        tmp_path / 'dataset',
        scale='custom',
        orders_rows=500,
        customers_rows=50,
    )


def test_dataset_generation_is_deterministic_and_multi_file(tmp_path: Path) -> None:
    """Generating the same custom dataset twice produces identical files and DQ."""
    first = generate_dataset(
        tmp_path / 'run1',
        scale='custom',
        orders_rows=500,
        customers_rows=50,
    )
    second = generate_dataset(
        tmp_path / 'run2',
        scale='custom',
        orders_rows=500,
        customers_rows=50,
    )

    assert len(first.orders_files) == 4
    assert len(first.customers_files) == 2
    assert len(second.orders_files) == 4
    assert len(second.customers_files) == 2
    assert first.orders_rows == second.orders_rows == 500
    assert first.customers_rows == second.customers_rows == 50
    assert first.expected_dq == second.expected_dq

    for part in first.orders_files:
        assert pq.read_schema(part) == _EXPECTED_ORDERS_SCHEMA
    for part in first.customers_files:
        assert pq.read_schema(part) == _EXPECTED_CUSTOMERS_SCHEMA

    assert _read_parquet_files(first.orders_files).equals(
        _read_parquet_files(second.orders_files)
    )
    assert _read_parquet_files(first.customers_files).equals(
        _read_parquet_files(second.customers_files)
    )


def test_dataset_parquet_matches_expected_dq_and_offset(tmp_path: Path) -> None:
    """Parquet rows match expected_dq and injected violations occur past row 100."""
    manifest = _make_mini_dataset(tmp_path)
    orders = _read_parquet_files(manifest.orders_files)
    customers = _read_parquet_files(manifest.customers_files)

    valid_customer_ids = set(customers.column('customer_id').to_pylist())
    order_ids = orders.column('order_id').to_pylist()
    customer_ids = orders.column('customer_id').to_pylist()
    amounts = orders.column('amount').to_pylist()

    null_amounts = sum(1 for val in amounts if val is None)
    neg_indices = [
        idx for idx, val in enumerate(amounts) if val is not None and val < 0
    ]
    orphan_indices = [
        idx for idx, cid in enumerate(customer_ids) if cid not in valid_customer_ids
    ]

    seen_order_ids: set[int] = set()
    dup_indices: list[int] = []
    for idx, oid in enumerate(order_ids):
        if oid in seen_order_ids:
            dup_indices.append(idx)
        seen_order_ids.add(oid)
    dup_groups = sum(1 for count in Counter(order_ids).values() if count > 1)

    expected = manifest.expected_dq
    assert orders.num_rows == expected.total_rows
    assert null_amounts == expected.null_amount_rows
    assert len(neg_indices) == expected.negative_amount_rows
    assert len(orphan_indices) == expected.orphan_fk_rows
    assert dup_groups == expected.duplicate_key_groups

    assert expected.null_amount_rows > 0
    assert expected.negative_amount_rows > 0
    assert expected.orphan_fk_rows > 0
    assert expected.duplicate_key_groups > 0

    assert all(idx > 100 for idx in dup_indices)
    assert all(idx > 100 for idx in orphan_indices)
    assert all(idx > 100 for idx in neg_indices)


def test_tiny_custom_dataset_generates_cleanly(tmp_path: Path) -> None:
    """A tiny custom dataset below the DQ offset generates without crashing."""
    manifest = generate_dataset(
        tmp_path / 'tiny',
        scale='custom',
        orders_rows=50,
        customers_rows=10,
    )
    assert len(manifest.orders_files) == 4
    assert len(manifest.customers_files) == 2
    assert manifest.orders_rows == 50
    assert manifest.customers_rows == 10
    assert _read_parquet_files(manifest.orders_files).num_rows == 50
    assert _read_parquet_files(manifest.customers_files).num_rows == 10
    assert manifest.expected_dq.negative_amount_rows == 0
    assert manifest.expected_dq.orphan_fk_rows == 0
    assert manifest.expected_dq.duplicate_key_groups == 0


def test_validate_approved_path_accepts_inside_root(tmp_path: Path) -> None:
    """Valid files and directories inside allowed_roots are resolved and accepted."""
    root = tmp_path / 'approved'
    sub_dir = root / 'orders'
    sub_dir.mkdir(parents=True)
    target_file = sub_dir / 'part_00.parquet'
    target_file.write_bytes(b'PAR1')

    assert validate_approved_path(sub_dir, (root,)) == sub_dir.resolve()
    assert validate_approved_path(target_file, (root,)) == target_file.resolve()


@pytest.mark.parametrize(
    'bad_target',
    [
        'part_00\x00.parquet',
        'orders/*.parquet',
        'orders/part_?.parquet',
        'orders/part_[01].parquet',
        'http://example.com/a.parquet',
        'https://example.com/a.parquet',
        's3://bucket/a.parquet',
        'gs://bucket/a.parquet',
        'gcs://bucket/a.parquet',
        'az://container/a.parquet',
        'abfs://container/a.parquet',
        'abfss://container/a.parquet',
        'hf://datasets/repo/a.parquet',
        'ftp://example.com/a.parquet',
        'file:///tmp/a.parquet',
    ],
)
def test_validate_approved_path_rejects_bad_inputs(
    tmp_path: Path,
    bad_target: str,
) -> None:
    """Null bytes, globs, and explicit/remote URI schemes raise PermissionError."""
    root = tmp_path / 'approved'
    root.mkdir()
    with pytest.raises(PermissionError):
        validate_approved_path(bad_target, (root,))


def test_validate_approved_path_rejects_outside_traversal_symlink_and_empty_roots(
    tmp_path: Path,
) -> None:
    """Outside paths, .. traversal, escaping symlinks, and empty roots are rejected."""
    root = tmp_path / 'approved'
    root.mkdir()
    outside = tmp_path / 'outside.parquet'
    outside.write_bytes(b'PAR1')
    inside = root / 'inside.parquet'
    inside.write_bytes(b'PAR1')
    link = root / 'escape.parquet'
    link.symlink_to(outside)

    with pytest.raises(PermissionError):
        validate_approved_path(outside, (root,))
    with pytest.raises(PermissionError):
        validate_approved_path(root / '..' / 'outside.parquet', (root,))
    with pytest.raises(PermissionError):
        validate_approved_path(link, (root,))
    with pytest.raises(PermissionError):
        validate_approved_path(inside, ())


def test_build_duckdb_security_config_and_hardening_order(tmp_path: Path) -> None:
    """DuckDB config disables auto-extensions and hardening statements keep order."""
    spill_dir = tmp_path / 'spill'
    root_a = tmp_path / 'data'
    cfg = build_duckdb_security_config(
        memory_limit_mb=512,
        spill_dir=spill_dir,
        max_spill_mb=256,
        threads=4,
    )
    assert cfg['allow_community_extensions'] is False
    assert cfg['autoinstall_known_extensions'] is False
    assert cfg['autoload_known_extensions'] is False
    assert cfg['threads'] == 4
    assert cfg['memory_limit'] == '512MB'
    assert cfg['temp_directory'] == str(spill_dir.resolve(strict=False))
    assert cfg['max_temp_directory_size'] == '256MB'

    stmts = build_duckdb_hardening_statements((root_a, root_a), spill_dir)
    assert len(stmts) == 3
    assert stmts[0] == (
        'SET allowed_directories = ?',
        [[str(root_a.resolve(strict=False)), str(spill_dir.resolve(strict=False))]],
    )
    assert stmts[1] == ('SET enable_external_access = false', [])
    assert stmts[2] == ('SET lock_configuration = true', [])


def test_build_datafusion_security_config(tmp_path: Path) -> None:
    """DataFusion security config enforces immutable local-only read settings."""
    spill_dir = tmp_path / 'df_spill'
    cfg = build_datafusion_security_config(
        memory_limit_mb=256,
        spill_dir=spill_dir,
        max_spill_mb=128,
        threads=2,
    )
    assert cfg.memory_limit_bytes == 256 * 1024 * 1024
    assert cfg.spill_dir == spill_dir.resolve(strict=False)
    assert cfg.max_spill_mb == 128
    assert cfg.target_partitions == 2
    assert cfg.allow_ddl is False
    assert cfg.allow_dml is False
    assert cfg.allow_statements is False
    assert cfg.remote_object_stores == ()
    assert cfg.engine_enforces_spill_cap is False


def test_compare_engine_results_exact_match() -> None:
    """Identical schemas and values report values_equal and schema_exact_match."""
    schema = {'id': 'int64', 'amount': 'decimal128(18, 2)', 'region': 'string'}
    rows = [{'id': 1, 'amount': '12.34', 'region': 'us-east'}]
    report = compare_engine_results(schema, rows, schema, rows)
    assert report.values_equal is True
    assert report.schema_exact_match is True
    assert report.column_type_diffs == []
    assert report.value_mismatches == []


def test_compare_engine_results_detects_expected_arrow_type_diffs() -> None:
    """Decimal precision, string_view, and UTC tz spelling preserve value parity."""
    duck_schema = {
        'sum_amount': 'decimal128(38, 2)',
        'region': 'string',
        'ts': 'timestamp[us, tz=Etc/UTC]',
    }
    df_schema = {
        'sum_amount': 'decimal128(28, 2)',
        'region': 'string_view',
        'ts': 'timestamp[us, tz=UTC]',
    }
    rows = [{'sum_amount': '100.50', 'region': 'sa-east', 'ts': '2024-01-01T00:00:00'}]

    report = compare_engine_results(duck_schema, rows, df_schema, rows)
    assert report.values_equal is True
    assert report.schema_exact_match is False
    assert report.value_mismatches == []
    assert {diff['column'] for diff in report.column_type_diffs} == {
        'sum_amount',
        'region',
        'ts',
    }


def test_compare_engine_results_float_tolerance() -> None:
    """Float/decimal AVG differences obey rtol/atol tolerance bounds."""
    duck_schema = {'avg_amount': 'double'}
    df_schema = {'avg_amount': 'decimal128(22, 6)'}
    duck_rows = [{'avg_amount': 10.0000001}]
    df_rows = [{'avg_amount': '10.000000'}]

    accepted = compare_engine_results(
        duck_schema,
        duck_rows,
        df_schema,
        df_rows,
        float_rtol=1e-6,
        float_atol=1e-6,
    )
    rejected = compare_engine_results(
        duck_schema,
        duck_rows,
        df_schema,
        df_rows,
        float_rtol=1e-12,
        float_atol=1e-12,
    )
    assert accepted.values_equal is True
    assert rejected.values_equal is False
    assert rejected.value_mismatches[0]['column'] == 'avg_amount'


def test_compare_engine_results_detects_order_null_value_and_row_count() -> None:
    """Column order, NULL alignment, value, and row-count mismatches are flagged."""
    order_rep = compare_engine_results(
        {'a': 'int64', 'b': 'int64'},
        [{'a': 1, 'b': 2}],
        {'b': 'int64', 'a': 'int64'},
        [{'b': 2, 'a': 1}],
    )
    assert order_rep.schema_exact_match is False
    assert order_rep.values_equal is False
    assert any(d['column'] == '__column_order__' for d in order_rep.column_type_diffs)
    assert any(m.get('kind') == 'column_order' for m in order_rep.value_mismatches)

    null_rep = compare_engine_results(
        {'a': 'int64'},
        [{'a': None}],
        {'a': 'int64'},
        [{'a': 0}],
    )
    assert null_rep.values_equal is False

    value_rep = compare_engine_results(
        {'a': 'int64'},
        [{'a': 1}],
        {'a': 'int64'},
        [{'a': 2}],
    )
    assert value_rep.values_equal is False

    count_rep = compare_engine_results(
        {'a': 'int64'},
        [{'a': 1}],
        {'a': 'int64'},
        [{'a': 1}, {'a': 2}],
    )
    assert count_rep.values_equal is False
    assert any(m.get('kind') == 'row_count' for m in count_rep.value_mismatches)


def test_parse_vm_hwm_mib_and_measure_directory_usage(tmp_path: Path) -> None:
    """VmHWM parser converts kB to MiB and directory usage counts nested files."""
    assert parse_vm_hwm_mib('Name:\tpython\nVmHWM:\t123456 kB\n') == pytest.approx(
        123456 / 1024.0
    )
    assert parse_vm_hwm_mib('Name:\tpython\nVmRSS:\t1000 kB\n') is None

    missing = tmp_path / 'does_not_exist'
    assert measure_directory_usage(missing) == (0, 0)

    nested = tmp_path / 'usage'
    (nested / 'sub').mkdir(parents=True)
    (nested / 'a.bin').write_bytes(b'12345')
    (nested / 'sub' / 'b.bin').write_bytes(b'678')
    assert measure_directory_usage(nested) == (2, 8)


def test_spill_directory_guard_cleans_on_exit_exception_and_orphans(
    tmp_path: Path,
) -> None:
    """SpillDirectoryGuard removes nested spill files across all exit paths."""
    normal_dir = tmp_path / 'spill_normal'
    with SpillDirectoryGuard(normal_dir) as guard:
        nested = normal_dir / 'sub'
        nested.mkdir()
        (nested / 'tmp.spill').write_bytes(b'abcdef')
        assert guard.usage() == (1, 6)
    assert measure_directory_usage(normal_dir) == (0, 0)
    assert not normal_dir.exists()

    exc_dir = tmp_path / 'spill_exc'

    def _fail_inside_guard() -> None:
        with SpillDirectoryGuard(exc_dir):
            (exc_dir / 'part.spill').write_bytes(b'xyz')
            raise RuntimeError('boom')

    with pytest.raises(RuntimeError, match='boom'):
        _fail_inside_guard()
    assert measure_directory_usage(exc_dir) == (0, 0)
    assert not exc_dir.exists()

    orphan_dir = tmp_path / 'spill_orphan'
    (orphan_dir / 'stale').mkdir(parents=True)
    (orphan_dir / 'stale' / 'orphan.spill').write_bytes(b'0123456789')
    orphan_guard = SpillDirectoryGuard(orphan_dir)
    assert orphan_guard.cleanup() == (0, 0)
    assert not orphan_dir.exists()


@pytest.mark.parametrize(
    'bad_argv',
    [
        ['--scales', 'bogus'],
        ['--repeats', '0'],
        ['--memory-limit-mb', '8'],
        ['--spill-caps-mb', '8'],
        ['--threads', '0'],
    ],
)
def test_cli_validation_rejects_invalid_args(bad_argv: list[str]) -> None:
    """Invalid CLI flags fail fast with SystemExit(2)."""
    with pytest.raises(SystemExit) as exc_info:
        _parse_args(bad_argv)
    assert exc_info.value.code == 2


def test_latest_report_integrity_and_markdown_summary() -> None:
    """Published latest.json meets counts/probes and renders summary tables."""
    report = json.loads(_LATEST_REPORT_PATH.read_text(encoding='utf-8'))
    required_sections = {
        'timestamp_utc',
        'cli_args',
        'host',
        'versions',
        'datasets',
        'footprint',
        'workloads',
        'parity',
        'spill_matrix',
        'security_probes',
        'cleanup_probes',
    }
    assert required_sections.issubset(report.keys())

    workload_entries = [
        engine_stats
        for scale_data in report['workloads'].values()
        for workload_data in scale_data.values()
        for engine_stats in workload_data.values()
    ]
    assert len(workload_entries) == 30
    assert sum(len(entry['runs']) for entry in workload_entries) == 90
    assert len(report['spill_matrix']) == 18

    parity_entries = [
        detail
        for scale_data in report['parity'].values()
        for detail in scale_data.values()
    ]
    assert len(parity_entries) == 15
    assert all(entry['values_equal'] is True for entry in parity_entries)
    assert sum(len(entry['value_mismatches']) for entry in parity_entries) == 0

    sec_entries = [
        probe
        for engine_probes in report['security_probes'].values()
        for probe in engine_probes.values()
    ]
    assert len(sec_entries) == 13
    assert all(probe['passed'] is True for probe in sec_entries)

    cleanup_entries = [
        probe
        for engine_probes in report['cleanup_probes'].values()
        for probe in engine_probes.values()
    ]
    assert len(cleanup_entries) == 6
    assert all(
        probe['residual_files'] == 0 and probe['residual_bytes'] == 0
        for probe in cleanup_entries
    )

    markdown = render_markdown_summary(report)
    assert '| --- |' in markdown
    assert 'duckdb' in markdown
    assert 'datafusion' in markdown
    assert 'engine_native' in markdown
    assert 'external_monitor' in markdown


def test_live_duckdb_security_and_queries(tmp_path: Path) -> None:
    """Live DuckDB lockdown blocks unsafe access and matches DQ ground truth."""
    duckdb = pytest.importorskip('duckdb')
    manifest = _make_mini_dataset(tmp_path)
    outside_file = _write_dummy_parquet(tmp_path / 'outside.parquet')
    quoted_outside = str(outside_file).replace("'", "''")

    with SpillDirectoryGuard(tmp_path / 'duck_spill') as guard:
        con = configure_duckdb_connection(
            allowed_roots=(manifest.dataset_dir,),
            orders_files=manifest.orders_files,
            customers_files=manifest.customers_files,
            spill_dir=guard.spill_dir,
            memory_limit_mb=128,
            max_spill_mb=128,
            threads=2,
        )
        try:
            count_tbl = con.sql('SELECT COUNT(*) AS n FROM orders').to_arrow_table()
            assert count_tbl.to_pylist()[0]['n'] == manifest.orders_rows

            with pytest.raises(duckdb.PermissionException):
                con.sql(
                    f"SELECT * FROM read_parquet(['{quoted_outside}'])"  # noqa: S608
                ).to_arrow_table()
            with pytest.raises(duckdb.PermissionException):
                con.sql(
                    "SELECT * FROM read_parquet(['https://example.com/a.parquet'])"
                ).to_arrow_table()
            with pytest.raises(duckdb.PermissionException):
                con.sql(
                    "SELECT * FROM read_parquet(['s3://bucket/a.parquet'])"
                ).to_arrow_table()
            with pytest.raises(duckdb.PermissionException):
                con.execute('INSTALL httpfs')
            with pytest.raises(duckdb.InvalidInputException, match='locked'):
                con.execute('SET enable_external_access = true')

            for sql in WORKLOAD_SQL.values():
                tbl = con.sql(sql).to_arrow_table()
                assert tbl.num_rows > 0

            dq_results: dict[str, list[dict[str, object]]] = {}
            for name, sql in DQ_CHECKS_SQL.items():
                _, _, rows = extract_table_payload(
                    con.sql(sql).to_arrow_table(),
                    capture_rows=True,
                )
                dq_results[name] = rows
            _assert_dq_matches_manifest(dq_results, manifest.expected_dq)
        finally:
            con.close()


def test_live_datafusion_security_and_queries(tmp_path: Path) -> None:
    """Live DataFusion lockdown blocks URIs/DDL and matches DQ ground truth."""
    pytest.importorskip('datafusion')
    manifest = _make_mini_dataset(tmp_path)
    outside_file = _write_dummy_parquet(tmp_path / 'outside.parquet')

    with SpillDirectoryGuard(tmp_path / 'df_spill') as guard:
        sec_cfg = build_datafusion_security_config(
            memory_limit_mb=128,
            spill_dir=guard.spill_dir,
            max_spill_mb=128,
            threads=2,
        )
        ctx, sql_options = create_datafusion_context(
            allowed_roots=(manifest.dataset_dir,),
            orders_dir=manifest.orders_dir,
            customers_dir=manifest.customers_dir,
            orders_files=manifest.orders_files,
            customers_files=manifest.customers_files,
            security_config=sec_cfg,
        )
        count_tbl = ctx.sql_with_options(
            'SELECT COUNT(*) AS n FROM orders',
            sql_options,
        ).to_arrow_table()
        assert count_tbl.to_pylist()[0]['n'] == manifest.orders_rows

        # DataFusion Python 56.0.0 (PyO3) raises base Exception with no subclass.
        with pytest.raises(Exception, match='No suitable object store found'):
            ctx.register_parquet('bad_https', 'https://example.com/a.parquet')
        with pytest.raises(Exception, match='No suitable object store found'):
            ctx.register_parquet('bad_s3', 's3://bucket/a.parquet')
        with pytest.raises(ValueError, match='DDL not supported'):
            ctx.sql_with_options(
                f"CREATE EXTERNAL TABLE bad STORED AS PARQUET LOCATION '{outside_file}'",
                sql_options,
            ).collect()

        for sql in WORKLOAD_SQL.values():
            tbl = ctx.sql_with_options(sql, sql_options).to_arrow_table()
            assert tbl.num_rows > 0

        dq_results: dict[str, list[dict[str, object]]] = {}
        for name, sql in DQ_CHECKS_SQL.items():
            _, _, rows = extract_table_payload(
                ctx.sql_with_options(sql, sql_options).to_arrow_table(),
                capture_rows=True,
            )
            dq_results[name] = rows
        _assert_dq_matches_manifest(dq_results, manifest.expected_dq)


def test_live_duckdb_datafusion_result_parity(tmp_path: Path) -> None:
    """Both live engines agree on values across all 5 workloads with known type diffs."""
    pytest.importorskip('duckdb')
    pytest.importorskip('datafusion')
    manifest = _make_mini_dataset(tmp_path)

    with (
        SpillDirectoryGuard(tmp_path / 'duck_spill') as duck_guard,
        SpillDirectoryGuard(tmp_path / 'df_spill') as df_guard,
    ):
        con = configure_duckdb_connection(
            allowed_roots=(manifest.dataset_dir,),
            orders_files=manifest.orders_files,
            customers_files=manifest.customers_files,
            spill_dir=duck_guard.spill_dir,
            memory_limit_mb=128,
            max_spill_mb=128,
            threads=2,
        )
        sec_cfg = build_datafusion_security_config(
            memory_limit_mb=128,
            spill_dir=df_guard.spill_dir,
            max_spill_mb=128,
            threads=2,
        )
        ctx, sql_options = create_datafusion_context(
            allowed_roots=(manifest.dataset_dir,),
            orders_dir=manifest.orders_dir,
            customers_dir=manifest.customers_dir,
            orders_files=manifest.orders_files,
            customers_files=manifest.customers_files,
            security_config=sec_cfg,
        )
        try:
            for sql in WORKLOAD_SQL.values():
                _, d_schema, d_rows = extract_table_payload(
                    con.sql(sql).to_arrow_table(),
                    capture_rows=True,
                )
                _, f_schema, f_rows = extract_table_payload(
                    ctx.sql_with_options(sql, sql_options).to_arrow_table(),
                    capture_rows=True,
                )
                rep = compare_engine_results(d_schema, d_rows, f_schema, f_rows)
                assert rep.values_equal is True
                assert rep.value_mismatches == []
                assert rep.schema_exact_match is False

            for name, sql in DQ_CHECKS_SQL.items():
                _, d_schema, d_rows = extract_table_payload(
                    con.sql(sql).to_arrow_table(),
                    capture_rows=True,
                )
                _, f_schema, f_rows = extract_table_payload(
                    ctx.sql_with_options(sql, sql_options).to_arrow_table(),
                    capture_rows=True,
                )
                rep = compare_engine_results(d_schema, d_rows, f_schema, f_rows)
                assert rep.values_equal is True
                assert rep.value_mismatches == []
                if name == 'null_rate':
                    assert rep.schema_exact_match is False
        finally:
            con.close()
