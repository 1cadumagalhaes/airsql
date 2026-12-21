"""Reproducible DuckDB vs DataFusion local engine benchmark harness (AirSQL #87).

Run with ephemeral engine installs (no project dependency changes):

    uv run --no-project --with duckdb --with datafusion --with pyarrow \\
        python benchmarks/local_engines_benchmark.py --scales small --repeats 3
"""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

if __package__ in {None, ''}:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from benchmarks._dataset import (
    SCALES,
    DatasetManifest,
    ExpectedDQ,
    generate_dataset,
)
from benchmarks._metrics import (
    ParityReport,
    collect_host_metadata,
    compare_engine_results,
    emit_stdout,
    extract_table_payload,
    measure_dependency_footprint,
    parse_vm_hwm_mib,
    read_self_ru_maxrss_mib,
    read_self_vm_hwm_mib,
    render_markdown_summary,
    write_json_report,
)
from benchmarks._probes import (
    run_cleanup_probes,
    run_security_probe_payload,
    run_security_probes,
)
from benchmarks._security import (
    DataFusionContext,
    DataFusionSecurityConfig,
    DataFusionSQLOptions,
    DuckDBConnection,
    SpillDirectoryGuard,
    build_datafusion_security_config,
    build_duckdb_hardening_statements,
    build_duckdb_security_config,
    configure_duckdb_connection,
    create_datafusion_context,
    measure_directory_usage,
    validate_approved_path,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    import pyarrow as pa

ENGINES: tuple[str, ...] = ('duckdb', 'datafusion')
_BYTES_PER_MIB = 1024 * 1024
_SPILL_POLL_INTERVAL = 0.025
_TERMINATE_GRACE_SECONDS = 2.0
_CLEANUP_PROBE_CAP_MB_SMALL = 64
_CLEANUP_PROBE_CAP_MB_LARGE = 128
_LARGE_CLEANUP_ROWS_THRESHOLD = 1_000_000
_DEFAULT_MEMORY_LIMIT_MB = 1024
_DEFAULT_THREADS = 4
_DEFAULT_REPEATS = 3
_DEFAULT_SPILL_CAPS = (64, 128, 256)
_MIN_MEMORY_LIMIT_MB = 16
_MIN_SPILL_CAP_MB = 16
_ROW_LIMITS: dict[str, int | None] = {
    'parquet_scan': 500,
    'multi_table_join': None,
    'aggregations': None,
    'spill_stress': 100,
}

WORKLOAD_SQL: dict[str, str] = {
    'parquet_scan': (
        'SELECT order_id, customer_id, amount, discount, region, status, '
        'created_at_utc, created_at_naive '
        'FROM orders '
        "WHERE status = 'completed' AND amount IS NOT NULL AND amount >= 100.00 "
        "AND region IN ('us-east', 'eu-west', 'sa-east') "
        'ORDER BY order_id ASC, customer_id ASC, created_at_utc ASC, '
        'amount ASC NULLS LAST LIMIT 500'
    ),
    'multi_table_join': (
        'SELECT c.segment, o.region, COUNT(*) AS order_count, '
        'SUM(o.amount) AS gross_amount, AVG(o.amount) AS avg_amount, '
        'SUM(c.credit_limit) AS total_credit_limit '
        'FROM orders o INNER JOIN customers c ON o.customer_id = c.customer_id '
        "WHERE o.status <> 'cancelled' "
        'GROUP BY c.segment, o.region '
        'ORDER BY c.segment ASC NULLS LAST, o.region ASC NULLS LAST'
    ),
    'aggregations': (
        'SELECT region, status, COUNT(*) AS total_rows, '
        'COUNT(discount) AS discounted_rows, SUM(amount) AS sum_amount, '
        'AVG(amount) AS avg_amount, MIN(created_at_utc) AS min_created_utc, '
        'MAX(created_at_naive) AS max_created_naive '
        'FROM orders '
        'GROUP BY region, status '
        'ORDER BY region ASC NULLS LAST, status ASC NULLS LAST'
    ),
    'spill_stress': (
        'SELECT o.customer_id, o.region, c.segment, COUNT(*) AS order_count, '
        'SUM(o.amount) AS total_amount, AVG(o.amount) AS avg_amount, '
        'MIN(o.payload_note) AS first_note, MAX(o.payload_note) AS last_note '
        'FROM orders o INNER JOIN customers c ON o.customer_id = c.customer_id '
        'GROUP BY o.customer_id, o.region, c.segment '
        'ORDER BY total_amount DESC NULLS LAST, o.customer_id ASC LIMIT 100'
    ),
}

DQ_CHECKS_SQL: dict[str, str] = {
    'null_rate': (
        'SELECT COUNT(*) AS total_rows, '
        'SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END) AS null_amount_rows '
        'FROM orders'
    ),
    'negative_amount': (
        'SELECT COUNT(*) AS violation_count FROM orders WHERE amount < 0'
    ),
    'orphan_fk': (
        'SELECT COUNT(*) AS orphan_count '
        'FROM orders o LEFT JOIN customers c ON o.customer_id = c.customer_id '
        'WHERE c.customer_id IS NULL'
    ),
    'duplicate_keys': (
        'SELECT COUNT(*) AS duplicate_key_count FROM ('
        'SELECT order_id FROM orders GROUP BY order_id HAVING COUNT(*) > 1'
        ') AS dups'
    ),
}

__all__ = [
    'DQ_CHECKS_SQL',
    'SCALES',
    'WORKLOAD_SQL',
    'DataFusionSecurityConfig',
    'DatasetManifest',
    'ExpectedDQ',
    'ParityReport',
    'SpillDirectoryGuard',
    'build_datafusion_security_config',
    'build_duckdb_hardening_statements',
    'build_duckdb_security_config',
    'compare_engine_results',
    'configure_duckdb_connection',
    'create_datafusion_context',
    'generate_dataset',
    'measure_directory_usage',
    'parse_vm_hwm_mib',
    'render_markdown_summary',
    'validate_approved_path',
]


def _start_spill_poller(
    spill_dir: Path,
    stop_event: threading.Event,
    peak_box: list[int],
) -> threading.Thread:
    """Poll spill_dir every 25ms in a daemon thread to capture peak disk bytes."""

    def _poll() -> None:
        while not stop_event.is_set():
            _, used_bytes = measure_directory_usage(spill_dir)
            peak_box[0] = max(peak_box[0], used_bytes)
            stop_event.wait(_SPILL_POLL_INTERVAL)

    thread = threading.Thread(target=_poll, daemon=True)
    thread.start()
    return thread


EngineHandle = DuckDBConnection | tuple[DataFusionContext, DataFusionSQLOptions]


def _as_path_list(value: object) -> list[Path]:
    """Convert a JSON list payload field into a list of Path objects."""
    if not isinstance(value, list):
        msg = f'Expected list of paths, got {type(value).__name__}'
        raise TypeError(msg)
    return [Path(str(item)) for item in value]


def _exec_duckdb_query(con: DuckDBConnection, sql: str) -> pa.Table:
    """Execute SQL on DuckDB 2.0.1 returning an Arrow Table."""
    return con.sql(sql).to_arrow_table()


def _exec_datafusion_query(
    ctx: DataFusionContext,
    sql_options: DataFusionSQLOptions,
    sql: str,
) -> pa.Table:
    """Execute SQL on DataFusion 56.0.0 with strict SQLOptions returning Arrow Table."""
    return ctx.sql_with_options(sql, sql_options).to_arrow_table()


def _exec_engine_query(handle: EngineHandle, sql: str) -> pa.Table:
    """Execute SQL on either hardened engine handle returning an Arrow Table."""
    if isinstance(handle, tuple):
        return _exec_datafusion_query(handle[0], handle[1], sql)
    return _exec_duckdb_query(handle, sql)


def _run_workload_queries(
    *,
    workload: str,
    handle: EngineHandle,
    capture_rows: bool,
) -> tuple[int, object, object]:
    """Run either a single SQL workload or all 4 dq_checks queries."""
    if workload == 'dq_checks':
        dq_schema: dict[str, dict[str, str]] = {}
        dq_rows: dict[str, list[dict[str, object]]] = {}
        total_rows = 0
        for check_name, sql in DQ_CHECKS_SQL.items():
            table = _exec_engine_query(handle, sql)
            count, schema, rows = extract_table_payload(
                table,
                capture_rows=capture_rows,
                row_limit=None,
            )
            dq_schema[check_name] = schema
            dq_rows[check_name] = rows
            total_rows += count
        return total_rows, dq_schema, dq_rows

    sql = WORKLOAD_SQL[workload]
    table = _exec_engine_query(handle, sql)
    return extract_table_payload(
        table,
        capture_rows=capture_rows,
        row_limit=_ROW_LIMITS.get(workload),
    )


def _open_engine_handle(payload: dict[str, object]) -> EngineHandle:
    """Open hardened DuckDB connection or DataFusion (ctx, sql_options) handle."""
    engine = str(payload['engine'])
    dataset_dir = Path(str(payload['dataset_dir']))
    orders_files = _as_path_list(payload['orders_files'])
    customers_files = _as_path_list(payload['customers_files'])
    spill_dir = Path(str(payload['spill_dir']))
    memory_limit_mb = int(str(payload['memory_limit_mb']))
    max_spill_mb = int(str(payload['max_spill_mb']))
    threads = int(str(payload['threads']))

    if engine == 'duckdb':
        return configure_duckdb_connection(
            allowed_roots=(dataset_dir,),
            orders_files=orders_files,
            customers_files=customers_files,
            spill_dir=spill_dir,
            memory_limit_mb=memory_limit_mb,
            max_spill_mb=max_spill_mb,
            threads=threads,
        )
    sec_cfg = build_datafusion_security_config(
        memory_limit_mb=memory_limit_mb,
        spill_dir=spill_dir,
        max_spill_mb=max_spill_mb,
        threads=threads,
    )
    return create_datafusion_context(
        allowed_roots=(dataset_dir,),
        orders_dir=dataset_dir / 'orders',
        customers_dir=dataset_dir / 'customers',
        orders_files=orders_files,
        customers_files=customers_files,
        security_config=sec_cfg,
    )


def _spill_cap_enforcement(engine: str) -> str:
    """Return whether max_spill_mb is enforced natively or by the parent monitor."""
    return 'engine_native' if engine == 'duckdb' else 'external_monitor'


def _run_worker_workload(payload: dict[str, object]) -> dict[str, object]:
    """Execute one isolated (engine, workload) run and return JSON-ready metrics."""
    engine = str(payload['engine'])
    workload = str(payload['workload'])
    spill_dir = Path(str(payload['spill_dir']))
    capture_rows = bool(payload.get('capture_rows', False))
    ready_marker_raw = payload.get('ready_marker')
    ready_marker = Path(str(ready_marker_raw)) if ready_marker_raw else None

    spill_dir.mkdir(parents=True, exist_ok=True)
    peak_box = [0]
    stop_event = threading.Event()
    poller = _start_spill_poller(spill_dir, stop_event, peak_box)

    wall_start = time.perf_counter()
    init_ms = 0.0
    exec_ms = 0.0
    status = 'ok'
    error_type: str | None = None
    error_message: str | None = None
    row_count = 0
    schema: object = {}
    normalized_rows: object = []
    handle: EngineHandle | None = None
    try:
        t_init = time.perf_counter()
        handle = _open_engine_handle(payload)
        init_ms = (time.perf_counter() - t_init) * 1000.0

        if ready_marker is not None:
            ready_marker.parent.mkdir(parents=True, exist_ok=True)
            ready_marker.touch()

        t_exec = time.perf_counter()
        row_count, schema, normalized_rows = _run_workload_queries(
            workload=workload,
            handle=handle,
            capture_rows=capture_rows,
        )
        exec_ms = (time.perf_counter() - t_exec) * 1000.0
    except Exception as exc:  # noqa: BLE001 - worker reports OOM/engine errors as JSON
        status = 'oom_or_error'
        error_type = type(exc).__name__
        error_message = str(exc)[:300]
    finally:
        if handle is not None and not isinstance(handle, tuple):
            handle.close()
        stop_event.set()
        poller.join(timeout=1.0)

    _, final_bytes = measure_directory_usage(spill_dir)
    wall_ms = (time.perf_counter() - wall_start) * 1000.0
    vm_hwm = read_self_vm_hwm_mib()
    return {
        'status': status,
        'error_type': error_type,
        'error_message': error_message,
        'spill_cap_enforcement': _spill_cap_enforcement(engine),
        'init_ms': round(init_ms, 2),
        'exec_ms': round(exec_ms, 2),
        'wall_ms': round(wall_ms, 2),
        'vm_hwm_mib': round(vm_hwm, 2) if vm_hwm is not None else None,
        'ru_maxrss_mib': round(read_self_ru_maxrss_mib(), 2),
        'peak_spill_bytes': max(peak_box[0], final_bytes),
        'post_close_spill_bytes': final_bytes,
        'row_count': row_count,
        'schema': schema,
        'normalized_rows': normalized_rows,
    }


def _handle_worker_mode(raw_payload: str) -> int:
    """Internal subprocess entrypoint emitting exactly one JSON line."""
    payload = json.loads(raw_payload)
    mode = payload.get('mode', 'workload')
    result = (
        run_security_probe_payload(payload)
        if mode == 'security_probe'
        else _run_worker_workload(payload)
    )
    emit_stdout(json.dumps(result) + '\n')
    return 0


def _run_subprocess_workload(
    script_path: Path,
    manifest: DatasetManifest,
    *,
    engine: str,
    workload: str,
    memory_limit_mb: int,
    max_spill_mb: int,
    threads: int,
    capture_rows: bool,
) -> dict[str, object]:
    """Spawn a clean worker subprocess with parent-side spill monitoring."""
    with tempfile.TemporaryDirectory(prefix=f'airsql_sp_{engine}_') as sp_tmp:
        spill_dir = Path(sp_tmp) / 'spill'
        guard = SpillDirectoryGuard(spill_dir)
        guard.__enter__()
        payload = {
            'mode': 'workload',
            'engine': engine,
            'workload': workload,
            'dataset_dir': str(manifest.dataset_dir),
            'orders_files': [str(p) for p in manifest.orders_files],
            'customers_files': [str(p) for p in manifest.customers_files],
            'memory_limit_mb': memory_limit_mb,
            'max_spill_mb': max_spill_mb,
            'threads': threads,
            'spill_dir': str(spill_dir),
            'capture_rows': capture_rows,
        }
        stdout_path = Path(sp_tmp) / 'worker.stdout'
        stderr_path = Path(sp_tmp) / 'worker.stderr'
        enforcement = _spill_cap_enforcement(engine)
        max_spill_bytes = max_spill_mb * _BYTES_PER_MIB
        spill_cap_exceeded = False
        terminated_signal: str | None = None
        with (
            stdout_path.open('w', encoding='utf-8') as stdout_fh,
            stderr_path.open('w', encoding='utf-8') as stderr_fh,
        ):
            proc = subprocess.Popen(  # noqa: S603 - invokes self with JSON payload
                [
                    sys.executable,
                    str(script_path),
                    '--_worker-payload',
                    json.dumps(payload),
                ],
                stdout=stdout_fh,
                stderr=stderr_fh,
            )
            parent_peak = 0
            while proc.poll() is None:
                _, cur_bytes = measure_directory_usage(spill_dir)
                parent_peak = max(parent_peak, cur_bytes)
                if cur_bytes > max_spill_bytes:
                    spill_cap_exceeded = True
                    terminated_signal = 'SIGTERM'
                    proc.terminate()
                    try:
                        proc.wait(timeout=_TERMINATE_GRACE_SECONDS)
                    except subprocess.TimeoutExpired:
                        terminated_signal = 'SIGKILL'
                        proc.kill()
                        proc.wait()
                    break
                time.sleep(_SPILL_POLL_INTERVAL)
            proc.wait()
        stdout = stdout_path.read_text(encoding='utf-8')
        stderr = stderr_path.read_text(encoding='utf-8')
        pre_files, pre_bytes = measure_directory_usage(spill_dir)
        residual_files, residual_bytes = guard.cleanup()

        if spill_cap_exceeded:
            peak_spill = max(parent_peak, pre_bytes)
            return {
                'status': 'spill_cap_exceeded',
                'error_type': 'SpillCapExceeded',
                'error_message': (
                    f'Spill directory usage ({peak_spill} bytes) exceeded '
                    f'max_spill_mb={max_spill_mb} ({max_spill_bytes} bytes); '
                    f'worker terminated via {terminated_signal} ({enforcement}).'
                ),
                'spill_cap_enforcement': enforcement,
                'peak_spill_bytes': peak_spill,
                'pre_cleanup_spill_files': pre_files,
                'pre_cleanup_spill_bytes': pre_bytes,
                'residual_spill_files': residual_files,
                'residual_spill_bytes': residual_bytes,
            }
        if proc.returncode != 0 or not stdout.strip():
            return {
                'status': 'oom_or_error',
                'error_type': f'SubprocessExit{proc.returncode}',
                'error_message': (stderr or 'empty worker output').strip()[:300],
                'spill_cap_enforcement': enforcement,
                'peak_spill_bytes': max(parent_peak, pre_bytes),
                'pre_cleanup_spill_files': pre_files,
                'pre_cleanup_spill_bytes': pre_bytes,
                'residual_spill_files': residual_files,
                'residual_spill_bytes': residual_bytes,
            }
        data: dict[str, object] = json.loads(stdout.strip().splitlines()[-1])
        data['spill_cap_enforcement'] = enforcement
        data['peak_spill_bytes'] = max(
            parent_peak,
            pre_bytes,
            int(str(data.get('peak_spill_bytes', 0))),
        )
        data['pre_cleanup_spill_files'] = pre_files
        data['pre_cleanup_spill_bytes'] = pre_bytes
        data['residual_spill_files'] = residual_files
        data['residual_spill_bytes'] = residual_bytes
        return data


def _summarize_runs(runs: Sequence[dict[str, object]]) -> dict[str, object]:
    """Aggregate repeated worker runs into min/median/max summary metrics."""
    ok_runs = [run for run in runs if run.get('status') == 'ok']
    if not ok_runs:
        first = runs[0]
        return {
            'status': first.get('status', 'oom_or_error'),
            'error_type': first.get('error_type'),
            'error_message': first.get('error_message'),
            'spill_cap_enforcement': first.get('spill_cap_enforcement'),
            'exec_ms_median': None,
            'wall_ms_median': None,
            'vm_hwm_mib_max': None,
            'peak_spill_bytes_max': max(
                int(str(r.get('peak_spill_bytes', 0))) for r in runs
            ),
            'row_count': None,
            'runs': [
                {k: v for k, v in r.items() if k not in {'schema', 'normalized_rows'}}
                for r in runs
            ],
        }
    execs = [float(str(r['exec_ms'])) for r in ok_runs]
    walls = [float(str(r['wall_ms'])) for r in ok_runs]
    inits = [float(str(r['init_ms'])) for r in ok_runs]
    hwms = [
        float(str(r['vm_hwm_mib'])) for r in ok_runs if r.get('vm_hwm_mib') is not None
    ]
    return {
        'status': 'ok',
        'spill_cap_enforcement': ok_runs[0].get('spill_cap_enforcement'),
        'init_ms_median': round(statistics.median(inits), 2),
        'exec_ms_min': round(min(execs), 2),
        'exec_ms_median': round(statistics.median(execs), 2),
        'exec_ms_max': round(max(execs), 2),
        'wall_ms_median': round(statistics.median(walls), 2),
        'vm_hwm_mib_max': round(max(hwms), 2) if hwms else None,
        'peak_spill_bytes_max': max(
            int(str(r.get('peak_spill_bytes', 0))) for r in ok_runs
        ),
        'row_count': ok_runs[0].get('row_count'),
        'runs': [
            {k: v for k, v in r.items() if k not in {'schema', 'normalized_rows'}}
            for r in runs
        ],
    }


def _compare_captured_payloads(
    workload: str,
    duck_run: dict[str, object],
    df_run: dict[str, object],
) -> dict[str, object]:
    """Compare captured Arrow schema + normalized rows for one workload."""
    if duck_run.get('status') != 'ok' or df_run.get('status') != 'ok':
        return {
            'values_equal': False,
            'schema_exact_match': False,
            'column_type_diffs': [],
            'value_mismatches': [{'kind': 'engine_error'}],
        }
    if workload == 'dq_checks':
        d_schemas = duck_run['schema']
        f_schemas = df_run['schema']
        d_rows = duck_run['normalized_rows']
        f_rows = df_run['normalized_rows']
        if not (
            isinstance(d_schemas, dict)
            and isinstance(f_schemas, dict)
            and isinstance(d_rows, dict)
            and isinstance(f_rows, dict)
        ):
            return {
                'values_equal': False,
                'schema_exact_match': False,
                'column_type_diffs': [],
                'value_mismatches': [{'kind': 'invalid_dq_payload'}],
            }
        checks: dict[str, object] = {}
        all_values_ok = True
        all_schema_ok = True
        all_diffs: list[dict[str, object]] = []
        all_mismatches: list[dict[str, object]] = []
        for check_name in DQ_CHECKS_SQL:
            rep = compare_engine_results(
                d_schemas[check_name],
                d_rows[check_name],
                f_schemas[check_name],
                f_rows[check_name],
            )
            checks[check_name] = rep.to_dict()
            all_values_ok = all_values_ok and rep.values_equal
            all_schema_ok = all_schema_ok and rep.schema_exact_match
            all_diffs.extend(rep.column_type_diffs)
            all_mismatches.extend(rep.value_mismatches)
        return {
            'values_equal': all_values_ok,
            'schema_exact_match': all_schema_ok,
            'column_type_diffs': all_diffs,
            'value_mismatches': all_mismatches,
            'checks': checks,
        }
    d_schema = duck_run['schema']
    f_schema = df_run['schema']
    d_rows_list = duck_run['normalized_rows']
    f_rows_list = df_run['normalized_rows']
    if not (
        isinstance(d_schema, dict)
        and isinstance(f_schema, dict)
        and isinstance(d_rows_list, list)
        and isinstance(f_rows_list, list)
    ):
        return {
            'values_equal': False,
            'schema_exact_match': False,
            'column_type_diffs': [],
            'value_mismatches': [{'kind': 'invalid_payload'}],
        }
    return compare_engine_results(
        d_schema,
        d_rows_list,
        f_schema,
        f_rows_list,
    ).to_dict()


def _probe_versions() -> dict[str, str]:
    """Read installed engine/pyarrow versions via importlib.metadata."""
    import importlib.metadata as md  # noqa: PLC0415

    versions: dict[str, str] = {}
    for pkg in ('duckdb', 'datafusion', 'pyarrow'):
        try:
            versions[pkg] = md.version(pkg)
        except md.PackageNotFoundError:
            versions[pkg] = 'not-installed'
    return versions


def _run_scale_workloads(
    script_path: Path,
    manifest: DatasetManifest,
    args: argparse.Namespace,
) -> tuple[dict[str, object], dict[str, object]]:
    """Run all workloads across both engines for one dataset scale."""
    workload_names = (
        'parquet_scan',
        'multi_table_join',
        'aggregations',
        'dq_checks',
        'spill_stress',
    )
    scale_results: dict[str, object] = {}
    parity_results: dict[str, object] = {}
    max_spill_mb = max(args.memory_limit_mb, 256)

    for workload in workload_names:
        per_engine: dict[str, object] = {}
        captured: dict[str, dict[str, object]] = {}
        for engine in ENGINES:
            runs: list[dict[str, object]] = []
            for rep_idx in range(args.repeats):
                run_data = _run_subprocess_workload(
                    script_path,
                    manifest,
                    engine=engine,
                    workload=workload,
                    memory_limit_mb=args.memory_limit_mb,
                    max_spill_mb=max_spill_mb,
                    threads=args.threads,
                    capture_rows=(rep_idx == 0),
                )
                runs.append(run_data)
                if rep_idx == 0:
                    captured[engine] = run_data
            per_engine[engine] = _summarize_runs(runs)
        scale_results[workload] = per_engine
        parity_results[workload] = _compare_captured_payloads(
            workload,
            captured['duckdb'],
            captured['datafusion'],
        )
    return scale_results, parity_results


def _run_spill_matrix(
    script_path: Path,
    manifest: DatasetManifest,
    *,
    spill_caps_mb: Sequence[int],
    threads: int,
) -> list[dict[str, object]]:
    """Run spill_stress under tight memory caps for both engines."""
    rows: list[dict[str, object]] = []
    for cap_mb in spill_caps_mb:
        for engine in ENGINES:
            res = _run_subprocess_workload(
                script_path,
                manifest,
                engine=engine,
                workload='spill_stress',
                memory_limit_mb=cap_mb,
                max_spill_mb=max(cap_mb * 4, 256),
                threads=threads,
                capture_rows=False,
            )
            res.pop('schema', None)
            res.pop('normalized_rows', None)
            rows.append({
                'scale': manifest.scale,
                'engine': engine,
                'memory_limit_mb': cap_mb,
                **res,
            })
    return rows


def _parse_spill_caps(parser: argparse.ArgumentParser, raw_value: str) -> list[int]:
    """Parse and validate comma-separated --spill-caps-mb integers."""
    raw_caps = [item.strip() for item in raw_value.split(',') if item.strip()]
    if not raw_caps:
        parser.error(
            f'--spill-caps-mb must contain at least one integer >= {_MIN_SPILL_CAP_MB}.'
        )
    spill_caps: list[int] = []
    for raw in raw_caps:
        try:
            cap = int(raw)
        except ValueError:
            parser.error(
                f'Invalid --spill-caps-mb value: {raw!r}. '
                f'Expected integers >= {_MIN_SPILL_CAP_MB}.'
            )
        if cap < _MIN_SPILL_CAP_MB:
            parser.error(
                f'--spill-caps-mb values must be >= {_MIN_SPILL_CAP_MB} (got {cap}).'
            )
        spill_caps.append(cap)
    return spill_caps


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description='Benchmark DuckDB vs DataFusion local analytical engines.',
    )
    parser.add_argument('--scales', default='small,medium,large')
    parser.add_argument('--repeats', type=int, default=_DEFAULT_REPEATS)
    parser.add_argument('--memory-limit-mb', type=int, default=_DEFAULT_MEMORY_LIMIT_MB)
    parser.add_argument(
        '--spill-caps-mb',
        default=','.join(str(cap) for cap in _DEFAULT_SPILL_CAPS),
    )
    parser.add_argument('--threads', type=int, default=_DEFAULT_THREADS)
    parser.add_argument('--output-json', default='benchmarks/results/latest.json')
    parser.add_argument('--skip-footprint', action='store_true')
    parser.add_argument('--skip-spill', action='store_true')
    parser.add_argument('--skip-security', action='store_true')
    parser.add_argument('--skip-cleanup', action='store_true')
    parser.add_argument(
        '--_worker-payload', dest='worker_payload', default=None, help=argparse.SUPPRESS
    )
    args = parser.parse_args(argv)
    if args.worker_payload is not None:
        return args

    scales = [item.strip() for item in args.scales.split(',') if item.strip()]
    if not scales:
        parser.error('--scales must contain at least one scale.')
    invalid_scales = [scale for scale in scales if scale not in SCALES]
    if invalid_scales:
        valid = ', '.join(sorted(SCALES))
        bad = ', '.join(invalid_scales)
        parser.error(f'Invalid --scales value(s): {bad}. Valid values: {valid}.')
    if args.repeats < 1:
        parser.error('--repeats must be >= 1.')
    if args.memory_limit_mb < _MIN_MEMORY_LIMIT_MB:
        parser.error(f'--memory-limit-mb must be >= {_MIN_MEMORY_LIMIT_MB}.')
    if args.threads < 1:
        parser.error('--threads must be >= 1.')

    args.parsed_scales = scales
    args.parsed_spill_caps = _parse_spill_caps(parser, args.spill_caps_mb)
    return args


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for AirSQL local engine benchmark harness."""
    args = _parse_args(argv)
    if args.worker_payload is not None:
        return _handle_worker_mode(args.worker_payload)

    script_path = Path(__file__).resolve()
    scales: list[str] = args.parsed_scales
    spill_caps: list[int] = args.parsed_spill_caps

    report: dict[str, object] = {
        'timestamp_utc': datetime.now(UTC).isoformat(),
        'cli_args': {
            'scales': scales,
            'repeats': args.repeats,
            'memory_limit_mb': args.memory_limit_mb,
            'spill_caps_mb': spill_caps,
            'threads': args.threads,
            'output_json': args.output_json,
        },
        'host': collect_host_metadata(),
        'versions': _probe_versions(),
        'datasets': {},
        'footprint': {},
        'workloads': {},
        'parity': {},
        'spill_matrix': [],
        'security_probes': {},
        'cleanup_probes': {},
    }

    if not args.skip_footprint:
        report['footprint'] = measure_dependency_footprint(ENGINES)

    with tempfile.TemporaryDirectory(prefix='airsql_bench87_') as root_tmp:
        manifests: list[DatasetManifest] = []
        for scale in scales:
            manifest = generate_dataset(Path(root_tmp) / scale, scale=scale)
            manifests.append(manifest)
            report['datasets'][scale] = manifest.to_dict()  # type: ignore[index]
            wl_res, parity_res = _run_scale_workloads(script_path, manifest, args)
            report['workloads'][scale] = wl_res  # type: ignore[index]
            report['parity'][scale] = parity_res  # type: ignore[index]
            if not args.skip_spill:
                report['spill_matrix'].extend(  # type: ignore[union-attr]
                    _run_spill_matrix(
                        script_path,
                        manifest,
                        spill_caps_mb=spill_caps,
                        threads=args.threads,
                    )
                )

        if manifests and not args.skip_security:
            report['security_probes'] = run_security_probes(script_path, manifests[0])
        if manifests and not args.skip_cleanup:
            cleanup_manifest = max(manifests, key=lambda m: m.orders_rows)
            cleanup_cap_mb = (
                _CLEANUP_PROBE_CAP_MB_LARGE
                if cleanup_manifest.orders_rows >= _LARGE_CLEANUP_ROWS_THRESHOLD
                else _CLEANUP_PROBE_CAP_MB_SMALL
            )
            report['cleanup_probes'] = run_cleanup_probes(
                script_path,
                cleanup_manifest,
                memory_limit_mb=cleanup_cap_mb,
                max_spill_mb=cleanup_cap_mb * 4,
                threads=args.threads,
            )

    write_json_report(Path(args.output_json), report)
    emit_stdout(render_markdown_summary(report))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
