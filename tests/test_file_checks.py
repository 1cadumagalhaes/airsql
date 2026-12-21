"""Unit, security, lazy-import, and DataFusion tests for file checks (#49, #71)."""

from __future__ import annotations

import subprocess
import sys
import time
import warnings
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest
from airflow.sdk import DAG, ObjectStoragePath
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.exceptions import AirflowException

from airsql._extras import MissingExtraError
from airsql._file_checks import (
    DATAFUSION_OS_HEADROOM_MAX_MIB,
    DATAFUSION_OS_HEADROOM_MIN_MIB,
    FileCheckPolicy,
    FileCheckSource,
    SpillCapExceeded,
    SpillCapExceededError,
    SpillDirectoryGuard,
    _SpillDirectoryMonitor,
    validate_approved_path,
    validate_datafusion_os_headroom,
)
from airsql.decorators import sql
from airsql.file import File
from airsql.operators import SQLCheckOperator
from airsql.table import Table

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_DAG_PATH = REPO_ROOT / 'examples' / 'file_check_preload_dag.py'


def _op(arg: object) -> Any:
    return cast('Any', arg).operator


class _ModuleBlocker:
    """Meta-path finder raising ModuleNotFoundError for blocked prefixes."""

    def __init__(self, prefixes: tuple[str, ...]) -> None:
        self._prefixes = prefixes

    def find_spec(
        self,
        fullname: str,
        path: object = None,
        target: object = None,
    ) -> None:
        _ = (path, target)
        if any(
            fullname == prefix or fullname.startswith(f'{prefix}.')
            for prefix in self._prefixes
        ):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)


def _block_modules(
    monkeypatch: pytest.MonkeyPatch, prefixes: tuple[str, ...]
) -> _ModuleBlocker:
    for mod_name in list(sys.modules):
        if any(
            mod_name == prefix or mod_name.startswith(f'{prefix}.')
            for prefix in prefixes
        ):
            monkeypatch.delitem(sys.modules, mod_name)
    blocker = _ModuleBlocker(prefixes)
    monkeypatch.setattr(sys, 'meta_path', [blocker, *sys.meta_path])
    return blocker


def _write_parquet(
    path: Path,
    columns: dict[str, list[Any]],
) -> Path:
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table(columns)
    pq.write_table(table, path)
    return path


def _make_policy(
    root: Path,
    *,
    spill_parent: Path | None = None,
    max_spill_mb: int = 64,
    strict_single_column: bool = False,
) -> FileCheckPolicy:
    return FileCheckPolicy(
        allowed_directories=(root,),
        memory_limit_mb=64,
        max_spill_mb=max_spill_mb,
        threads=1,
        spill_parent_dir=spill_parent or (root / '_spill'),
        available_os_memory_mb=1024,
        strict_single_column=strict_single_column,
    )


def _assert_missing_datafusion(exc: MissingExtraError) -> None:
    assert exc.extra == 'datafusion'
    assert exc.package == 'datafusion'
    msg = str(exc)
    assert 'airsql[datafusion]' in msg
    assert 'uv add "airsql[datafusion]"' in msg
    assert 'pip install "airsql[datafusion]"' in msg


class TestMissingExtraAndLazyImports:
    """Verify optional dependency errors and zero eager imports."""

    def test_operator_and_decorator_raise_missing_extra_without_datafusion(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        parquet_path = tmp_path / 'orders.parquet'
        parquet_path.write_bytes(b'PAR1')
        policy = _make_policy(tmp_path)
        _block_modules(monkeypatch, ('datafusion',))

        op = SQLCheckOperator(
            task_id='chk_op',
            sql='SELECT TRUE',
            file_sources={'orders': parquet_path},
            file_check_policy=policy,
        )
        with pytest.raises(MissingExtraError) as op_exc:
            op.execute({})
        _assert_missing_datafusion(op_exc.value)

        with DAG(
            'missing_df_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check(
                file_sources={'orders': ObjectStoragePath(parquet_path.as_uri())},
                file_check_policy=policy,
            )
            def check_orders() -> str:
                return 'SELECT TRUE'

            dec_op = _op(check_orders())

        with pytest.raises(MissingExtraError) as dec_exc:
            dec_op.execute({})
        _assert_missing_datafusion(dec_exc.value)

    def test_subprocess_imports_avoid_datafusion_and_common_sql_datafusion(
        self,
    ) -> None:
        script = (
            'import importlib, sys\n'
            'for m in ("airsql", "airsql.checks", "airsql._file_checks", '
            '"airsql.operators", "airsql.decorators"):\n'
            '    importlib.import_module(m)\n'
            'forbidden = ("datafusion", "airflow.providers.common.sql.datafusion", '
            '"airflow.providers.common.sql.datafusion.engine")\n'
            'loaded = [m for m in forbidden if m in sys.modules]\n'
            'assert not loaded, f"eagerly loaded: {loaded}"\n'
        )
        result = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr[-2000:]

    def test_example_dag_execution_avoids_datafusion_and_pyarrow(self) -> None:
        script = (
            'import runpy, sys\n'
            f'runpy.run_path({str(EXAMPLE_DAG_PATH)!r})\n'
            'forbidden = ("datafusion", "pyarrow", '
            '"airflow.providers.common.sql.datafusion", '
            '"airflow.providers.common.sql.datafusion.engine")\n'
            'loaded = [m for m in forbidden if m in sys.modules]\n'
            'assert not loaded, f"example DAG eagerly loaded: {loaded}"\n'
        )
        result = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr[-2000:]


class TestFileCheckValidationAndGuards:
    """Verify mutual-exclusion, source, path, headroom, and spill guards."""

    def test_mutual_exclusion_and_source_validation(self, tmp_path: Path) -> None:
        sample = tmp_path / 'orders.parquet'
        pg_table = Table(conn_id='pg_conn', table_name='public.orders')

        with pytest.raises(ValueError, match='Cannot combine file_sources'):
            SQLCheckOperator(
                task_id='c1',
                sql='SELECT TRUE',
                conn_id='pg_conn',
                file_sources={'orders': sample},
            )
        with pytest.raises(ValueError, match='Cannot combine file_sources'):
            SQLCheckOperator(
                task_id='c2',
                sql='SELECT TRUE',
                source_conn='pg_conn',
                file_sources={'orders': sample},
            )
        with pytest.raises(ValueError, match='Cannot combine file_sources'):
            sql.check(conn_id='pg_conn', file_sources={'orders': sample})
        with pytest.raises(ValueError, match='Cannot combine file_sources'):
            sql.check(source_conn='pg_conn', file_sources={'orders': sample})

        with pytest.raises(ValueError, match='deferrable=True is not supported'):
            SQLCheckOperator(
                task_id='c3',
                sql='SELECT TRUE',
                file_sources={'orders': sample},
                deferrable=True,
            )
        with pytest.raises(ValueError, match='must not be empty'):
            SQLCheckOperator(task_id='c4', sql='SELECT TRUE', file_sources={})

        for bad_name in ('bad;name', '123', 'a b'):
            with pytest.raises(ValueError, match='Unsafe file_sources identifier'):
                SQLCheckOperator(
                    task_id='c5',
                    sql='SELECT TRUE',
                    file_sources={bad_name: sample},
                )

        with pytest.raises(TypeError, match='sources='):
            SQLCheckOperator(
                task_id='c6',
                sql='SELECT TRUE',
                file_sources={'orders': pg_table},
            )

    def test_policy_argument_guards(self, tmp_path: Path) -> None:
        sample = tmp_path / 'orders.parquet'
        policy = FileCheckPolicy(allowed_directories=(tmp_path,))

        with pytest.raises(ValueError, match='require file_sources'):
            SQLCheckOperator(task_id='p1', sql='SELECT TRUE', file_check_policy=policy)
        with pytest.raises(ValueError, match='require file_sources'):
            SQLCheckOperator(
                task_id='p2', sql='SELECT TRUE', allowed_directories=[tmp_path]
            )
        with pytest.raises(ValueError, match='require file_sources'):
            SQLCheckOperator(task_id='p3', sql='SELECT TRUE', storage_conn_id='s3_conn')
        with pytest.raises(ValueError, match='not both'):
            SQLCheckOperator(
                task_id='p4',
                sql='SELECT TRUE',
                file_sources={'orders': sample},
                file_check_policy=policy,
                allowed_directories=[tmp_path],
            )

    @pytest.mark.parametrize(
        'bad_path',
        [
            '',
            '   ',
            '/approved/ok\x00bad.parquet',
            '/approved/*.parquet',
            '/approved/order?.parquet',
            '/approved/order[a].parquet',
            's3://bucket/orders.parquet',
            'https://example.com/orders.parquet',
            'gs://bucket/orders.parquet',
        ],
    )
    def test_validate_approved_path_rejects_unsafe_inputs(
        self, tmp_path: Path, bad_path: str
    ) -> None:
        with pytest.raises(PermissionError):
            validate_approved_path(bad_path, (tmp_path,))

    def test_validate_approved_path_directories_traversal_and_symlinks(
        self, tmp_path: Path
    ) -> None:
        root = tmp_path / 'approved'
        nested = root / 'a' / 'b'
        nested.mkdir(parents=True)
        good_file = nested / 'orders.parquet'
        good_file.write_bytes(b'ok')

        outside_file = tmp_path / 'outside.parquet'
        outside_file.write_bytes(b'secret')

        with pytest.raises(PermissionError, match='No allowed_directories'):
            validate_approved_path(good_file, ())
        with pytest.raises(PermissionError, match='outside allowed_directories'):
            validate_approved_path(root / '..' / 'outside.parquet', (root,))

        escape_link = root / 'escape.parquet'
        escape_link.symlink_to(outside_file)
        with pytest.raises(PermissionError, match='outside allowed_directories'):
            validate_approved_path(escape_link, (root,))

        assert validate_approved_path(good_file, (root,)) == good_file.resolve()

    def test_validate_datafusion_os_headroom_adr_87(self) -> None:
        mem_limit = 256
        assert DATAFUSION_OS_HEADROOM_MIN_MIB == 160
        assert DATAFUSION_OS_HEADROOM_MAX_MIB == 270

        tight_enforced = FileCheckPolicy(
            memory_limit_mb=mem_limit,
            available_os_memory_mb=mem_limit + 100,
            enforce_os_headroom=True,
        )
        with pytest.raises(ValueError, match='ADR #87'):
            validate_datafusion_os_headroom(tight_enforced)

        tight_warn = FileCheckPolicy(
            memory_limit_mb=mem_limit,
            available_os_memory_mb=mem_limit + 100,
            enforce_os_headroom=False,
        )
        with pytest.warns(ResourceWarning, match='Insufficient OS memory'):
            assert validate_datafusion_os_headroom(tight_warn) == mem_limit + 100

        mid_warn = FileCheckPolicy(
            memory_limit_mb=mem_limit,
            available_os_memory_mb=mem_limit + 200,
            enforce_os_headroom=True,
        )
        with pytest.warns(ResourceWarning, match='Tight OS memory'):
            assert validate_datafusion_os_headroom(mid_warn) == mem_limit + 200

        healthy = FileCheckPolicy(
            memory_limit_mb=mem_limit,
            available_os_memory_mb=mem_limit + 300,
            enforce_os_headroom=True,
        )
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            assert validate_datafusion_os_headroom(healthy) == mem_limit + 300
        assert caught == []

    def test_spill_directory_guard_and_monitor_cleanup(self, tmp_path: Path) -> None:
        assert SpillCapExceeded is SpillCapExceededError

        with SpillDirectoryGuard(tmp_path) as guard:
            spill_dir = guard.spill_dir
            assert spill_dir.exists()
            (spill_dir / 'part.bin').write_bytes(b'x' * 32)
        assert not spill_dir.exists()
        assert guard.usage() == (0, 0)

        err_dirs: list[Path] = []
        err_guards: list[SpillDirectoryGuard] = []

        def _raise_in_guard() -> None:
            with SpillDirectoryGuard(tmp_path) as err_guard:
                err_guards.append(err_guard)
                err_dirs.append(err_guard.spill_dir)
                (err_guard.spill_dir / 'temp.bin').write_bytes(b'y' * 64)
                raise RuntimeError('boom')

        with pytest.raises(RuntimeError, match='boom'):
            _raise_in_guard()
        assert not err_dirs[0].exists()
        assert err_guards[0].usage() == (0, 0)

        with SpillDirectoryGuard(tmp_path) as cap_guard:
            cap_dir = cap_guard.spill_dir
            monitor = _SpillDirectoryMonitor(
                cap_guard, cap_bytes=50, poll_interval_seconds=0.01
            )
            monitor.start()
            try:
                (cap_dir / 'big.bin').write_bytes(b'z' * 120)
                time.sleep(0.03)
                monitor.sample()
                with pytest.raises(SpillCapExceededError) as exc_info:
                    monitor.check_exceeded()
                err = exc_info.value
                assert err.observed_bytes == 120
                assert err.cap_bytes == 50
                assert err.spill_dir == cap_dir
            finally:
                monitor.stop()
        assert not cap_dir.exists()
        assert cap_guard.usage() == (0, 0)


class TestParseTimeLazinessAndExampleDag:
    """Verify DAG parse performs zero SQL reads, callable runs, or connection I/O."""

    def test_parse_and_render_are_lazy_and_emit_canonical_assets(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        parquet_path = tmp_path / 'orders.parquet'
        sql_path = tmp_path / 'check.sql'
        sql_path.write_text('SELECT TRUE', encoding='utf-8')
        obj_path = ObjectStoragePath(parquet_path.as_uri())

        def _forbid_conn(cls: Any, conn_id: str) -> Any:
            raise AssertionError(f'unexpected connection lookup: {conn_id}')

        def _forbid_fs(self: Any) -> Any:
            raise AssertionError('ObjectStoragePath.fs must not be touched at parse')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_forbid_conn))
        monkeypatch.setattr(ObjectStoragePath, 'fs', property(_forbid_fs))

        called: list[str] = []
        reads: list[str] = []
        orig_read_text = Path.read_text

        def _track_read(self: Path, *args: Any, **kwargs: Any) -> str:
            if self == sql_path:
                reads.append(str(self))
            return orig_read_text(self, *args, **kwargs)

        monkeypatch.setattr(Path, 'read_text', _track_read)

        with DAG(
            'lazy_file_check_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check(
                file_sources={'orders': obj_path},
                allowed_directories=[tmp_path],
            )
            def lazy_callable() -> str:
                called.append('callable')
                return 'SELECT TRUE'

            @sql.check(
                file_sources={'orders': obj_path},
                allowed_directories=[tmp_path],
                sql_file=str(sql_path),
            )
            def lazy_sql_file() -> None:
                called.append('sql_file')

            @sql.check(
                file_sources={'orders': obj_path},
                allowed_directories=[tmp_path],
            )
            def lazy_file_obj() -> File:
                called.append('file_obj')
                return File(str(sql_path))

            ops = [_op(lazy_callable()), _op(lazy_sql_file()), _op(lazy_file_obj())]

        for op in ops:
            op.render_template_fields({'ds': '2026-01-15'})
            assert [a.uri for a in op.inlets] == [obj_path.as_uri()]

        assert called == []
        assert reads == []

    def test_example_preload_dag_structure_and_wiring(self) -> None:
        namespace = run_example_dag()
        dag = namespace['dag']
        task_ids = set(dag.task_dict)
        assert task_ids == {
            'validate_staged_orders',
            'load_orders',
            'check_orders_not_null',
            'check_orders_freshness',
        }
        validate_task = dag.task_dict['validate_staged_orders']
        load_task = dag.task_dict['load_orders']
        assert 'load_orders' in validate_task.downstream_task_ids
        assert validate_task.upstream_task_ids == set()
        assert load_task.downstream_task_ids == {
            'check_orders_not_null',
            'check_orders_freshness',
        }


def run_example_dag() -> dict[str, Any]:
    import runpy  # noqa: PLC0415

    return runpy.run_path(str(EXAMPLE_DAG_PATH))


@pytest.mark.usefixtures('require_datafusion')
class TestDataFusionFileChecks:
    """Real DataFusion Parquet execution, semantics, security, and staging tests."""

    @pytest.fixture
    def require_datafusion(self) -> Any:
        return pytest.importorskip('datafusion')

    def test_named_source_and_multi_source_join(self, tmp_path: Path) -> None:
        orders = _write_parquet(
            tmp_path / 'orders.parquet',
            {'order_id': [1, 2], 'customer_id': [10, 20], 'amount': [50.0, 75.0]},
        )
        customers = _write_parquet(
            tmp_path / 'customers.parquet',
            {'customer_id': [10, 20], 'tier': ['gold', 'silver']},
        )
        policy = _make_policy(tmp_path)

        op = SQLCheckOperator(
            task_id='join_check',
            sql=(
                'SELECT COUNT(*) = 2 FROM orders o '
                'JOIN customers c ON o.customer_id = c.customer_id '
                'WHERE o.amount > 0'
            ),
            file_sources={
                'orders': ObjectStoragePath(orders.as_uri()),
                'customers': ObjectStoragePath(customers.as_uri()),
            },
            file_check_policy=policy,
        )
        op.execute({})
        stats = op.last_file_check_stats
        assert stats is not None
        assert stats.registered_sources == ('orders', 'customers')
        assert stats.residual_spill_files == 0
        assert stats.residual_spill_bytes == 0
        assert not list((tmp_path / '_spill').glob('airsql-datafusion-spill-*'))

    def test_failing_check_raises_and_cleans_spill(self, tmp_path: Path) -> None:
        orders = _write_parquet(
            tmp_path / 'orders.parquet',
            {'order_id': [1, 2], 'amount': [10.0, -5.0]},
        )
        op = SQLCheckOperator(
            task_id='fail_check',
            sql='SELECT COUNT(*) = 0 FROM orders WHERE amount < 0',
            file_sources={'orders': orders},
            file_check_policy=_make_policy(tmp_path),
        )
        with pytest.raises(AirflowException, match='Test failed'):
            op.execute({})
        assert op.last_file_check_stats is not None
        assert op.last_file_check_stats.residual_spill_files == 0
        assert op.last_file_check_stats.residual_spill_bytes == 0
        assert not list((tmp_path / '_spill').glob('airsql-datafusion-spill-*'))

    def test_violation_strictly_beyond_row_100(self, tmp_path: Path) -> None:
        order_ids: list[int | None] = list(range(250))
        amounts = [10.0] * 250
        order_ids[160] = None
        amounts[160] = -10.0
        orders = _write_parquet(
            tmp_path / 'orders_250.parquet',
            {'order_id': order_ids, 'amount': amounts},
        )
        policy = _make_policy(tmp_path)

        bad_op = SQLCheckOperator(
            task_id='row_160_violation',
            sql='SELECT COUNT(*) = 0 FROM orders WHERE amount < 0 OR order_id IS NULL',
            file_sources={'orders': orders},
            file_check_policy=policy,
        )
        with pytest.raises(AirflowException, match='Test failed'):
            bad_op.execute({})

        good_op = SQLCheckOperator(
            task_id='row_250_count',
            sql='SELECT COUNT(*) = 250 FROM orders',
            file_sources={'orders': orders},
            file_check_policy=policy,
        )
        good_op.execute({})

    @pytest.mark.parametrize(
        ('query', 'error_match'),
        [
            ('SELECT FALSE', 'Test failed'),
            ('SELECT 0', 'Test failed'),
            ('SELECT CAST(NULL AS BOOLEAN)', 'Test failed'),
            ('SELECT NULL', 'Test failed'),
            ("SELECT CAST('NaN' AS DOUBLE)", 'Test failed'),
            ('SELECT 1 FROM orders WHERE 1 = 0', 'zero rows'),
        ],
    )
    def test_result_semantics_failures(
        self, tmp_path: Path, query: str, error_match: str
    ) -> None:
        orders = _write_parquet(tmp_path / 'orders.parquet', {'amount': [1.0, 2.0]})
        op = SQLCheckOperator(
            task_id='sem_check',
            sql=query,
            file_sources={'orders': orders},
            file_check_policy=_make_policy(tmp_path),
        )
        with pytest.raises(AirflowException, match=error_match):
            op.execute({})

    def test_ambiguous_multi_row_and_multi_column_semantics(
        self, tmp_path: Path
    ) -> None:
        orders = _write_parquet(
            tmp_path / 'orders.parquet', {'amount': [1.0, 2.0, 3.0]}
        )
        policy = _make_policy(tmp_path)

        multi_row_op = SQLCheckOperator(
            task_id='multi_row',
            sql='SELECT amount > 0 FROM orders',
            file_sources={'orders': orders},
            file_check_policy=policy,
        )
        with pytest.raises(AirflowException, match='Ambiguous'):
            multi_row_op.execute({})
        assert multi_row_op.last_file_check_stats is not None
        assert multi_row_op.last_file_check_stats.row_count_observed == 2

        SQLCheckOperator(
            task_id='mc_pass',
            sql='SELECT TRUE AS a, TRUE AS b',
            file_sources={'orders': orders},
            file_check_policy=policy,
        ).execute({})

        for failing_sql in (
            'SELECT TRUE AS a, FALSE AS b',
            'SELECT TRUE AS a, NULL AS b',
        ):
            with pytest.raises(AirflowException, match='Test failed'):
                SQLCheckOperator(
                    task_id='mc_fail',
                    sql=failing_sql,
                    file_sources={'orders': orders},
                    file_check_policy=policy,
                ).execute({})

        strict_op = SQLCheckOperator(
            task_id='mc_strict',
            sql='SELECT TRUE AS a, TRUE AS b',
            file_sources={'orders': orders},
            file_check_policy=_make_policy(tmp_path, strict_single_column=True),
        )
        with pytest.raises(AirflowException, match='Ambiguous'):
            strict_op.execute({})

    def test_lazy_callable_sql_file_returned_file_and_jinja_path(
        self, tmp_path: Path
    ) -> None:
        orders = _write_parquet(
            tmp_path / 'orders_2026-01-15.parquet',
            {'order_id': [1, 2], 'amount': [10.0, 20.0]},
        )
        sql_path = tmp_path / 'check.sql'
        sql_path.write_text('SELECT COUNT(*) = 2 FROM orders', encoding='utf-8')
        templated = ObjectStoragePath(f'file://{tmp_path}/orders_{{{{ ds }}}}.parquet')
        policy = _make_policy(tmp_path)

        with DAG(
            'datafusion_lazy_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check(file_sources={'orders': templated}, file_check_policy=policy)
            def from_callable() -> str:
                return 'SELECT COUNT(*) = 2 FROM orders'

            @sql.check(
                file_sources={'orders': orders},
                file_check_policy=policy,
                sql_file=str(sql_path),
            )
            def from_sql_file() -> None:
                return None

            @sql.check(file_sources={'orders': orders}, file_check_policy=policy)
            def from_file_obj() -> File:
                return File(str(sql_path))

            ops = [_op(from_callable()), _op(from_sql_file()), _op(from_file_obj())]

        for op in ops:
            op.render_template_fields({'ds': '2026-01-15'})
            op.execute({'ds': '2026-01-15'})

    @pytest.mark.parametrize(
        'bad_sql',
        [
            'CREATE EXTERNAL TABLE x STORED AS PARQUET LOCATION "/tmp/x.parquet"',
            'CREATE TABLE x (id INT)',
            'DROP TABLE orders',
            'INSERT INTO orders VALUES (1)',
            "COPY orders TO '/tmp/out.parquet'",
            'SELECT 1; SELECT 2',
        ],
    )
    def test_ddl_dml_and_multistatement_rejected(
        self, tmp_path: Path, bad_sql: str
    ) -> None:
        orders = _write_parquet(tmp_path / 'orders.parquet', {'id': [1]})
        op = SQLCheckOperator(
            task_id='unsafe_sql',
            sql=bad_sql,
            file_sources={'orders': orders},
            file_check_policy=_make_policy(tmp_path),
        )
        with pytest.raises(Exception):  # noqa: B017 - DataFusion raises Exception
            op.execute({})
        assert not list((tmp_path / '_spill').glob('airsql-datafusion-spill-*'))

    def test_unapproved_paths_and_file_netloc_rejected(self, tmp_path: Path) -> None:
        approved = tmp_path / 'approved'
        approved.mkdir()
        outside = _write_parquet(tmp_path / 'outside.parquet', {'id': [1]})
        policy = _make_policy(approved, spill_parent=tmp_path / '_spill')

        for target in (
            outside,
            approved / '..' / 'outside.parquet',
            'file://evilhost/path/orders.parquet',
        ):
            op = SQLCheckOperator(
                task_id='bad_path',
                sql='SELECT TRUE',
                file_sources={'orders': target},
                file_check_policy=policy,
            )
            with pytest.raises(PermissionError):
                op.execute({})

    def test_remote_memory_staging_and_spill_cap(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import io  # noqa: PLC0415

        import airsql._file_checks as fc  # noqa: PLC0415

        local_pq = _write_parquet(tmp_path / 'mem.parquet', {'id': [1, 2, 3]})
        pq_bytes = local_pq.read_bytes()

        from contextlib import contextmanager  # noqa: PLC0415

        @contextmanager
        def _fake_open_read(path: Any, *, conn_id: str | None = None):
            _ = (path, conn_id)
            yield io.BytesIO(pq_bytes)

        monkeypatch.setattr(fc, 'open_read', _fake_open_read)
        op = SQLCheckOperator(
            task_id='mem_check',
            sql='SELECT COUNT(*) = 3 FROM orders',
            file_sources={'orders': ObjectStoragePath('memory://bucket/mem.parquet')},
            file_check_policy=_make_policy(tmp_path),
        )
        op.execute({})
        assert op.last_file_check_stats is not None
        assert op.last_file_check_stats.common_sql_integration is False
        assert op.last_file_check_stats.residual_spill_bytes == 0

        for payload_size in (2 * 1024 * 1024, 1024 * 1024 + 512):

            @contextmanager
            def _fake_big_open_read(
                path: Any,
                *,
                conn_id: str | None = None,
                payload: bytes = b'x' * payload_size,
            ):
                _ = (path, conn_id)
                yield io.BytesIO(payload)

            monkeypatch.setattr(fc, 'open_read', _fake_big_open_read)
            cap_op = SQLCheckOperator(
                task_id='mem_cap',
                sql='SELECT TRUE',
                file_sources={
                    'orders': ObjectStoragePath('memory://bucket/big.parquet')
                },
                file_check_policy=_make_policy(tmp_path, max_spill_mb=1),
            )
            with pytest.raises(SpillCapExceededError) as exc_info:
                cap_op.execute({})
            assert exc_info.value.observed_bytes > exc_info.value.cap_bytes
            residual_files = [
                p for p in (tmp_path / '_spill').rglob('*') if p.is_file()
            ]
            assert residual_files == []
            assert sum(p.stat().st_size for p in residual_files) == 0
            assert not list((tmp_path / '_spill').glob('airsql-datafusion-spill-*'))

    def test_mocked_common_sql_object_store_registration(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import airsql._file_checks as fc  # noqa: PLC0415

        local_pq = _write_parquet(tmp_path / 's3_orders.parquet', {'id': [1, 2]})
        registered_calls: list[dict[str, Any]] = []
        orig_build = fc._build_hardened_session

        class _CtxProxy:
            def __init__(self, real_ctx: Any) -> None:
                self._real = real_ctx

            def register_object_store(
                self, *, schema: str, store: Any, host: str
            ) -> None:
                registered_calls.append({
                    'schema': schema,
                    'store': store,
                    'host': host,
                })

            def register_parquet(self, name: str, target: str, **kwargs: Any) -> None:
                resolved = str(local_pq) if target.startswith('s3://') else target
                self._real.register_parquet(name, resolved, **kwargs)

            def __getattr__(self, attr: str) -> Any:
                return getattr(self._real, attr)

        def _wrapped_build(df_mod: Any, policy: FileCheckPolicy, spill_dir: Path):
            real_ctx, sql_options = orig_build(df_mod, policy, spill_dir)
            return _CtxProxy(real_ctx), sql_options

        monkeypatch.setattr(fc, '_build_hardened_session', _wrapped_build)

        fake_cfg: Any = ModuleType('airflow.providers.common.sql.config')
        fake_cfg.StorageType = SimpleNamespace(S3='s3')

        fake_engine: Any = ModuleType('airflow.providers.common.sql.datafusion.engine')

        class _FakeEngine:
            def _get_connection_config(self, conn_id: str, storage_type: Any) -> dict:
                return {'conn_id': conn_id, 'storage_type': storage_type}

        fake_engine.DataFusionEngine = _FakeEngine

        fake_provider_mod: Any = ModuleType(
            'airflow.providers.common.sql.datafusion.object_storage_provider'
        )
        sentinel_store = object()

        class _FakeProvider:
            def create_object_store(self, uri: str, connection_config: Any = None):
                assert connection_config == {
                    'conn_id': 'aws_conn',
                    'storage_type': 's3',
                }
                return sentinel_store

            def normalize_uri(self, uri: str) -> str:
                return uri

            def get_scheme(self) -> str:
                return 's3'

        fake_provider_mod.get_object_storage_provider = lambda st: _FakeProvider()

        monkeypatch.setitem(
            sys.modules, 'airflow.providers.common.sql.config', fake_cfg
        )
        monkeypatch.setitem(
            sys.modules, 'airflow.providers.common.sql.datafusion.engine', fake_engine
        )
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.common.sql.datafusion.object_storage_provider',
            fake_provider_mod,
        )

        policy = _make_policy(tmp_path)
        op = SQLCheckOperator(
            task_id='common_sql_s3',
            sql='SELECT COUNT(*) = 2 FROM orders',
            file_sources={
                'orders': FileCheckSource(
                    path=ObjectStoragePath('s3://my-bucket/s3_orders.parquet'),
                    conn_id='aws_conn',
                )
            },
            file_check_policy=policy,
        )
        op.execute({})
        assert op.last_file_check_stats is not None
        assert op.last_file_check_stats.common_sql_integration is True
        assert registered_calls == [
            {'schema': 's3', 'store': sentinel_store, 'host': 'my-bucket'}
        ]

        ddl_op = SQLCheckOperator(
            task_id='common_sql_ddl_blocked',
            sql='CREATE TABLE blocked (id INT)',
            file_sources={
                'orders': FileCheckSource(
                    path=ObjectStoragePath('s3://my-bucket/s3_orders.parquet'),
                    conn_id='aws_conn',
                )
            },
            file_check_policy=policy,
        )
        with pytest.raises(Exception):  # noqa: B017 - SQLOptions rejects DDL
            ddl_op.execute({})

    def test_common_sql_131_fallback_without_datafusion_module(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import io  # noqa: PLC0415
        from contextlib import contextmanager  # noqa: PLC0415

        import airsql._file_checks as fc  # noqa: PLC0415

        _block_modules(monkeypatch, ('airflow.providers.common.sql.datafusion',))
        local_pq = _write_parquet(tmp_path / 'local.parquet', {'id': [1, 2]})
        pq_bytes = local_pq.read_bytes()
        policy = _make_policy(tmp_path)

        SQLCheckOperator(
            task_id='local_fallback',
            sql='SELECT COUNT(*) = 2 FROM orders',
            file_sources={'orders': ObjectStoragePath(local_pq.as_uri())},
            file_check_policy=policy,
        ).execute({})

        @contextmanager
        def _fake_open_read(path: Any, *, conn_id: str | None = None):
            _ = (path, conn_id)
            yield io.BytesIO(pq_bytes)

        monkeypatch.setattr(fc, 'open_read', _fake_open_read)
        mem_op = SQLCheckOperator(
            task_id='mem_fallback',
            sql='SELECT COUNT(*) = 2 FROM orders',
            file_sources={'orders': ObjectStoragePath('memory://bucket/local.parquet')},
            file_check_policy=policy,
        )
        mem_op.execute({})
        assert mem_op.last_file_check_stats is not None
        assert mem_op.last_file_check_stats.common_sql_integration is False
        assert mem_op.last_file_check_stats.residual_spill_bytes == 0
