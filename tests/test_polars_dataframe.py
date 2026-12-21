"""Unit and integration-style tests for optional Polars DataFrame support (#50).

IMPORTANT: This module MUST NOT import ``polars`` at top level so that the
default test suite (without the ``airsql[polars]`` extra) runs cleanly.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pandas as pd
import pyarrow as pa
import pytest

from airsql._dataframe import (
    is_polars_xcom_serialization_supported,
    polars_from_arrow,
    polars_from_rows,
    read_backend_dataframe,
    supports_hook_get_df_polars,
    validate_df_type,
)
from airsql.backends.bigquery import BigQueryBackend, BigQueryJobHandle
from airsql.backends.duckdb import (
    DuckDBBackend,
    DuckDBExecutionPolicy,
    LocalFileSource,
)
from airsql.backends.postgres import PostgresBackend
from airsql.backends.trino import TrinoBackend
from airsql.decorators import sql
from airsql.operators import SQLDataFrameOperator
from tests.conftest import FakeBQClient, FakePGConn, FakePostgresHook

if TYPE_CHECKING:
    from pathlib import Path

_HAS_POLARS = importlib.util.find_spec('polars') is not None
_HAS_DUCKDB = importlib.util.find_spec('duckdb') is not None
_REQUIRES_POLARS = pytest.mark.skipif(
    not _HAS_POLARS, reason='requires optional airsql[polars] extra'
)


def _run_python(
    script: str,
    *,
    env: dict[str, str] | None = None,
    timeout: int = 120,
) -> subprocess.CompletedProcess[str]:
    merged_env = dict(os.environ)
    if env:
        merged_env.update(env)
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        capture_output=True,
        text=True,
        env=merged_env,
        timeout=timeout,
        check=False,
    )
    if result.returncode != 0:
        pytest.fail(
            f'Subprocess exited with {result.returncode}\n'
            f'STDOUT tail:\n{result.stdout[-2000:]}\n'
            f'STDERR tail:\n{result.stderr[-4000:]}'
        )
    return result


class _ArrowOnlyRowIter:
    """Fake BigQuery RowIterator exposing only to_arrow(), forbidding to_dataframe()."""

    def __init__(self, table: pa.Table) -> None:
        self._table = table
        self.to_arrow_calls = 0
        self.to_dataframe_calls = 0

    def to_arrow(self) -> pa.Table:
        self.to_arrow_calls += 1
        return self._table

    def to_dataframe(self) -> Any:
        self.to_dataframe_calls += 1
        raise AssertionError('to_dataframe() must never be called for polars reads')


class _NoArrowRowIter:
    """Fake BigQuery RowIterator lacking to_arrow()."""

    def __init__(self) -> None:
        self.to_dataframe_calls = 0

    def to_dataframe(self) -> Any:
        self.to_dataframe_calls += 1
        raise AssertionError('to_dataframe() must never be called as fallback')


class _FakeArrowJob:
    def __init__(self, row_iter: Any, *, state: str = 'DONE') -> None:
        self._row_iter = row_iter
        self.state = state
        self.job_id = 'bq_polars_job_1'
        self.error_result = None
        self.errors = None

    def result(self, timeout: float | None = None) -> Any:
        del timeout
        return self._row_iter


class _FakeCursor:
    def __init__(self, description: Any, rows: list[tuple[Any, ...]]) -> None:
        self.description = description
        self._rows = list(rows)
        self.executed: list[tuple[Any, Any]] = []

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, stmt: Any, params: Any = None) -> None:
        self.executed.append((stmt, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchmany(self, size: int = 100) -> list[tuple[Any, ...]]:
        chunk = self._rows[:size]
        self._rows = self._rows[size:]
        return chunk


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def __enter__(self) -> _FakeConn:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None


def _make_bq_handle() -> BigQueryJobHandle:
    return BigQueryJobHandle(
        job_id='bq_polars_job_1',
        project_id='test-project',
        location='US',
        conn_id='bigquery_conn',
        operation='dataframe',
        state='succeeded',
        has_dml_metrics=False,
    )


def cast_op(xcom_arg: Any) -> Any:
    return xcom_arg.operator


class TestApiAndBackwardsCompatibility:
    """Validate df_type defaults, opt-in wiring, validation, and legacy backends."""

    def test_defaults_and_opt_in_polars_wiring(
        self, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        assert validate_df_type('pandas') == 'pandas'
        assert validate_df_type('polars') == 'polars'

        default_op = SQLDataFrameOperator(
            task_id='default_df_op', sql='SELECT 1', source_conn='postgres_conn'
        )
        polars_op = SQLDataFrameOperator(
            task_id='polars_df_op',
            sql='SELECT 1',
            source_conn='postgres_conn',
            df_type='polars',
        )
        assert default_op.df_type == 'pandas'
        assert polars_op.df_type == 'polars'

        @sql.dataframe(source_conn='postgres_conn')
        def default_task() -> str:
            return 'SELECT 1'

        @sql.dataframe(source_conn='postgres_conn', df_type='polars')
        def polars_task() -> str:
            return 'SELECT 1'

        assert cast_op(default_task()).df_type == 'pandas'
        assert cast_op(polars_task()).df_type == 'polars'

    @pytest.mark.parametrize('bad_value', ['spark', 'POLARS', '', 123, None])
    def test_invalid_df_type_rejected_eagerly(self, bad_value: object) -> None:
        with pytest.raises(ValueError, match='Unsupported df_type'):
            validate_df_type(bad_value)
        with pytest.raises(ValueError, match='Unsupported df_type'):
            SQLDataFrameOperator(
                task_id='bad_op',
                sql='SELECT 1',
                source_conn='postgres_conn',
                df_type=bad_value,  # ty: ignore[invalid-argument-type]
            )
        with pytest.raises(ValueError, match='Unsupported df_type'):
            sql.dataframe(
                source_conn='postgres_conn',
                df_type=bad_value,  # ty: ignore[invalid-argument-type]
            )

    def test_legacy_pandas_backend_without_df_type_kwarg_still_works(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        seen: list[tuple[str, Any]] = []

        class _LegacyBackend:
            dialect = 'custom'

            def read_dataframe(self, stmt, *, params=None):
                seen.append((stmt, params))
                return pd.DataFrame({'id': [1]})

        op = SQLDataFrameOperator(
            task_id='legacy_op',
            sql='SELECT 1',
            source_conn='postgres_conn',
        )
        monkeypatch.setattr(op, '_resolve_conn_backend', lambda _: _LegacyBackend())
        frame = op.execute({})
        assert isinstance(frame, pd.DataFrame)
        assert seen == [('SELECT 1', None)]

        direct = read_backend_dataframe(
            _LegacyBackend(), 'SELECT 2', params={'a': 1}, df_type='pandas'
        )
        assert isinstance(direct, pd.DataFrame)
        assert seen[-1] == ('SELECT 2', {'a': 1})


class TestLazyImportAndMissingExtra:
    """Verify polars stays lazy and absent polars produces actionable errors."""

    def test_importing_and_constructing_never_imports_polars(self) -> None:
        script = (
            'import sys\n'
            'import airsql, airsql._dataframe, airsql.operators, airsql.decorators\n'
            'from airsql import sql\n'
            'from airsql.operators import SQLDataFrameOperator\n'
            "op = SQLDataFrameOperator(task_id='lazy_op', sql='SELECT 1', source_conn='pg', df_type='polars')\n"
            "@sql.dataframe(source_conn='pg', df_type='polars')\n"
            "def _lazy_df(): return 'SELECT 1'\n"
            "assert op.df_type == 'polars'\n"
            "assert 'polars' not in sys.modules, 'polars eagerly imported'\n"
            "print('LAZY_POLARS_OK')\n"
        )
        proc = _run_python(script)
        assert 'LAZY_POLARS_OK' in proc.stdout

    def test_blocked_polars_raises_missing_extra_across_entrypoints(self) -> None:
        script = """
import json
import sys
from pathlib import Path

class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'polars' or fullname.startswith('polars.'):
            raise ModuleNotFoundError(f'blocked: {fullname}', name=fullname)
        return None

sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if name == 'polars' or name.startswith('polars.'):
        del sys.modules[name]

from airsql._dataframe import read_backend_dataframe
from airsql._extras import MissingExtraError
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.duckdb import DuckDBBackend, DuckDBExecutionPolicy
from airsql.backends.postgres import PostgresBackend
from airsql.backends.trino import TrinoBackend
from airsql.operators import SQLDataFrameOperator

results = {}

def _check(label, fn):
    try:
        fn()
    except MissingExtraError as exc:
        assert exc.extra == 'polars', (label, exc.extra)
        assert exc.package == 'polars', (label, exc.package)
        assert 'airsql[polars]' in str(exc), (label, str(exc))
        results[label] = exc.extra
    else:
        raise AssertionError(f'{label} did not raise MissingExtraError')

_check('postgres', lambda: PostgresBackend('pg').read_dataframe('SELECT 1', df_type='polars'))
_check('bigquery', lambda: BigQueryBackend('bq').read_dataframe('SELECT 1', df_type='polars'))
_check('trino', lambda: TrinoBackend('trino').read_dataframe('SELECT 1', df_type='polars'))
_check(
    'duckdb',
    lambda: DuckDBBackend(
        'duck',
        policy=DuckDBExecutionPolicy(allowed_directories=(Path('.'),), available_os_memory_mb=1024),
    ).read_dataframe('SELECT 1', df_type='polars'),
)

op = SQLDataFrameOperator(task_id='blocked_op', sql='SELECT 1', source_conn='pg', df_type='polars')
class _Stub:
    dialect = 'postgres'
    def read_dataframe(self, sql, *, params=None, df_type='pandas'):
        raise AssertionError('should not be called')
_check('operator', lambda: read_backend_dataframe(_Stub(), 'SELECT 1', df_type='polars'))
assert op.df_type == 'polars'
assert 'polars' not in sys.modules
print('__RESULT__' + json.dumps(results))
"""
        proc = _run_python(script)
        line = next(
            ln for ln in proc.stdout.splitlines() if ln.startswith('__RESULT__')
        )
        payload = json.loads(line.removeprefix('__RESULT__'))
        assert payload == {
            'postgres': 'polars',
            'bigquery': 'polars',
            'trino': 'polars',
            'duckdb': 'polars',
            'operator': 'polars',
        }


class TestUnsupportedBackendsAndHooks:
    """Ensure unsupported backends and missing hook capabilities fail loudly."""

    @_REQUIRES_POLARS
    def test_unknown_backend_without_df_type_raises_actionable_type_error(
        self,
    ) -> None:
        class _CustomBackend:
            dialect = 'custom_sql'

            def read_dataframe(self, stmt, *, params=None):
                del stmt, params

        with pytest.raises(TypeError) as exc:
            read_backend_dataframe(_CustomBackend(), 'SELECT 1', df_type='polars')
        msg = str(exc.value)
        assert 'custom_sql' in msg
        assert 'postgres, bigquery, trino, duckdb' in msg

    @_REQUIRES_POLARS
    def test_bigquery_row_iterator_without_to_arrow_raises_type_error(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        bk = BigQueryBackend('bigquery_conn')
        row_iter = _NoArrowRowIter()
        job = _FakeArrowJob(row_iter)
        monkeypatch.setattr(
            bk,
            '_read_ctx',
            lambda **_: (SimpleNamespace(query=lambda *a, **k: job), 'US'),
        )

        with pytest.raises(TypeError) as exc:
            bk.read_dataframe('SELECT 1', durable=False, df_type='polars')
        assert 'to_arrow()' in str(exc.value)
        assert row_iter.to_dataframe_calls == 0

    def test_supports_hook_get_df_polars_signature_check(self) -> None:
        class _WithDfType:
            def get_df(self, sql, parameters=None, df_type='pandas'):
                del sql, parameters, df_type

        class _WithoutDfType:
            def get_df(self, sql, parameters=None):
                del sql, parameters

        assert supports_hook_get_df_polars(_WithDfType()) is True
        assert supports_hook_get_df_polars(_WithoutDfType()) is False
        assert supports_hook_get_df_polars(object()) is False


@_REQUIRES_POLARS
class TestBackendPolarsPaths:
    """Verify Postgres, BigQuery, Trino, and DuckDB Polars execution paths."""

    def test_postgres_uses_hook_get_df_and_falls_back_when_required(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]

        _ = conn_registry
        expected = pl.DataFrame({'id': [1, 2], 'name': ['a', None]})
        hook_calls: list[tuple[str, Any, str]] = []

        class _HookWithGetDf:
            def get_df(self, stmt, parameters=None, df_type='pandas'):
                hook_calls.append((stmt, parameters, df_type))
                return expected

        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(bk, '_get_hook', _HookWithGetDf)
        out = bk.read_dataframe('SELECT id, name FROM t', df_type='polars')
        assert isinstance(out, pl.DataFrame)
        assert out.to_dict(as_series=False) == {'id': [1, 2], 'name': ['a', None]}
        assert hook_calls == [('SELECT id, name FROM t', None, 'polars')]

        def _make_cursor_hook(
            desc: Any, rows: list[tuple[Any, ...]]
        ) -> tuple[FakePGConn, FakePostgresHook]:
            pg_conn = FakePGConn(
                query_handler=lambda sql_q, p: {'description': desc, 'rows': rows}
            )
            return pg_conn, FakePostgresHook('postgres_conn', pg_conn)

        # Fallback when params are passed.
        pg_conn, pg_hook = _make_cursor_hook(
            [SimpleNamespace(name='id'), SimpleNamespace(name='v')], [(10, 'x')]
        )
        monkeypatch.setattr(bk, '_get_hook', lambda: pg_hook)
        res_params = bk.read_dataframe(
            'SELECT id, v FROM t WHERE id = %(id)s',
            params={'id': 10},
            df_type='polars',
        )
        assert res_params.to_dict(as_series=False) == {'id': [10], 'v': ['x']}
        assert pg_conn.executed[-1][1] == {'id': 10}

        # Fallback when lock_timeout or statement_timeout is configured.
        bk_lock = PostgresBackend('postgres_conn', lock_timeout='5s')
        _, lock_hook = _make_cursor_hook([SimpleNamespace(name='id')], [(1,)])
        monkeypatch.setattr(bk_lock, '_get_hook', lambda: lock_hook)
        assert bk_lock.read_dataframe('SELECT 1 AS id', df_type='polars')[
            'id'
        ].to_list() == [1]

        bk_stmt = PostgresBackend('postgres_conn', statement_timeout='10s')
        _, stmt_hook = _make_cursor_hook([SimpleNamespace(name='id')], [(2,)])
        monkeypatch.setattr(bk_stmt, '_get_hook', lambda: stmt_hook)
        assert bk_stmt.read_dataframe('SELECT 2 AS id', df_type='polars')[
            'id'
        ].to_list() == [2]

        # Fallback when inside session().
        sess_conn, sess_hook = _make_cursor_hook([SimpleNamespace(name='id')], [(3,)])
        bk_sess = PostgresBackend('postgres_conn')
        monkeypatch.setattr(bk_sess, '_get_hook', lambda: sess_hook)
        with bk_sess.session():
            sess_df = bk_sess.read_dataframe('SELECT 3 AS id', df_type='polars')
        assert sess_df['id'].to_list() == [3]
        assert sess_conn.executed

        # Empty result set preserves column names; description=None returns empty frame.
        _, empty_hook = _make_cursor_hook(
            [SimpleNamespace(name='id'), SimpleNamespace(name='label')], []
        )
        monkeypatch.setattr(bk, '_get_hook', lambda: empty_hook)
        empty_df = bk.read_dataframe(
            'SELECT id, label FROM t WHERE false', df_type='polars'
        )
        assert empty_df.columns == ['id', 'label']
        assert empty_df.height == 0

        _, none_hook = _make_cursor_hook(None, [])
        monkeypatch.setattr(bk, '_get_hook', lambda: none_hook)
        none_df = bk.read_dataframe('SELECT 1 WHERE false', df_type='polars')
        assert isinstance(none_df, pl.DataFrame)
        assert none_df.width == 0
        assert none_df.height == 0

    def test_bigquery_sync_durable_and_deferrable_use_to_arrow_only(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]

        _ = conn_registry
        table = pa.table({'id': [1, None, 3], 'label': ['a', 'b', None]})
        bk = BigQueryBackend('bigquery_conn')

        # Non-durable synchronous read path.
        sync_iter = _ArrowOnlyRowIter(table)
        sync_job = _FakeArrowJob(sync_iter)
        client = FakeBQClient()
        monkeypatch.setattr(
            bk,
            '_read_ctx',
            lambda **_: (
                SimpleNamespace(query=lambda *a, **k: sync_job, project=client.project),
                'US',
            ),
        )
        sync_df = bk.read_dataframe('SELECT 1', durable=False, df_type='polars')
        assert isinstance(sync_df, pl.DataFrame)
        assert sync_df.to_dict(as_series=False) == {
            'id': [1, None, 3],
            'label': ['a', 'b', None],
        }
        assert sync_iter.to_arrow_calls == 1
        assert sync_iter.to_dataframe_calls == 0

        # Durable submit + finalize path.
        handle = _make_bq_handle()
        durable_iter = _ArrowOnlyRowIter(table)
        durable_job = _FakeArrowJob(durable_iter)
        captured_submit: list[str] = []

        def _fake_submit(sql_text, *, operation, options=None, df_type='pandas'):
            del sql_text, operation, options
            captured_submit.append(df_type)
            return handle, durable_job

        monkeypatch.setattr(bk, 'submit_read_query', _fake_submit)
        monkeypatch.setattr(bk, 'mark_checkpoint_phase', lambda *a, **k: None)
        monkeypatch.setattr(
            'airsql.backends.bigquery._is_durable_active',
            lambda ctx, *, durable: bool(durable and ctx),
        )
        monkeypatch.setattr(bk, '_resolve_job_for_finalize', lambda h, j: j)
        durable_df = bk.read_dataframe(
            'SELECT 1',
            context={'ti': SimpleNamespace(dag_id='d', task_id='t', run_id='r')},
            durable=True,
            df_type='polars',
        )
        assert captured_submit == ['polars']
        assert durable_iter.to_arrow_calls == 1
        assert durable_iter.to_dataframe_calls == 0
        assert durable_df.height == 3

        # Deferrable execute_complete path
        complete_iter = _ArrowOnlyRowIter(table)
        complete_job = _FakeArrowJob(complete_iter)
        monkeypatch.setattr(bk, '_resolve_job_for_finalize', lambda h, j: complete_job)
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **k: bk)
        op = SQLDataFrameOperator(
            task_id='bq_defer_polars',
            sql='SELECT 1',
            source_conn='bigquery_conn',
            df_type='polars',
            deferrable=True,
            do_xcom_push=False,
        )
        completed_df = op.execute_complete(
            {},
            event={'status': 'success', 'job_id': handle.job_id},
            deferred_state=handle.to_deferred_dict(),
        )
        assert isinstance(completed_df, pl.DataFrame)
        assert complete_iter.to_arrow_calls == 1
        assert complete_iter.to_dataframe_calls == 0
        assert completed_df.to_dict(as_series=False) == {
            'id': [1, None, 3],
            'label': ['a', 'b', None],
        }

    def test_trino_prefers_hook_get_df_and_falls_back_to_cursor(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]

        expected = pl.DataFrame({'id': [7], 'val': ['ok']})
        hook_calls: list[tuple[str, Any, str]] = []

        class _TrinoHookWithGetDf:
            def get_df(self, stmt, parameters=None, df_type='pandas'):
                hook_calls.append((stmt, parameters, df_type))
                return expected

        bk = TrinoBackend('trino_conn')
        monkeypatch.setattr(bk, '_get_hook', _TrinoHookWithGetDf)
        out = bk.read_dataframe(
            'SELECT id, val FROM tbl WHERE id = ?',
            params={'id': 7},
            df_type='polars',
        )
        assert out.to_dict(as_series=False) == {'id': [7], 'val': ['ok']}
        assert hook_calls == [('SELECT id, val FROM tbl WHERE id = ?', [7], 'polars')]

        # Fallback when hook lacks get_df.
        class _TrinoHookNoGetDf:
            pass

        cursor = _FakeCursor([('id',), ('val',)], [(9, None)])
        monkeypatch.setattr(bk, '_get_hook', _TrinoHookNoGetDf)

        @contextmanager
        def _fake_cursor():
            yield cursor

        monkeypatch.setattr(bk, '_cursor', _fake_cursor)
        fb = bk.read_dataframe('SELECT id, val FROM tbl', df_type='polars')
        assert isinstance(fb, pl.DataFrame)
        assert fb.to_dict(as_series=False) == {'id': [9], 'val': [None]}

        # Empty result set preserves columns; description=None returns empty frame.
        empty_cursor = _FakeCursor([('id',), ('val',)], [])

        @contextmanager
        def _fake_empty_cursor():
            yield empty_cursor

        monkeypatch.setattr(bk, '_cursor', _fake_empty_cursor)
        empty_df = bk.read_dataframe(
            'SELECT id, val FROM tbl WHERE 1=0', df_type='polars'
        )
        assert empty_df.columns == ['id', 'val']
        assert empty_df.height == 0

        none_cursor = _FakeCursor(None, [])

        @contextmanager
        def _fake_none_cursor():
            yield none_cursor

        monkeypatch.setattr(bk, '_cursor', _fake_none_cursor)
        none_df = bk.read_dataframe('SELECT 1 WHERE 1=0', df_type='polars')
        assert none_df.width == 0
        assert none_df.height == 0

    def test_duckdb_uses_read_arrow_and_no_pyarrow_bounded_fallback(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]

        approved = tmp_path / 'approved'
        approved.mkdir()
        spill = tmp_path / 'spill'
        policy = DuckDBExecutionPolicy(
            allowed_directories=(approved,),
            memory_limit_mb=128,
            max_spill_mb=128,
            threads=1,
            spill_parent_dir=spill,
            available_os_memory_mb=1024,
            max_rows=5,
            max_bytes=1024 * 1024,
        )
        bk = DuckDBBackend('duck_conn', policy=policy)

        # Mocked read_arrow path (always runs regardless of duckdb installation)
        arrow_table = pa.table({'id': [1, 2], 'amount': [10, 20]})
        arrow_calls: list[str] = []

        def _fake_read_arrow(sql_text, *, params=None):
            del params
            arrow_calls.append(sql_text)
            return arrow_table

        monkeypatch.setattr(bk, 'read_arrow', _fake_read_arrow)
        arrow_df = bk.read_dataframe('SELECT id, amount FROM orders', df_type='polars')
        assert isinstance(arrow_df, pl.DataFrame)
        assert arrow_df.to_dict(as_series=False) == {'id': [1, 2], 'amount': [10, 20]}
        assert arrow_calls == ['SELECT id, amount FROM orders']

        # Fallback path when pyarrow is absent (verifies bounded row fetch)
        real_find_spec = importlib.util.find_spec
        monkeypatch.setattr(
            importlib.util,
            'find_spec',
            lambda name, *a, **k: (
                None if name == 'pyarrow' else real_find_spec(name, *a, **k)
            ),
        )
        cursor = _FakeCursor([('id',), ('amount',)], [(1, 10), (2, 20)])
        conn = _FakeConn(cursor)

        @contextmanager
        def _fake_session():
            yield conn

        monkeypatch.setattr(bk, '_execution_session', _fake_session)
        monkeypatch.setattr(bk, '_execute', lambda con, stmt, p: cursor)
        fb_df = bk.read_dataframe('SELECT id, amount FROM orders', df_type='polars')
        assert isinstance(fb_df, pl.DataFrame)
        assert fb_df.to_dict(as_series=False) == {'id': [1, 2], 'amount': [10, 20]}

        # Live DuckDB verification when duckdb is installed in this env
        if _HAS_DUCKDB:
            monkeypatch.undo()
            csv_file = approved / 'orders.csv'
            csv_file.write_text('id,amount\n1,10\n2,20\n', encoding='utf-8')
            live_bk = DuckDBBackend(
                'duck_conn',
                policy=policy,
                file_sources=(
                    LocalFileSource(
                        name='orders', paths=(str(csv_file),), file_format='csv'
                    ),
                ),
            )
            live_df = live_bk.read_dataframe(
                'SELECT id, amount FROM orders ORDER BY id', df_type='polars'
            )
            assert isinstance(live_df, pl.DataFrame)
            assert live_df.to_dict(as_series=False) == {
                'id': [1, 2],
                'amount': [10, 20],
            }
            stats = live_bk.last_spill_stats or {}
            assert stats.get('residual_spill_files') == 0
            assert stats.get('residual_spill_bytes') == 0

    def test_duckdb_find_spec_blocker_falls_back_with_limits(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]

        approved = tmp_path / 'approved'
        approved.mkdir()
        spill = tmp_path / 'spill'
        real_find_spec = importlib.util.find_spec

        def _blocked_find_spec(name: str, *args: Any, **kwargs: Any) -> Any:
            if name == 'pyarrow':
                raise ModuleNotFoundError('pyarrow blocked', name='pyarrow')
            return real_find_spec(name, *args, **kwargs)

        monkeypatch.setattr(importlib.util, 'find_spec', _blocked_find_spec)

        def _make_backend(*, max_rows: int = 5, max_bytes: int = 1024 * 1024) -> Any:
            policy = DuckDBExecutionPolicy(
                allowed_directories=(approved,),
                memory_limit_mb=128,
                max_spill_mb=128,
                threads=1,
                spill_parent_dir=spill,
                available_os_memory_mb=1024,
                max_rows=max_rows,
                max_bytes=max_bytes,
            )
            return DuckDBBackend('duck_conn', policy=policy)

        def _stub_cursor(bk: DuckDBBackend, cursor: _FakeCursor) -> None:
            conn = _FakeConn(cursor)

            @contextmanager
            def _fake_session():
                yield conn

            monkeypatch.setattr(bk, '_execution_session', _fake_session)
            monkeypatch.setattr(bk, '_execute', lambda con, stmt, p: cursor)

        # Clean fallback returns expected Polars DataFrame.
        ok_bk = _make_backend(max_rows=5, max_bytes=1024 * 1024)
        _stub_cursor(ok_bk, _FakeCursor([('id',), ('amount',)], [(1, 10), (2, 20)]))
        ok_df = ok_bk.read_dataframe('SELECT id, amount FROM orders', df_type='polars')
        assert isinstance(ok_df, pl.DataFrame)
        assert ok_df.to_dict(as_series=False) == {'id': [1, 2], 'amount': [10, 20]}

        # Enforces max_rows on the fallback cursor path.
        row_bk = _make_backend(max_rows=1, max_bytes=1024 * 1024)
        _stub_cursor(row_bk, _FakeCursor([('id',)], [(1,), (2,)]))
        with pytest.raises(ValueError, match=r'policy\.max_rows=1'):
            row_bk.read_dataframe('SELECT id FROM orders', df_type='polars')

        # Enforces max_bytes on the fallback cursor path.
        byte_bk = _make_backend(max_rows=10, max_bytes=10)
        _stub_cursor(byte_bk, _FakeCursor([('payload',)], [('x' * 64,)]))
        with pytest.raises(ValueError, match=r'policy\.max_bytes=10'):
            byte_bk.read_dataframe('SELECT payload FROM orders', df_type='polars')

    def test_duckdb_polars_meta_path_blocks_pyarrow_and_pandas(
        self, tmp_path: Path
    ) -> None:
        approved = tmp_path / 'approved'
        approved.mkdir()
        spill = tmp_path / 'spill'
        csv_file = approved / 'orders.csv'
        csv_file.write_text('id,amount\n1,10\n2,20\n', encoding='utf-8')
        use_live_duckdb = _HAS_DUCKDB

        script = """
import os
import sys
from contextlib import contextmanager
from pathlib import Path

class _BlockOptional:
    def find_spec(self, fullname, path=None, target=None):
        if fullname in ('pyarrow', 'pandas') or fullname.startswith(('pyarrow.', 'pandas.')):
            raise ModuleNotFoundError(f'blocked: {fullname}', name=fullname)
        return None

sys.meta_path.insert(0, _BlockOptional())
for mod in list(sys.modules):
    if mod in ('pyarrow', 'pandas') or mod.startswith(('pyarrow.', 'pandas.')):
        del sys.modules[mod]

import polars as pl
from airsql.backends.duckdb import DuckDBBackend, DuckDBExecutionPolicy, LocalFileSource

approved = Path(os.environ['TEST_APPROVED_DIR'])
spill = Path(os.environ['TEST_SPILL_DIR'])
csv_file = Path(os.environ['TEST_CSV_FILE'])
use_live_duckdb = os.environ['TEST_USE_LIVE_DUCKDB'] == '1'

policy = DuckDBExecutionPolicy(
    allowed_directories=(approved,),
    memory_limit_mb=128,
    max_spill_mb=128,
    threads=1,
    spill_parent_dir=spill,
    available_os_memory_mb=1024,
    max_rows=5,
    max_bytes=1024 * 1024,
)

if use_live_duckdb:
    bk = DuckDBBackend(
        'duck_conn',
        policy=policy,
        file_sources=(
            LocalFileSource(
                name='orders',
                paths=(str(csv_file),),
                file_format='csv',
            ),
        ),
    )
    df = bk.read_dataframe('SELECT id, amount FROM orders ORDER BY id', df_type='polars')
    stats = bk.last_spill_stats or {}
    assert stats.get('residual_spill_files') == 0
    assert stats.get('residual_spill_bytes') == 0
else:
    class _Cur:
        def __init__(self, desc, rows):
            self.description = desc
            self._rows = list(rows)
        def fetchall(self):
            return list(self._rows)
        def fetchmany(self, size=100):
            out, self._rows = self._rows[:size], self._rows[size:]
            return out

    class _Conn:
        def close(self):
            return None

    bk = DuckDBBackend('duck_conn', policy=policy)
    cur = _Cur([('id',), ('amount',)], [(1, 10), (2, 20)])

    @contextmanager
    def _fake_session():
        yield _Conn()

    bk._execution_session = _fake_session
    bk._execute = lambda con, stmt, p: cur
    df = bk.read_dataframe('SELECT id, amount FROM orders ORDER BY id', df_type='polars')

assert isinstance(df, pl.DataFrame)
assert df.to_dict(as_series=False) == {'id': [1, 2], 'amount': [10, 20]}
assert 'pyarrow' not in sys.modules
assert 'pandas' not in sys.modules
print('DUCKDB_BLOCKED_PA_PD_OK')
"""
        proc = _run_python(
            script,
            env={
                'TEST_APPROVED_DIR': str(approved),
                'TEST_SPILL_DIR': str(spill),
                'TEST_CSV_FILE': str(csv_file),
                'TEST_USE_LIVE_DUCKDB': '1' if use_live_duckdb else '0',
            },
        )
        assert 'DUCKDB_BLOCKED_PA_PD_OK' in proc.stdout


@_REQUIRES_POLARS
class TestSchemaAndValueParity:
    """Verify null, Decimal, and timestamp fidelity across pandas, Arrow, and rows."""

    def test_nulls_decimals_timestamps_and_empty_frames(self) -> None:
        import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]

        sp_tz = timezone(timedelta(hours=-3), name='America/Sao_Paulo')
        naive_dt = datetime(2026, 1, 2, 3, 4, 5)  # noqa: DTZ001
        utc_dt = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
        sp_dt = datetime(2026, 1, 2, 0, 4, 5, tzinfo=sp_tz)

        columns = [
            'int_col',
            'str_col',
            'bool_col',
            'float_col',
            'all_null',
            'dec_fixed',
            'ts_naive',
            'ts_utc',
            'ts_sp',
        ]
        rows = [
            (
                1,
                'alpha',
                True,
                1.5,
                None,
                Decimal('12.34'),
                naive_dt,
                utc_dt,
                sp_dt,
            ),
            (
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            ),
            (
                -3,
                'gamma',
                False,
                0.0,
                None,
                Decimal('-0.05'),
                naive_dt + timedelta(days=1),
                utc_dt + timedelta(days=1),
                sp_dt + timedelta(days=1),
            ),
            (
                0,
                '',
                True,
                float('nan'),
                None,
                Decimal('0.00'),
                naive_dt + timedelta(days=2),
                utc_dt + timedelta(days=2),
                sp_dt + timedelta(days=2),
            ),
        ]

        pl_rows = polars_from_rows(rows, columns, feature='parity rows')
        pd_df = pd.DataFrame(rows, columns=columns)

        assert pl_rows.columns == list(pd_df.columns)
        assert pl_rows.height == len(pd_df) == 4
        assert pl_rows['int_col'].to_list() == [1, None, -3, 0]
        assert pl_rows['str_col'].to_list() == ['alpha', None, 'gamma', '']
        assert pl_rows['bool_col'].to_list() == [True, None, False, True]
        assert pl_rows['all_null'].to_list() == [None, None, None, None]
        assert pl_rows['dec_fixed'].to_list() == [
            Decimal('12.34'),
            None,
            Decimal('-0.05'),
            Decimal('0.00'),
        ]
        assert pl_rows['ts_naive'].to_list()[0] == naive_dt
        assert pl_rows['ts_naive'].to_list()[1] is None
        assert pl_rows['ts_utc'].to_list()[0] == utc_dt
        assert pl_rows['ts_utc'].to_list()[1] is None
        assert pl_rows['ts_sp'].to_list()[0].timestamp() == sp_dt.timestamp()
        assert pl_rows['ts_sp'].to_list()[1] is None

        # Arrow parity including fixed-scale Decimal128
        arrow_table = pa.table({
            'int_col': pa.array([1, None, -3, 0], type=pa.int64()),
            'str_col': pa.array(['alpha', None, 'gamma', ''], type=pa.string()),
            'bool_col': pa.array([True, None, False, True], type=pa.bool_()),
            'all_null': pa.array([None, None, None, None], type=pa.null()),
            'dec_fixed': pa.array(
                [Decimal('12.34'), None, Decimal('-0.05'), Decimal('0.00')],
                type=pa.decimal128(10, 2),
            ),
            'ts_naive': pa.array(
                [
                    naive_dt,
                    None,
                    naive_dt + timedelta(days=1),
                    naive_dt + timedelta(days=2),
                ],
                type=pa.timestamp('us'),
            ),
            'ts_utc': pa.array(
                [utc_dt, None, utc_dt + timedelta(days=1), utc_dt + timedelta(days=2)],
                type=pa.timestamp('us', tz='UTC'),
            ),
            'ts_sp': pa.array(
                [sp_dt, None, sp_dt + timedelta(days=1), sp_dt + timedelta(days=2)],
                type=pa.timestamp('us', tz='America/Sao_Paulo'),
            ),
        })
        pl_arrow = polars_from_arrow(arrow_table, feature='parity arrow')
        assert isinstance(pl_arrow, pl.DataFrame)
        assert pl_arrow['dec_fixed'].to_list() == [
            Decimal('12.34'),
            None,
            Decimal('-0.05'),
            Decimal('0.00'),
        ]
        assert pl_arrow['ts_utc'].dtype.time_zone == 'UTC'
        assert pl_arrow['ts_sp'].dtype.time_zone == 'America/Sao_Paulo'
        assert pl_arrow['all_null'].null_count() == 4

        # Mixed-scale Decimals via rows preserve exact Decimal values (no float rounding)
        mixed = polars_from_rows(
            [(Decimal('1.2'),), (Decimal('3.456'),), (None,)],
            ['amt'],
            feature='mixed decimal',
        )
        assert mixed['amt'].to_list() == [Decimal('1.2'), Decimal('3.456'), None]

        # Empty frame preserves column names
        empty = polars_from_rows([], ['a', 'b'], feature='empty frame')
        assert empty.columns == ['a', 'b']
        assert empty.height == 0


@_REQUIRES_POLARS
class TestZeroHiddenPandasConversion:
    """Prove no backend Polars path ever imports pandas."""

    def test_all_backend_polars_paths_work_with_pandas_blocked(
        self, tmp_path: Path
    ) -> None:
        script = f"""
import importlib.util
import sys
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

class _BlockPandas:
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'pandas' or fullname.startswith('pandas.'):
            raise ModuleNotFoundError(f'pandas blocked: {{fullname}}', name=fullname)
        return None

sys.meta_path.insert(0, _BlockPandas())
for mod in list(sys.modules):
    if mod == 'pandas' or mod.startswith('pandas.'):
        del sys.modules[mod]

import polars as pl
import pyarrow as pa
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.duckdb import DuckDBBackend, DuckDBExecutionPolicy
from airsql.backends.postgres import PostgresBackend
from airsql.backends.trino import TrinoBackend

class _Cur:
    def __init__(self, desc, rows):
        self.description = desc
        self._rows = list(rows)
    def __enter__(self): return self
    def __exit__(self, *a): return None
    def execute(self, *a, **k): return None
    def fetchall(self): return list(self._rows)
    def fetchmany(self, size=100):
        out, self._rows = self._rows[:size], self._rows[size:]
        return out

class _Conn:
    def __init__(self, cur): self._cur = cur
    def __enter__(self): return self
    def __exit__(self, *a): return None
    def cursor(self): return self._cur
    def commit(self): return None
    def rollback(self): return None

# 1. Postgres get_df
pg = PostgresBackend('pg_conn')
pg._get_hook = lambda: type('H', (), {{'get_df': lambda self, sql, parameters=None, df_type='pandas': pl.DataFrame({{'id': [1]}})}})()
assert pg.read_dataframe('SELECT 1', df_type='polars').height == 1
assert 'pandas' not in sys.modules

# 2. Postgres cursor
pg_cur = _Cur([SimpleNamespace(name='amt')], [(Decimal('9.99'),)])
pg._get_hook = lambda: type('H', (), {{'get_conn': lambda self: _Conn(pg_cur)}})()
assert pg.read_dataframe('SELECT 1', params={{'x': 1}}, df_type='polars')['amt'].to_list() == [Decimal('9.99')]
assert 'pandas' not in sys.modules

# 3. BigQuery to_arrow
bq = BigQueryBackend('bq_conn')
arrow_tbl = pa.table({{'id': [1, 2]}})
row_iter = type('RI', (), {{'to_arrow': lambda self: arrow_tbl}})()
job = type('J', (), {{'result': lambda self, timeout=None: row_iter}})()
bq._read_ctx = lambda **_: (type('C', (), {{'query': lambda *a, **k: job}})(), 'US')
assert bq.read_dataframe('SELECT 1', durable=False, df_type='polars').height == 2
assert 'pandas' not in sys.modules

# 4. Trino get_df
trino = TrinoBackend('trino_conn')
trino._get_hook = lambda: type('H', (), {{'get_df': lambda self, sql, parameters=None, df_type='pandas': pl.DataFrame({{'id': [2]}})}})()
assert trino.read_dataframe('SELECT 1', df_type='polars').height == 1
assert 'pandas' not in sys.modules

# 5. Trino cursor
trino._get_hook = lambda: object()
trino_cur = _Cur([('id',)], [(3,)])
@contextmanager
def _tcur(): yield trino_cur
trino._cursor = _tcur
assert trino.read_dataframe('SELECT 1', df_type='polars')['id'].to_list() == [3]
assert 'pandas' not in sys.modules

# 6. DuckDB read_arrow
duck = DuckDBBackend(
    'duck_conn',
    policy=DuckDBExecutionPolicy(allowed_directories=(Path({str(tmp_path)!r}),), available_os_memory_mb=1024),
)
duck.read_arrow = lambda sql, params=None: arrow_tbl
assert duck.read_dataframe('SELECT 1', df_type='polars').height == 2
assert 'pandas' not in sys.modules

# 7. DuckDB no-pyarrow cursor
orig_find_spec = importlib.util.find_spec
importlib.util.find_spec = lambda name, *a, **k: None if name == 'pyarrow' else orig_find_spec(name, *a, **k)
duck_cur = _Cur([('id',)], [(4,)])
@contextmanager
def _dsess(): yield _Conn(duck_cur)
duck._execution_session = _dsess
duck._execute = lambda con, stmt, p: duck_cur
assert duck.read_dataframe('SELECT 1', df_type='polars')['id'].to_list() == [4]
assert 'pandas' not in sys.modules

print('ZERO_PANDAS_OK')
"""
        proc = _run_python(script)
        assert 'ZERO_PANDAS_OK' in proc.stdout


@_REQUIRES_POLARS
class TestAirflowXComAndSerde:
    """Verify serde non-mutation, XCom backend detection, and real dag.test() runs."""

    def test_polars_support_does_not_mutate_airflow_serde(self) -> None:
        script = """
import airflow.sdk.serde as serde

class _GuardedDict(dict):
    def _reject(self, *args, **kwargs):
        raise AssertionError(f'serde registry mutated: {args!r}')
    __setitem__ = __delitem__ = pop = popitem = clear = update = setdefault = _reject

class _GuardedSet(set):
    def _reject(self, *args, **kwargs):
        raise AssertionError(f'serde allowlist mutated: {args!r}')
    add = update = remove = discard = pop = clear = _reject

serde._serializers = _GuardedDict(serde._serializers)
serde._deserializers = _GuardedDict(serde._deserializers)
serde._stringifiers = _GuardedDict(serde._stringifiers)
serde._extra_allowed = _GuardedSet(serde._extra_allowed)

import polars as pl
from airsql._dataframe import guard_polars_xcom_handoff, is_polars_xcom_serialization_supported

df = pl.DataFrame({'id': [1]})
supported, reason = is_polars_xcom_serialization_supported(df)
assert supported is False and reason
try:
    guard_polars_xcom_handoff(df, do_xcom_push=True, context={'ti': object()})
except TypeError:
    pass
else:
    raise AssertionError('expected TypeError')

assert 'polars.DataFrame' not in serde._serializers
assert 'polars.DataFrame' not in serde._deserializers
assert 'polars.DataFrame' not in serde._extra_allowed
print('POLARS_SERDE_IMMUTABLE_OK')
"""
        proc = _run_python(script)
        assert 'POLARS_SERDE_IMMUTABLE_OK' in proc.stdout

    def test_xcom_serialization_support_detection(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]
        from airflow.providers.common.io.xcom.backend import (  # noqa: PLC0415
            XComObjectStorageBackend,
        )
        from airflow.sdk.bases.xcom import BaseXCom  # noqa: PLC0415
        from airflow.sdk.execution_time import xcom as sdk_xcom  # noqa: PLC0415

        df = pl.DataFrame({'id': [1]})

        monkeypatch.setattr(sdk_xcom, 'XCom', BaseXCom)
        ok_default, reason_default = is_polars_xcom_serialization_supported(df)
        assert ok_default is False
        assert reason_default is not None

        monkeypatch.setattr(sdk_xcom, 'XCom', XComObjectStorageBackend)
        ok_obj, reason_obj = is_polars_xcom_serialization_supported(df)
        assert ok_obj is False
        assert reason_obj is not None

        class _CustomPolarsXCom:
            @staticmethod
            def serialize_value(value: Any) -> Any:
                return value

        monkeypatch.setattr(sdk_xcom, 'XCom', _CustomPolarsXCom)
        ok_custom, reason_custom = is_polars_xcom_serialization_supported(df)
        assert (ok_custom, reason_custom) == (True, None)

    def test_real_airflow_dag_test_xcom_modes(self, tmp_path: Path) -> None:
        parquet_path = tmp_path / 'handoff.parquet'
        result_path = tmp_path / 'parquet_result.json'
        dag_code = f"""
from __future__ import annotations
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import polars as pl
from airflow.sdk import DAG, task
from airflow.sdk.bases.hook import BaseHook

from airsql import sql
from airsql.backends.postgres import PostgresBackend

BaseHook.get_connection = classmethod(
    lambda cls, conn_id: SimpleNamespace(conn_type='postgres', conn_id=conn_id)
)
EXPECTED = pl.DataFrame({{
    'id': [1, None, 3],
    'amount': [Decimal('12.34'), None, Decimal('-0.05')],
    'ts': [datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), None, datetime(2026, 1, 3, 3, 4, 5, tzinfo=UTC)],
}})
PostgresBackend._get_hook = lambda self: type(
    'FakeHook',
    (),
    {{'get_df': lambda self, stmt, parameters=None, df_type='pandas': EXPECTED}},
)()

with DAG('polars_push_fail_dag', schedule=None, catchup=False) as push_fail_dag:
    @sql.dataframe(source_conn='postgres_conn', df_type='polars')
    def extract_fail() -> str:
        return 'SELECT 1'
    extract_fail()

with DAG('polars_no_push_dag', schedule=None, catchup=False) as no_push_dag:
    @sql.dataframe(source_conn='postgres_conn', df_type='polars', do_xcom_push=False)
    def extract_no_push() -> str:
        return 'SELECT 1'
    extract_no_push()

with DAG('polars_parquet_handoff_dag', schedule=None, catchup=False) as parquet_dag:
    @task
    def write_parquet() -> str:
        path = Path({str(parquet_path)!r})
        EXPECTED.write_parquet(path)
        return str(path)

    @task
    def read_parquet(path_str: str) -> None:
        got = pl.read_parquet(path_str)
        assert got.equals(EXPECTED, null_equal=True), (got, EXPECTED)
        Path({str(result_path)!r}).write_text(json.dumps({{'rows': got.height}}), encoding='utf-8')

    read_parquet(write_parquet())
"""
        dags_dir = tmp_path / 'dags'
        dags_dir.mkdir()
        (dags_dir / 'polars_dags.py').write_text(dag_code, encoding='utf-8')

        env = {
            'AIRFLOW_HOME': str(tmp_path),
            'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': f'sqlite:///{tmp_path}/airflow.db',
            'AIRFLOW__CORE__DAGS_FOLDER': str(dags_dir),
            'AIRFLOW__CORE__LOAD_EXAMPLES': 'False',
            'AIRFLOW__CORE__UNIT_TEST_MODE': 'True',
        }
        worker = f"""
import json
import os
from pathlib import Path
from airflow.models import DagBag
from airflow.sdk import DagRunState
from airflow.utils.db import initdb

initdb()
bag = DagBag(dag_folder=os.environ['AIRFLOW__CORE__DAGS_FOLDER'])
assert not bag.import_errors, bag.import_errors

# (a) do_xcom_push=True fails fast with AirSQL's actionable TypeError
fail_dag = bag.get_dag('polars_push_fail_dag')
fail_exc = None
try:
    fail_dr = fail_dag.test()
    assert fail_dr.state == DagRunState.FAILED, fail_dr.state
except TypeError as exc:
    fail_exc = str(exc)

# (b) do_xcom_push=False succeeds cleanly
no_push_dag = bag.get_dag('polars_no_push_dag')
no_push_dr = no_push_dag.test()
assert no_push_dr.state == DagRunState.SUCCESS, no_push_dr.state

# (c) Parquet reference handoff succeeds with exact fidelity
parquet_dag = bag.get_dag('polars_parquet_handoff_dag')
parquet_dr = parquet_dag.test()
assert parquet_dr.state == DagRunState.SUCCESS, parquet_dr.state
assert json.loads(Path({str(result_path)!r}).read_text(encoding='utf-8')) == {{'rows': 3}}

print('__DAG_OK__' + json.dumps({{'fail_exc': fail_exc}}))
"""
        proc = _run_python(worker, env=env, timeout=240)
        line = next(
            ln for ln in proc.stdout.splitlines() if ln.startswith('__DAG_OK__')
        )
        payload = json.loads(line.removeprefix('__DAG_OK__'))
        # dag.test() catches task exceptions and records them in task logs / marks DAG FAILED.
        # Verify the actionable TypeError specifically from stdout+stderr if dag.test() swallowed it.
        combined = (payload['fail_exc'] or '') + '\n' + proc.stdout + '\n' + proc.stderr
        assert 'ValidationError' not in (payload['fail_exc'] or '')
        for token in ('polars', 'Parquet', 'do_xcom_push=False', "df_type='pandas'"):
            assert token in combined, f'missing {token!r} in dag.test() failure output'
