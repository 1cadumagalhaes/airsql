"""Unit tests for bounded cross-connection writes (#41)."""

from __future__ import annotations

import ast
import csv
import io
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from google.cloud import bigquery as bq

from airsql import _cross_conn, modes
from airsql._cross_conn import (
    CrossConnWriteOptions,
    execute_cross_connection_write,
    iter_bigquery_arrow_batches,
    iter_postgres_arrow_batches,
)
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.schema import SchemaContract, SchemaContractError
from airsql.table import Table
from tests.conftest import (
    FakeBQClient,
    FakeBQJob,
    FakeCursor,
    FakePGConn,
    FakePostgresHook,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

_PG_INT4 = 23
_PG_INT8 = 20
_PG_TEXT = 25
_PG_TIMESTAMP = 1114
_PG_TIMESTAMPTZ = 1184


def _pg_desc(*cols: tuple[str, int]) -> list[tuple[Any, ...]]:
    return [(name, oid, None, None, None, None) for name, oid in cols]


def _src_handler(
    rows: list[tuple[Any, ...]],
    cols: list[tuple[str, int]],
    *,
    probe_only: bool = False,
) -> Any:
    desc = _pg_desc(*cols)

    def handler(sql: str, _params: Any) -> dict[str, Any]:
        if 'WHERE 1 = 0' in sql:
            return {'description': desc, 'rows': []}
        if 'SET LOCAL' in sql or sql.startswith('SELECT set_config'):
            return {'rows': []}
        if sql.lstrip().upper().startswith(('SELECT', 'WITH')):
            return {
                'description': None if probe_only else desc,
                'rows': [] if probe_only else list(rows),
            }
        return {'rows': []}

    return handler


class _NamedCursor(FakeCursor):
    def __init__(self, conn: _NamedSourceConn, name: str | None = None) -> None:
        super().__init__(conn)
        self.name = name
        self.closed = False
        conn.cursors.append(self)

    def __exit__(self, *args: object) -> None:
        self.closed = True

    def fetchmany(self, size: int = 0) -> list[tuple[Any, ...]]:
        self.conn.fetchmany_sizes.append(size)  # ty: ignore[missing-attribute]
        if (
            self.conn.fail_fetchmany_at is not None  # ty: ignore[missing-attribute]
            and len(self.conn.fetchmany_sizes) == self.conn.fail_fetchmany_at  # ty: ignore[missing-attribute]
        ):
            raise RuntimeError('source stream failed mid-batch')
        return super().fetchmany(size)

    def fetchall(self) -> list[tuple[Any, ...]]:
        self.conn.fetchall_calls += 1  # ty: ignore[missing-attribute]
        return super().fetchall()


class _NamedSourceConn(FakePGConn):
    def __init__(self, query_handler: Any) -> None:
        super().__init__(query_handler)
        self.cursor_names: list[str | None] = []
        self.cursors: list[_NamedCursor] = []
        self.fetchmany_sizes: list[int] = []
        self.fetchall_calls = 0
        self.fail_fetchmany_at: int | None = None

    def cursor(self, name: str | None = None) -> _NamedCursor:
        self.cursor_names.append(name)
        return _NamedCursor(self, name)


def _pg_source(
    rows: list[tuple[Any, ...]],
    cols: list[tuple[str, int]],
    *,
    probe_only: bool = False,
) -> tuple[PostgresBackend, _NamedSourceConn]:
    conn = _NamedSourceConn(_src_handler(rows, cols, probe_only=probe_only))
    bk = PostgresBackend('pg_src')
    bk._get_hook = lambda: FakePostgresHook('pg_src', conn)  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
    return bk, conn


class _TrackingPGConn(FakePGConn):
    def __init__(self, handler: Any) -> None:
        super().__init__(handler)
        self.publish_rowcount = 25
        self.snapshot_lock_busy = False

    def cursor(self) -> FakeCursor:
        return _TrackingCursor(self)


class _TrackingCursor(FakeCursor):
    def execute(self, stmt: Any, params: Any = None) -> None:
        super().execute(stmt, params)
        sql = str(stmt.as_string(None) if hasattr(stmt, 'as_string') else stmt)
        if sql.lstrip().upper().startswith((
            'INSERT',
            'WITH _SRC',
            'MERGE',
            'DELETE',
        )) and ('stage' not in sql.lower() or 'INSERT INTO' in sql):
            self.rowcount = self.conn.publish_rowcount  # ty: ignore[missing-attribute]
        if 'pg_try_advisory_xact_lock' in sql:
            self._rows = [(not self.conn.snapshot_lock_busy,)]  # ty: ignore[missing-attribute]
            self._idx = 0
            self.rowcount = 1
        if 'pg_advisory_xact_lock' in sql:
            self._rows = []
            self._idx = 0


def _target_pg(
    existing_schema: dict[str, str] | None = None,
    *,
    exists: bool | None = None,
    relkind: str = 'r',
) -> tuple[PostgresBackend, _TrackingPGConn]:
    schema = existing_schema or {'id': 'integer', 'v': 'text'}
    present = (existing_schema is not None) if exists is None else exists
    state = {'exists': present, 'schema': dict(schema)}

    def handler(sql: str, _params: Any) -> dict[str, Any]:
        if 'SELECT EXISTS' in sql and 'information_schema.tables' in sql:
            return {'rows': [(state['exists'],)]}
        if 'information_schema.columns' in sql:
            return {'rows': list(state['schema'].items())}  # ty: ignore[missing-union-attribute]
        if 'FROM pg_attribute' in sql:
            return {
                'rows': [
                    (name, dtype, True, False, None)
                    for name, dtype in state['schema'].items()  # ty: ignore[missing-union-attribute]
                ]
            }
        if 'SELECT c.oid, c.relkind FROM pg_class' in sql:
            return {'rows': [(12345, relkind)]}
        if 'pg_try_advisory_xact_lock' in sql:
            return {'rows': []}
        return {'rowcount': 0}

    conn = _TrackingPGConn(handler)
    bk = PostgresBackend('pg_dst')
    bk._get_hook = lambda: FakePostgresHook('pg_dst', conn)  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
    return bk, conn


def _table(conn_id: str = 'pg_dst') -> Table:
    return Table(conn_id=conn_id, table_name='public.dst')


def _rows_25() -> list[tuple[int, str]]:
    return [(i, f'v{i}') for i in range(25)]


_COLS_ID_V = [('id', _PG_INT4), ('v', _PG_TEXT)]


def _run(
    src_rows: list[tuple[Any, ...]],
    mode: modes.WriteMode,
    *,
    dst: PostgresBackend | None = None,
    dst_conn: _TrackingPGConn | None = None,
    batch_size: int = 10,
    cols: list[tuple[str, int]] | None = None,
    timestamp_column: str | None = None,
    contract: SchemaContract | None = None,
    target: Table | None = None,
    on_table_created: Any = None,
    log: object = None,
    probe_only: bool = False,
) -> tuple[Any, _NamedSourceConn, _TrackingPGConn]:
    src, src_conn = _pg_source(src_rows, cols or _COLS_ID_V, probe_only=probe_only)
    if dst is None or dst_conn is None:
        dst, dst_conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary = execute_cross_connection_write(
        src,
        dst,
        'SELECT id, v FROM src_table',
        target or _table(),
        mode,
        options=CrossConnWriteOptions(
            batch_size=batch_size,
            timestamp_column=timestamp_column,
            schema_contract=contract,
        ),
        on_table_created=on_table_created,
        log=log,
    )
    return summary, src_conn, dst_conn


def _executed(conn: _TrackingPGConn) -> list[str]:
    return [sql for sql, _ in conn.executed]


def _col_index(sql: str) -> list[str]:
    start = sql.find('(') + 1
    end = sql.find(')', start)
    return [p.strip().strip('"') for p in sql[start:end].split(',')]


# ---------------------------------------------------------------------------
# Driver buffering verification
# ---------------------------------------------------------------------------


def test_pg_source_named_cursor_bounds_and_readonly_tx() -> None:
    src, conn = _pg_source(_rows_25(), _COLS_ID_V)
    out = list(iter_postgres_arrow_batches(src, 'SELECT id, v FROM t', batch_size=10))
    assert [batch.num_rows for _, batch in out if batch is not None] == [10, 10, 5]
    main = [c for c in conn.cursors if c.name is not None]
    assert len(main) == 1
    assert main[0].name is not None
    assert main[0].name.startswith('_airsql_xconn_')
    assert main[0].itersize == 10
    assert main[0].arraysize == 10
    assert conn.fetchmany_sizes == [10, 10, 10, 10]
    assert conn.fetchall_calls == 0
    assert any('SET LOCAL TRANSACTION READ ONLY' in sql for sql in _executed(conn))  # ty: ignore[invalid-argument-type]
    assert conn.rollbacks >= 1
    assert main[0].closed is True


def test_pg_source_zero_rows_probes_schema_with_where_1_eq_0() -> None:
    src, conn = _pg_source([], _COLS_ID_V, probe_only=True)
    out = list(iter_postgres_arrow_batches(src, 'SELECT id, v FROM t', batch_size=10))
    assert len(out) == 1
    schema, batch = out[0]
    assert schema.names == ['id', 'v']
    assert batch is None
    assert any('WHERE 1 = 0' in sql for sql in _executed(conn))  # ty: ignore[invalid-argument-type]
    assert conn.rollbacks >= 1


def test_pg_source_generator_closes_cursor_and_rolls_back_on_error() -> None:
    src, conn = _pg_source(_rows_25(), _COLS_ID_V)
    conn.fail_fetchmany_at = 2
    gen = iter_postgres_arrow_batches(src, 'SELECT id, v FROM t', batch_size=10)
    first = next(gen)
    assert first[1] is not None
    assert first[1].num_rows == 10
    with pytest.raises(RuntimeError, match='source stream failed'):
        next(gen)
    gen.close()
    main = [c for c in conn.cursors if c.name is not None]
    assert main
    assert main[0].closed is True
    assert conn.rollbacks >= 1


class _BQRowsIter:
    def __init__(
        self,
        fields: list[Any],
        *,
        arrow_items: list[Any] | None = None,
        pages: list[list[Any]] | None = None,
        include_max_stream: bool = True,
    ) -> None:
        self.schema = fields
        self._arrow_items = arrow_items or []
        self.pages = pages
        self.include_max_stream = include_max_stream
        self.arrow_kwargs: list[dict[str, Any]] = []
        self.dataframe_calls = 0

    def to_dataframe(self) -> Any:
        self.dataframe_calls += 1
        raise AssertionError('.to_dataframe() must never be called')

    def __iter__(self) -> Any:
        if self.pages is not None:
            for page in self.pages:
                yield from page
            return
        yield from []

    def to_arrow_iterable(self, **kwargs: Any) -> Any:
        self.arrow_kwargs.append(dict(kwargs))
        if not self.include_max_stream:
            kwargs.pop('max_stream_count', None)
        yield from self._arrow_items


class _StreamBQJob(FakeBQJob):
    def __init__(self, rows_iter: Any, fields: list[Any]) -> None:
        super().__init__(schema=fields, total_bytes_processed=321)
        self.rows_iter = rows_iter
        self.result_calls: list[tuple[Any, Any]] = []

    def result(self, timeout: Any = None, *, page_size: Any = None) -> Any:  # ty: ignore[incompatible-method-override]
        self.result_calls.append((timeout, page_size))
        return self.rows_iter


def _bq_source(
    fields: list[Any], rows_iter: Any
) -> tuple[BigQueryBackend, FakeBQClient, _StreamBQJob]:
    client = FakeBQClient(project='src-proj')
    holder: dict[str, _StreamBQJob] = {}

    def handler(_sql: str, _cfg: Any, _loc: Any) -> FakeBQJob:
        job = _StreamBQJob(rows_iter, fields)
        holder['job'] = job
        return job

    client.query_handler = handler
    bk = BigQueryBackend('bq_src')
    from tests.conftest import FakeBigQueryHook  # noqa: PLC0415

    bk._get_hook = lambda: FakeBigQueryHook(  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
        'bq_src', project_id='src-proj', location='US', client=client
    )
    return bk, client, holder  # ty: ignore[invalid-explicit-return]


def test_bq_source_page_size_arrow_iterable_and_oversized_slicing() -> None:
    fields = [bq.SchemaField('id', 'INTEGER'), bq.SchemaField('v', 'STRING')]
    table = pa.table({'id': list(range(25)), 'v': [f'v{i}' for i in range(25)]})
    rows_iter = _BQRowsIter(fields, arrow_items=[table])
    client = FakeBQClient(project='src-proj')
    job_holder: dict[str, _StreamBQJob] = {}

    def handler(_sql: str, _cfg: Any, _loc: Any) -> FakeBQJob:
        job = _StreamBQJob(rows_iter, fields)
        job_holder['job'] = job
        return job

    client.query_handler = handler
    bk = BigQueryBackend('bq_src')
    from tests.conftest import FakeBigQueryHook  # noqa: PLC0415

    bk._get_hook = lambda: FakeBigQueryHook(  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
        'bq_src', project_id='src-proj', location='US', client=client
    )
    out = list(iter_bigquery_arrow_batches(bk, 'SELECT id, v FROM t', batch_size=10))
    assert [batch.num_rows for _, batch in out if batch is not None] == [10, 10, 5]
    job = job_holder['job']
    assert job.result_calls
    assert job.result_calls[0][1] == 10
    assert rows_iter.arrow_kwargs == [{'max_queue_size': 2, 'max_stream_count': 1}]
    assert rows_iter.dataframe_calls == 0


def test_bq_source_arrow_iterable_omits_unsupported_max_stream() -> None:

    fields = [bq.SchemaField('id', 'INTEGER')]
    table = pa.table({'id': list(range(15))})
    captured: list[dict[str, Any]] = []

    class _NoStreamRows:
        schema = fields
        pages = None

        def __iter__(self) -> Iterator[Any]:
            return iter(())

        def to_dataframe(self) -> Any:
            raise AssertionError('no dataframe')

        def to_arrow_iterable(self, max_queue_size: int | None = None) -> Iterator[Any]:
            captured.append({'max_queue_size': max_queue_size})
            yield table

    client = FakeBQClient(project='src-proj')
    client.query_handler = lambda *_args: _StreamBQJob(_NoStreamRows(), fields)
    bk = BigQueryBackend('bq_src')
    from tests.conftest import FakeBigQueryHook  # noqa: PLC0415

    bk._get_hook = lambda: FakeBigQueryHook(  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
        'bq_src', project_id='src-proj', location='US', client=client
    )
    out = list(iter_bigquery_arrow_batches(bk, 'SELECT id FROM t', batch_size=10))
    assert [b.num_rows for _, b in out if b is not None] == [10, 5]
    assert captured == [{'max_queue_size': 2}]


def test_bq_source_pages_fallback_bounded_batches() -> None:
    fields = [bq.SchemaField('id', 'INTEGER'), bq.SchemaField('v', 'STRING')]
    rows_iter = _BQRowsIter(
        fields,
        pages=[
            [{'id': i, 'v': f'v{i}'} for i in range(7)],
            [{'id': i, 'v': f'v{i}'} for i in range(7, 25)],
        ],
    )
    rows_iter.to_arrow_iterable = None  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
    bk, _client, _job = _bq_source(fields, rows_iter)
    out = list(iter_bigquery_arrow_batches(bk, 'SELECT id, v FROM t', batch_size=10))
    assert [batch.num_rows for _, batch in out if batch is not None] == [10, 10, 5]
    assert rows_iter.dataframe_calls == 0


# ---------------------------------------------------------------------------
# Same-connection path preserved
# ---------------------------------------------------------------------------


def test_same_connection_sql_never_calls_cross_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airsql.operators import SQLToTableOperator  # noqa: PLC0415

    called: list[int] = []

    def boom(*_args: Any, **_kwargs: Any) -> Any:
        called.append(1)
        raise AssertionError('cross conn must not be called')

    monkeypatch.setattr(_cross_conn, 'execute_cross_connection_write', boom)
    _src, conn = _pg_source(_rows_25(), _COLS_ID_V)
    op = SQLToTableOperator(
        task_id='same_conn',
        sql='SELECT id, v FROM src_table',
        source_conn='pg_src',
        output_table=Table(conn_id='pg_src', table_name='public.dst'),
        mode=modes.Append(),
    )

    class _SameBackend(PostgresBackend):
        def execute_sql_to_table(self, *args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            return modes.OperationSummary('append', 25, 25)

    same = _SameBackend('pg_src')
    same._get_hook = lambda: FakePostgresHook('pg_src', conn)  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
    monkeypatch.setattr(op, '_resolve_conn_backend', lambda _cid: same)
    assert op.execute({}) == str(Table(conn_id='pg_src', table_name='public.dst'))
    assert called == []
    assert op.last_summary is not None
    assert op.last_summary.rows_loaded == 25


# ---------------------------------------------------------------------------
# PostgreSQL target across modes, 3 batches -> 3 COPYs, single publish
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('mode', 'expect_create', 'publish_fragment'),
    [
        (modes.Append(), False, 'INSERT INTO "public"."dst"'),
        (modes.Replace(truncate=False), True, 'INSERT INTO "public"."dst"'),
        (modes.Replace(truncate=True), False, 'INSERT INTO "public"."dst"'),
        (modes.FailIfExists(), False, 'INSERT INTO "public"."dst"'),
    ],
)
def test_pg_target_modes_batch_copies_and_single_publish(
    mode: modes.WriteMode, expect_create: bool, publish_fragment: str
) -> None:
    if expect_create:
        dst, conn = _target_pg(None, exists=False)
    elif isinstance(mode, modes.Replace) and mode.truncate:
        dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    elif isinstance(mode, modes.FailIfExists):
        dst, conn = _target_pg(None, exists=False)
    else:
        dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary, _src, _ = _run(_rows_25(), mode, dst=dst, dst_conn=conn)
    assert summary.rows_extracted == 25
    assert len(conn.copy_statements) == 3
    assert len(conn.copy_in_data) == 3
    assert [len(data.decode().splitlines()) for data in conn.copy_in_data] == [
        10,
        10,
        5,
    ]
    dml = [sql for sql in _executed(conn) if publish_fragment in sql]
    assert len(dml) == 1
    sqls = _executed(conn)
    if isinstance(mode, modes.Replace) and mode.truncate:
        assert sum('TRUNCATE TABLE "public"."dst"' in sql for sql in sqls) == 1
    if expect_create:
        assert any('CREATE TABLE "public"."dst"' in sql for sql in sqls)


def test_pg_target_reader_safe_serialize_and_fail_fast() -> None:
    created: list[int] = []
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary, _src, _ = _run(
        _rows_25(),
        modes.Replace(reader_safe=True, writer_lock='serialize'),
        dst=dst,
        dst_conn=conn,
        on_table_created=lambda: created.append(1),
    )
    sqls = _executed(conn)
    assert summary.rows_loaded == 25
    assert sum('pg_advisory_xact_lock' in sql for sql in sqls) == 1
    assert sum('pg_try_advisory_xact_lock' in sql for sql in sqls) == 0
    assert any('DELETE FROM "public"."dst"' in sql for sql in sqls)
    assert not any('CREATE TABLE "public"."dst"' in sql for sql in sqls)
    assert created == []
    assert len(conn.copy_statements) == 3
    assert conn.rollbacks == 0
    assert conn.commits == 1

    dst2, conn2 = _target_pg({'id': 'integer', 'v': 'text'})
    conn2.snapshot_lock_busy = True
    with pytest.raises(modes.ConcurrentSnapshotReplaceError, match='Concurrent'):
        _run(
            _rows_25(),
            modes.Replace(reader_safe=True, writer_lock='fail_fast'),
            dst=dst2,
            dst_conn=conn2,
        )
    assert any('pg_try_advisory_xact_lock' in sql for sql in _executed(conn2))
    assert conn2.copy_statements == []
    assert conn2.rollbacks >= 1


def test_pg_target_reader_safe_empty_allowed_and_rejected() -> None:
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary, _src, _ = _run(
        [],
        modes.Replace(reader_safe=True, allow_empty_snapshot=True),
        dst=dst,
        dst_conn=conn,
    )
    assert summary.rows_loaded == 0
    assert sum('DELETE FROM "public"."dst"' in sql for sql in _executed(conn)) == 1
    assert len(conn.copy_statements) == 0

    dst2, conn2 = _target_pg({'id': 'integer', 'v': 'text'})
    with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
        _run(
            [],
            modes.Replace(reader_safe=True, allow_empty_snapshot=False),
            dst=dst2,
            dst_conn=conn2,
        )
    assert conn2.commits == 0
    assert conn2.rollbacks >= 1
    assert not any('DELETE FROM "public"."dst"' in s for s in _executed(conn2))


@pytest.mark.parametrize(
    'mode',
    [
        modes.Merge(conflict_columns=('id',)),
        modes.Merge(conflict_columns=('id',), update_columns=()),
        modes.Merge(
            conflict_columns=('id',),
            update_columns=('v',),
            update_where='source.v IS NOT NULL',
        ),
        modes.Merge(conflict_columns=('id',), update_columns=('v',), pre_truncate=True),
        modes.DeleteInsert(where='id > 0'),
    ],
)
def test_pg_target_merge_and_delete_insert(mode: modes.WriteMode) -> None:
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary, _src, _ = _run(_rows_25(), mode, dst=dst, dst_conn=conn)
    assert summary.rows_extracted == 25
    assert len(conn.copy_statements) == 3
    sqls = _executed(conn)
    if isinstance(mode, modes.Merge):
        assert any('DISTINCT ON ("id")' in sql for sql in sqls)
        assert any('ORDER BY "id", "_airsql_seq" DESC' in sql for sql in sqls)
        assert any(
            'ALTER TABLE' in sql and 'ADD COLUMN "_airsql_seq" BIGSERIAL' in sql
            for sql in sqls
        )
        assert not any('INCLUDING DEFAULTS' in sql for sql in sqls)
        ctas = [sql for sql in sqls if 'CREATE TEMP TABLE' in sql]
        assert ctas
        assert ctas[0].endswith('WITH NO DATA')
        if mode.pre_truncate:
            assert sum('TRUNCATE TABLE "public"."dst"' in s for s in sqls) == 1
        if mode.update_columns == ('v',) and mode.update_where:
            assert any(
                'source.v IS NOT NULL' in s and 'EXCLUDED."v"' in s for s in sqls
            )
        if mode.update_columns == ():
            assert not any('DO UPDATE SET' in s for s in sqls)
    else:
        assert sum('DELETE FROM "public"."dst" WHERE id > 0' in s for s in sqls) == 1
        assert sum('INSERT INTO "public"."dst"' in s for s in sqls) == 1


def test_pg_target_contract_cast_columns_stage_explicit_and_select_expr() -> None:
    dst, conn = _target_pg({'id': 'bigint', 'v': 'text'})
    # Source id is int4 -> cast to bigint; contract allows widening/casting.
    summary, _src, _ = _run(
        _rows_25(),
        modes.Append(),
        dst=dst,
        dst_conn=conn,
        contract=SchemaContract.compatible(),
    )
    _ = summary
    sqls = _executed(conn)
    create = next(s for s in sqls if 'CREATE TEMP TABLE' in s)
    assert 'ON COMMIT DROP AS SELECT' not in create
    assert '"id" INTEGER' in create
    insert = next(s for s in sqls if 'INSERT INTO "public"."dst"' in s)
    assert 'CAST("id" AS bigint)' in insert


def test_pg_target_full_replace_on_existing_marks_created() -> None:
    created: list[int] = []
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    _run(
        _rows_25(),
        modes.Replace(truncate=False),
        dst=dst,
        dst_conn=conn,
        on_table_created=lambda: created.append(1),
    )
    assert created == [1]
    assert any('DROP TABLE IF EXISTS "public"."dst"' in s for s in _executed(conn))


def test_pg_target_zero_match_schema_contract_guard() -> None:
    dst, conn = _target_pg({'other': 'integer'})
    with pytest.raises(ValueError, match='No incoming columns match target table'):
        _run(_rows_25(), modes.Append(), dst=dst, dst_conn=conn)
    assert len(conn.copy_statements) == 0


# ---------------------------------------------------------------------------
# BigQuery target
# ---------------------------------------------------------------------------


class _ExpiringBQClient(FakeBQClient):
    def __init__(self, project: str = 'test-project') -> None:
        super().__init__(project=project)
        self.update_calls: list[tuple[str, list[str], Any]] = []
        self.load_attempts = 0
        self.fail_load_at: int | None = None
        self.cleanup_error: Exception | None = None

    def update_table(self, table: Any, fields: list[str]) -> Any:
        self.update_calls.append((
            str(getattr(table, 'table_id', table)),
            list(fields),
            getattr(table, 'expires', None),
        ))
        return table

    def load_table_from_file(
        self,
        file_obj: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        self.load_attempts += 1
        if self.fail_load_at is not None and self.load_attempts == self.fail_load_at:
            raise RuntimeError('bq upload failed on batch 2')
        return super().load_table_from_file(
            file_obj, destination, job_config=job_config, location=location
        )

    def delete_table(self, table_id: str, not_found_ok: bool = True) -> None:
        if self.cleanup_error is not None:
            self.deleted_tables.append(table_id)
            raise self.cleanup_error
        super().delete_table(table_id, not_found_ok=not_found_ok)


_TARGET_BQ_TABLE = 'test-project.ds.dst'


def _bq_target(
    existing_schema: dict[str, str] | None = None,
    *,
    client: _ExpiringBQClient | None = None,
) -> tuple[BigQueryBackend, _ExpiringBQClient]:
    cl = client or _ExpiringBQClient('test-project')
    if existing_schema is not None and _TARGET_BQ_TABLE not in cl.tables:
        fields = [
            bq.SchemaField(name, dtype) for name, dtype in existing_schema.items()
        ]
        tbl = bq.Table(_TARGET_BQ_TABLE, schema=fields)
        tbl._properties['numRows'] = '0'
        cl.tables[_TARGET_BQ_TABLE] = tbl
    from tests.conftest import FakeBigQueryHook  # noqa: PLC0415

    bk = BigQueryBackend('bq_dst')
    bk._get_hook = lambda: FakeBigQueryHook(  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
        'bq_dst', project_id='test-project', location='US', client=cl
    )
    return bk, cl


def _run_bq(
    src_rows: list[tuple[Any, ...]],
    mode: modes.WriteMode,
    *,
    existing_schema: dict[str, str] | None = None,
    client: _ExpiringBQClient | None = None,
    batch_size: int = 10,
    timestamp_column: str | None = None,
    contract: SchemaContract | None = None,
    on_table_created: Any = None,
    log: object = None,
    cols: list[tuple[str, int]] | None = None,
) -> tuple[Any, _NamedSourceConn, _ExpiringBQClient, BigQueryBackend]:
    src, src_conn = _pg_source(src_rows, cols or _COLS_ID_V)
    bk, cl = _bq_target(existing_schema, client=client)
    summary = execute_cross_connection_write(
        src,
        bk,
        'SELECT id, v FROM src_table',
        Table(conn_id='bq_dst', table_name='ds.dst'),
        mode,
        options=CrossConnWriteOptions(
            batch_size=batch_size,
            timestamp_column=timestamp_column,
            schema_contract=contract,
        ),
        on_table_created=on_table_created,
        log=log,
    )
    return summary, src_conn, cl, bk


@pytest.mark.parametrize(
    ('mode', 'existing', 'expect_copy_disp', 'expect_create'),
    [
        (modes.Append(), {'id': 'INTEGER', 'v': 'STRING'}, None, False),
        (
            modes.Replace(truncate=False),
            {'id': 'INTEGER', 'v': 'STRING'},
            'WRITE_TRUNCATE',
            False,
        ),
        (modes.Replace(truncate=True), {'id': 'INTEGER', 'v': 'STRING'}, None, False),
        (modes.FailIfExists(), None, 'WRITE_EMPTY', True),
    ],
)
def test_bq_target_modes_loads_expiration_and_cleanup(
    mode: modes.WriteMode,
    existing: dict[str, str] | None,
    expect_copy_disp: str | None,
    expect_create: bool,
) -> None:
    created: list[int] = []
    summary, _src, cl, _bk = _run_bq(
        _rows_25(),
        mode,
        existing_schema=existing,
        on_table_created=lambda: created.append(1),
    )
    assert summary.rows_extracted == 25
    assert cl.load_attempts == 3
    assert [payload.num_rows for payload, *_ in cl.file_loads] == [10, 10, 5]
    assert cl.update_calls
    assert cl.update_calls[0][1] == ['expires']
    assert cl.update_calls[0][2] is not None
    assert len(cl.deleted_tables) == 1
    assert '_airsql_stg_' in cl.deleted_tables[0]
    assert len(cl.copies) == (1 if expect_copy_disp else 0)
    if expect_copy_disp:
        assert cl.copies[0][2].write_disposition == expect_copy_disp
    if isinstance(mode, modes.Replace) and mode.truncate:
        assert len(cl.queries) == 1
        sql = cl.queries[0][0]
        assert sql.startswith('BEGIN TRANSACTION;')
        assert 'DELETE FROM `test-project.ds.dst` WHERE TRUE;' in sql
        assert 'INSERT INTO `test-project.ds.dst`' in sql
        assert sql.endswith('COMMIT TRANSACTION;')
    assert created == ([1] if expect_create else [])


def test_bq_target_merge_sequence_dedup_pre_truncate_and_cleanup() -> None:
    summary, _src, cl, _bk = _run_bq(
        _rows_25(),
        modes.Merge(
            conflict_columns=('id',),
            update_columns=('v',),
            pre_truncate=True,
            update_where='source.v IS NOT NULL',
        ),
        existing_schema={'id': 'INTEGER', 'v': 'STRING'},
    )
    assert summary.rows_extracted == 25
    assert cl.load_attempts == 3
    seqs: list[int] = []
    for payload, *_ in cl.file_loads:
        assert '_airsql_seq' in payload.schema.names
        seqs.extend(payload.column('_airsql_seq').to_pylist())
    assert seqs == list(range(25))
    assert len(cl.queries) == 1
    sql = cl.queries[0][0]
    assert (
        'QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_airsql_seq` DESC) = 1'
        in sql
    )
    assert sql.startswith('BEGIN TRANSACTION;')
    assert 'DELETE FROM `test-project.ds.dst` WHERE TRUE;' in sql
    assert 'MERGE `test-project.ds.dst` AS target' in sql
    assert len(cl.deleted_tables) == 1


def test_bq_target_merge_missing_existing_schema_and_delete_insert() -> None:
    _summary, _src, cl, _bk = _run_bq(
        _rows_25(),
        modes.DeleteInsert(where='id > 0'),
        existing_schema={'id': 'INTEGER', 'v': 'STRING'},
    )
    assert cl.load_attempts == 3
    assert any(
        'DELETE FROM `test-project.ds.dst` WHERE id > 0' in q for q, *_ in cl.queries
    )
    assert any('INSERT INTO `test-project.ds.dst`' in q for q, *_ in cl.queries)


def test_bq_target_merge_missing_target_fails_before_source_read() -> None:
    src, src_conn = _pg_source(_rows_25(), _COLS_ID_V)
    bk, cl = _bq_target(None)
    with pytest.raises(ValueError, match='does not exist for Merge'):
        execute_cross_connection_write(
            src,
            bk,
            'SELECT id, v FROM src_table',
            Table(conn_id='bq_dst', table_name='ds.dst'),
            modes.Merge(conflict_columns=('id',)),
            options=CrossConnWriteOptions(batch_size=10),
        )
    assert src_conn.executed == []
    assert cl.load_attempts == 0
    assert cl.queries == []


# ---------------------------------------------------------------------------
# Empty input behavior
# ---------------------------------------------------------------------------


def test_pg_empty_input_modes() -> None:
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary, _, _ = _run(
        [], modes.Append(), dst=dst, dst_conn=conn, timestamp_column=None
    )
    assert summary.rows_loaded == 0
    assert len(conn.copy_statements) == 0
    assert conn.commits == 1
    assert not any('INSERT INTO "public"."dst"' in s for s in _executed(conn))

    dst, conn = _target_pg({'other': 'integer'})
    with pytest.raises(ValueError, match='No incoming columns match target table'):
        _run([], modes.Append(), dst=dst, dst_conn=conn)
    assert conn.copy_statements == []

    dst, conn = _target_pg(None, exists=False)
    _run([], modes.FailIfExists(), dst=dst, dst_conn=conn)
    assert any('CREATE TABLE "public"."dst"' in s for s in _executed(conn))
    assert len(conn.copy_statements) == 0

    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    _run([], modes.Replace(truncate=True), dst=dst, dst_conn=conn)
    assert sum('TRUNCATE TABLE "public"."dst"' in s for s in _executed(conn)) == 1
    assert len(conn.copy_statements) == 0

    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    _run([], modes.DeleteInsert(where='id > 0'), dst=dst, dst_conn=conn)
    assert (
        sum('DELETE FROM "public"."dst" WHERE id > 0' in s for s in _executed(conn))
        == 1
    )
    assert not any('INSERT INTO "public"."dst"' in s for s in _executed(conn))

    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    _run([], modes.Merge(conflict_columns=('id',)), dst=dst, dst_conn=conn)
    assert len(conn.copy_statements) == 0
    assert not any('INSERT INTO "public"."dst"' in s for s in _executed(conn))

    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    with pytest.raises(ValueError, match='Refusing to pre_truncate'):
        _run(
            [],
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
            dst=dst,
            dst_conn=conn,
        )
    assert conn.commits == 0
    assert conn.rollbacks >= 1


def test_bq_empty_input_modes() -> None:
    summary, _src, cl, _ = _run_bq(
        [], modes.Append(), existing_schema={'id': 'INTEGER', 'v': 'STRING'}
    )
    assert summary.rows_loaded == 0
    assert cl.load_attempts == 0
    assert cl.copies == []
    assert cl.queries == []
    assert len(cl.deleted_tables) == 1

    with pytest.raises(ValueError, match='No incoming columns match target table'):
        _run_bq([], modes.Append(), existing_schema={'other': 'INTEGER'})

    summary, _s, cl, _ = _run_bq(
        [], modes.FailIfExists(), existing_schema=None, on_table_created=None
    )
    assert summary.rows_loaded == 0
    assert cl.load_attempts == 1
    assert cl.copies
    assert cl.copies[0][2].write_disposition == 'WRITE_EMPTY'
    assert cl.deleted_tables

    dst_schema = {'id': 'INTEGER', 'v': 'STRING'}
    summary, _s, cl, _ = _run_bq(
        [], modes.Replace(truncate=True), existing_schema=dst_schema
    )
    assert summary.rows_loaded == 0
    assert cl.load_attempts == 0
    assert len(cl.queries) == 1
    assert cl.queries[0][0] == 'TRUNCATE TABLE `test-project.ds.dst`'

    summary, _s, cl, _ = _run_bq(
        [], modes.DeleteInsert(where='id > 0'), existing_schema=dst_schema
    )
    assert summary.rows_loaded == 0
    assert len(cl.queries) == 1
    assert cl.queries[0][0] == 'DELETE FROM `test-project.ds.dst` WHERE id > 0'

    summary, _s, cl, _ = _run_bq(
        [], modes.Merge(conflict_columns=('id',)), existing_schema=dst_schema
    )
    assert summary.rows_loaded == 0
    assert cl.queries == []
    assert cl.load_attempts == 0

    with pytest.raises(ValueError, match='Refusing to pre_truncate'):
        _run_bq(
            [],
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
            existing_schema=dst_schema,
        )

    with pytest.raises(ValueError, match='already exists'):
        _run_bq(
            [],
            modes.FailIfExists(),
            existing_schema={'id': 'INTEGER', 'v': 'STRING'},
        )


# ---------------------------------------------------------------------------
# Duplicate keys / reserved column guards
# ---------------------------------------------------------------------------


def test_pg_merge_duplicate_key_dedup_and_ctas_shape() -> None:
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    _run(
        [(1, 'a'), (1, 'b'), (2, 'c')],
        modes.Merge(conflict_columns=('id',), update_columns=('v',)),
        dst=dst,
        dst_conn=conn,
        batch_size=2,
    )
    sqls = _executed(conn)
    assert any(
        'SELECT DISTINCT ON ("id") "id", "v", "_airsql_seq" FROM' in s
        and 'ORDER BY "id", "_airsql_seq" DESC' in s
        for s in sqls
    )
    assert any(
        'ALTER TABLE' in s and 'ADD COLUMN "_airsql_seq" BIGSERIAL' in s for s in sqls
    )
    assert not any('INCLUDING DEFAULTS' in s for s in sqls)


def test_reserved_seq_rejected_target_and_source_pg_and_bq() -> None:
    seq_rows = [(i, i) for i in range(25)]
    seq_cols = [('id', _PG_INT4), ('_airsql_seq', _PG_INT4)]

    dst, conn = _target_pg({'id': 'integer', '_airsql_seq': 'bigint'})
    with pytest.raises(ValueError, match='Reserved column'):
        _run(
            seq_rows,
            modes.Merge(conflict_columns=('id',)),
            dst=dst,
            dst_conn=conn,
            cols=seq_cols,
        )

    dst, conn = _target_pg({'id': 'integer'})
    with pytest.raises(ValueError, match='Reserved column'):
        _run(
            seq_rows,
            modes.Merge(conflict_columns=('id',)),
            dst=dst,
            dst_conn=conn,
            cols=seq_cols,
        )

    with pytest.raises(ValueError, match='Reserved column'):
        _run_bq(
            seq_rows,
            modes.Merge(conflict_columns=('id',)),
            existing_schema={'id': 'INTEGER', '_airsql_seq': 'INTEGER'},
            cols=seq_cols,
        )
    with pytest.raises(ValueError, match='Reserved column'):
        _run_bq(
            seq_rows,
            modes.Merge(conflict_columns=('id',)),
            existing_schema={'id': 'INTEGER'},
            cols=seq_cols,
        )


def test_bq_zero_match_contract_guard() -> None:
    with pytest.raises(ValueError, match='No incoming columns match target table'):
        _run_bq(_rows_25(), modes.Append(), existing_schema={'other': 'INTEGER'})


# ---------------------------------------------------------------------------
# Mid-stream failure and cleanup
# ---------------------------------------------------------------------------


def test_pg_target_midstream_failure_rollback_and_retry() -> None:
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    src, src_conn = _pg_source(_rows_25(), _COLS_ID_V)
    src_conn.fail_fetchmany_at = 2
    with pytest.raises(RuntimeError, match='source stream failed'):
        execute_cross_connection_write(
            src,
            dst,
            'SELECT id, v FROM t',
            _table(),
            modes.Append(),
            options=CrossConnWriteOptions(batch_size=10),
        )
    assert conn.commits == 0
    assert conn.rollbacks >= 1
    assert len(conn.copy_statements) == 1
    assert not any('INSERT INTO "public"."dst"' in s for s in _executed(conn))
    assert all(c.closed for c in src_conn.cursors)
    conn.copy_statements.clear()
    conn.copy_in_data.clear()
    summary, _, _ = _run(_rows_25(), modes.Append(), dst=dst, dst_conn=conn)
    assert summary.rows_extracted == 25


def test_bq_target_midstream_failure_cleanup_and_retry() -> None:
    cl = _ExpiringBQClient('test-project')
    cl.fail_load_at = 2
    with pytest.raises(RuntimeError, match='bq upload failed on batch 2'):
        _run_bq(
            _rows_25(),
            modes.Replace(truncate=False),
            existing_schema={'id': 'INTEGER', 'v': 'STRING'},
            client=cl,
        )
    assert cl.load_attempts == 2
    assert len(cl.deleted_tables) == 1
    assert '_airsql_stg_' in cl.deleted_tables[0]
    assert cl.copies == []
    assert cl.queries == []
    retry_client = _ExpiringBQClient('test-project')
    summary, _, cl2, _ = _run_bq(
        _rows_25(),
        modes.Replace(truncate=False),
        existing_schema={'id': 'INTEGER', 'v': 'STRING'},
        client=retry_client,
    )
    assert summary.rows_extracted == 25
    assert cl2.load_attempts == 3


def test_bq_target_cleanup_warning_does_not_mask_primary_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cl = _ExpiringBQClient('test-project')
    cl.fail_load_at = 2
    cl.cleanup_error = RuntimeError('cleanup boom')
    logger = logging.getLogger('test.cross_conn.cleanup')
    with (
        caplog.at_level(logging.WARNING, logger=logger.name),
        pytest.raises(RuntimeError, match='bq upload failed on batch 2'),
    ):
        _run_bq(
            _rows_25(),
            modes.Replace(truncate=False),
            existing_schema={'id': 'INTEGER', 'v': 'STRING'},
            client=cl,
            log=logger,
        )
    assert any(
        'Failed to delete BigQuery staging table' in rec.getMessage()
        for rec in caplog.records
    )
    assert len(cl.deleted_tables) == 1


def test_pg_target_cleanup_failure_does_not_mask_error() -> None:
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    src, src_conn = _pg_source(_rows_25(), _COLS_ID_V)
    src_conn.fail_fetchmany_at = 2

    class _Log:
        def __init__(self) -> None:
            self.warnings: list[tuple[Any, ...]] = []

        def info(self, *args: Any, **_kwargs: Any) -> None:
            _ = args, _kwargs

        def warning(self, *args: Any, **_kwargs: Any) -> None:
            self.warnings.append(args)

        def debug(self, *args: Any, **_kwargs: Any) -> None:
            _ = args, _kwargs

    log = _Log()
    with pytest.raises(RuntimeError, match='source stream failed'):
        execute_cross_connection_write(
            src,
            dst,
            'SELECT id, v FROM t',
            _table(),
            modes.Append(),
            options=CrossConnWriteOptions(batch_size=10),
            log=log,
        )
    assert conn.commits == 0
    assert conn.rollbacks >= 1


# ---------------------------------------------------------------------------
# Non-downgrade guard and schema/timestamp
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'mode',
    [
        modes.Replace(reader_safe=True),
        modes.Replace(reader_safe=True, writer_lock='fail_fast'),
        modes.Replace(reader_safe=True, allow_empty_snapshot=False),
    ],
)
def test_reader_safe_rejected_on_bigquery(mode: modes.WriteMode) -> None:
    src, _ = _pg_source(_rows_25(), _COLS_ID_V)
    bk, cl = _bq_target({'id': 'INTEGER', 'v': 'STRING'})
    with pytest.raises(ValueError, match='reader_safe replace is not supported'):
        execute_cross_connection_write(
            src,
            bk,
            'SELECT id, v FROM t',
            Table(conn_id='bq_dst', table_name='ds.dst'),
            mode,
            options=CrossConnWriteOptions(batch_size=10),
        )
    assert cl.load_attempts == 0
    assert cl.queries == []


def test_schema_contract_evolve_and_strict_on_cross_conn_pg() -> None:
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    cols = [('id', _PG_INT4), ('v', _PG_TEXT), ('extra', _PG_TEXT)]
    rows = [(i, f'v{i}', f'e{i}') for i in range(25)]
    summary, _, _ = _run(
        rows,
        modes.Append(),
        dst=dst,
        dst_conn=conn,
        cols=cols,
        contract=SchemaContract.evolve(),
    )
    assert summary.rows_extracted == 25
    sqls = _executed(conn)
    assert any('ADD COLUMN IF NOT EXISTS "extra"' in s for s in sqls)
    create = next(s for s in sqls if 'CREATE TEMP TABLE' in s)
    assert 'CREATE TEMP TABLE' in create
    assert 'AS SELECT' not in create
    insert = next(s for s in sqls if 'INSERT INTO "public"."dst"' in s)
    assert '"extra"' in insert
    assert len(conn.copy_statements) == 3

    dst2, conn2 = _target_pg({'id': 'integer', 'v': 'text'})
    with pytest.raises(SchemaContractError):
        _run(
            rows,
            modes.Append(),
            dst=dst2,
            dst_conn=conn2,
            cols=cols,
            contract=SchemaContract.strict(),
        )
    assert conn2.commits == 0
    assert conn2.rollbacks >= 1
    assert len(conn2.copy_statements) == 0


def test_schema_contract_evolve_and_strict_on_cross_conn_bq() -> None:
    cols = [('id', _PG_INT4), ('v', _PG_TEXT), ('extra', _PG_TEXT)]
    rows = [(i, f'v{i}', f'e{i}') for i in range(25)]
    summary, _, cl, _ = _run_bq(
        rows,
        modes.Append(),
        existing_schema={'id': 'INTEGER', 'v': 'STRING'},
        cols=cols,
        contract=SchemaContract.evolve(),
    )
    assert summary.rows_extracted == 25
    assert any(fields == ['schema'] for _, fields, _ in cl.update_calls)
    assert cl.load_attempts == 3

    with pytest.raises(SchemaContractError):
        _run_bq(
            rows,
            modes.Append(),
            existing_schema={'id': 'INTEGER', 'v': 'STRING'},
            cols=cols,
            contract=SchemaContract.strict(),
        )


@pytest.mark.parametrize('backend', ['pg', 'bq'])
def test_merge_evolve_rejects_conflict_column_only_in_added_columns(
    backend: str,
) -> None:
    cols = [('id', _PG_INT4), ('v', _PG_TEXT), ('extra', _PG_TEXT)]
    rows = [(1, 'a', 'x'), (2, 'b', 'y')]
    contract = SchemaContract.evolve(nullability='ignore')
    mode = modes.Merge(conflict_columns=('extra',))
    if backend == 'pg':
        dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
        with pytest.raises(
            ValueError, match='Conflict columns not found in target table'
        ):
            _run(rows, mode, dst=dst, dst_conn=conn, cols=cols, contract=contract)
        assert conn.copy_statements == []
        assert conn.commits == 0
    else:
        with pytest.raises(
            ValueError, match='Conflict columns not found in target table'
        ):
            _run_bq(
                rows,
                mode,
                existing_schema={'id': 'INTEGER', 'v': 'STRING'},
                cols=cols,
                contract=contract,
            )


def test_pg_merge_evolve_empty_source_skips_target_add_column() -> None:
    cols = [('id', _PG_INT4), ('v', _PG_TEXT), ('extra', _PG_TEXT)]
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary, _src, _ = _run(
        [],
        modes.Merge(conflict_columns=('id',)),
        dst=dst,
        dst_conn=conn,
        cols=cols,
        contract=SchemaContract.evolve(nullability='ignore'),
    )
    assert summary.rows_extracted == 0
    assert summary.rows_loaded == 0
    sqls = _executed(conn)
    assert not any(
        'ALTER TABLE "public"."dst"' in s and 'ADD COLUMN' in s for s in sqls
    )
    assert not any('ALTER TABLE' in s and 'ADD COLUMN "extra"' in s for s in sqls)
    assert conn.copy_statements == []


def test_pg_merge_evolve_updates_new_explicit_column() -> None:
    cols = [('id', _PG_INT4), ('v', _PG_TEXT), ('extra_col', _PG_TEXT)]
    rows = [(i, f'v{i}', f'e{i}') for i in range(25)]
    dst, conn = _target_pg({'id': 'integer', 'v': 'text'})
    summary, _src, _ = _run(
        rows,
        modes.Merge(conflict_columns=('id',), update_columns=('extra_col',)),
        dst=dst,
        dst_conn=conn,
        cols=cols,
        contract=SchemaContract.evolve(nullability='ignore'),
    )
    assert summary.rows_extracted == 25
    assert summary.rows_loaded == 25
    sqls = _executed(conn)
    assert any(
        'ALTER TABLE "public"."dst"' in s
        and 'ADD COLUMN IF NOT EXISTS "extra_col"' in s
        for s in sqls
    )
    assert any(
        'DO UPDATE SET' in s and '"extra_col" = EXCLUDED."extra_col"' in s for s in sqls
    )
    assert len(conn.copy_statements) == 3


def test_timestamp_column_single_load_ts_pg_and_bq() -> None:
    dst, conn = _target_pg({
        'id': 'integer',
        'v': 'text',
        'loaded_at': 'timestamp without time zone',
    })
    cols = [('id', _PG_INT4), ('v', _PG_TEXT)]
    _run(
        _rows_25(),
        modes.Append(),
        dst=dst,
        dst_conn=conn,
        cols=cols,
        timestamp_column='loaded_at',
    )
    assert len(conn.copy_in_data) == 3
    ts_vals: list[str] = []
    for payload in conn.copy_in_data:
        reader = csv.reader(io.StringIO(payload.decode()))
        rows = list(reader)
        assert len(rows[0]) == 3
        ts_vals.extend(r[2] for r in rows)
    assert len(set(ts_vals)) == 1
    assert ts_vals[0]

    _summary, _src, cl, _ = _run_bq(
        _rows_25(),
        modes.Append(),
        existing_schema={'id': 'INTEGER', 'v': 'STRING', 'loaded_at': 'TIMESTAMP'},
        cols=cols,
        timestamp_column='loaded_at',
    )
    assert len(cl.file_loads) == 3
    bq_ts: list[Any] = []
    for payload, *_ in cl.file_loads:
        assert payload.schema.field('loaded_at').type == pa.timestamp('us', tz='UTC')
        bq_ts.extend(payload.column('loaded_at').to_pylist())
    assert len(set(bq_ts)) == 1
    assert bq_ts[0] is not None


def test_naive_pg_timestamp_coerced_utc_and_datetime_stays_naive() -> None:
    cols = [('id', _PG_INT4), ('created_at', _PG_TIMESTAMP)]
    rows = [(i, datetime(2025, 1, 2, 3, 4, 5)) for i in range(25)]  # noqa: DTZ001

    _s, _src, cl_ts, _ = _run_bq(
        rows,
        modes.Append(),
        existing_schema={'id': 'INTEGER', 'created_at': 'TIMESTAMP'},
        cols=cols,
    )
    payload0 = cl_ts.file_loads[0][0]
    assert payload0.schema.field('created_at').type == pa.timestamp('us', tz='UTC')
    assert payload0.column('created_at').to_pylist()[0] == datetime(
        2025, 1, 2, 3, 4, 5, tzinfo=UTC
    )

    _s, _src, cl_dt, _ = _run_bq(
        rows,
        modes.Append(),
        existing_schema={'id': 'INTEGER', 'created_at': 'DATETIME'},
        cols=cols,
    )
    payload1 = cl_dt.file_loads[0][0]
    assert payload1.schema.field('created_at').type == pa.timestamp('us')
    assert payload1.schema.field('created_at').type.tz is None
    assert payload1.column('created_at').to_pylist()[0] == datetime(  # noqa: DTZ001
        2025, 1, 2, 3, 4, 5
    )


# ---------------------------------------------------------------------------
# Options validation & lazy import
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('bad', [True, False, 0, -1, 1.5])
def test_cross_conn_options_reject_invalid_batch_size(bad: Any) -> None:
    with pytest.raises(ValueError, match='batch_size'):
        CrossConnWriteOptions(batch_size=bad)


@pytest.mark.parametrize('bad', ['', '   ', 123])
def test_cross_conn_options_reject_invalid_timestamp_column(bad: Any) -> None:
    with pytest.raises(ValueError, match='timestamp_column'):
        CrossConnWriteOptions(timestamp_column=bad)


def test_lazy_imports_no_top_level_pyarrow_or_pandas() -> None:
    source = Path(_cross_conn.__file__).read_text()
    tree = ast.parse(source)
    top_modules: list[str] = []
    for node in tree.body:
        if isinstance(node, ast.Import):
            top_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            top_modules.append(node.module)
    assert not any(mod.startswith(('pyarrow', 'pandas')) for mod in top_modules), (
        top_modules
    )


def test_dry_run_does_not_import_or_touch_backends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def explode(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError('pyarrow must not be resolved on dry_run')

    monkeypatch.setattr(_cross_conn, '_pa', explode)
    summary = execute_cross_connection_write(
        object(),  # ty: ignore[invalid-argument-type]
        object(),  # ty: ignore[invalid-argument-type]
        'SELECT 1',
        Table(conn_id='dst', table_name='public.dst'),
        modes.Append(),
        options=CrossConnWriteOptions(dry_run=True),
    )
    assert summary.dry_run is True
    assert summary.rows_extracted == 0
