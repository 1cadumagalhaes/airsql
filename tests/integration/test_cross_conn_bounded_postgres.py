"""PostgreSQL 16 integration tests for bounded cross-connection writes and routing."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
import time
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pytest
from sqlalchemy import text

from airsql import ConcurrentSnapshotReplaceError, Table, modes
from airsql._cross_conn import (
    CrossConnWriteOptions,
    execute_cross_connection_write,
)
from airsql._cross_conn import (
    iter_postgres_arrow_batches as real_iter_pg_batches,
)
from airsql._file_io import load_parquet_to_table as real_load_parquet_to_table
from airsql.backends.postgres import PostgresBackend
from airsql.operators import (
    SQLAppendOperator,
    SQLDeleteInsertOperator,
    SQLMergeOperator,
    SQLReplaceOperator,
    SQLToTableOperator,
)
from airsql.planner import ExecutionStrategyKind
from airsql.schema import SchemaContract

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from pathlib import Path

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration

logger = logging.getLogger(__name__)

_SRC_CONN = 'pg_src_conn'
_DST_CONN = 'pg_dst_conn'
_BATCH_SIZE = 250
_TOTAL_ROWS = 1_250
_SNAPSHOT_LOCK_NS = 0x4153514C

_RSS_SUBPROCESS_SCRIPT = """
import json
import os
import resource
import sys
import time
import psycopg
from airsql import Table
from airsql.operators import SQLReplaceOperator

limit = int(os.environ["AIRSQL_RSS_LIMIT"])
batch_size = int(os.environ["AIRSQL_RSS_BATCH_SIZE"])
conn_url = os.environ["AIRFLOW_CONN_PG_DST_CONN"]

dst = Table(conn_id="pg_dst_conn", table_name="public.rss_dst")
op = SQLReplaceOperator(
    task_id=f"rss_bench_{limit}",
    sql=f"SELECT id, payload FROM public.rss_src ORDER BY id LIMIT {limit}",
    output_table=dst,
    source_conn="pg_src_conn",
    replace_mode="truncate",
    batch_size=batch_size,
)

t0 = time.monotonic()
op.execute({})
elapsed_s = time.monotonic() - t0

with psycopg.connect(conn_url, autocommit=True) as conn, conn.cursor() as cur:
    cur.execute("SELECT COUNT(*) FROM public.rss_dst")
    row = cur.fetchone()
    row_count = int(row[0]) if row is not None else -1

# Informational only: on Linux, fork+exec inherits parent's peak ru_maxrss.
# Unit is bytes on macOS (darwin) and KiB on Linux.
ru_maxrss_raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
ru_maxrss_mib = round(
    ru_maxrss_raw / (1024.0 * 1024.0)
    if sys.platform == "darwin"
    else ru_maxrss_raw / 1024.0,
    2,
)
vm_hwm_kib = None
try:
    with open("/proc/self/status", encoding="utf-8") as fh:
        for line in fh:
            if line.startswith("VmHWM:"):
                vm_hwm_kib = int(line.split()[1])
                break
except OSError:
    vm_hwm_kib = None

strategy = (
    op.last_routing_decision.selected_strategy.value
    if op.last_routing_decision is not None
    and op.last_routing_decision.selected_strategy is not None
    else None
)

print(
    "BENCH_JSON="
    + json.dumps({
        "rows": limit,
        "verified_rows": row_count,
        "batch_size": batch_size,
        "strategy": strategy,
        "elapsed_s": round(elapsed_s, 3),
        "ru_maxrss_mib": ru_maxrss_mib,
        "vm_hwm_mib": (
            round(vm_hwm_kib / 1024.0, 2) if vm_hwm_kib is not None else None
        ),
    })
)
"""


@pytest.fixture(autouse=True)
def _configure_cross_conn_env(
    monkeypatch: pytest.MonkeyPatch,
    pg_conn_url: str,
) -> None:
    """Expose two distinct Airflow connection IDs pointing at the PG16 container."""
    monkeypatch.setenv('AIRFLOW_CONN_PG_SRC_CONN', pg_conn_url)
    monkeypatch.setenv('AIRFLOW_CONN_PG_DST_CONN', pg_conn_url)


def _exec_sql(pg_engine: Engine, *statements: str) -> None:
    with pg_engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


def _fetch_all(pg_engine: Engine, sql: str) -> list[tuple[Any, ...]]:
    with pg_engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(sql)).fetchall()]


def _scalar(
    pg_engine: Engine,
    sql: str,
    params: dict[str, Any] | None = None,
) -> Any:
    with pg_engine.connect() as conn:
        return conn.execute(text(sql), params or {}).scalar_one()


def _seed_source(
    pg_engine: Engine,
    table_name: str = 'public.src_rows',
    rows: int = _TOTAL_ROWS,
) -> None:
    _exec_sql(
        pg_engine,
        f'CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, val TEXT NOT NULL)',
        (
            f'INSERT INTO {table_name} (id, val) '  # noqa: S608
            f"SELECT g, 'v_' || g::text FROM generate_series(1, {rows}) AS g"
        ),
    )


def _table_oid(pg_engine: Engine, relname: str, schema: str = 'public') -> int:
    return int(
        _scalar(
            pg_engine,
            'SELECT c.oid FROM pg_class c '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            'WHERE n.nspname = :schema AND c.relname = :relname',
            {'schema': schema, 'relname': relname},
        )
    )


def _leftover_temp_tables(pg_engine: Engine) -> list[tuple[str, str]]:
    rows = _fetch_all(
        pg_engine,
        """
        SELECT n.nspname, c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname LIKE '_airsql_xstg_%'
           OR c.relname LIKE '_airsql_snap_%'
        ORDER BY n.nspname, c.relname
        """,
    )
    return [(str(s), str(r)) for s, r in rows]


def _make_fail_after_first_batch(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_flag: dict[str, bool],
) -> None:
    def _wrapped(
        backend: Any,
        sql: str,
        *,
        batch_size: int,
        params: Any = None,
    ) -> Generator[Any]:
        gen = real_iter_pg_batches(backend, sql, batch_size=batch_size, params=params)
        for idx, item in enumerate(gen):
            if fail_flag['armed'] and idx == 1:
                raise RuntimeError('boom after batch 1')
            yield item

    monkeypatch.setattr(
        'airsql._cross_conn.iter_postgres_arrow_batches',
        _wrapped,
    )


def _poll_row_counts(
    conn_url: str,
    query: str,
    stop: threading.Event,
    counts: list[int],
    errors: list[BaseException],
) -> None:
    try:
        with (
            psycopg.connect(conn_url, autocommit=True) as conn,
            conn.cursor() as cur,
        ):
            while not stop.is_set():
                cur.execute(cast('Any', query))
                row = cur.fetchone()
                assert row is not None
                counts.append(int(row[0]))
                time.sleep(0.005)
    except BaseException as exc:  # noqa: BLE001
        errors.append(exc)


def _run_paused_writer(
    op: SQLReplaceOperator,
    writer_exc: list[BaseException],
) -> None:
    try:
        op.execute({})
    except BaseException as exc:  # noqa: BLE001
        writer_exc.append(exc)


class TestMultiBatchModes:
    """Multi-batch cross-connection writes across all SQL write modes."""

    def test_append_create_callback_and_existing_table(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_append')
        src_bk = PostgresBackend(_SRC_CONN)
        dst_bk = PostgresBackend(_DST_CONN)
        created_events: list[str] = []

        summary = execute_cross_connection_write(
            src_bk,
            dst_bk,
            'SELECT id, val FROM public.src_rows ORDER BY id',
            dst,
            modes.Append(),
            options=CrossConnWriteOptions(batch_size=_BATCH_SIZE),
            on_table_created=lambda: created_events.append('created'),
        )
        assert summary.rows_extracted == _TOTAL_ROWS
        assert summary.rows_loaded == _TOTAL_ROWS
        assert created_events == ['created']
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_append') == (
            _TOTAL_ROWS
        )

        # Second write to existing table via execute_cross_connection_write skips callback
        execute_cross_connection_write(
            src_bk,
            dst_bk,
            'SELECT id + 10000 AS id, val FROM public.src_rows ORDER BY id',
            dst,
            modes.Append(),
            options=CrossConnWriteOptions(batch_size=_BATCH_SIZE),
            on_table_created=lambda: created_events.append('should_not_fire'),
        )
        assert created_events == ['created']
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_append') == (
            _TOTAL_ROWS * 2
        )

        # Third batch via SQLAppendOperator routes through BOUNDED_GENERIC
        op = SQLAppendOperator(
            task_id='append_op',
            sql='SELECT id + 20000 AS id, val FROM public.src_rows ORDER BY id',
            output_table=dst,
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        )
        op.execute({})
        assert op.last_routing_decision is not None
        assert (
            op.last_routing_decision.selected_strategy
            is ExecutionStrategyKind.BOUNDED_GENERIC
        )
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_append') == (
            _TOTAL_ROWS * 3
        )

    def test_replace_drop_recreate_fires_on_table_created(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dst_replace (id INTEGER, val TEXT)',
            "INSERT INTO public.dst_replace (id, val) VALUES (-1, 'stale')",
        )
        old_oid = _table_oid(pg_engine, 'dst_replace')
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_replace')
        created_events: list[str] = []

        execute_cross_connection_write(
            PostgresBackend(_SRC_CONN),
            PostgresBackend(_DST_CONN),
            'SELECT id, val FROM public.src_rows ORDER BY id',
            dst,
            modes.Replace(truncate=False),
            options=CrossConnWriteOptions(batch_size=_BATCH_SIZE),
            on_table_created=lambda: created_events.append('recreated'),
        )
        new_oid = _table_oid(pg_engine, 'dst_replace')
        assert created_events == ['recreated']
        assert new_oid != old_oid
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_replace') == (
            _TOTAL_ROWS
        )
        assert _scalar(pg_engine, 'SELECT MIN(id) FROM public.dst_replace') == 1

        op = SQLReplaceOperator(
            task_id='replace_drop_recreate',
            sql='SELECT id + 5000 AS id, val FROM public.src_rows ORDER BY id',
            output_table=dst,
            source_conn=_SRC_CONN,
            replace_mode=None,
            batch_size=_BATCH_SIZE,
        )
        op.execute({})
        assert op.last_routing_decision is not None
        assert (
            op.last_routing_decision.selected_strategy
            is ExecutionStrategyKind.BOUNDED_GENERIC
        )
        assert _scalar(pg_engine, 'SELECT MIN(id) FROM public.dst_replace') == 5001
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_replace') == (
            _TOTAL_ROWS
        )

    def test_replace_truncate_resets_sequence_and_creates_missing(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dst_trunc (id BIGSERIAL PRIMARY KEY, val TEXT)',
            "INSERT INTO public.dst_trunc (val) VALUES ('a'), ('b'), ('c')",
        )
        oid_before = _table_oid(pg_engine, 'dst_trunc')
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_trunc')

        op = SQLReplaceOperator(
            task_id='replace_truncate_existing',
            sql='SELECT val FROM public.src_rows ORDER BY id',
            output_table=dst,
            source_conn=_SRC_CONN,
            replace_mode='truncate',
            batch_size=_BATCH_SIZE,
        )
        op.execute({})
        assert _table_oid(pg_engine, 'dst_trunc') == oid_before
        assert _fetch_all(
            pg_engine, 'SELECT COUNT(*), MIN(id), MAX(id) FROM public.dst_trunc'
        ) == [(_TOTAL_ROWS, 1, _TOTAL_ROWS)]

        # Missing table is created cleanly
        missing_dst = Table(conn_id=_DST_CONN, table_name='public.dst_trunc_new')
        SQLReplaceOperator(
            task_id='replace_truncate_missing',
            sql='SELECT id, val FROM public.src_rows ORDER BY id',
            output_table=missing_dst,
            source_conn=_SRC_CONN,
            replace_mode='truncate',
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_trunc_new') == (
            _TOTAL_ROWS
        )

    def test_reader_safe_swap_empty_policies_and_fail_fast_lock(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dst_rs (id INTEGER PRIMARY KEY, val TEXT NOT NULL)',
            (
                'INSERT INTO public.dst_rs (id, val) '
                "SELECT g, 'old_' || g::text FROM generate_series(1, 100) AS g"
            ),
        )
        oid_before = _table_oid(pg_engine, 'dst_rs')
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_rs')

        # Normal swap preserves OID
        op = SQLReplaceOperator(
            task_id='rs_swap',
            sql='SELECT id, val FROM public.src_rows ORDER BY id',
            output_table=dst,
            source_conn=_SRC_CONN,
            replace_mode='reader_safe',
            batch_size=_BATCH_SIZE,
        )
        op.execute({})
        assert _table_oid(pg_engine, 'dst_rs') == oid_before
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_rs') == _TOTAL_ROWS

        # allow_empty_snapshot=False rejects 0-row source and keeps rows intact
        with pytest.raises(ValueError, match='Empty snapshot rejected'):
            SQLReplaceOperator(
                task_id='rs_empty_reject',
                sql='SELECT id, val FROM public.src_rows WHERE 1 = 0',
                output_table=dst,
                source_conn=_SRC_CONN,
                replace_mode='reader_safe',
                allow_empty_snapshot=False,
                batch_size=_BATCH_SIZE,
            ).execute({})
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_rs') == _TOTAL_ROWS

        # writer_lock='fail_fast' raises ConcurrentSnapshotReplaceError when lock held
        lock_key = (_SNAPSHOT_LOCK_NS << 32) | (oid_before & 0xFFFFFFFF)
        with psycopg.connect(pg_conn_url) as lock_conn:
            with lock_conn.cursor() as cur:
                cur.execute('SELECT pg_advisory_xact_lock(%s)', (lock_key,))
            with pytest.raises(ConcurrentSnapshotReplaceError):
                SQLReplaceOperator(
                    task_id='rs_lock_fail_fast',
                    sql='SELECT id, val FROM public.src_rows ORDER BY id',
                    output_table=dst,
                    source_conn=_SRC_CONN,
                    replace_mode='reader_safe',
                    replace_writer_lock='fail_fast',
                    batch_size=_BATCH_SIZE,
                ).execute({})
            lock_conn.rollback()

        # allow_empty_snapshot=True empties cleanly
        SQLReplaceOperator(
            task_id='rs_empty_allow',
            sql='SELECT id, val FROM public.src_rows WHERE 1 = 0',
            output_table=dst,
            source_conn=_SRC_CONN,
            replace_mode='reader_safe',
            allow_empty_snapshot=True,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_rs') == 0

    def test_reader_safe_concurrent_reader_never_sees_empty(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        monkeypatch: pytest.MonkeyPatch,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dst_rs_conc (id INTEGER PRIMARY KEY, val TEXT)',
            (
                'INSERT INTO public.dst_rs_conc (id, val) '
                "SELECT g, 'old_' || g::text FROM generate_series(1, 500) AS g"
            ),
        )
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_rs_conc')
        in_flight = threading.Event()
        release = threading.Event()
        stop_reader = threading.Event()
        observed_counts: list[int] = []
        reader_error: list[BaseException] = []
        writer_exc: list[BaseException] = []

        def _paused_iter(
            backend: Any,
            sql: str,
            *,
            batch_size: int,
            params: Any = None,
        ) -> Generator[Any]:
            gen = real_iter_pg_batches(
                backend, sql, batch_size=batch_size, params=params
            )
            for idx, item in enumerate(gen):
                if idx == 2:
                    in_flight.set()
                    release.wait(timeout=5.0)
                yield item

        monkeypatch.setattr(
            'airsql._cross_conn.iter_postgres_arrow_batches',
            _paused_iter,
        )
        reader = threading.Thread(
            target=_poll_row_counts,
            args=(
                pg_conn_url,
                'SELECT COUNT(*) FROM public.dst_rs_conc',
                stop_reader,
                observed_counts,
                reader_error,
            ),
            daemon=True,
        )
        reader.start()
        try:
            op = SQLReplaceOperator(
                task_id='rs_concurrent',
                sql='SELECT id, val FROM public.src_rows ORDER BY id',
                output_table=dst,
                source_conn=_SRC_CONN,
                replace_mode='reader_safe',
                batch_size=_BATCH_SIZE,
            )
            writer = threading.Thread(
                target=_run_paused_writer,
                args=(op, writer_exc),
                daemon=True,
            )
            writer.start()
            assert in_flight.wait(timeout=10.0)
            time.sleep(0.05)
            release.set()
            writer.join(timeout=15.0)
            assert not writer.is_alive()
            if writer_exc:
                raise writer_exc[0]
            time.sleep(0.05)
        finally:
            release.set()
            stop_reader.set()
            reader.join(timeout=5.0)

        assert not reader_error
        assert observed_counts
        assert 0 not in observed_counts
        assert set(observed_counts).issubset({500, _TOTAL_ROWS})
        assert 500 in observed_counts
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_rs_conc') == (
            _TOTAL_ROWS
        )

    def test_fail_if_exists(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_fie')

        op = SQLToTableOperator(
            task_id='fie_create',
            sql='SELECT id, val FROM public.src_rows ORDER BY id',
            output_table=dst,
            source_conn=_SRC_CONN,
            mode=modes.FailIfExists(),
            batch_size=_BATCH_SIZE,
        )
        op.execute({})
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_fie') == _TOTAL_ROWS

        with pytest.raises(ValueError, match='already exists'):
            SQLToTableOperator(
                task_id='fie_exists',
                sql='SELECT id, val FROM public.src_rows ORDER BY id',
                output_table=dst,
                source_conn=_SRC_CONN,
                mode=modes.FailIfExists(),
                batch_size=_BATCH_SIZE,
            ).execute({})

    def test_merge_dedup_across_batches_and_update_options(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        # 1,250 rows across 5 batches; key id=1 appears in batch 1 ('old') and batch 5 ('new')
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.src_merge (seq INTEGER PRIMARY KEY, id INTEGER, val TEXT, updated_at TEXT, note TEXT)',
            """
            INSERT INTO public.src_merge (seq, id, val, updated_at, note)
            SELECT
                g,
                CASE WHEN g = 1250 THEN 1 ELSE g END,
                CASE
                    WHEN g = 1 THEN 'old'
                    WHEN g = 1250 THEN 'new'
                    ELSE 'v_' || g::text
                END,
                'ts_new',
                'n_' || g::text
            FROM generate_series(1, 1250) AS g
            """,
            """
            CREATE TABLE public.dst_merge (
                id INTEGER PRIMARY KEY,
                val TEXT,
                updated_at TEXT,
                note TEXT
            )
            """,
            """
            INSERT INTO public.dst_merge (id, val, updated_at, note) VALUES
                (1, 'init', 'ts_old', 'n_init'),
                (2, 'keep_or_upd', 'ts_old', 'n_init'),
                (9999, 'outside', 'ts_old', 'n_out')
            """,
        )
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_merge')

        # 1) update_columns=None excludes audit col (updated_at) & last row wins across batches
        SQLMergeOperator(
            task_id='merge_default',
            sql='SELECT id, val, updated_at, note FROM public.src_merge ORDER BY seq',
            output_table=dst,
            conflict_columns=('id',),
            update_columns=None,
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _fetch_all(
            pg_engine, 'SELECT id, val, updated_at FROM public.dst_merge WHERE id = 1'
        ) == [(1, 'new', 'ts_old')]
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_merge') == 1250

        # 2) update_columns=() -> DO NOTHING on conflict, inserts new row
        SQLMergeOperator(
            task_id='merge_do_nothing',
            sql=(
                "SELECT 1 AS id, 'ignored' AS val, 'ts_x' AS updated_at, 'x' AS note "
                'UNION ALL '
                "SELECT 1251 AS id, 'inserted' AS val, 'ts_x' AS updated_at, 'x' AS note"
            ),
            output_table=dst,
            conflict_columns=('id',),
            update_columns=(),
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _fetch_all(
            pg_engine,
            'SELECT id, val FROM public.dst_merge WHERE id IN (1, 1251) ORDER BY id',
        ) == [(1, 'new'), (1251, 'inserted')]

        # 3) update_columns=('val',) updates only val, leaves note untouched
        SQLMergeOperator(
            task_id='merge_subset_cols',
            sql=(
                "SELECT 2 AS id, 'val_only' AS val, 'ts_z' AS updated_at, "
                "'note_ignored' AS note"
            ),
            output_table=dst,
            conflict_columns=('id',),
            update_columns=('val',),
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _fetch_all(
            pg_engine,
            'SELECT id, val, updated_at, note FROM public.dst_merge WHERE id = 2',
        ) == [(2, 'val_only', 'ts_old', 'n_2')]

        # 4) update_where filters which existing rows are updated
        SQLMergeOperator(
            task_id='merge_where',
            sql=(
                "SELECT 1 AS id, 'blocked' AS val, 'ts_w' AS updated_at, 'w' AS note "
                'UNION ALL '
                "SELECT 2 AS id, 'allowed' AS val, 'ts_w' AS updated_at, 'w' AS note"
            ),
            output_table=dst,
            conflict_columns=('id',),
            update_columns=('val',),
            update_where="target.val = 'val_only'",
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _fetch_all(
            pg_engine,
            'SELECT id, val FROM public.dst_merge WHERE id IN (1, 2) ORDER BY id',
        ) == [(1, 'new'), (2, 'allowed')]

        # 5) pre_truncate=True with 0 rows raises ValueError leaving target intact
        count_before = _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_merge')
        with pytest.raises(ValueError, match='pre_truncate'):
            SQLMergeOperator(
                task_id='merge_pre_trunc_empty',
                sql='SELECT id, val, updated_at, note FROM public.src_merge WHERE 1 = 0',
                output_table=dst,
                conflict_columns=('id',),
                pre_truncate=True,
                source_conn=_SRC_CONN,
                batch_size=_BATCH_SIZE,
            ).execute({})
        assert (
            _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_merge') == count_before
        )

        # 6) pre_truncate=True with rows replaces cleanly (9999 & 1251 gone)
        SQLMergeOperator(
            task_id='merge_pre_trunc_ok',
            sql='SELECT id, val, updated_at, note FROM public.src_merge ORDER BY seq',
            output_table=dst,
            conflict_columns=('id',),
            pre_truncate=True,
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_merge') == 1249
        assert (
            _scalar(
                pg_engine,
                'SELECT COUNT(*) FROM public.dst_merge WHERE id IN (9999, 1251)',
            )
            == 0
        )

    def test_delete_insert_and_empty_source_delete(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.src_di (id INTEGER PRIMARY KEY, grp TEXT, val TEXT)',
            (
                'INSERT INTO public.src_di (id, grp, val) '
                "SELECT g, 'target', 'new_' || g::text FROM generate_series(1, 1250) AS g"
            ),
            'CREATE TABLE public.dst_di (id INTEGER, grp TEXT, val TEXT)',
            "INSERT INTO public.dst_di (id, grp, val) VALUES (1, 'target', 'old'), (2, 'keep', 'stay')",
        )
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_di')

        SQLDeleteInsertOperator(
            task_id='di_replace_subset',
            sql='SELECT id, grp, val FROM public.src_di ORDER BY id',
            output_table=dst,
            delete_where="grp = 'target'",
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _fetch_all(
            pg_engine,
            'SELECT grp, COUNT(*) FROM public.dst_di GROUP BY grp ORDER BY grp',
        ) == [('keep', 1), ('target', _TOTAL_ROWS)]

        # 0-row source deletes matching subset once and keeps non-matching rows
        SQLDeleteInsertOperator(
            task_id='di_empty_delete',
            sql='SELECT id, grp, val FROM public.src_di WHERE 1 = 0',
            output_table=dst,
            delete_where="grp = 'target'",
            source_conn=_SRC_CONN,
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _fetch_all(
            pg_engine, 'SELECT id, grp, val FROM public.dst_di ORDER BY id'
        ) == [(2, 'keep', 'stay')]

    def test_merge_with_schema_contract_evolves_new_column(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.src_evolve (id INTEGER PRIMARY KEY, val TEXT, extra_col TEXT)',
            (
                'INSERT INTO public.src_evolve (id, val, extra_col) '
                "SELECT g, 'v_' || g::text, 'e_' || g::text FROM generate_series(1, 1250) AS g"
            ),
            'CREATE TABLE public.dst_evolve (id INTEGER PRIMARY KEY, val TEXT)',
            "INSERT INTO public.dst_evolve (id, val) VALUES (1, 'old'), (9999, 'keep')",
        )
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_evolve')

        op = SQLMergeOperator(
            task_id='merge_evolve',
            sql='SELECT id, val, extra_col FROM public.src_evolve ORDER BY id',
            output_table=dst,
            conflict_columns=('id',),
            source_conn=_SRC_CONN,
            schema_contract=SchemaContract.evolve(nullability='ignore'),
            batch_size=_BATCH_SIZE,
        )
        op.execute({})
        cols = [
            str(r[0])
            for r in _fetch_all(
                pg_engine,
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'dst_evolve'
                ORDER BY ordinal_position
                """,
            )
        ]
        assert cols == ['id', 'val', 'extra_col']
        assert _fetch_all(
            pg_engine,
            'SELECT id, val, extra_col FROM public.dst_evolve WHERE id IN (1, 1250, 9999) ORDER BY id',
        ) == [
            (1, 'v_1', 'e_1'),
            (1250, 'v_1250', 'e_1250'),
            (9999, 'keep', None),
        ]

    def test_merge_rejects_reserved_airsql_seq_in_source_and_target(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dst_ok (id INTEGER PRIMARY KEY, val TEXT)',
            'CREATE TABLE public.dst_bad (id INTEGER PRIMARY KEY, val TEXT, _airsql_seq BIGINT)',
        )
        with pytest.raises(ValueError, match='_airsql_seq'):
            SQLMergeOperator(
                task_id='merge_bad_src_seq',
                sql="SELECT 1 AS id, 'a' AS val, 10 AS _airsql_seq",
                output_table=Table(conn_id=_DST_CONN, table_name='public.dst_ok'),
                conflict_columns=('id',),
                source_conn=_SRC_CONN,
                batch_size=_BATCH_SIZE,
            ).execute({})

        with pytest.raises(ValueError, match='_airsql_seq'):
            SQLMergeOperator(
                task_id='merge_bad_dst_seq',
                sql="SELECT 1 AS id, 'a' AS val",
                output_table=Table(conn_id=_DST_CONN, table_name='public.dst_bad'),
                conflict_columns=('id',),
                source_conn=_SRC_CONN,
                batch_size=_BATCH_SIZE,
            ).execute({})


class TestNamedColumnAppendRegression:
    """0.19.1 regression parity (1edd245): named-column append via both strategies."""

    @pytest.mark.parametrize(
        ('use_staging', 'expected_strategy'),
        [
            (False, ExecutionStrategyKind.BOUNDED_GENERIC),
            (True, ExecutionStrategyKind.OBJECT_STORAGE_STAGED),
        ],
    )
    def test_named_column_subset_and_reordered_append(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        tmp_path: Path,
        use_staging: bool,
        expected_strategy: ExecutionStrategyKind,
    ) -> None:
        pg_reset()
        _exec_sql(
            pg_engine,
            """
            CREATE TABLE public.dst_named (
                id BIGSERIAL PRIMARY KEY,
                label TEXT,
                created_at TIMESTAMPTZ DEFAULT now()
            )
            """,
            'CREATE TABLE public.src_labels (seq INTEGER PRIMARY KEY, label TEXT)',
            (
                'INSERT INTO public.src_labels (seq, label) '
                "SELECT g, 'lbl_' || g::text FROM generate_series(1, 300) AS g"
            ),
        )
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_named')
        stage_dir = tmp_path / 'stage'
        staging_path = f'file://{stage_dir}' if use_staging else None

        op1 = SQLAppendOperator(
            task_id='named_subset',
            sql='SELECT label FROM public.src_labels ORDER BY seq',
            output_table=dst,
            source_conn=_SRC_CONN,
            batch_size=120,
            staging_path=staging_path,
        )
        op1.execute({})
        assert op1.last_routing_decision is not None
        assert op1.last_routing_decision.selected_strategy is expected_strategy

        op2 = SQLAppendOperator(
            task_id='named_reordered',
            sql=(
                "SELECT TIMESTAMPTZ '2026-01-01T00:00:00Z' AS created_at, "
                "'rev_' || seq::text AS label "
                'FROM public.src_labels ORDER BY seq LIMIT 50'
            ),
            output_table=dst,
            source_conn=_SRC_CONN,
            batch_size=25,
            staging_path=staging_path,
        )
        op2.execute({})
        assert op2.last_routing_decision is not None
        assert op2.last_routing_decision.selected_strategy is expected_strategy

        rows = _fetch_all(
            pg_engine,
            'SELECT id, label, created_at FROM public.dst_named ORDER BY id',
        )
        assert len(rows) == 350
        assert [r[0] for r in rows] == list(range(1, 351))
        assert rows[0][1] == 'lbl_1'
        assert rows[299][1] == 'lbl_300'
        assert all(r[2] is not None for r in rows[:300])
        assert rows[300][1] == 'rev_1'
        assert rows[349][1] == 'rev_50'
        if use_staging:
            assert list(stage_dir.rglob('*.parquet')) == []


class TestAtomicRollbackAndObjectStorageStaging:
    """Mid-stream failure rollback, temp/staging cleanup, and clean retry."""

    @pytest.mark.parametrize(
        'mode_factory',
        [
            lambda: modes.Replace(truncate=False),
            lambda: modes.Replace(truncate=True),
            lambda: modes.Replace(reader_safe=True),
            lambda: modes.Merge(conflict_columns=('id',)),
            lambda: modes.DeleteInsert(where='id >= 1'),
        ],
        ids=[
            'replace_drop_recreate',
            'replace_truncate',
            'replace_reader_safe',
            'merge',
            'delete_insert',
        ],
    )
    def test_failure_after_batch_1_rolls_back_atomically_and_retries(
        self,
        pg_engine: Engine,
        monkeypatch: pytest.MonkeyPatch,
        pg_reset: Callable[[], None],
        mode_factory: Callable[[], modes.WriteMode],
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dst_rb (id INTEGER PRIMARY KEY, val TEXT NOT NULL)',
            (
                'INSERT INTO public.dst_rb (id, val) '
                "SELECT g, 'orig_' || g::text FROM generate_series(1, 20) AS g"
            ),
        )
        orig_rows = _fetch_all(
            pg_engine, 'SELECT id, val FROM public.dst_rb ORDER BY id'
        )
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_rb')
        fail_flag = {'armed': True}
        _make_fail_after_first_batch(monkeypatch, fail_flag=fail_flag)

        with pytest.raises(RuntimeError, match='boom after batch 1'):
            SQLToTableOperator(
                task_id='rb_fail',
                sql='SELECT id, val FROM public.src_rows ORDER BY id',
                output_table=dst,
                source_conn=_SRC_CONN,
                mode=mode_factory(),
                batch_size=_BATCH_SIZE,
            ).execute({})

        assert (
            _fetch_all(pg_engine, 'SELECT id, val FROM public.dst_rb ORDER BY id')
            == orig_rows
        )
        assert _leftover_temp_tables(pg_engine) == []

        # Retry succeeds and publishes full source snapshot
        fail_flag['armed'] = False
        SQLToTableOperator(
            task_id='rb_retry',
            sql='SELECT id, val FROM public.src_rows ORDER BY id',
            output_table=dst,
            source_conn=_SRC_CONN,
            mode=mode_factory(),
            batch_size=_BATCH_SIZE,
        ).execute({})
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_rb') == _TOTAL_ROWS
        assert _leftover_temp_tables(pg_engine) == []

    def test_object_storage_staged_success_failure_cleanup_and_retry(
        self,
        pg_engine: Engine,
        monkeypatch: pytest.MonkeyPatch,
        pg_reset: Callable[[], None],
        tmp_path: Path,
    ) -> None:
        pg_reset()
        _seed_source(pg_engine)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dst_stage (id INTEGER PRIMARY KEY, val TEXT NOT NULL)',
            "INSERT INTO public.dst_stage (id, val) VALUES (1, 'keep')",
        )
        dst = Table(conn_id=_DST_CONN, table_name='public.dst_stage')
        stage_dir = tmp_path / 'stage'
        staging_path = f'file://{stage_dir}'

        def _make_load_spy(
            calls: list[int],
            *,
            fail: bool = False,
        ) -> Callable[..., Any]:
            def _spy(*args: Any, **kwargs: Any) -> Any:
                staged_files = list(stage_dir.rglob('*.parquet'))
                assert staged_files, (
                    f'expected staged .parquet files under {stage_dir} before load'
                )
                calls.append(len(staged_files))
                if fail:
                    raise RuntimeError('injected load failure')
                return real_load_parquet_to_table(*args, **kwargs)

            return _spy

        # Success path: prove .parquet existed during load and was cleaned up after
        ok_calls: list[int] = []
        with monkeypatch.context() as mp:
            mp.setattr(
                'airsql._file_io.load_parquet_to_table',
                _make_load_spy(ok_calls),
            )
            op_ok = SQLReplaceOperator(
                task_id='staged_ok',
                sql='SELECT id, val FROM public.src_rows ORDER BY id',
                output_table=dst,
                source_conn=_SRC_CONN,
                replace_mode='truncate',
                batch_size=_BATCH_SIZE,
                staging_path=staging_path,
            )
            op_ok.execute({})
        assert ok_calls
        assert op_ok.last_routing_decision is not None
        assert (
            op_ok.last_routing_decision.selected_strategy
            is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
        )
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_stage') == (
            _TOTAL_ROWS
        )
        assert list(stage_dir.rglob('*.parquet')) == []

        # Injected load failure cleans up Parquet files and leaves rows intact
        fail_calls: list[int] = []
        with monkeypatch.context() as mp:
            mp.setattr(
                'airsql._file_io.load_parquet_to_table',
                _make_load_spy(fail_calls, fail=True),
            )
            op_fail = SQLReplaceOperator(
                task_id='staged_fail',
                sql='SELECT id + 9000 AS id, val FROM public.src_rows ORDER BY id',
                output_table=dst,
                source_conn=_SRC_CONN,
                replace_mode='truncate',
                batch_size=_BATCH_SIZE,
                staging_path=staging_path,
            )
            with pytest.raises(RuntimeError, match='injected load failure'):
                op_fail.execute({})
        assert fail_calls
        assert op_fail.last_routing_decision is not None
        assert (
            op_fail.last_routing_decision.selected_strategy
            is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
        )
        assert list(stage_dir.rglob('*.parquet')) == []
        assert _scalar(pg_engine, 'SELECT MIN(id) FROM public.dst_stage') == 1
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_stage') == (
            _TOTAL_ROWS
        )

        # Clean retry after failure: prove .parquet existed during load and was cleaned up
        retry_calls: list[int] = []
        with monkeypatch.context() as mp:
            mp.setattr(
                'airsql._file_io.load_parquet_to_table',
                _make_load_spy(retry_calls),
            )
            op_retry = SQLReplaceOperator(
                task_id='staged_retry',
                sql='SELECT id + 9000 AS id, val FROM public.src_rows ORDER BY id',
                output_table=dst,
                source_conn=_SRC_CONN,
                replace_mode='truncate',
                batch_size=_BATCH_SIZE,
                staging_path=staging_path,
            )
            op_retry.execute({})
        assert retry_calls
        assert _scalar(pg_engine, 'SELECT MIN(id) FROM public.dst_stage') == 9001
        assert _scalar(pg_engine, 'SELECT COUNT(*) FROM public.dst_stage') == (
            _TOTAL_ROWS
        )
        assert list(stage_dir.rglob('*.parquet')) == []


class TestFreshProcessPeakRSSScaling:
    """Fresh-subprocess proof that cross-connection peak RSS stays O(1)."""

    def test_peak_rss_bounded_across_20x_row_scaling(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.rss_src (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)',
            """
            INSERT INTO public.rss_src (id, payload)
            SELECT g, repeat('x', 490) || g::text
            FROM generate_series(1, 200000) AS g
            """,
        )
        payload_bytes_per_row = round(
            float(
                _scalar(
                    pg_engine,
                    'SELECT AVG(octet_length(payload)) FROM public.rss_src',
                )
            ),
            1,
        )
        results: list[dict[str, Any]] = []
        try:
            for limit in (10_000, 50_000, 200_000):
                _exec_sql(pg_engine, 'DROP TABLE IF EXISTS public.rss_dst')
                env = dict(os.environ)
                env['AIRFLOW_CONN_PG_SRC_CONN'] = pg_conn_url
                env['AIRFLOW_CONN_PG_DST_CONN'] = pg_conn_url
                env['AIRSQL_RSS_LIMIT'] = str(limit)
                env['AIRSQL_RSS_BATCH_SIZE'] = '5000'
                proc = subprocess.run(  # noqa: S603
                    [sys.executable, '-c', _RSS_SUBPROCESS_SCRIPT],
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=180,
                )
                assert proc.returncode == 0, (
                    f'subprocess failed for limit={limit}: {proc.stderr[-1000:]}'
                )
                bench_lines = [
                    line[len('BENCH_JSON=') :]
                    for line in proc.stdout.splitlines()
                    if line.startswith('BENCH_JSON=')
                ]
                assert len(bench_lines) == 1, (
                    f'expected BENCH_JSON line, got stdout={proc.stdout[-500:]!r}'
                )
                entry = json.loads(bench_lines[0])
                assert entry['verified_rows'] == limit
                assert entry['strategy'] == ExecutionStrategyKind.BOUNDED_GENERIC.value
                results.append(entry)
        finally:
            _exec_sql(
                pg_engine,
                'DROP TABLE IF EXISTS public.rss_dst',
                'DROP TABLE IF EXISTS public.rss_src',
            )

        small = results[0]
        large = results[-1]
        vm_hwm_10k = small['vm_hwm_mib']
        vm_hwm_200k = large['vm_hwm_mib']
        assert vm_hwm_10k is not None, (
            f'VmHWM (10k) unavailable from /proc/self/status: {results}'
        )
        assert vm_hwm_200k is not None, (
            f'VmHWM (200k) unavailable from /proc/self/status: {results}'
        )
        assert vm_hwm_10k > 0, f'Invalid VmHWM baseline: {results}'
        vm_hwm_delta_mib = round(vm_hwm_200k - vm_hwm_10k, 2)
        vm_hwm_ratio = round(vm_hwm_200k / vm_hwm_10k, 3)
        rss_delta_mib = round(large['ru_maxrss_mib'] - small['ru_maxrss_mib'], 2)
        rss_ratio = round(large['ru_maxrss_mib'] / small['ru_maxrss_mib'], 3)
        payload = {
            'batch_size': 5000,
            'payload_bytes_per_row': payload_bytes_per_row,
            'runs': results,
            'ru_maxrss_delta_mib_10k_to_200k': rss_delta_mib,
            'ru_maxrss_ratio_10k_to_200k': rss_ratio,
            'vm_hwm_delta_mib_10k_to_200k': vm_hwm_delta_mib,
            'vm_hwm_ratio_10k_to_200k': vm_hwm_ratio,
        }
        encoded = json.dumps(payload, sort_keys=True)
        logger.info('cross_conn_rss_benchmark=%s', encoded)
        print(f'cross_conn_rss_benchmark={encoded}')  # noqa: T201

        assert vm_hwm_delta_mib < 35.0, f'VmHWM delta too high: {payload}'
        assert vm_hwm_ratio < 1.2, f'VmHWM ratio too high: {payload}'
