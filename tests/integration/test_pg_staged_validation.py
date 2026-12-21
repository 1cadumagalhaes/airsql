"""PostgreSQL 16 integration tests for staged validation before publish (#88)."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from sqlalchemy import text

from airsql.backends.postgres import PostgresBackend
from airsql.modes import ConcurrentSnapshotReplaceError, Replace
from airsql.planner.fingerprint import (
    ExecutionPlanSpec,
    StaleApprovalError,
    create_approval_token,
    fingerprint_execution_plan,
)
from airsql.staging import (
    StagedCheckFailedError,
    StagedCheckTimeoutError,
    StagedValidationConfig,
    execute_staged_replace,
    pre_publish_check,
)
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration

_READER_ROLE = 'airsql_stg_reader'
_SNAPSHOT_NS = 0x4153514C


def _exec_sql(pg_engine: Engine, *statements: str) -> None:
    with pg_engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


def _fetch_rows(
    pg_engine: Engine,
    sql: str,
    params: dict[str, Any] | None = None,
) -> list[tuple[Any, ...]]:
    with pg_engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(sql), params or {}).fetchall()]


def _table_oid(pg_engine: Engine, schema: str, table: str) -> int:
    rows = _fetch_rows(
        pg_engine,
        'SELECT c.oid FROM pg_class c '
        'JOIN pg_namespace n ON n.oid = c.relnamespace '
        'WHERE n.nspname = :schema AND c.relname = :table',
        {'schema': schema, 'table': table},
    )
    assert rows, f'table {schema}.{table} missing'
    return int(rows[0][0])


def _leftover_staging_tables(pg_engine: Engine) -> list[tuple[Any, ...]]:
    return _fetch_rows(
        pg_engine,
        'SELECT schemaname, tablename FROM pg_tables '
        "WHERE tablename LIKE '_airsql_stg_%'",
    )


def _setup_target_with_dependents(pg_engine: Engine) -> tuple[int, int]:
    _exec_sql(
        pg_engine,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airsql_stg_reader') THEN
                CREATE ROLE airsql_stg_reader NOLOGIN;
            END IF;
        END $$;
        """,
        'CREATE TABLE public.orders (id INTEGER PRIMARY KEY, label TEXT NOT NULL)',
        "INSERT INTO public.orders (id, label) VALUES (1, 'old1'), (2, 'old2')",
        'CREATE VIEW public.orders_view AS SELECT id, label FROM public.orders',
        'CREATE TABLE public.order_items ('
        'item_id INTEGER PRIMARY KEY, '
        'order_id INTEGER REFERENCES public.orders(id))',
        f'GRANT SELECT ON public.orders TO {_READER_ROLE}',
    )
    target_oid = _table_oid(pg_engine, 'public', 'orders')
    view_oid = _table_oid(pg_engine, 'public', 'orders_view')
    return target_oid, view_oid


def _make_real_backend(
    monkeypatch: pytest.MonkeyPatch,
    real_postgres_hook: Callable[[str], Any],
) -> PostgresBackend:
    bk = PostgresBackend(conn_id='postgres_default')
    monkeypatch.setattr(bk, '_get_hook', lambda: real_postgres_hook('postgres_default'))
    return bk


def _target_rows(pg_engine: Engine) -> list[tuple[Any, ...]]:
    return _fetch_rows(pg_engine, 'SELECT id, label FROM public.orders ORDER BY id')


class TestPostgresStagedValidationIntegration:
    def test_in_place_preserves_oid_view_fk_and_grants(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        oid_before, view_oid_before = _setup_target_with_dependents(pg_engine)
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = Table(
            conn_id='postgres_default',
            table_name='public.orders',
            db_type='postgres',
        )

        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql="SELECT 10 AS id, 'new10' AS label UNION ALL SELECT 20, 'new20'",
            target=target,
            mode=Replace(reader_safe=True),
            config=StagedValidationConfig(
                publication_strategy='in_place',
                pre_publish_checks=(
                    pre_publish_check(
                        name='has_two_rows',
                        sql='SELECT COUNT(*) = 2 FROM public.orders',
                    ),
                ),
            ),
        )
        assert res.promoted is True
        assert res.cleaned_up is True
        assert _table_oid(pg_engine, 'public', 'orders') == oid_before
        assert _table_oid(pg_engine, 'public', 'orders_view') == view_oid_before
        assert _target_rows(pg_engine) == [(10, 'new10'), (20, 'new20')]
        assert _fetch_rows(
            pg_engine, 'SELECT id, label FROM public.orders_view ORDER BY id'
        ) == [(10, 'new10'), (20, 'new20')]

        fk_rows = _fetch_rows(
            pg_engine,
            'SELECT conname FROM pg_constraint '
            "WHERE contype = 'f' AND confrelid = 'public.orders'::regclass",
        )
        assert len(fk_rows) == 1

        grant_rows = _fetch_rows(
            pg_engine,
            f"SELECT has_table_privilege('{_READER_ROLE}', 'public.orders', 'SELECT')",
        )
        assert grant_rows == [(True,)]
        assert _leftover_staging_tables(pg_engine) == []

    def test_failed_check_preserves_rows_and_leaves_no_staging_tables(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _setup_target_with_dependents(pg_engine)
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = Table(
            conn_id='postgres_default',
            table_name='public.orders',
            db_type='postgres',
        )
        with pytest.raises(StagedCheckFailedError):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql="SELECT 99 AS id, 'bad' AS label",
                target=target,
                mode=Replace(reader_safe=True),
                config=StagedValidationConfig(
                    pre_publish_checks=(
                        pre_publish_check(
                            name='min_rows',
                            sql='SELECT COUNT(*) >= 10 FROM public.orders',
                        ),
                    ),
                ),
            )
        assert _target_rows(pg_engine) == [(1, 'old1'), (2, 'old2')]
        assert _leftover_staging_tables(pg_engine) == []

    def test_statement_timeout_cancels_check_and_preserves_rows(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _setup_target_with_dependents(pg_engine)
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = Table(
            conn_id='postgres_default',
            table_name='public.orders',
            db_type='postgres',
        )
        with pytest.raises(StagedCheckTimeoutError):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql="SELECT 99 AS id, 'slow' AS label",
                target=target,
                mode=Replace(reader_safe=True),
                config=StagedValidationConfig(
                    pre_publish_checks=(
                        pre_publish_check(
                            name='sleep_timeout',
                            sql=(
                                'SELECT pg_sleep(5) IS NULL OR true '
                                'FROM public.orders LIMIT 1'
                            ),
                            statement_timeout='50ms',
                        ),
                    ),
                ),
            )
        assert _target_rows(pg_engine) == [(1, 'old1'), (2, 'old2')]
        assert _leftover_staging_tables(pg_engine) == []

    def test_stale_approval_preserves_rows_and_leaves_no_staging_tables(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _setup_target_with_dependents(pg_engine)
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = Table(
            conn_id='postgres_default',
            table_name='public.orders',
            db_type='postgres',
        )
        mode = Replace(reader_safe=True)
        wrong_plan = fingerprint_execution_plan(
            ExecutionPlanSpec(
                sql='SELECT 1 AS id',
                bindings={'target': str(target)},
                write_mode=mode,
            )
        )
        expected_plan = fingerprint_execution_plan(
            ExecutionPlanSpec(
                sql="SELECT 99 AS id, 'new' AS label",
                bindings={'target': str(target)},
                write_mode=mode,
            )
        )
        tok = create_approval_token(wrong_plan, approved_by='reviewer')

        with pytest.raises(StaleApprovalError):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql="SELECT 99 AS id, 'new' AS label",
                target=target,
                mode=mode,
                config=StagedValidationConfig(
                    approval_token=tok,
                    plan_fingerprint=expected_plan,
                ),
            )
        assert _target_rows(pg_engine) == [(1, 'old1'), (2, 'old2')]
        assert _leftover_staging_tables(pg_engine) == []

    def test_concurrent_writer_fail_fast_raises_and_preserves_rows(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        oid = _setup_target_with_dependents(pg_engine)[0]
        lock_key = (_SNAPSHOT_NS << 32) | (oid & 0xFFFFFFFF)
        lock_held = threading.Event()
        release_lock = threading.Event()
        holder_errors: list[BaseException] = []

        def _hold_lock() -> None:
            try:
                with psycopg.connect(pg_conn_url) as conn:
                    conn.execute('SELECT pg_advisory_xact_lock(%s)', (lock_key,))
                    lock_held.set()
                    release_lock.wait(timeout=15.0)
                    conn.rollback()
            except BaseException as exc:  # noqa: BLE001
                holder_errors.append(exc)
                lock_held.set()

        holder = threading.Thread(target=_hold_lock, daemon=True)
        holder.start()
        try:
            assert lock_held.wait(timeout=10.0)
            assert not holder_errors
            bk = _make_real_backend(monkeypatch, real_postgres_hook)
            target = Table(
                conn_id='postgres_default',
                table_name='public.orders',
                db_type='postgres',
            )
            with pytest.raises(ConcurrentSnapshotReplaceError):
                execute_staged_replace(
                    src_backend=bk,
                    dst_backend=bk,
                    sql="SELECT 99 AS id, 'concurrent' AS label",
                    target=target,
                    mode=Replace(reader_safe=True, writer_lock='fail_fast'),
                    config=StagedValidationConfig(writer_lock='fail_fast'),
                )
        finally:
            release_lock.set()
            holder.join(timeout=10.0)

        assert not holder_errors
        assert _target_rows(pg_engine) == [(1, 'old1'), (2, 'old2')]
        assert _leftover_staging_tables(pg_engine) == []
