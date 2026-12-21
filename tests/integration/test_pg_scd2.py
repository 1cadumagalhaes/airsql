"""Live PostgreSQL 16 integration tests for declarative SCD Type 2 (#70)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import psycopg.errors
import pytest
from sqlalchemy import text

from airsql.backends.postgres import PostgresBackend
from airsql.modes import SCD2
from airsql.scd2 import SCD2DuplicateKeyError, SCD2LateArrivalError
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration

_T0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
_T1 = datetime(2026, 1, 2, 0, 0, 0, tzinfo=UTC)
_T2 = datetime(2026, 1, 3, 0, 0, 0, tzinfo=UTC)
_OPEN_SENTINEL = datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC)


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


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


def _make_real_backend(
    monkeypatch: pytest.MonkeyPatch,
    real_postgres_hook: Callable[[str], Any],
) -> PostgresBackend:
    bk = PostgresBackend(conn_id='postgres_default')
    monkeypatch.setattr(bk, '_get_hook', lambda: real_postgres_hook('postgres_default'))
    return bk


def _target(name: str = 'public.dim_customer') -> Table:
    return Table(conn_id='postgres_default', table_name=name)


def _assert_scd2_invariants(
    pg_engine: Engine,
    table: str,
    key_cols: tuple[str, ...],
    *,
    valid_from_col: str = 'valid_from',
    valid_to_col: str = 'valid_to',
    is_current_col: str | None = 'is_current',
    open_valid_to: str | None = None,
) -> None:
    schema, tbl = table.split('.', 1) if '.' in table else ('public', table)
    fq = f'{_qi(schema)}.{_qi(tbl)}'
    vf = _qi(valid_from_col)
    vt = _qi(valid_to_col)

    inverted = _fetch_rows(
        pg_engine,
        f'SELECT COUNT(*) FROM {fq} WHERE {vt} IS NOT NULL AND {vf} >= {vt}',  # noqa: S608
    )[0][0]
    assert inverted == 0, f'Found {inverted} inverted/empty interval(s) in {table}'

    key_join = ' AND '.join(f'a.{_qi(c)} = b.{_qi(c)}' for c in key_cols)
    overlaps = _fetch_rows(
        pg_engine,
        f'SELECT COUNT(*) FROM {fq} AS a '  # noqa: S608
        f'JOIN {fq} AS b ON {key_join} AND a.ctid < b.ctid '
        f"AND a.{vf} < COALESCE(b.{vt}, 'infinity'::timestamptz) "
        f"AND b.{vf} < COALESCE(a.{vt}, 'infinity'::timestamptz)",
    )[0][0]
    assert overlaps == 0, f'Found {overlaps} overlapping interval pair(s) in {table}'

    params: dict[str, Any] = {}
    if is_current_col is not None:
        curr_pred = f'{_qi(is_current_col)} IS TRUE'
    elif open_valid_to is None:
        curr_pred = f'{vt} IS NULL'
    else:
        curr_pred = f'{vt} IS NOT DISTINCT FROM CAST(:open_vt AS TIMESTAMPTZ)'
        params['open_vt'] = open_valid_to

    group_cols = ', '.join(_qi(c) for c in key_cols)
    bad_keys = _fetch_rows(
        pg_engine,
        f'SELECT {group_cols}, COUNT(*) FILTER (WHERE {curr_pred}) '  # noqa: S608
        f'FROM {fq} GROUP BY {group_cols} '
        f'HAVING COUNT(*) FILTER (WHERE {curr_pred}) <> 1',
        params,
    )
    assert bad_keys == [], f'Keys without exactly 1 current row in {table}: {bad_keys}'


class TestPostgresSCD2Integration:
    def test_initial_load_creates_timestamptz_history_and_notifies_once(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        created = 0

        def _on_created() -> None:
            nonlocal created
            created += 1

        summary = bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'alice' AS name, 'gold' AS tier "
            "UNION ALL SELECT 2, 'bob', 'silver'",
            _target(),
            SCD2(business_keys=('customer_id',), effective_at=_T0),
            on_table_created=_on_created,
        )
        assert created == 1
        assert summary.rows_loaded == 2

        cols = {
            r[0]: r[1]
            for r in _fetch_rows(
                pg_engine,
                'SELECT column_name, data_type FROM information_schema.columns '
                "WHERE table_schema = 'public' AND table_name = 'dim_customer'",
            )
        }
        assert cols['valid_from'] == 'timestamp with time zone'
        assert cols['valid_to'] == 'timestamp with time zone'
        assert cols['is_current'] == 'boolean'

        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, tier, valid_from, valid_to, is_current '
            'FROM public.dim_customer ORDER BY customer_id',
        )
        assert rows == [
            (1, 'alice', 'gold', _T0, None, True),
            (2, 'bob', 'silver', _T0, None, True),
        ]
        _assert_scd2_invariants(pg_engine, 'public.dim_customer', ('customer_id',))

    def test_unchanged_records_are_noop_and_preserve_valid_from(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        sql = "SELECT 1 AS customer_id, 'alice' AS name"
        bk.execute_sql_to_table(
            sql, _target(), SCD2(business_keys=('customer_id',), effective_at=_T0)
        )
        summary = bk.execute_sql_to_table(
            sql, _target(), SCD2(business_keys=('customer_id',), effective_at=_T1)
        )
        assert summary.rows_loaded == 0
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, valid_to, is_current '
            'FROM public.dim_customer',
        )
        assert rows == [(1, 'alice', _T0, None, True)]
        _assert_scd2_invariants(pg_engine, 'public.dim_customer', ('customer_id',))

    def test_mixed_batch_unchanged_insert_and_change(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'a1' AS name UNION ALL SELECT 2, 'b1'",
            _target(),
            SCD2(business_keys=('customer_id',), effective_at=_T0),
        )
        summary = bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'a1' AS name "
            "UNION ALL SELECT 2, 'b2' "
            "UNION ALL SELECT 3, 'c1'",
            _target(),
            SCD2(business_keys=('customer_id',), effective_at=_T1),
        )
        assert summary.rows_loaded == 3  # 1 closed + 2 inserted
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, valid_to, is_current '
            'FROM public.dim_customer ORDER BY customer_id, valid_from',
        )
        assert rows == [
            (1, 'a1', _T0, None, True),
            (2, 'b1', _T0, _T1, False),
            (2, 'b2', _T1, None, True),
            (3, 'c1', _T1, None, True),
        ]
        _assert_scd2_invariants(pg_engine, 'public.dim_customer', ('customer_id',))

    def test_null_safe_tracked_transitions(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        mode_t0 = SCD2(business_keys=('id',), effective_at=_T0)
        bk.execute_sql_to_table(
            'SELECT 1 AS id, NULL::text AS note '
            "UNION ALL SELECT 2, 'v1' "
            'UNION ALL SELECT 3, NULL::text '
            "UNION ALL SELECT 4, 'x'",
            _target('public.dim_nulls'),
            mode_t0,
        )
        bk.execute_sql_to_table(
            "SELECT 1 AS id, 'filled' AS note "
            'UNION ALL SELECT 2, NULL::text '
            'UNION ALL SELECT 3, NULL::text '
            "UNION ALL SELECT 4, 'y'",
            _target('public.dim_nulls'),
            SCD2(business_keys=('id',), effective_at=_T1),
        )
        rows = _fetch_rows(
            pg_engine,
            'SELECT id, note, valid_from, valid_to, is_current '
            'FROM public.dim_nulls ORDER BY id, valid_from',
        )
        assert rows == [
            (1, None, _T0, _T1, False),
            (1, 'filled', _T1, None, True),
            (2, 'v1', _T0, _T1, False),
            (2, None, _T1, None, True),
            (3, None, _T0, None, True),
            (4, 'x', _T0, _T1, False),
            (4, 'y', _T1, None, True),
        ]
        _assert_scd2_invariants(pg_engine, 'public.dim_nulls', ('id',))

    def test_untracked_column_change_creates_no_new_version(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'gold' AS tier, 'note1' AS comment",
            _target(),
            SCD2(
                business_keys=('customer_id',),
                tracked_columns=('tier',),
                effective_at=_T0,
            ),
        )
        summary = bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'gold' AS tier, 'note2' AS comment",
            _target(),
            SCD2(
                business_keys=('customer_id',),
                tracked_columns=('tier',),
                effective_at=_T1,
            ),
        )
        assert summary.rows_loaded == 0
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, tier, comment, valid_from, is_current '
            'FROM public.dim_customer',
        )
        assert rows == [(1, 'gold', 'note1', _T0, True)]
        _assert_scd2_invariants(pg_engine, 'public.dim_customer', ('customer_id',))

    def test_composite_business_keys(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = _target('public.dim_tenant_customer')
        keys = ('tenant_id', 'customer_id')
        bk.execute_sql_to_table(
            "SELECT 't1' AS tenant_id, 1 AS customer_id, 'free' AS plan "
            "UNION ALL SELECT 't2', 1, 'free'",
            target,
            SCD2(business_keys=keys, effective_at=_T0),
        )
        bk.execute_sql_to_table(
            "SELECT 't1' AS tenant_id, 1 AS customer_id, 'pro' AS plan "
            "UNION ALL SELECT 't2', 1, 'free'",
            target,
            SCD2(business_keys=keys, effective_at=_T1),
        )
        rows = _fetch_rows(
            pg_engine,
            'SELECT tenant_id, customer_id, plan, valid_from, valid_to, is_current '
            'FROM public.dim_tenant_customer ORDER BY tenant_id, customer_id, valid_from',
        )
        assert rows == [
            ('t1', 1, 'free', _T0, _T1, False),
            ('t1', 1, 'pro', _T1, None, True),
            ('t2', 1, 'free', _T0, None, True),
        ]
        _assert_scd2_invariants(pg_engine, 'public.dim_tenant_customer', keys)

    def test_idempotent_replay_with_same_effective_at(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        sql = "SELECT 1 AS customer_id, 'alice' AS name"
        mode = SCD2(business_keys=('customer_id',), effective_at=_T0)
        bk.execute_sql_to_table(sql, _target(), mode)
        replay = bk.execute_sql_to_table(sql, _target(), mode)
        assert replay.rows_loaded == 0
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, valid_to, is_current '
            'FROM public.dim_customer',
        )
        assert rows == [(1, 'alice', _T0, None, True)]
        _assert_scd2_invariants(pg_engine, 'public.dim_customer', ('customer_id',))

    def test_duplicate_keys_error_rollback_and_deduplicate_latest(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        dup_sql = (
            "SELECT 1 AS customer_id, 'old' AS name, 1 AS seq "
            "UNION ALL SELECT 1, 'new', 2"
        )
        with pytest.raises(SCD2DuplicateKeyError):
            bk.execute_sql_to_table(
                dup_sql,
                _target('public.dim_not_created'),
                SCD2(business_keys=('customer_id',), effective_at=_T0),
            )
        exists = _fetch_rows(
            pg_engine,
            "SELECT to_regclass('public.dim_not_created') IS NOT NULL",
        )[0][0]
        assert exists is False

        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'base' AS name",
            _target(),
            SCD2(business_keys=('customer_id',), effective_at=_T0),
        )
        with pytest.raises(SCD2DuplicateKeyError):
            bk.execute_sql_to_table(
                dup_sql,
                _target(),
                SCD2(business_keys=('customer_id',), effective_at=_T1),
            )
        assert _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, is_current FROM public.dim_customer',
        ) == [(1, 'base', _T0, True)]

        dedup_target = _target('public.dim_dedup')
        bk.execute_sql_to_table(
            dup_sql,
            dedup_target,
            SCD2(
                business_keys=('customer_id',),
                effective_at=_T0,
                duplicate_key_policy='deduplicate_latest',
                deduplicate_order_by=('seq',),
            ),
        )
        col_names = [
            r[0]
            for r in _fetch_rows(
                pg_engine,
                'SELECT column_name FROM information_schema.columns '
                "WHERE table_schema = 'public' AND table_name = 'dim_dedup'",
            )
        ]
        assert 'seq' not in col_names
        assert _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, is_current FROM public.dim_dedup',
        ) == [(1, 'new', _T0, True)]
        _assert_scd2_invariants(pg_engine, 'public.dim_dedup', ('customer_id',))

    def test_late_arrival_error_and_ignore_policies(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'v1' AS name",
            _target(),
            SCD2(business_keys=('customer_id',), effective_at=_T1),
        )
        with pytest.raises(SCD2LateArrivalError):
            bk.execute_sql_to_table(
                "SELECT 1 AS customer_id, 'late' AS name",
                _target(),
                SCD2(
                    business_keys=('customer_id',),
                    effective_at=_T0,
                    late_arrival_policy='error',
                ),
            )
        with pytest.raises(SCD2LateArrivalError):
            bk.execute_sql_to_table(
                "SELECT 1 AS customer_id, 'conflict_same_ts' AS name",
                _target(),
                SCD2(
                    business_keys=('customer_id',),
                    effective_at=_T1,
                    late_arrival_policy='error',
                ),
            )
        assert _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, is_current FROM public.dim_customer',
        ) == [(1, 'v1', _T1, True)]

        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'late' AS name UNION ALL SELECT 2, 'fresh'",
            _target(),
            SCD2(
                business_keys=('customer_id',),
                effective_at=_T0,
                late_arrival_policy='ignore',
            ),
        )
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, valid_to, is_current '
            'FROM public.dim_customer ORDER BY customer_id',
        )
        assert rows == [
            (1, 'v1', _T1, None, True),
            (2, 'fresh', _T0, None, True),
        ]
        _assert_scd2_invariants(pg_engine, 'public.dim_customer', ('customer_id',))

    def test_open_valid_to_sentinel_without_is_current_column(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = _target('public.dim_sentinel')
        sentinel_iso = '9999-12-31T23:59:59+00:00'
        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'a' AS name",
            target,
            SCD2(
                business_keys=('customer_id',),
                open_valid_to=sentinel_iso,
                is_current_column=None,
                effective_at=_T0,
            ),
        )
        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'b' AS name",
            target,
            SCD2(
                business_keys=('customer_id',),
                open_valid_to=sentinel_iso,
                is_current_column=None,
                effective_at=_T1,
            ),
        )
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, valid_to '
            'FROM public.dim_sentinel ORDER BY valid_from',
        )
        assert rows == [
            (1, 'a', _T0, _T1),
            (1, 'b', _T1, _OPEN_SENTINEL),
        ]
        _assert_scd2_invariants(
            pg_engine,
            'public.dim_sentinel',
            ('customer_id',),
            is_current_col=None,
            open_valid_to=sentinel_iso,
        )

    def test_per_row_effective_at_column_timestamptz_and_iso_text(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = _target('public.dim_row_ts')
        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'a' AS name, "
            "TIMESTAMPTZ '2026-01-01T00:00:00+00:00' AS eff_at "
            "UNION ALL SELECT 2, 'b', TIMESTAMPTZ '2026-01-02T00:00:00+00:00'",
            target,
            SCD2(business_keys=('customer_id',), effective_at_column='eff_at'),
        )
        col_names = [
            r[0]
            for r in _fetch_rows(
                pg_engine,
                'SELECT column_name FROM information_schema.columns '
                "WHERE table_schema = 'public' AND table_name = 'dim_row_ts'",
            )
        ]
        assert 'eff_at' not in col_names

        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'a2' AS name, '2026-01-03T00:00:00Z' AS eff_at",
            target,
            SCD2(business_keys=('customer_id',), effective_at_column='eff_at'),
        )
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, name, valid_from, valid_to, is_current '
            'FROM public.dim_row_ts ORDER BY customer_id, valid_from',
        )
        assert rows == [
            (1, 'a', _T0, _T2, False),
            (1, 'a2', _T2, None, True),
            (2, 'b', _T1, None, True),
        ]
        _assert_scd2_invariants(pg_engine, 'public.dim_row_ts', ('customer_id',))

    def test_preexisting_target_with_surrogate_key_and_constraints(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dim_constrained ('
            'sk BIGSERIAL PRIMARY KEY, '
            'customer_id INTEGER NOT NULL, '
            'name TEXT NOT NULL, '
            'valid_from TIMESTAMPTZ NOT NULL, '
            'valid_to TIMESTAMPTZ, '
            'is_current BOOLEAN NOT NULL, '
            'CHECK (valid_to IS NULL OR valid_from < valid_to))',
            'CREATE UNIQUE INDEX idx_dim_constrained_current '
            'ON public.dim_constrained (customer_id) WHERE is_current',
            'INSERT INTO public.dim_constrained '
            '(customer_id, name, valid_from, valid_to, is_current) '
            "VALUES (1, 'v1', '2026-01-01T00:00:00+00:00', NULL, TRUE)",
        )
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        bk.execute_sql_to_table(
            "SELECT 1 AS customer_id, 'v2' AS name UNION ALL SELECT 2, 'new'",
            _target('public.dim_constrained'),
            SCD2(business_keys=('customer_id',), effective_at=_T1),
        )
        rows = _fetch_rows(
            pg_engine,
            'SELECT sk, customer_id, name, valid_from, valid_to, is_current '
            'FROM public.dim_constrained ORDER BY customer_id, valid_from',
        )
        assert len(rows) == 3
        assert rows[0][0] == 1
        assert rows[1][0] != rows[0][0]
        assert rows[0][1:] == (1, 'v1', _T0, _T1, False)
        assert rows[1][1:] == (1, 'v2', _T1, None, True)
        assert rows[2][1:] == (2, 'new', _T1, None, True)
        _assert_scd2_invariants(pg_engine, 'public.dim_constrained', ('customer_id',))

    def test_check_violation_on_insert_rolls_back_closed_row(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.dim_atomic ('
            'customer_id INTEGER NOT NULL, '
            'tier TEXT NOT NULL, '
            'valid_from TIMESTAMPTZ NOT NULL, '
            'valid_to TIMESTAMPTZ, '
            'is_current BOOLEAN NOT NULL, '
            "CHECK (tier <> 'forbidden'))",
            'INSERT INTO public.dim_atomic '
            '(customer_id, tier, valid_from, valid_to, is_current) '
            "VALUES (1, 'gold', '2026-01-01T00:00:00+00:00', NULL, TRUE)",
        )
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        with pytest.raises(psycopg.errors.CheckViolation):
            bk.execute_sql_to_table(
                "SELECT 1 AS customer_id, 'forbidden' AS tier",
                _target('public.dim_atomic'),
                SCD2(business_keys=('customer_id',), effective_at=_T1),
            )
        rows = _fetch_rows(
            pg_engine,
            'SELECT customer_id, tier, valid_from, valid_to, is_current '
            'FROM public.dim_atomic',
        )
        assert rows == [(1, 'gold', _T0, None, True)]
        _assert_scd2_invariants(pg_engine, 'public.dim_atomic', ('customer_id',))
