"""Unit tests for declarative SCD Type 2 planning, SQL builders, and backends."""

from __future__ import annotations

import itertools
import typing
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, cast

import pandas as pd
import pytest
from google.api_core.exceptions import NotFound
from google.cloud import bigquery as bq
from psycopg import sql as pg_sql

from airsql import modes, sql
from airsql.backends.bigquery import BigQueryBackend, _mode_fingerprint
from airsql.backends.duckdb import DuckDBBackend
from airsql.backends.postgres import PostgresBackend
from airsql.backends.trino import TrinoBackend, validate_trino_write_mode
from airsql.enums import PartitionType
from airsql.operators import SQLQueryOperator, SQLToTableOperator
from airsql.planner.fingerprint import PlanComponent, fingerprint_from_definition
from airsql.scd2 import (
    SCD2DuplicateKeyError,
    SCD2LateArrivalError,
    SCD2ValidationError,
    build_bigquery_scd2_script,
    build_postgres_scd2_statements,
    resolve_scd2_columns,
    translate_bigquery_scd2_error,
)
from airsql.table import Table
from tests.conftest import (
    FakeBigQueryHook,
    FakeBQClient,
    FakeBQJob,
    FakePGConn,
    FakePostgresHook,
    task_context,
)

if TYPE_CHECKING:
    from airsql._recovery import JobCheckpoint


def _assert_in_memory_scd2_invariants(
    rows: list[dict[str, Any]],
    key_cols: tuple[str, ...],
    *,
    valid_from_col: str = 'valid_from',
    valid_to_col: str = 'valid_to',
    is_current_col: str | None = 'is_current',
    open_valid_to: datetime | None = None,
) -> None:
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        vf = row[valid_from_col]
        vt = row[valid_to_col]
        if vt is not None and vf >= vt:
            raise AssertionError(f'Inverted or empty interval: [{vf}, {vt})')
        grouped.setdefault(tuple(row[k] for k in key_cols), []).append(row)

    for key, versions in grouped.items():
        current_count = sum(
            1
            for v in versions
            if (
                bool(v[is_current_col])
                if is_current_col is not None
                else v[valid_to_col] == open_valid_to
            )
        )
        assert current_count == 1, (
            f'Expected 1 current row for key {key}, got {current_count}'
        )
        ordered = sorted(versions, key=lambda v: v[valid_from_col])
        for prev, curr in itertools.pairwise(ordered):
            prev_end = prev[valid_to_col]
            if prev_end is None or prev_end > curr[valid_from_col]:
                raise AssertionError(
                    f'Overlapping intervals for key {key}: '
                    f'[{prev[valid_from_col]}, {prev_end}) and '
                    f'[{curr[valid_from_col]}, {curr[valid_to_col]})'
                )


class _DictCheckpointStore:
    """In-memory TaskStateCheckpointStore replacement for unit tests."""

    def __init__(self, initial: dict[str, JobCheckpoint] | None = None) -> None:
        self.data: dict[str, JobCheckpoint] = dict(initial or {})
        self.is_active = True

    def load(self, phase_key: str) -> JobCheckpoint | None:
        return self.data.get(phase_key)

    def save(self, checkpoint: JobCheckpoint) -> None:
        self.data[checkpoint.phase_key] = checkpoint


def _pg_target(name: str = 'public.dim_customer') -> Table:
    return Table(conn_id='postgres_conn', table_name=name)


def _bq_target(
    name: str = 'analytics.dim_customer',
    *,
    project: str = 'test-project',
    partition_by: str | None = None,
    partition_type: PartitionType | None = None,
    cluster_by: list[str] | None = None,
) -> Table:
    return Table(
        conn_id='bigquery_conn',
        table_name=name,
        project=project,
        partition_by=partition_by,
        partition_type=partition_type,
        cluster_by=cluster_by or [],
    )


def _make_pg_backend(
    monkeypatch: pytest.MonkeyPatch, conn: FakePGConn
) -> PostgresBackend:
    bk = PostgresBackend(conn_id='postgres_conn')
    monkeypatch.setattr(
        bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
    )
    return bk


def _make_bq_backend(
    monkeypatch: pytest.MonkeyPatch, client: FakeBQClient
) -> BigQueryBackend:
    bk = BigQueryBackend(conn_id='bigquery_conn')
    hook = FakeBigQueryHook('bigquery_conn', client=client)
    monkeypatch.setattr(bk, '_get_hook', lambda: hook)
    return bk


class _DurableFakeBQClient(FakeBQClient):
    """FakeBQClient extension supporting get_job() and job_id for durable tests."""

    def query(
        self,
        sql: str,
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
        job_id: str | None = None,
    ) -> FakeBQJob:
        _ = job_id
        return super().query(
            sql, job_config=job_config, location=location, project=project
        )

    def get_job(
        self,
        job_id: str,
        project: str | None = None,
        location: str | None = None,
    ) -> FakeBQJob:
        _ = (project, location)
        raise NotFound(f'Job {job_id} not found')


def _match_pg_count(sql_text: str, count_map: dict[str, int]) -> int:
    for needle, val in count_map.items():
        if needle in sql_text:
            return val
    return 0


def _match_pg_rowcount(sql_text: str, rc_map: dict[str, int]) -> int:
    for needle, rc in rc_map.items():
        if needle in sql_text:
            return rc
    return 0


def _pg_query_handler(
    *,
    raw_meta: list[tuple[str, str]],
    target_exists: bool = False,
    target_schema: list[tuple[str, str]] | None = None,
    counts: dict[str, int] | None = None,
    rowcounts: dict[str, int] | None = None,
    fail_on: str | None = None,
    fail_exc: Exception | None = None,
) -> Any:
    count_map = counts or {}
    rc_map = rowcounts or {}

    def _handle(sql_text: str, _params: Any) -> dict[str, Any]:
        if fail_on and fail_on in sql_text:
            raise fail_exc or RuntimeError(f'Injected failure on {fail_on}')
        if 'FROM pg_attribute a' in sql_text:
            return {'rows': raw_meta}
        if 'FROM information_schema.tables' in sql_text:
            return {'rows': [(target_exists,)]}
        if 'FROM information_schema.columns' in sql_text:
            return {'rows': target_schema or []}
        if 'SELECT COUNT(*)' in sql_text:
            return {'rows': [(_match_pg_count(sql_text, count_map),)]}
        return {'rows': [], 'rowcount': _match_pg_rowcount(sql_text, rc_map)}

    return _handle


class TestSCD2ModeValidation:
    def test_valid_single_and_composite_keys_normalize_to_tuple(self) -> None:
        single = modes.SCD2(
            business_keys=cast('Any', ['customer_id']),
            tracked_columns=cast('Any', ['name', 'tier']),
            deduplicate_order_by=cast('Any', ['updated_at', 'seq']),
        )
        assert single.business_keys == ('customer_id',)
        assert single.tracked_columns == ('name', 'tier')
        assert single.deduplicate_order_by == ('updated_at', 'seq')

        composite = modes.SCD2(business_keys=('tenant_id', 'customer_id'))
        assert composite.business_keys == ('tenant_id', 'customer_id')

        union_value = getattr(modes.WriteMode, '__value__', modes.WriteMode)
        assert modes.SCD2 in typing.get_args(union_value)

        with pytest.raises(FrozenInstanceError):
            cast('Any', single).valid_from_column = 'other_vf'

    def test_utc_timestamp_normalization(self) -> None:
        expected = '2026-03-01T10:00:00+00:00'
        plus_two = timezone(timedelta(hours=2))
        variants: list[datetime | str] = [
            datetime(2026, 3, 1, 10, 0, 0, tzinfo=UTC),
            datetime(2026, 3, 1, 12, 0, 0, tzinfo=plus_two),
            '2026-03-01T10:00:00Z',
            '2026-03-01T10:00:00z',
            '2026-03-01T12:00:00+02:00',
            '2026-03-01T05:00:00-05:00',
        ]
        for value in variants:
            m = modes.SCD2(
                business_keys=('id',),
                effective_at=value,
                open_valid_to='9999-12-31T23:59:59Z',
            )
            assert m.effective_at == expected
            assert m.open_valid_to == '9999-12-31T23:59:59+00:00'

    @pytest.mark.parametrize(
        'bad_ts',
        [
            datetime(2026, 3, 1, 10, 0, 0),  # noqa: DTZ001
            '2026-03-01T10:00:00',
            '2026-03-01T10:00:00zz',
            '2026-03-01T10:00:00ZZ',
            '   ',
            12345,
            True,
        ],
    )
    def test_rejects_invalid_timestamps(self, bad_ts: Any) -> None:
        with pytest.raises(ValueError):
            modes.SCD2(business_keys=('id',), effective_at=bad_ts)
        with pytest.raises(ValueError):
            modes.SCD2(business_keys=('id',), open_valid_to=bad_ts)

    @pytest.mark.parametrize(
        'kwargs',
        [
            {'business_keys': ()},
            {'business_keys': 'customer_id'},
            {'business_keys': ('id', 'id')},
            {'business_keys': ('id',), 'tracked_columns': ()},
            {'business_keys': ('id',), 'tracked_columns': 'name'},
            {'business_keys': ('id',), 'tracked_columns': ('name', 'name')},
            {'business_keys': ('id',), 'deduplicate_order_by': ()},
            {'business_keys': ('id',), 'deduplicate_order_by': 'updated_at'},
            {'business_keys': ('id',), 'deduplicate_order_by': ('ts', 'ts')},
            {'business_keys': (' id',)},
            {'business_keys': ('id\n',)},
            {'business_keys': ('id\x00',)},
            {'business_keys': ('id\x7f',)},
            {'business_keys': ('_airsql_scd2_eff_at',)},
            {'business_keys': ('id',), 'tracked_columns': ('_airsql_scd2_action',)},
            {'business_keys': ('id',), 'deduplicate_order_by': ('_airsql_scd2_rn',)},
            {'business_keys': ('id',), 'valid_from_column': '_airsql_scd2_op'},
            {
                'business_keys': ('id',),
                'valid_from_column': 'ts',
                'valid_to_column': 'ts',
            },
            {
                'business_keys': ('id',),
                'valid_from_column': 'flag',
                'is_current_column': 'flag',
            },
            {
                'business_keys': ('id',),
                'valid_to_column': 'flag',
                'is_current_column': 'flag',
            },
            {'business_keys': ('id',), 'valid_from_column': 'id'},
            {'business_keys': ('id',), 'tracked_columns': ('valid_to',)},
            {'business_keys': ('id',), 'tracked_columns': ('id',)},
            {
                'business_keys': ('id',),
                'effective_at': '2026-01-01T00:00:00Z',
                'effective_at_column': 'eff_ts',
            },
            {'business_keys': ('id',), 'effective_at_column': 'id'},
            {'business_keys': ('id',), 'effective_at_column': 'valid_to'},
            {'business_keys': ('id',), 'effective_at_column': 'is_current'},
            {
                'business_keys': ('id',),
                'tracked_columns': ('eff_ts',),
                'effective_at_column': 'eff_ts',
            },
            {'business_keys': ('id',), 'duplicate_key_policy': 'keep_first'},
            {'business_keys': ('id',), 'late_arrival_policy': 'overwrite'},
            {'business_keys': ('id',), 'duplicate_key_policy': 'deduplicate_latest'},
            {
                'business_keys': ('id',),
                'effective_at': '2026-06-01T00:00:00Z',
                'open_valid_to': '2026-06-01T00:00:00Z',
            },
            {
                'business_keys': ('id',),
                'effective_at': '2026-06-02T00:00:00Z',
                'open_valid_to': '2026-06-01T00:00:00Z',
            },
        ],
    )
    def test_rejects_invalid_configurations(self, kwargs: dict[str, Any]) -> None:
        with pytest.raises(ValueError):
            modes.SCD2(**kwargs)

    def test_effective_at_column_may_equal_valid_from_column(self) -> None:
        mode = modes.SCD2(
            business_keys=('id',),
            effective_at_column='valid_from',
            valid_from_column='valid_from',
        )
        assert mode.effective_at_column == mode.valid_from_column


class TestResolveSCD2Columns:
    def test_auto_and_explicit_tracked_columns_and_control_exclusion(self) -> None:
        auto_mode = modes.SCD2(
            business_keys=('id',),
            effective_at_column='eff_at',
            duplicate_key_policy='deduplicate_latest',
            deduplicate_order_by=('seq',),
        )
        auto_plan = resolve_scd2_columns(
            auto_mode, ['id', 'name', 'tier', 'eff_at', 'seq']
        )
        assert auto_plan.data_columns == ('id', 'name', 'tier')
        assert auto_plan.tracked_columns == ('name', 'tier')
        assert auto_plan.target_exists is False

        explicit_mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('name', 'seq'),
            effective_at_column='eff_at',
            duplicate_key_policy='deduplicate_latest',
            deduplicate_order_by=('seq',),
        )
        explicit_plan = resolve_scd2_columns(
            explicit_mode, ['id', 'name', 'extra', 'eff_at', 'seq']
        )
        assert explicit_plan.data_columns == ('id', 'name', 'extra', 'seq')
        assert explicit_plan.tracked_columns == ('name', 'seq')

    def test_effective_at_column_matching_valid_from_does_not_duplicate(self) -> None:
        mode = modes.SCD2(
            business_keys=('id',),
            effective_at_column='valid_from',
            valid_from_column='valid_from',
        )
        plan = resolve_scd2_columns(mode, ['id', 'name', 'valid_from'])
        assert plan.data_columns == ('id', 'name')
        assert plan.all_target_columns == (
            'id',
            'name',
            'valid_from',
            'valid_to',
            'is_current',
        )
        assert len(set(plan.all_target_columns)) == len(plan.all_target_columns)

    def test_existing_target_with_surrogate_key_and_missing_control_cols(self) -> None:
        mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('name',),
            effective_at_column='eff_at',
            duplicate_key_policy='deduplicate_latest',
            deduplicate_order_by=('seq',),
        )
        plan = resolve_scd2_columns(
            mode,
            source_columns=['id', 'name', 'note', 'eff_at', 'seq'],
            target_columns=['sk', 'id', 'name', 'valid_from', 'valid_to', 'is_current'],
        )
        assert plan.target_exists is True
        assert plan.data_columns == ('id', 'name')
        assert plan.tracked_columns == ('name',)

    def test_existing_target_missing_required_columns_raises(self) -> None:
        mode = modes.SCD2(business_keys=('id',), tracked_columns=('name',))
        with pytest.raises(SCD2ValidationError, match='history'):
            resolve_scd2_columns(
                mode,
                source_columns=['id', 'name'],
                target_columns=['id', 'name', 'valid_from'],
            )
        with pytest.raises(SCD2ValidationError, match='required SCD2 column'):
            resolve_scd2_columns(
                mode,
                source_columns=['id', 'name'],
                target_columns=['id', 'valid_from', 'valid_to', 'is_current'],
            )

    @pytest.mark.parametrize(
        ('mode', 'src_cols'),
        [
            (modes.SCD2(business_keys=('id',)), []),
            (modes.SCD2(business_keys=('id',)), 'id'),
            (modes.SCD2(business_keys=('id',)), ['id', 'id', 'name']),
            (modes.SCD2(business_keys=('id',)), ['id', 'name', 'valid_to']),
            (modes.SCD2(business_keys=('id',)), ['id', 'name', 'is_current']),
            (modes.SCD2(business_keys=('id',)), ['id', 'name', 'valid_from']),
            (modes.SCD2(business_keys=('id',)), ['id', 'name', '_airsql_scd2_rn']),
            (modes.SCD2(business_keys=('id',)), ['id']),
            (
                modes.SCD2(business_keys=('id',), effective_at_column='eff_at'),
                ['id', 'eff_at'],
            ),
        ],
    )
    def test_invalid_source_columns_raise_validation_error(
        self, mode: modes.SCD2, src_cols: Any
    ) -> None:
        with pytest.raises(SCD2ValidationError):
            resolve_scd2_columns(mode, src_cols)

    def test_default_effective_at_checked_against_open_valid_to(self) -> None:
        mode = modes.SCD2(
            business_keys=('id',),
            open_valid_to='2026-01-01T00:00:00Z',
        )
        with pytest.raises(SCD2ValidationError, match='strictly earlier'):
            resolve_scd2_columns(
                mode,
                ['id', 'name'],
                default_effective_at=datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC),
            )


class TestPostgresSCD2:
    def test_initial_load_creates_table_and_notifies(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=False,
                rowcounts={'INSERT INTO': 3},
            )
        )
        bk = _make_pg_backend(monkeypatch, conn)
        created_calls = 0

        def _on_created() -> None:
            nonlocal created_calls
            created_calls += 1

        summary = bk.execute_sql_to_table(
            "SELECT 1 AS id, 'alice' AS name",
            _pg_target(),
            modes.SCD2(
                business_keys=('id',),
                effective_at='2026-01-01T00:00:00Z',
            ),
            on_table_created=_on_created,
        )
        sqls = [s for s, _ in conn.executed]
        assert any('CREATE TEMP TABLE' in s and 'ON COMMIT DROP' in s for s in sqls)
        assert any('FROM pg_attribute a' in s for s in sqls)
        assert any('SELECT COUNT(*)' in s and 'IS NULL' in s for s in sqls)
        assert any('HAVING COUNT(*) > 1' in s for s in sqls)
        create_sql = next(s for s in sqls if s.startswith('CREATE TABLE'))
        assert '"valid_from" TIMESTAMPTZ NOT NULL' in create_sql
        assert '"valid_to" TIMESTAMPTZ' in create_sql
        assert '"is_current" BOOLEAN NOT NULL' in create_sql
        assert any(s.startswith('INSERT INTO') for s in sqls)
        assert created_calls == 1
        assert conn.commits == 1
        assert conn.rollbacks == 0
        assert summary.rows_loaded == 3

    def test_incremental_load_locks_and_closes_before_insert(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=True,
                target_schema=[
                    ('id', 'integer'),
                    ('name', 'text'),
                    ('valid_from', 'timestamp with time zone'),
                    ('valid_to', 'timestamp with time zone'),
                    ('is_current', 'boolean'),
                ],
                rowcounts={'UPDATE ': 2, 'INSERT INTO': 3},
            )
        )
        bk = _make_pg_backend(monkeypatch, conn)
        created_calls = 0

        summary = bk.execute_sql_to_table(
            "SELECT 1 AS id, 'alice_v2' AS name",
            _pg_target(),
            modes.SCD2(
                business_keys=('id',),
                effective_at='2026-01-02T00:00:00Z',
            ),
            on_table_created=lambda: (_ for _ in ()).throw(
                AssertionError('must not fire')
            ),
        )
        sqls = [s for s, _ in conn.executed]
        lock_idx = next(
            i
            for i, s in enumerate(sqls)
            if 'LOCK TABLE' in s and 'IN SHARE ROW EXCLUSIVE MODE' in s
        )
        act_idx = next(i for i, s in enumerate(sqls) if 'IS DISTINCT FROM' in s)
        upd_idx = next(i for i, s in enumerate(sqls) if s.startswith('UPDATE '))
        ins_idx = next(i for i, s in enumerate(sqls) if s.startswith('INSERT INTO '))
        assert lock_idx < act_idx < upd_idx < ins_idx
        assert created_calls == 0
        assert conn.commits == 1
        assert summary.rows_loaded == 5

    def test_duplicate_key_error_rolls_back_and_dedup_emits_row_number(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        err_conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                counts={'HAVING COUNT(*) > 1': 1},
            )
        )
        with pytest.raises(SCD2DuplicateKeyError):
            _make_pg_backend(monkeypatch, err_conn).execute_sql_to_table(
                'SELECT id, name FROM src',
                _pg_target(),
                modes.SCD2(business_keys=('id',)),
            )
        assert err_conn.rollbacks == 1
        assert err_conn.commits == 0

        dedup_conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text'), ('seq', 'integer')],
                rowcounts={'INSERT INTO': 1},
            )
        )
        _make_pg_backend(monkeypatch, dedup_conn).execute_sql_to_table(
            'SELECT id, name, seq FROM src',
            _pg_target(),
            modes.SCD2(
                business_keys=('id',),
                duplicate_key_policy='deduplicate_latest',
                deduplicate_order_by=('seq',),
            ),
        )
        dedup_sqls = [s for s, _ in dedup_conn.executed]
        assert any(
            'ROW_NUMBER() OVER (PARTITION BY "r"."id" ORDER BY r."seq" DESC NULLS LAST)'
            in s
            for s in dedup_sqls
        )

    @pytest.mark.parametrize(
        ('counts', 'eff_col', 'open_to'),
        [
            ({'IS NULL': 1}, None, None),
            ({'"eff_at" IS NULL': 1}, 'eff_at', None),
            ({'>= CAST(': 1}, 'eff_at', '9999-12-31T23:59:59Z'),
        ],
    )
    def test_validation_guards_raise_and_roll_back(
        self,
        monkeypatch: pytest.MonkeyPatch,
        counts: dict[str, int],
        eff_col: str | None,
        open_to: str | None,
    ) -> None:
        raw_meta = [('id', 'integer'), ('name', 'text')]
        if eff_col is not None:
            raw_meta.append((eff_col, 'timestamptz'))
        conn = FakePGConn(
            query_handler=_pg_query_handler(raw_meta=raw_meta, counts=counts)
        )
        with pytest.raises(SCD2ValidationError):
            _make_pg_backend(monkeypatch, conn).execute_sql_to_table(
                'SELECT * FROM src',
                _pg_target(),
                modes.SCD2(
                    business_keys=('id',),
                    effective_at_column=eff_col,
                    open_valid_to=open_to,
                ),
            )
        assert conn.rollbacks == 1
        assert conn.commits == 0

    def test_late_arrival_error_and_ignore(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        schema = [
            ('id', 'integer'),
            ('name', 'text'),
            ('valid_from', 'timestamptz'),
            ('valid_to', 'timestamptz'),
            ('is_current', 'boolean'),
        ]
        err_conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=True,
                target_schema=schema,
                counts={'EXISTS (SELECT 1 FROM': 2},
            )
        )
        with pytest.raises(SCD2LateArrivalError):
            _make_pg_backend(monkeypatch, err_conn).execute_sql_to_table(
                'SELECT id, name FROM src',
                _pg_target(),
                modes.SCD2(business_keys=('id',), late_arrival_policy='error'),
            )
        assert err_conn.rollbacks == 1
        assert err_conn.commits == 0

        ign_conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=True,
                target_schema=schema,
            )
        )
        _make_pg_backend(monkeypatch, ign_conn).execute_sql_to_table(
            'SELECT id, name FROM src',
            _pg_target(),
            modes.SCD2(business_keys=('id',), late_arrival_policy='ignore'),
        )
        assert any(
            s.startswith('DELETE FROM "_airsql_scd2_stg_') and 'AS s WHERE' in s
            for s, _ in ign_conn.executed
        )

    def test_open_valid_to_sentinel_without_is_current_column(self) -> None:
        mode = modes.SCD2(
            business_keys=('id',),
            open_valid_to='9999-12-31T23:59:59Z',
            is_current_column=None,
            effective_at='2026-01-01T00:00:00Z',
        )
        init_plan = resolve_scd2_columns(mode, ['id', 'name'])
        init_stmts = build_postgres_scd2_statements(
            init_plan,
            pg_sql.Identifier('public', 'dim'),
            pg_sql.Identifier('_raw'),
            pg_sql.Identifier('_stg'),
            pg_sql.Identifier('_act'),
            source_sql='SELECT id, name FROM src',
        )
        assert ('valid_to', 'TIMESTAMPTZ NOT NULL') in init_stmts.create_target_col_defs
        assert all(
            name != 'is_current' for name, _ in init_stmts.create_target_col_defs
        )

        inc_plan = resolve_scd2_columns(
            mode, ['id', 'name'], ['id', 'name', 'valid_from', 'valid_to']
        )
        inc_stmts = build_postgres_scd2_statements(
            inc_plan,
            pg_sql.Identifier('public', 'dim'),
            pg_sql.Identifier('_raw'),
            pg_sql.Identifier('_stg'),
            pg_sql.Identifier('_act'),
            source_sql='SELECT id, name FROM src',
        )
        assert inc_stmts.check_late_arrival is not None
        late_sql = inc_stmts.check_late_arrival.as_string(None)
        assert 'IS NOT DISTINCT FROM CAST(' in late_sql
        assert 'IS DISTINCT FROM CAST(' in late_sql

    def test_mid_write_failure_rolls_back_cleanly(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=True,
                target_schema=[
                    ('id', 'integer'),
                    ('name', 'text'),
                    ('valid_from', 'timestamptz'),
                    ('valid_to', 'timestamptz'),
                    ('is_current', 'boolean'),
                ],
                fail_on='INSERT INTO',
                fail_exc=RuntimeError('constraint boom'),
            )
        )
        with pytest.raises(RuntimeError, match='constraint boom'):
            _make_pg_backend(monkeypatch, conn).execute_sql_to_table(
                'SELECT id, name FROM src',
                _pg_target(),
                modes.SCD2(business_keys=('id',)),
            )
        assert conn.rollbacks == 1
        assert conn.commits == 0

    def test_dry_run_and_write_dataframe_rejected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn()
        bk = _make_pg_backend(monkeypatch, conn)
        mode = modes.SCD2(business_keys=('id',))

        summary = bk.execute_sql_to_table(
            "SELECT 1 AS id, 'a' AS name",
            _pg_target(),
            mode,
            dry_run=True,
        )
        sqls = [s for s, _ in conn.executed]
        assert summary.dry_run is True
        assert 'SET LOCAL TRANSACTION READ ONLY' in sqls
        assert any(s.startswith('EXPLAIN ') for s in sqls)
        assert conn.rollbacks == 1
        assert conn.commits == 0

        with pytest.raises(TypeError, match='write_dataframe'):
            bk.write_dataframe(
                pd.DataFrame({'id': [1], 'name': ['a']}),
                _pg_target(),
                mode,
            )

    def test_sql_to_table_operator_dispatches_scd2_to_postgres(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        _ = conn_registry
        conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=False,
                rowcounts={'INSERT INTO': 2},
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, conn),
        )
        op = SQLToTableOperator(
            task_id='build_dim_customer',
            sql="SELECT 1 AS id, 'alice' AS name",
            output_table=_pg_target(),
            source_conn='postgres_conn',
            mode=modes.SCD2(
                business_keys=('id',),
                effective_at='2026-01-01T00:00:00Z',
            ),
        )
        with task_context() as ctx:
            op.execute(cast('Any', ctx))
        assert conn.commits == 1
        assert any(s.startswith('CREATE TABLE') for s, _ in conn.executed)

    @pytest.mark.parametrize('via', ['operator', 'decorator'])
    def test_sql_query_operator_and_decorator_dispatch_scd2_to_postgres(
        self,
        via: str,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        _ = conn_registry
        conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=False,
                rowcounts={'INSERT INTO': 2},
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, conn),
        )
        mode = modes.SCD2(
            business_keys=('id',),
            effective_at='2026-01-01T00:00:00Z',
        )
        target = _pg_target()
        ref_op = SQLToTableOperator(
            task_id='ref_dim_customer',
            sql="SELECT 1 AS id, 'alice' AS name",
            output_table=target,
            source_conn='postgres_conn',
            mode=mode,
        )

        def _build(*, dry_run: bool) -> Any:
            if via == 'operator':
                return SQLQueryOperator(
                    task_id=f'query_scd2_{dry_run}',
                    sql="SELECT 1 AS id, 'alice' AS name",
                    output_table=target,
                    source_conn='postgres_conn',
                    mode=mode,
                    dry_run_flag=dry_run,
                )

            @sql.query(
                output_table=target,
                source_conn='postgres_conn',
                mode=mode,
                dry_run=dry_run,
            )
            def build_dim() -> str:
                return "SELECT 1 AS id, 'alice' AS name"

            return cast('Any', build_dim()).operator

        op = _build(dry_run=False)
        assert fingerprint_from_definition(op.definition).component_digest(
            PlanComponent.WRITE_MODE
        ) == fingerprint_from_definition(ref_op.definition).component_digest(
            PlanComponent.WRITE_MODE
        )
        with task_context() as ctx:
            op.execute(cast('Any', ctx))
        assert conn.commits == 1
        assert any(s.startswith('CREATE TABLE') for s, _ in conn.executed)

        dry_conn = FakePGConn(
            query_handler=_pg_query_handler(
                raw_meta=[('id', 'integer'), ('name', 'text')],
                target_exists=False,
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, dry_conn),
        )
        dry_op = _build(dry_run=True)
        with task_context() as ctx:
            dry_op.execute(cast('Any', ctx))
        assert dry_conn.commits == 0


class TestBigQuerySCD2:
    def test_initial_load_script_guards_and_partition_cluster(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = FakeBQClient()
        client.query_handler = lambda sql, cfg, loc: (
            FakeBQJob(
                schema=[
                    bq.SchemaField('id', 'INT64'),
                    bq.SchemaField('name', 'STRING'),
                    bq.SchemaField('eff_at', 'STRING'),
                ]
            )
            if getattr(cfg, 'dry_run', False)
            else FakeBQJob(num_dml_affected_rows=4)
        )
        bk = _make_bq_backend(monkeypatch, client)
        created = 0

        def _on_created() -> None:
            nonlocal created
            created += 1

        bk.execute_sql_to_table(
            'SELECT id, name, eff_at FROM src',
            _bq_target(
                partition_by='valid_from',
                partition_type=PartitionType.DAY,
                cluster_by=['id'],
            ),
            modes.SCD2(
                business_keys=('id',),
                effective_at_column='eff_at',
            ),
            on_table_created=_on_created,
            durable=False,
        )
        script = client.queries[-1][0]
        assert 'BEGIN TRANSACTION' not in script
        assert 'AIRSQL_SCD2_VALIDATION_ERROR:' in script
        assert 'AIRSQL_SCD2_DUPLICATE_KEY_ERROR:' in script
        assert script.index('AIRSQL_SCD2_DUPLICATE_KEY_ERROR:') < script.index(
            'CREATE TABLE'
        )
        assert 'PARTITION BY DATE(`valid_from`)' in script
        assert 'CLUSTER BY `id`' in script
        assert 'CAST(NULL AS TIMESTAMP)' in script
        assert 'CAST(r.`eff_at` AS TIMESTAMP)' in script
        assert created == 1

    def test_existing_target_script_uses_transaction_and_merge_union_all(self) -> None:
        mode_err = modes.SCD2(
            business_keys=('id',),
            effective_at_column='eff_at',
            open_valid_to='9999-12-31T23:59:59Z',
            late_arrival_policy='error',
        )
        plan_err = resolve_scd2_columns(
            mode_err,
            ['id', 'name', 'eff_at'],
            ['id', 'name', 'valid_from', 'valid_to', 'is_current'],
        )
        script_err = build_bigquery_scd2_script(
            plan_err, 'proj.ds.dim', 'SELECT id, name, eff_at FROM src'
        )
        assert script_err.startswith('BEGIN\n  BEGIN TRANSACTION;')
        assert 'COMMIT TRANSACTION;' in script_err
        assert 'EXCEPTION WHEN ERROR THEN' in script_err
        assert 'ROLLBACK TRANSACTION;' in script_err
        assert 'RAISE;' in script_err
        assert 'END;' in script_err
        assert 'IS DISTINCT FROM' in script_err
        assert "'close' AS _airsql_scd2_op" in script_err
        assert 'UNION ALL' in script_err
        assert "'insert' AS _airsql_scd2_op" in script_err
        assert 'AIRSQL_SCD2_LATE_ARRIVAL_ERROR:' in script_err
        assert "TIMESTAMP('9999-12-31T23:59:59+00:00')" in script_err
        assert 'CAST(`eff_at` AS TIMESTAMP) >=' in script_err
        assert 'CAST(r.`eff_at` AS TIMESTAMP)' in script_err

        mode_ign = modes.SCD2(
            business_keys=('id',),
            effective_at='2026-01-02T00:00:00Z',
            late_arrival_policy='ignore',
        )
        plan_ign = resolve_scd2_columns(
            mode_ign,
            ['id', 'name'],
            ['id', 'name', 'valid_from', 'valid_to', 'is_current'],
        )
        script_ign = build_bigquery_scd2_script(
            plan_ign, 'proj.ds.dim', 'SELECT id, name FROM src'
        )
        assert 'DELETE FROM _airsql_scd2_stage AS s WHERE' in script_ign

    @pytest.mark.parametrize(
        ('msg', 'expected_cls'),
        [
            ('400 AIRSQL_SCD2_DUPLICATE_KEY_ERROR: dup keys', SCD2DuplicateKeyError),
            ('400 AIRSQL_SCD2_LATE_ARRIVAL_ERROR: late rows', SCD2LateArrivalError),
            ('400 AIRSQL_SCD2_VALIDATION_ERROR: null keys', SCD2ValidationError),
        ],
    )
    def test_error_translation_sync_and_durable_finalize(
        self,
        monkeypatch: pytest.MonkeyPatch,
        msg: str,
        expected_cls: type[Exception],
    ) -> None:
        translated = translate_bigquery_scd2_error(RuntimeError(msg))
        assert isinstance(translated, expected_cls)
        assert translate_bigquery_scd2_error(RuntimeError('unrelated')) is None

        client = _DurableFakeBQClient()
        client.query_handler = lambda sql, cfg, loc: (
            FakeBQJob(
                schema=[
                    bq.SchemaField('id', 'INT64'),
                    bq.SchemaField('name', 'STRING'),
                ]
            )
            if getattr(cfg, 'dry_run', False)
            else FakeBQJob(error=RuntimeError(msg))
        )
        bk = _make_bq_backend(monkeypatch, client)
        with pytest.raises(expected_cls):
            bk.execute_sql_to_table(
                'SELECT id, name FROM src',
                _bq_target(),
                modes.SCD2(business_keys=('id',)),
                durable=False,
            )

        store = _DictCheckpointStore()
        monkeypatch.setattr(
            'airsql.backends.bigquery.TaskStateCheckpointStore',
            lambda *a, **kw: store,
        )
        with task_context() as ctx:
            client.query_handler = lambda sql, cfg, loc: (
                FakeBQJob(
                    schema=[
                        bq.SchemaField('id', 'INT64'),
                        bq.SchemaField('name', 'STRING'),
                    ]
                )
                if getattr(cfg, 'dry_run', False)
                else FakeBQJob(error=RuntimeError(msg))
            )
            with pytest.raises(expected_cls):
                bk.execute_sql_to_table(
                    'SELECT id, name FROM src',
                    _bq_target(),
                    modes.SCD2(business_keys=('id',)),
                    context=ctx,
                    durable=True,
                )
        assert client.deleted_tables == []

    def test_durable_submission_marker_initial_vs_existing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = _DictCheckpointStore()
        monkeypatch.setattr(
            'airsql.backends.bigquery.TaskStateCheckpointStore',
            lambda *a, **kw: store,
        )
        client = _DurableFakeBQClient()
        target_id = 'test-project.analytics.dim_customer'

        def _query(sql: str, cfg: Any, loc: Any) -> FakeBQJob:
            if getattr(cfg, 'dry_run', False):
                return FakeBQJob(
                    schema=[
                        bq.SchemaField('id', 'INT64'),
                        bq.SchemaField('name', 'STRING'),
                    ]
                )
            if 'CREATE TABLE' in sql:
                client.tables[target_id] = bq.Table(
                    target_id,
                    schema=[
                        bq.SchemaField('id', 'INT64'),
                        bq.SchemaField('name', 'STRING'),
                        bq.SchemaField('valid_from', 'TIMESTAMP'),
                        bq.SchemaField('valid_to', 'TIMESTAMP'),
                        bq.SchemaField('is_current', 'BOOL'),
                    ],
                )
            return FakeBQJob(num_dml_affected_rows=2)

        client.query_handler = _query
        bk = _make_bq_backend(monkeypatch, client)
        created = 0

        def _on_created() -> None:
            nonlocal created
            created += 1

        with task_context() as ctx:
            bk.execute_sql_to_table(
                'SELECT id, name FROM src',
                _bq_target(),
                modes.SCD2(business_keys=('id',)),
                on_table_created=_on_created,
                context=ctx,
                durable=True,
            )
            assert created == 1
            assert client.deleted_tables == []
            saved = next(iter(store.data.values()))
            assert saved.metadata['claimed_table_created'] == '__scd2_script_created__'

            store.data.clear()
            handle_existing, _ = bk.submit_sql_to_table(
                'SELECT id, name FROM src',
                _bq_target(),
                modes.SCD2(business_keys=('id',)),
            )
            assert handle_existing.claimed_table_created is None

    def test_mode_fingerprint_dry_run_and_dataframe_rejection(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mode = modes.SCD2(
            business_keys=('tenant_id', 'customer_id'),
            tracked_columns=('name',),
            valid_from_column='vf',
            valid_to_column='vt',
            open_valid_to='9999-12-31T23:59:59Z',
            is_current_column='curr',
            effective_at_column='eff_at',
            duplicate_key_policy='deduplicate_latest',
            late_arrival_policy='ignore',
            deduplicate_order_by=('seq',),
        )
        fp = _mode_fingerprint(mode)
        assert fp == {
            'type': 'SCD2',
            'business_keys': ['tenant_id', 'customer_id'],
            'tracked_columns': ['name'],
            'valid_from_column': 'vf',
            'valid_to_column': 'vt',
            'open_valid_to': '9999-12-31T23:59:59+00:00',
            'is_current_column': 'curr',
            'effective_at': None,
            'effective_at_column': 'eff_at',
            'duplicate_key_policy': 'deduplicate_latest',
            'late_arrival_policy': 'ignore',
            'deduplicate_order_by': ['seq'],
        }

        client = FakeBQClient()
        client.query_handler = lambda sql, cfg, loc: FakeBQJob(
            schema=[bq.SchemaField('tenant_id', 'INT64')],
            total_bytes_processed=2048,
        )
        bk = _make_bq_backend(monkeypatch, client)
        with pytest.raises(SCD2ValidationError):
            bk.execute_sql_to_table(
                'SELECT tenant_id FROM src',
                _bq_target(),
                mode,
                dry_run=True,
            )

        with pytest.raises(TypeError, match='write_dataframe'):
            bk.write_dataframe(
                pd.DataFrame({'id': [1], 'name': ['a']}),
                _bq_target(),
                modes.SCD2(business_keys=('id',)),
            )
        with pytest.raises(TypeError, match='write_dataframe'):
            bk.submit_load_dataframe(
                pd.DataFrame({'id': [1], 'name': ['a']}),
                _bq_target(),
                modes.SCD2(business_keys=('id',)),
            )


class TestUnsupportedBackendsSCD2:
    def test_trino_fails_fast_without_opening_hook(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mode = modes.SCD2(business_keys=('id',))
        with pytest.raises(ValueError) as exc_info:
            validate_trino_write_mode(mode)
        msg = str(exc_info.value)
        for token in ('scd2', 'TrinoBackend', 'PostgresBackend', 'BigQueryBackend'):
            assert token in msg

        bk = TrinoBackend(conn_id='trino_conn')
        monkeypatch.setattr(
            bk,
            '_get_hook',
            lambda: (_ for _ in ()).throw(AssertionError('hook must not be opened')),
        )
        with pytest.raises(ValueError) as exc_info2:
            bk.execute_sql_to_table(
                'SELECT 1 AS id',
                Table(conn_id='trino_conn', table_name='cat.sch.dim'),
                mode,
                dry_run=True,
            )
        for token in ('scd2', 'TrinoBackend', 'PostgresBackend', 'BigQueryBackend'):
            assert token in str(exc_info2.value)

    def test_duckdb_rejects_scd2_for_sql_and_dataframe(self) -> None:
        bk = DuckDBBackend(conn_id='duckdb_conn')
        target = Table(conn_id='duckdb_conn', table_name='main.dim')
        mode = modes.SCD2(business_keys=('id',))

        with pytest.raises(ValueError) as sql_exc:
            bk.execute_sql_to_table('SELECT 1 AS id', target, mode)
        for token in ('scd2', 'DuckDBBackend', 'PostgresBackend', 'BigQueryBackend'):
            assert token in str(sql_exc.value)

        with pytest.raises(ValueError) as df_exc:
            bk.write_dataframe(pd.DataFrame({'id': [1], 'name': ['a']}), target, mode)
        for token in ('scd2', 'DuckDBBackend', 'PostgresBackend', 'BigQueryBackend'):
            assert token in str(df_exc.value)


class TestInMemorySCD2Invariants:
    def test_invariant_helper_accepts_valid_and_rejects_corrupt_histories(self) -> None:
        t0 = datetime(2026, 1, 1, tzinfo=UTC)
        t1 = datetime(2026, 1, 2, tzinfo=UTC)
        t2 = datetime(2026, 1, 3, tzinfo=UTC)
        valid = [
            {
                'id': 1,
                'name': 'a',
                'valid_from': t0,
                'valid_to': t1,
                'is_current': False,
            },
            {
                'id': 1,
                'name': 'b',
                'valid_from': t1,
                'valid_to': None,
                'is_current': True,
            },
            {
                'id': 2,
                'name': 'x',
                'valid_from': t0,
                'valid_to': None,
                'is_current': True,
            },
        ]
        _assert_in_memory_scd2_invariants(valid, ('id',))

        with pytest.raises(AssertionError, match='Inverted'):
            _assert_in_memory_scd2_invariants(
                [{'id': 1, 'valid_from': t1, 'valid_to': t1, 'is_current': True}],
                ('id',),
            )
        with pytest.raises(AssertionError, match='Overlapping'):
            _assert_in_memory_scd2_invariants(
                [
                    {'id': 1, 'valid_from': t0, 'valid_to': t2, 'is_current': False},
                    {'id': 1, 'valid_from': t1, 'valid_to': None, 'is_current': True},
                ],
                ('id',),
            )
        with pytest.raises(AssertionError, match='Expected 1 current row'):
            _assert_in_memory_scd2_invariants(
                [
                    {'id': 1, 'valid_from': t0, 'valid_to': t1, 'is_current': False},
                    {'id': 1, 'valid_from': t1, 'valid_to': t2, 'is_current': False},
                ],
                ('id',),
            )
        with pytest.raises(AssertionError, match='Expected 1 current row'):
            _assert_in_memory_scd2_invariants(
                [
                    {'id': 1, 'valid_from': t0, 'valid_to': None, 'is_current': True},
                    {'id': 1, 'valid_from': t1, 'valid_to': None, 'is_current': True},
                ],
                ('id',),
            )
