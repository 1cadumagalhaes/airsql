"""Comprehensive unit and integration tests for durable incremental cursors (#69)."""

from __future__ import annotations

import json
import logging
from datetime import UTC, date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowException, AirflowSkipException, TaskDeferred

from airsql import modes
from airsql.backends.bigquery import BigQueryBackend, BigQueryJobHandle
from airsql.backends.postgres import PostgresBackend
from airsql.cursors import (
    CURSOR_SCHEMA_VERSION,
    AirflowVariableCursorStore,
    BackfillRange,
    CursorCommitContext,
    CursorConcurrencyError,
    CursorConfigurationError,
    CursorConflictError,
    CursorError,
    CursorManager,
    CursorOwnership,
    CursorOwnershipError,
    CursorRecord,
    CursorSpec,
    CursorWindow,
    DuplicateCursorRunError,
    IncrementalCursor,
    InMemoryCursorStore,
    LateArrivalError,
    WatermarkObservation,
    compare_cursor_values,
    detect_backfill_range,
    normalize_cursor_value,
    reset_cursor,
    resolve_cursor_window,
)
from airsql.decorators import SQLDecorators
from airsql.operators import (
    SQLAppendOperator,
    SQLDeleteInsertOperator,
    SQLMergeOperator,
    SQLReplaceOperator,
)
from airsql.staging import StagedCheck, StagedValidationError
from airsql.table import Table
from airsql.transfers._predicates import lookback_where
from tests.conftest import FakeBigQueryHook, FakeBQClient, FakePGConn, FakePostgresHook

T0 = datetime(2026, 1, 10, 0, 0, tzinfo=UTC)
T1 = datetime(2026, 1, 10, 1, 0, tzinfo=UTC)
T2 = datetime(2026, 1, 10, 2, 0, tzinfo=UTC)
T3 = datetime(2026, 1, 10, 3, 0, tzinfo=UTC)


class _FakeClock:
    """Deterministic injectable UTC clock (never sleeps)."""

    def __init__(self, start: datetime = T0) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> datetime:
        self.now = self.now + delta
        return self.now


class _SpyCursorStore(InMemoryCursorStore):
    """InMemoryCursorStore subclass tracking read/CAS call counts."""

    def __init__(self) -> None:
        super().__init__()
        self.get_calls = 0
        self.cas_calls = 0

    def get(self, name: str) -> CursorRecord | None:
        self.get_calls += 1
        return super().get(name)

    def compare_and_swap(
        self,
        name: str,
        *,
        expected_version: int,
        record: CursorRecord,
    ) -> bool:
        self.cas_calls += 1
        return super().compare_and_swap(
            name, expected_version=expected_version, record=record
        )


def _make_spec(
    name: str = 'orders_cursor',
    column: str = 'updated_at',
    owner: str | CursorOwnership | None = None,
    **kwargs: Any,
) -> CursorSpec:
    eff_owner: str | CursorOwnership = (
        owner
        if owner is not None
        else CursorOwnership.for_task(
            dag_id='etl_dag', task_id='load_orders', target='public.orders'
        )
    )
    return CursorSpec(name=name, column=column, owner=eff_owner, **kwargs)


def _ts(dt: datetime) -> str:
    return str(normalize_cursor_value(dt, 'timestamp'))


def _make_airflow_ctx(
    *,
    dag_id: str = 'etl_dag',
    task_id: str = 'load_orders',
    run_id: str = 'scheduled__2026-01-10T00:00:00+00:00',
    try_number: int = 1,
    run_type: str = 'scheduled',
    data_interval_start: datetime | str | None = T0,
    data_interval_end: datetime | str | None = T1,
    **extra: Any,
) -> dict[str, Any]:
    dag_run = SimpleNamespace(
        run_id=run_id,
        run_type=SimpleNamespace(value=run_type),
        data_interval_start=data_interval_start,
        data_interval_end=data_interval_end,
    )
    ti = SimpleNamespace(
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        try_number=try_number,
        map_index=-1,
    )
    ctx: dict[str, Any] = {
        'dag_id': dag_id,
        'task_id': task_id,
        'run_id': run_id,
        'try_number': try_number,
        'ti': ti,
        'dag_run': dag_run,
        'data_interval_start': data_interval_start,
        'data_interval_end': data_interval_end,
        'ds': '2026-01-10',
        'ts': '2026-01-10T01:00:00+00:00',
        'params': {},
    }
    ctx.update(extra)
    return ctx


def _pg_table_handler(
    *,
    columns: list[tuple[str, str]] | None = None,
    rowcount: int = 5,
    extra_handler: Any = None,
) -> Any:
    cols = columns or [
        ('id', 'integer'),
        ('updated_at', 'timestamp with time zone'),
    ]

    def _handle(sql_text: str, params: Any) -> dict[str, Any]:
        if extra_handler is not None:
            override = extra_handler(sql_text, params)
            if override is not None:
                return override
        if 'information_schema.tables' in sql_text:
            return {'rows': [(True,)]}
        if 'information_schema.columns' in sql_text:
            return {'rows': cols}
        if 'FROM pg_attribute a' in sql_text:
            return {'rows': [(c, t, c == 'id', False, None) for c, t in cols]}
        return {'rows': [], 'rowcount': rowcount}

    return _handle


class _FakeAirflow3VariableClient:
    """Fake Airflow 3 Task SDK Variable client with optional write-race hook."""

    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.descriptions: dict[str, str | None] = {}
        self.calls: list[tuple[str, str]] = []
        self.on_after_set: Any = None

    def get(self, key: str, default: Any = None) -> Any:
        self.calls.append(('get', key))
        return self.data.get(key, default)

    def set(self, key: str, value: str, description: str | None = None) -> None:
        self.calls.append(('set', key))
        self.data[key] = value
        self.descriptions[key] = description
        if self.on_after_set is not None:
            self.on_after_set(key, value)

    def delete(self, key: str) -> None:
        self.calls.append(('delete', key))
        self.data.pop(key, None)
        self.descriptions.pop(key, None)


class _FakeLegacyVariableClient:
    """Fake legacy airflow.models.Variable client (default_var, no description)."""

    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.calls: list[tuple[str, str]] = []

    def get(self, key: str, default_var: Any = None) -> Any:
        self.calls.append(('get', key))
        return self.data.get(key, default_var)

    def set(self, key: str, value: str) -> None:
        self.calls.append(('set', key))
        self.data[key] = value

    def delete(self, key: str) -> None:
        self.calls.append(('delete', key))
        self.data.pop(key, None)


# ---------------------------------------------------------------------------
# 1. Ownership & validation
# ---------------------------------------------------------------------------


class TestCursorOwnershipAndValidation:
    """Canonical ownership, cross-scope rejection, schema drift, and secret safety."""

    def test_ownership_canonical_json_collision_resistance(self) -> None:
        a = CursorOwnership(owner_id='x|dag=y')
        b = CursorOwnership(owner_id='x', dag_id='y')
        assert a.canonical() != b.canonical()

        c = CursorOwnership(owner_id='{"dag_id":"y"}')
        d = CursorOwnership(dag_id='y')
        assert c.canonical() != d.canonical()

    def test_ownership_factories_coercion_and_validation(self) -> None:
        own = CursorOwnership.for_task(
            dag_id='d1', task_id='t1', target='public.orders'
        )
        assert own.dag_id == 'd1'
        assert own.task_id == 't1'
        assert own.target == 'public.orders'

        from_ctx = CursorOwnership.from_context(
            _make_airflow_ctx(dag_id='d2', task_id='t2'), target='public.events'
        )
        assert from_ctx == CursorOwnership(
            dag_id='d2', task_id='t2', target='public.events'
        )
        fallback = CursorOwnership.from_context(None, target='public.x')
        assert fallback == CursorOwnership(task_id='airsql', target='public.x')

        assert CursorOwnership.coerce(own) is own
        assert CursorOwnership.coerce('team_a') == CursorOwnership(owner_id='team_a')

        with pytest.raises(CursorConfigurationError):
            CursorOwnership()
        with pytest.raises(CursorConfigurationError):
            CursorOwnership(dag_id='   ', task_id='')
        with pytest.raises(CursorConfigurationError):
            CursorOwnership(owner_id='bad\nowner')
        with pytest.raises(CursorConfigurationError):
            CursorOwnership(owner_id='Bearer super-secret-token')
        with pytest.raises(CursorConfigurationError):
            CursorOwnership.coerce(cast('Any', 123))

    def test_cross_dag_and_cross_task_clobbering_raises_ownership_error(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec_a = _make_spec(
            owner=CursorOwnership.for_task(dag_id='dag_a', task_id='t1')
        )
        spec_other_dag = _make_spec(
            owner=CursorOwnership.for_task(dag_id='dag_b', task_id='t1')
        )
        spec_other_task = _make_spec(
            owner=CursorOwnership.for_task(dag_id='dag_a', task_id='t2')
        )

        s = mgr.begin_run(spec_a, run_id='r1')
        mgr.commit_run(s, observation=WatermarkObservation(max_value=T1, row_count=3))

        for bad_spec in (spec_other_dag, spec_other_task):
            with pytest.raises(CursorOwnershipError) as exc_info:
                mgr.begin_run(bad_spec, run_id='r2')
            assert exc_info.value.cursor_name == spec_a.name
            assert exc_info.value.expected_owner == bad_spec.canonical_owner
            assert exc_info.value.actual_owner == spec_a.canonical_owner

    def test_stored_schema_mismatch_raises_configuration_error(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec(column='updated_at', value_type='timestamp')
        s = mgr.begin_run(spec, run_id='r1')
        mgr.commit_run(s, observation=WatermarkObservation(max_value=T1, row_count=1))

        with pytest.raises(CursorConfigurationError, match='schema mismatch'):
            mgr.begin_run(_make_spec(column='modified_at', value_type='timestamp'))
        with pytest.raises(CursorConfigurationError, match='schema mismatch'):
            mgr.begin_run(_make_spec(column='updated_at', value_type='date'))

    @pytest.mark.parametrize(
        'bad_name',
        ['', ' leading', 'bad name', 'bad;name', '.leading', 'a' * 129, 'x$y'],
    )
    def test_invalid_cursor_names_rejected(self, bad_name: str) -> None:
        with pytest.raises(CursorConfigurationError):
            _make_spec(name=bad_name)

    @pytest.mark.parametrize(
        'bad_col',
        ['', '1col', 'col; DROP TABLE x', 'col--', 'col/*comment*/', "col'x", 'a.1'],
    )
    def test_sql_injection_column_names_rejected(self, bad_col: str) -> None:
        with pytest.raises(CursorConfigurationError):
            _make_spec(column=bad_col)

    @pytest.mark.parametrize('secret_key', ['password', 'api_token', 'client_secret'])
    def test_forbidden_metadata_keys_rejected(self, secret_key: str) -> None:
        with pytest.raises(CursorConfigurationError):
            WatermarkObservation(max_value=T1, metadata={secret_key: 'xyz'})
        with pytest.raises(CursorConfigurationError):
            CursorRecord(
                name='c1',
                owner=CursorOwnership(owner_id='o1').canonical(),
                column='updated_at',
                value_type='timestamp',
                metadata={secret_key: 'xyz'},
            )

    def test_credential_patterns_redacted_in_errors_and_rejected_in_values(
        self,
    ) -> None:
        err = CursorError('leak Bearer abc123def and postgres://user:pass@host/db')
        msg = str(err)
        assert 'abc123def' not in msg
        assert 'pass@host' not in msg

        with pytest.raises(CursorConfigurationError, match='credential'):
            WatermarkObservation(
                max_value=T1,
                metadata={'note': 'postgres://alice:s3cr3t@db.internal/app'},
            )
        with pytest.raises(CursorConfigurationError, match='credential'):
            normalize_cursor_value('Bearer top-secret-jwt', 'string')

    def test_corrupt_json_and_schema_payloads_fail_closed(self) -> None:
        client = _FakeAirflow3VariableClient()
        store = AirflowVariableCursorStore(variable_client=client)
        key = f'{store.prefix}:bad_json'

        client.data[key] = '{not valid json'
        with pytest.raises(CursorError, match='Corrupted JSON'):
            store.get('bad_json')

        client.data[key] = '[]'
        with pytest.raises(CursorConfigurationError, match='mapping'):
            store.get('bad_json')

        client.data[key] = '{"schema_version": 999, "name": "bad_json"}'
        with pytest.raises(CursorConfigurationError, match='schema_version'):
            store.get('bad_json')

        client.data[key] = f'{{"schema_version": {CURSOR_SCHEMA_VERSION}}}'
        with pytest.raises(CursorConfigurationError, match='Missing required'):
            store.get('bad_json')

        client.data[key] = cast('Any', 12345)
        with pytest.raises(CursorError, match='Corrupted payload type'):
            store.get('bad_json')


# ---------------------------------------------------------------------------
# 2. Value types, normalization, ordering & lookback
# ---------------------------------------------------------------------------


class TestValueTypesAndLookback:
    """Typed normalization, comparison, lookback subtraction, bootstrap & bounds."""

    def test_timestamp_normalization_comparison_and_rejections(self) -> None:
        assert normalize_cursor_value(T1, 'timestamp') == '2026-01-10T01:00:00Z'
        plus_two = datetime(2026, 1, 10, 3, 0, tzinfo=timezone(timedelta(hours=2)))
        assert normalize_cursor_value(plus_two, 'timestamp') == '2026-01-10T01:00:00Z'
        naive = datetime(2026, 1, 10, 1, 0)  # noqa: DTZ001
        assert normalize_cursor_value(naive, 'timestamp') == '2026-01-10T01:00:00Z'
        assert compare_cursor_values(plus_two, '2026-01-10T01:00:00Z', 'timestamp') == 0
        assert (
            compare_cursor_values(
                '2026-01-10T00:59:59Z', '2026-01-10T01:00:00Z', 'timestamp'
            )
            == -1
        )
        for bad in ('2026-01-10', True, 1700000000, date(2026, 1, 10)):
            with pytest.raises(CursorConfigurationError):
                normalize_cursor_value(cast('Any', bad), 'timestamp')

    def test_date_int_and_string_normalization_and_rejections(self) -> None:
        assert normalize_cursor_value(date(2026, 1, 10), 'date') == '2026-01-10'
        assert normalize_cursor_value('2026-01-10', 'date') == '2026-01-10'
        with pytest.raises(CursorConfigurationError):
            normalize_cursor_value(T1, 'date')

        assert normalize_cursor_value(42, 'int') == 42
        with pytest.raises(CursorConfigurationError):
            normalize_cursor_value(True, 'int')
        with pytest.raises(CursorConfigurationError):
            normalize_cursor_value(False, 'int')

        assert normalize_cursor_value('batch_001', 'string') == 'batch_001'
        for bad in (
            "a'b",
            'a"b',
            'a`b',
            'a;b',
            'a--b',
            'a/*b',
            'a\x00b',
            'a\nb',
            'a\rb',
            'a\x7fb',
            '   ',
        ):
            with pytest.raises(CursorConfigurationError):
                normalize_cursor_value(bad, 'string')

    def test_lookback_subtraction_and_validation(self) -> None:
        spec_ts = _make_spec(value_type='timestamp', lookback=timedelta(hours=2))
        rec_ts = CursorRecord(
            name=spec_ts.name,
            owner=spec_ts.canonical_owner,
            column=spec_ts.column,
            value_type='timestamp',
            value=_ts(T3),
        )
        win_ts = resolve_cursor_window(spec_ts, rec_ts)
        assert win_ts.lower_bound == '2026-01-10T01:00:00Z'
        assert win_ts.lookback_applied is True

        spec_date_int = _make_spec(
            column='ds', value_type='date', lookback=3, initial_value='2026-01-01'
        )
        rec_date = CursorRecord(
            name=spec_date_int.name,
            owner=spec_date_int.canonical_owner,
            column='ds',
            value_type='date',
            value='2026-01-10',
        )
        assert (
            resolve_cursor_window(spec_date_int, rec_date).lower_bound == '2026-01-07'
        )

        spec_date_td = _make_spec(
            column='ds', value_type='date', lookback=timedelta(days=2)
        )
        assert resolve_cursor_window(spec_date_td, rec_date).lower_bound == '2026-01-08'

        with pytest.raises(CursorConfigurationError, match='whole-day'):
            _make_spec(column='ds', value_type='date', lookback=timedelta(hours=12))

        spec_int = _make_spec(column='seq_id', value_type='int', lookback=10)
        rec_int = CursorRecord(
            name=spec_int.name,
            owner=spec_int.canonical_owner,
            column='seq_id',
            value_type='int',
            value=100,
        )
        assert resolve_cursor_window(spec_int, rec_int).lower_bound == 90

        with pytest.raises(CursorConfigurationError, match='string'):
            _make_spec(column='key', value_type='string', lookback=1)

    def test_bootstrap_unbounded_initial_and_lookback_floor_clamping(self) -> None:
        unbounded_spec = _make_spec(value_type='timestamp')
        win_unbounded = resolve_cursor_window(unbounded_spec, None)
        assert win_unbounded.is_initial is True
        assert win_unbounded.where('postgres') == '1 = 1'

        boot_spec = _make_spec(
            value_type='timestamp',
            initial_value=T1,
            lookback=timedelta(hours=5),
        )
        win_boot = resolve_cursor_window(boot_spec, None)
        assert win_boot.is_initial is True
        assert win_boot.where('postgres') == '"updated_at" >= \'2026-01-10T01:00:00Z\''

        rec = CursorRecord(
            name=boot_spec.name,
            owner=boot_spec.canonical_owner,
            column=boot_spec.column,
            value_type='timestamp',
            value=_ts(T2),
        )
        win_clamped = resolve_cursor_window(boot_spec, rec)
        assert win_clamped.lower_bound == '2026-01-10T01:00:00Z'
        assert win_clamped.lookback_applied is True

    def test_reversed_bounds_raise_configuration_error(self) -> None:
        spec = _make_spec(value_type='timestamp', initial_value=T2)
        with pytest.raises(CursorConfigurationError, match='precedes lower_bound'):
            resolve_cursor_window(spec, None, upper_bound=T1)

        rec = CursorRecord(
            name=spec.name,
            owner=spec.canonical_owner,
            column=spec.column,
            value_type='timestamp',
            value=_ts(T3),
        )
        with pytest.raises(CursorConfigurationError, match='precedes lower_bound'):
            resolve_cursor_window(spec, rec, upper_bound=T1)


# ---------------------------------------------------------------------------
# 3. Ties & late arrivals
# ---------------------------------------------------------------------------


class TestTiesAndLateArrivals:
    """Inclusive, strict, and composite tie semantics plus late-arrival policies."""

    def test_inclusive_and_strict_tie_policies(self) -> None:
        inc_spec = _make_spec(tie_policy='inclusive')
        rec = CursorRecord(
            name=inc_spec.name,
            owner=inc_spec.canonical_owner,
            column=inc_spec.column,
            value_type='timestamp',
            value=_ts(T1),
        )
        assert (
            resolve_cursor_window(inc_spec, rec)
            .where('postgres')
            .startswith('"updated_at" >=')
        )

        inc_lb_spec = _make_spec(tie_policy='inclusive', lookback=timedelta(minutes=30))
        win_lb = resolve_cursor_window(inc_lb_spec, rec)
        assert win_lb.where('postgres') == '"updated_at" >= \'2026-01-10T00:30:00Z\''

        strict_spec = _make_spec(tie_policy='strict', initial_value=T0)
        assert (
            resolve_cursor_window(strict_spec, None).where('postgres')
            == '"updated_at" >= \'2026-01-10T00:00:00Z\''
        )
        assert (
            resolve_cursor_window(strict_spec, rec).where('postgres')
            == '"updated_at" > \'2026-01-10T01:00:00Z\''
        )
        with pytest.raises(CursorConfigurationError, match='strict'):
            _make_spec(tie_policy='strict', lookback=timedelta(minutes=5))

    def test_composite_tie_rendering_advancement_and_no_leak(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec(tie_policy='composite', tie_column='id')

        s1 = mgr.begin_run(spec, run_id='r1')
        assert s1.window.where('postgres') == '1 = 1'
        r1 = mgr.commit_run(
            s1,
            observation=WatermarkObservation(
                max_value=T1, max_tie_value=42, row_count=2
            ),
        )
        assert r1.advanced is True
        assert r1.new_tie_value == 42

        s2 = mgr.begin_run(spec, run_id='r2')
        assert s2.window.where('postgres') == (
            '("updated_at" > \'2026-01-10T01:00:00Z\' '
            'OR ("updated_at" = \'2026-01-10T01:00:00Z\' AND "id" > 42))'
        )
        assert s2.window.where('bigquery') == (
            "(`updated_at` > TIMESTAMP('2026-01-10T01:00:00Z') "
            "OR (`updated_at` = TIMESTAMP('2026-01-10T01:00:00Z') AND `id` > 42))"
        )
        # Non-advancing tie (42 -> 10)
        r2 = mgr.commit_run(
            s2,
            observation=WatermarkObservation(
                max_value=T1, max_tie_value=10, row_count=1
            ),
        )
        assert r2.advanced is False
        assert r2.new_tie_value == 42

        # Tie-only advance (42 -> 50)
        s3 = mgr.begin_run(spec, run_id='r3')
        r3 = mgr.commit_run(
            s3,
            observation=WatermarkObservation(
                max_value=T1, max_tie_value=50, row_count=1
            ),
        )
        assert r3.advanced is True
        assert r3.new_tie_value == 50

        rec = store.get(spec.name)
        assert rec is not None
        # No tie leak on backfill, lookback, initial, or duplicate replay
        bf_win = resolve_cursor_window(
            spec, rec, backfill=BackfillRange(start=T0, end=T2)
        )
        assert 'AND "id" >' not in bf_win.where('postgres')
        init_win = resolve_cursor_window(
            _make_spec(tie_policy='composite', tie_column='id', initial_value=T0), None
        )
        assert 'AND "id" >' not in init_win.where('postgres')
        dup_win = resolve_cursor_window(spec, rec, duplicate_retry=True)
        assert 'AND "id" >' not in dup_win.where('postgres')
        # Direct CursorWindow with lookback_applied=True must also not leak tie predicate
        lb_win = CursorWindow(
            cursor_name=spec.name,
            column='updated_at',
            value_type='timestamp',
            lower_bound='2026-01-10T00:00:00Z',
            upper_bound=None,
            previous_value='2026-01-10T01:00:00Z',
            previous_tie_value=50,
            tie_policy='composite',
            tie_column='id',
            lookback_applied=True,
        )
        assert 'AND "id" >' not in lb_win.where('postgres')

    def test_late_arrival_policies_and_no_regression(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        clock = _FakeClock(T0)
        for policy in ('reprocess_window', 'warn', 'ignore', 'fail'):
            store = InMemoryCursorStore()
            mgr = CursorManager(store=store, clock=clock)
            spec = _make_spec(
                name=f'late_{policy}',
                lookback=timedelta(hours=1),
                max_lateness=timedelta(hours=1),
                late_arrival_policy=policy,
            )
            s1 = mgr.begin_run(spec, run_id='seed')
            mgr.commit_run(
                s1, observation=WatermarkObservation(max_value=T3, row_count=5)
            )

            # Within lookback/max_lateness: no late arrival
            s_ok = mgr.begin_run(spec, run_id='within')
            r_ok = mgr.commit_run(
                s_ok,
                observation=WatermarkObservation(
                    min_value=T2, max_value=T2, row_count=1
                ),
            )
            assert r_ok.late_arrival_detected is False
            assert r_ok.advanced is False
            assert r_ok.new_value == '2026-01-10T03:00:00Z'

            # Beyond boundary (T0 < T3 - 1h = T2)
            caplog.clear()
            s_late = mgr.begin_run(spec, run_id='late')
            with caplog.at_level(logging.WARNING, logger='airsql.cursors'):
                if policy == 'fail':
                    with pytest.raises(LateArrivalError) as exc_info:
                        mgr.commit_run(
                            s_late,
                            observation=WatermarkObservation(
                                min_value=T0, max_value=T1, row_count=1
                            ),
                        )
                    assert exc_info.value.observed_value == '2026-01-10T00:00:00Z'
                    assert exc_info.value.boundary_value == '2026-01-10T02:00:00Z'
                    rec_after = store.get(spec.name)
                    assert rec_after is not None
                    assert rec_after.active_lease is None
                    assert rec_after.value == '2026-01-10T03:00:00Z'
                else:
                    res = mgr.commit_run(
                        s_late,
                        observation=WatermarkObservation(
                            min_value=T0, max_value=T1, row_count=1
                        ),
                    )
                    assert res.late_arrival_detected is True
                    assert res.advanced is False
                    assert res.new_value == '2026-01-10T03:00:00Z'
                    if policy == 'ignore':
                        assert caplog.records == []
                    else:
                        assert any('Late arrival' in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# 4. Concurrency, leases, CAS fencing & duplicate retries
# ---------------------------------------------------------------------------


class TestConcurrencyFencingAndRetries:
    """Lease exclusivity, TTL takeover fencing, retry reclaim, dupes & stores."""

    def test_overlapping_run_rejected_with_holder_metadata(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec(lease_ttl=timedelta(minutes=30))

        s_a = mgr.begin_run(spec, run_id='run_a', attempt_id='att_a')
        with pytest.raises(CursorConcurrencyError) as exc_info:
            mgr.begin_run(spec, run_id='run_b', attempt_id='att_b')
        assert exc_info.value.cursor_name == spec.name
        assert exc_info.value.holder_run_id == 'run_a'
        assert exc_info.value.holder_attempt_id == 'att_a'
        assert exc_info.value.expires_at == '2026-01-10T00:30:00Z'
        mgr.abort_run(s_a)

    def test_lease_expiry_takeover_fences_zombie_commit(self) -> None:
        clock = _FakeClock(T0)
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=clock)
        spec = _make_spec(lease_ttl=timedelta(minutes=15))

        s_a = mgr.begin_run(spec, run_id='run_a')
        clock.advance(timedelta(minutes=16))
        s_b = mgr.begin_run(spec, run_id='run_b')
        assert s_b.fencing_token > s_a.fencing_token

        with pytest.raises(CursorConflictError):
            mgr.commit_run(
                s_a, observation=WatermarkObservation(max_value=T1, row_count=1)
            )

        r_b = mgr.commit_run(
            s_b, observation=WatermarkObservation(max_value=T2, row_count=2)
        )
        assert r_b.new_value == '2026-01-10T02:00:00Z'

    def test_same_run_retry_reclaims_unexpired_lease_and_fences_old_try(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec(lease_ttl=timedelta(hours=1))

        s_try1 = mgr.begin_run(spec, run_id='r1', try_number=1)
        with pytest.raises(CursorConcurrencyError):
            mgr.begin_run(spec, run_id='r1', try_number=1)

        s_try2 = mgr.begin_run(spec, run_id='r1', try_number=2)
        assert s_try2.fencing_token > s_try1.fencing_token

        with pytest.raises(CursorConflictError):
            mgr.commit_run(
                s_try1, observation=WatermarkObservation(max_value=T3, row_count=1)
            )
        r2 = mgr.commit_run(
            s_try2, observation=WatermarkObservation(max_value=T1, row_count=4)
        )
        assert r2.advanced is True
        assert r2.new_value == '2026-01-10T01:00:00Z'

    def test_duplicate_retry_policies_replay_noop_and_fail(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))

        # replay_window (with composite tie to assert no > tie leak)
        spec_replay = _make_spec(
            name='c_replay',
            tie_policy='composite',
            tie_column='id',
            duplicate_retry_policy='replay_window',
            initial_value=T0,
        )
        s1 = mgr.begin_run(spec_replay, run_id='r1', upper_bound=T1)
        mgr.commit_run(
            s1,
            observation=WatermarkObservation(
                max_value=T1, max_tie_value=9, row_count=3
            ),
        )
        s_dup = mgr.begin_run(spec_replay, run_id='r1', upper_bound=T2)
        assert s_dup.window.is_duplicate_retry is True
        assert s_dup.window.lower_bound == '2026-01-10T00:00:00Z'
        assert s_dup.window.upper_bound == '2026-01-10T01:00:00Z'
        assert 'AND "id" >' not in s_dup.window.where('postgres')
        # Overlapping forward run blocked during replay lease
        with pytest.raises(CursorConcurrencyError):
            mgr.begin_run(spec_replay, run_id='r2', upper_bound=T2)
        r_dup = mgr.commit_run(
            s_dup,
            observation=WatermarkObservation(
                max_value=T3, max_tie_value=99, row_count=3
            ),
        )
        assert r_dup.advanced is False
        assert r_dup.duplicate_retry is True
        assert r_dup.new_value == '2026-01-10T01:00:00Z'
        assert r_dup.new_tie_value == 9

        # noop
        spec_noop = _make_spec(name='c_noop', duplicate_retry_policy='noop')
        sn1 = mgr.begin_run(spec_noop, run_id='r1')
        mgr.commit_run(sn1, observation=WatermarkObservation(max_value=T1, row_count=1))
        sn_dup = mgr.begin_run(spec_noop, run_id='r1')
        assert sn_dup.fencing_token == 0
        rec_noop = store.get('c_noop')
        assert rec_noop is not None
        assert rec_noop.active_lease is None
        rn_dup = mgr.commit_run(sn_dup)
        assert rn_dup.skipped_write is True
        assert rn_dup.duplicate_retry is True
        assert rn_dup.advanced is False

        # fail
        spec_fail = _make_spec(name='c_fail', duplicate_retry_policy='fail')
        sf1 = mgr.begin_run(spec_fail, run_id='r1')
        mgr.commit_run(sf1, observation=WatermarkObservation(max_value=T1, row_count=1))
        with pytest.raises(DuplicateCursorRunError) as exc_info:
            mgr.begin_run(spec_fail, run_id='r1')
        assert exc_info.value.cursor_name == 'c_fail'
        assert exc_info.value.run_id == 'r1'

    def test_local_sequential_runs_generate_unique_run_ids(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec(duplicate_retry_policy='fail')

        for ctx, ts in ((None, T1), ({}, T2)):
            with mgr.open_run(spec, context=ctx) as sess:
                res = mgr.commit_run(
                    sess, observation=WatermarkObservation(max_value=ts, row_count=1)
                )
                assert res.advanced is True
        final_rec = store.get(spec.name)
        assert final_rec is not None
        assert final_rec.value == '2026-01-10T02:00:00Z'

    def test_in_memory_store_cas_race(self) -> None:
        store = InMemoryCursorStore()
        owner = CursorOwnership(owner_id='o1').canonical()
        rec1 = CursorRecord(
            name='c1', owner=owner, column='id', value_type='int', value=1, version=1
        )
        rec2 = CursorRecord(
            name='c1', owner=owner, column='id', value_type='int', value=2, version=1
        )
        assert store.compare_and_swap('c1', expected_version=0, record=rec1) is True
        assert store.compare_and_swap('c1', expected_version=0, record=rec2) is False
        stored = store.get('c1')
        assert stored is not None
        assert stored.value == 1

    def test_airflow_variable_cursor_store_clients_race_key_len_and_lazy_init(
        self,
    ) -> None:
        af3 = _FakeAirflow3VariableClient()
        store3 = AirflowVariableCursorStore(variable_client=af3)
        assert af3.calls == []  # zero I/O at __init__

        spec = _make_spec(name='af3_cursor')
        mgr3 = CursorManager(store=store3, clock=_FakeClock(T0))
        with mgr3.open_run(spec, run_id='r1') as s1:
            mgr3.commit_run(
                s1, observation=WatermarkObservation(max_value=T1, row_count=2)
            )
        assert any(op == 'set' for op, _ in af3.calls)
        assert store3.delete('af3_cursor') is True
        assert store3.delete('af3_cursor') is False

        legacy = _FakeLegacyVariableClient()
        store_legacy = AirflowVariableCursorStore(variable_client=legacy)
        mgr_legacy = CursorManager(store=store_legacy, clock=_FakeClock(T0))
        with mgr_legacy.open_run(spec, run_id='r1') as sl:
            mgr_legacy.commit_run(
                sl, observation=WatermarkObservation(max_value=T2, row_count=1)
            )
        rec_leg = store_legacy.get('af3_cursor')
        assert rec_leg is not None
        assert rec_leg.value == '2026-01-10T02:00:00Z'

        # Read-after-write mismatch detection
        racy = _FakeAirflow3VariableClient()
        racy_store = AirflowVariableCursorStore(variable_client=racy)
        winner = CursorRecord(
            name='race_c',
            owner=spec.canonical_owner,
            column='updated_at',
            value_type='timestamp',
            value=_ts(T3),
            version=1,
            fencing_token=99,
        )

        def _overwrite_after_set(key: str, _val: str) -> None:
            racy.data[key] = _dump_json(winner)

        racy.on_after_set = _overwrite_after_set
        mgr_racy = CursorManager(store=racy_store, clock=_FakeClock(T0))
        with pytest.raises(CursorConflictError):
            mgr_racy.begin_run(_make_spec(name='race_c'), run_id='loser')

        # Key length > 250 rejected
        long_store = AirflowVariableCursorStore(prefix='p' * 240, variable_client=af3)
        with pytest.raises(CursorConfigurationError, match='250'):
            long_store.get('cursor_name_too_long')


def _dump_json(record: CursorRecord) -> str:
    return json.dumps(record.to_dict(), sort_keys=True, separators=(',', ':'))


# ---------------------------------------------------------------------------
# 5. Failed writes, skipped tasks, dry runs & empty inputs
# ---------------------------------------------------------------------------


class TestFailureSkipDryRunEmpty:
    """Abort/release semantics on error, skip, dry run, and empty observations."""

    @pytest.mark.parametrize('exc_cls', [RuntimeError, AirflowSkipException, None])
    def test_open_run_releases_lease_on_error_skip_or_uncommitted_exit(
        self, exc_cls: type[BaseException] | None
    ) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec()

        if exc_cls is None:
            with mgr.open_run(spec, run_id='early'):
                pass
        else:
            with pytest.raises(exc_cls), mgr.open_run(spec, run_id='boom'):
                raise exc_cls('stop')

        rec = store.get(spec.name)
        assert rec is not None
        assert rec.active_lease is None
        assert rec.value is None

    def test_dry_run_performs_zero_cas_writes(self) -> None:
        store = _SpyCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec()
        with mgr.open_run(spec, run_id='seed') as s:
            mgr.commit_run(
                s, observation=WatermarkObservation(max_value=T1, row_count=1)
            )
        before = store.get(spec.name)
        cas_before = store.cas_calls

        with mgr.open_run(spec, run_id='dry1', dry_run=True) as sd:
            res = mgr.commit_run(
                sd, observation=WatermarkObservation(max_value=T3, row_count=99)
            )
        assert res.is_dry_run is True
        assert res.advanced is False
        assert store.cas_calls == cas_before
        assert store.get(spec.name) == before

    def test_empty_input_policies(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))

        # Default advance_on_empty=False preserves last_run_id & last_window_*
        spec_hold = _make_spec(name='c_hold', advance_on_empty=False)
        with mgr.open_run(spec_hold, run_id='r1', upper_bound=T1) as s1:
            mgr.commit_run(
                s1, observation=WatermarkObservation(max_value=T1, row_count=3)
            )
        for run_id, obs in (
            ('e1', WatermarkObservation(max_value=T3, row_count=0)),
            ('e2', None),
            ('e3', WatermarkObservation(max_value=None, row_count=5)),
        ):
            with mgr.open_run(spec_hold, run_id=run_id, upper_bound=T2) as se:
                res = mgr.commit_run(se, observation=obs)
            assert res.advanced is False
            assert res.reason == 'empty_input'
        rec_hold = store.get('c_hold')
        assert rec_hold is not None
        assert rec_hold.value == '2026-01-10T01:00:00Z'
        assert rec_hold.last_run_id == 'r1'
        assert rec_hold.last_window_upper == '2026-01-10T01:00:00Z'
        assert rec_hold.active_lease is None

        # advance_on_empty=True WITH upper_bound
        spec_adv = _make_spec(name='c_adv', advance_on_empty=True)
        with mgr.open_run(spec_adv, run_id='r1', upper_bound=T2) as sa:
            ra = mgr.commit_run(sa, observation=WatermarkObservation(row_count=0))
        assert ra.advanced is True
        assert ra.new_value == '2026-01-10T02:00:00Z'
        assert ra.reason == 'empty_advanced_to_upper'

        # advance_on_empty=True WITHOUT upper_bound
        with mgr.open_run(spec_adv, run_id='r2', upper_bound=None) as sa2:
            ra2 = mgr.commit_run(sa2, observation=WatermarkObservation(row_count=0))
        assert ra2.advanced is False
        assert ra2.reason == 'empty_input_no_upper_bound'


# ---------------------------------------------------------------------------
# 6. Isolated backfills & explicit reset
# ---------------------------------------------------------------------------


class TestBackfillsAndReset:
    """Isolated BackfillRange, Airflow backfill detection, and anti-ABA reset."""

    def test_explicit_backfill_runs_during_active_lease_without_mutation(self) -> None:
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=_FakeClock(T0))
        spec = _make_spec(tie_policy='composite', tie_column='id')

        with mgr.open_run(spec, run_id='seed') as s0:
            mgr.commit_run(
                s0,
                observation=WatermarkObservation(
                    max_value=T2, max_tie_value=7, row_count=4
                ),
            )
        fwd = mgr.begin_run(spec, run_id='fwd_active')
        snapshot_before = store.snapshot()[spec.name]

        with mgr.open_run(
            spec,
            run_id='bf_1',
            backfill=BackfillRange(start=T0, end=T1),
        ) as sbf:
            assert sbf.is_backfill is True
            assert sbf.window.is_backfill is True
            rbf = mgr.commit_run(
                sbf,
                observation=WatermarkObservation(
                    max_value=T3, max_tie_value=99, row_count=10
                ),
            )
        assert rbf.is_backfill is True
        assert rbf.advanced is False
        assert store.snapshot()[spec.name] == snapshot_before
        mgr.abort_run(fwd)

    def test_detect_backfill_range_and_fail_closed_cases(self) -> None:
        ctx_ts = _make_airflow_ctx(
            run_type='backfill',
            run_id='manual_override',
            data_interval_start=T0,
            data_interval_end=T1,
        )
        bf_ts = detect_backfill_range(ctx_ts, value_type='timestamp')
        assert bf_ts == BackfillRange(start=T0, end=T1)

        ctx_date = _make_airflow_ctx(
            run_type='scheduled',
            run_id='backfill__2026-01-10T00:00:00+00:00',
            data_interval_start=T0,
            data_interval_end=T2,
        )
        bf_date = detect_backfill_range(ctx_date, value_type='date')
        assert bf_date == BackfillRange(start=date(2026, 1, 10), end=date(2026, 1, 10))

        # Non-backfill returns None
        assert (
            detect_backfill_range(_make_airflow_ctx(), value_type='timestamp') is None
        )

        # Missing start or end fails closed
        with pytest.raises(CursorConfigurationError, match='data_interval_start'):
            detect_backfill_range(
                _make_airflow_ctx(run_type='backfill', data_interval_start=None),
                value_type='timestamp',
            )
        with pytest.raises(CursorConfigurationError, match='data_interval_end'):
            detect_backfill_range(
                _make_airflow_ctx(run_type='backfill', data_interval_end=None),
                value_type='timestamp',
            )
        # Reversed fails closed
        with pytest.raises(CursorConfigurationError, match='precedes'):
            detect_backfill_range(
                _make_airflow_ctx(
                    run_type='backfill',
                    data_interval_start=T2,
                    data_interval_end=T1,
                ),
                value_type='timestamp',
            )
        # int/string cursors fail closed without explicit BackfillRange
        for vtype in ('int', 'string'):
            with pytest.raises(CursorConfigurationError, match='BackfillRange'):
                detect_backfill_range(ctx_ts, value_type=vtype)

    def test_reset_cursor_anti_aba_ownership_lease_and_version(self) -> None:
        clock = _FakeClock(T0)
        store = InMemoryCursorStore()
        mgr = CursorManager(store=store, clock=clock)
        spec = _make_spec(tie_policy='composite', tie_column='id')
        other_spec = _make_spec(owner=CursorOwnership(owner_id='intruder'))

        with pytest.raises(CursorConfigurationError, match='reason'):
            reset_cursor(spec, store=store, reason='   ')

        s1 = mgr.begin_run(spec, run_id='r1')
        mgr.commit_run(
            s1,
            observation=WatermarkObservation(
                max_value=T2, max_tie_value=10, row_count=5
            ),
        )
        # Ownership check
        with pytest.raises(CursorOwnershipError):
            mgr.reset(other_spec, reason='bad owner')

        # Active lease check & anti-ABA force reset
        zombie = mgr.begin_run(spec, run_id='zombie')
        with pytest.raises(CursorConcurrencyError):
            mgr.reset(spec, reason='blocked by lease')

        rec_before = store.get(spec.name)
        assert rec_before is not None
        with pytest.raises(CursorConflictError):
            mgr.reset(
                spec,
                reason='stale version',
                force=True,
                expected_version=rec_before.version - 1,
            )

        reset_rec = mgr.reset(
            spec,
            to_value=T1,
            to_tie_value=3,
            reason='reseed password=secret-tok',
            force=True,
            expected_version=rec_before.version,
        )
        assert reset_rec.value == '2026-01-10T01:00:00Z'
        assert reset_rec.tie_value == 3
        assert reset_rec.version == rec_before.version + 1
        assert reset_rec.fencing_token > zombie.fencing_token
        assert reset_rec.reset_count == 1
        assert reset_rec.active_lease is None
        assert reset_rec.last_run_id is None
        assert reset_rec.last_reset_reason is not None
        assert 'secret-tok' not in reset_rec.last_reset_reason
        assert '[REDACTED]' in reset_rec.last_reset_reason

        # Zombie cannot commit after anti-ABA reset
        with pytest.raises(CursorConflictError):
            mgr.commit_run(
                zombie, observation=WatermarkObservation(max_value=T3, row_count=1)
            )

        # Reset to None (bootstrap)
        boot_rec = reset_cursor(spec, store=store, to_value=None, reason='full reload')
        assert boot_rec.value is None
        assert boot_rec.tie_value is None
        assert boot_rec.reset_count == 2


# ---------------------------------------------------------------------------
# 7. lookback_where compatibility & extension
# ---------------------------------------------------------------------------


class TestLookbackWhereCursors:
    """Stateless compatibility and cursor-aware lookback_where predicates."""

    def test_stateless_backwards_compatibility(self) -> None:
        assert lookback_where('ds', lookback_days=3, dialect='postgres') == (
            '"ds" >= (CURRENT_DATE - INTERVAL \'3 days\')'
        )
        assert (
            lookback_where(
                'ds', start_date='2026-01-01', end_date='2026-01-10', dialect='bigquery'
            )
            == "`ds` >= DATE('2026-01-01') AND `ds` <= DATE('2026-01-10')"
        )

    def test_cursor_window_record_and_spec_across_dialects_and_types(self) -> None:
        store = InMemoryCursorStore()
        owner = CursorOwnership(owner_id='o1').canonical()

        # Timestamp + composite
        rec_ts = CursorRecord(
            name='c_ts',
            owner=owner,
            column='updated_at',
            value_type='timestamp',
            value=_ts(T1),
            tie_column='id',
            tie_value=7,
            version=1,
        )
        assert lookback_where('updated_at', cursor=rec_ts, dialect='postgres') == (
            '("updated_at" > \'2026-01-10T01:00:00Z\' '
            'OR ("updated_at" = \'2026-01-10T01:00:00Z\' AND "id" > 7))'
        )
        assert lookback_where(
            'updated_at', cursor=rec_ts, end_date='{{ ts }}', dialect='bigquery'
        ) == (
            "(`updated_at` > TIMESTAMP('2026-01-10T01:00:00Z') "
            "OR (`updated_at` = TIMESTAMP('2026-01-10T01:00:00Z') AND `id` > 7)) "
            "AND `updated_at` <= TIMESTAMP('{{ ts }}')"
        )

        # Date + strict
        rec_date = CursorRecord(
            name='c_date',
            owner=owner,
            column='ds',
            value_type='date',
            value='2026-01-10',
            version=1,
        )
        assert (
            lookback_where('ds', cursor=rec_date, inclusive=False, dialect='postgres')
            == '"ds" > DATE \'2026-01-10\''
        )
        assert (
            lookback_where('ds', cursor=rec_date, inclusive=False, dialect='bigquery')
            == "`ds` > DATE('2026-01-10')"
        )

        # Int via CursorSpec + store
        spec_int = _make_spec(
            name='c_int', column='seq_id', owner='o1', value_type='int', lookback=2
        )
        store.compare_and_swap(
            'c_int',
            expected_version=0,
            record=CursorRecord(
                name='c_int',
                owner=spec_int.canonical_owner,
                column='seq_id',
                value_type='int',
                value=20,
                version=1,
            ),
        )
        assert (
            lookback_where('seq_id', cursor=spec_int, store=store, dialect='postgres')
            == '"seq_id" >= 18'
        )

        # String via CursorWindow (end_date accepts ISO dates/macros only)
        win_str = CursorWindow(
            cursor_name='c_str',
            column='batch_key',
            value_type='string',
            lower_bound='2026_01',
            upper_bound='2026_02',
        )
        assert (
            lookback_where('batch_key', cursor=win_str, dialect='postgres')
            == '"batch_key" >= \'2026_01\' AND "batch_key" <= \'2026_02\''
        )
        rec_str = CursorRecord(
            name='c_str',
            owner=owner,
            column='batch_key',
            value_type='string',
            value='2026_01',
            version=1,
        )
        with pytest.raises(ValueError, match='Invalid ISO date/timestamp'):
            lookback_where(
                'batch_key', cursor=rec_str, end_date='2026_02', dialect='postgres'
            )
        win_ts = resolve_cursor_window(
            _make_spec(value_type='timestamp', initial_value=T2), None
        )
        with pytest.raises(CursorConfigurationError, match='precedes lower_bound'):
            lookback_where('updated_at', cursor=win_ts, end_date='2026-01-10T01:00:00Z')
        assert (
            lookback_where(
                'updated_at',
                cursor=win_ts,
                end_date='2026-01-10T03:00:00+00:00',
                dialect='postgres',
            )
            == '"updated_at" >= \'2026-01-10T02:00:00Z\' '
            'AND "updated_at" <= \'2026-01-10T03:00:00Z\''
        )

    def test_cursor_validation_rejections(self) -> None:
        win = CursorWindow(
            cursor_name='c1',
            column='updated_at',
            value_type='timestamp',
            lower_bound='2026-01-10T00:00:00Z',
            upper_bound=None,
        )
        with pytest.raises(ValueError, match='mutually exclusive'):
            lookback_where('updated_at', cursor=win, start_date='2026-01-01')
        with pytest.raises(ValueError, match='pre-resolved CursorWindow'):
            lookback_where('updated_at', cursor=win, lookback_days=1)
        with pytest.raises(ValueError, match='does not match'):
            lookback_where('other_col', cursor=win)
        with pytest.raises(ValueError, match='require cursor'):
            lookback_where('updated_at', lookback_days=1, store=InMemoryCursorStore())
        with pytest.raises(ValueError, match='require cursor'):
            lookback_where('updated_at', lookback_days=1, tie_column='id')
        with pytest.raises(ValueError, match='require cursor'):
            lookback_where('updated_at', lookback_days=1, inclusive=False)
        bad_win = CursorWindow(
            cursor_name='c1',
            column='batch_key',
            value_type='string',
            lower_bound='safe',
            upper_bound=None,
        )
        object.__setattr__(bad_win, 'lower_bound', "evil' OR 1=1--")
        with pytest.raises(ValueError, match='Invalid string cursor literal'):
            lookback_where('batch_key', cursor=bad_win)
        with pytest.raises(ValueError, match='Invalid column identifier'):
            lookback_where('col;DROP', lookback_days=1)


# ---------------------------------------------------------------------------
# 8. Operator & decorator end-to-end integration
# ---------------------------------------------------------------------------


class TestOperatorAndDecoratorCursorIntegration:
    """End-to-end wiring tests across SQL operators, decorators, and deferrable BQ."""

    def test_merge_and_delete_insert_deferred_render_and_commit_after_write(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        store = _SpyCursorStore()
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        pg_conn = FakePGConn(query_handler=_pg_table_handler(rowcount=4))
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        spec = _make_spec(name='orders_merge', initial_value=T0)
        cursor = IncrementalCursor(
            spec=spec,
            store=store,
            upper_bound='{{ data_interval_end }}',
            watermark_strategy='upper_bound',
        )
        op = SQLMergeOperator(
            task_id='merge_orders',
            sql=(
                'SELECT id, updated_at FROM public.src '
                'WHERE {{ cursor_where }} /* {{ cursor_lower }}..{{ cursor_upper }} */'
            ),
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cursor,
        )
        ctx = _make_airflow_ctx(data_interval_start=T0, data_interval_end=T1)
        op.render_template_fields(ctx)
        assert store.get_calls == 0
        assert store.cas_calls == 0

        res = op.execute(cast('Any', ctx))
        assert res == str(dst)
        assert op.last_cursor_result is not None
        assert op.last_cursor_result.advanced is True
        assert op.last_cursor_result.new_value == '2026-01-10T01:00:00Z'
        assert isinstance(op.sql, str)
        assert '"updated_at" >= \'2026-01-10T00:00:00Z\'' in op.sql
        assert '"updated_at" <= \'2026-01-10T01:00:00Z\'' in op.sql

        di_spec = _make_spec(name='orders_di', initial_value=T0)
        di_op = SQLDeleteInsertOperator(
            task_id='di_orders',
            sql='SELECT id, updated_at FROM public.src WHERE {{ cursor_where }}',
            output_table=dst,
            delete_where='{{ cursor_where }}',
            source_conn='postgres_conn',
            cursor=IncrementalCursor(
                spec=di_spec,
                store=store,
                upper_bound='{{ data_interval_end }}',
                watermark_strategy='upper_bound',
            ),
        )
        di_op.render_template_fields(ctx)
        di_op.execute(cast('Any', ctx))
        assert di_op.last_cursor_result is not None
        assert di_op.last_cursor_result.new_value == '2026-01-10T01:00:00Z'
        assert '"updated_at" >=' in di_op.delete_where

    def test_append_emits_duplicate_risk_warning(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        _ = conn_registry
        store = InMemoryCursorStore()
        dst = Table(conn_id='postgres_conn', table_name='public.events')
        pg_conn = FakePGConn(query_handler=_pg_table_handler(rowcount=2))
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        op = SQLAppendOperator(
            task_id='append_events',
            sql='SELECT id, updated_at FROM public.src WHERE {{ cursor_where }}',
            output_table=dst,
            source_conn='postgres_conn',
            cursor=IncrementalCursor(
                spec=_make_spec(
                    name='events_app',
                    lookback=timedelta(hours=1),
                    tie_policy='inclusive',
                ),
                store=store,
                upper_bound=T1,
            ),
        )
        op.execute(cast('Any', _make_airflow_ctx()))
        out = capsys.readouterr().out
        assert 'duplicate rows' in out

    def test_failed_sql_write_releases_lease_and_next_retry_succeeds(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        store = InMemoryCursorStore()
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        attempts = {'n': 0}

        def _flaky_exec(*_args: Any, **_kwargs: Any) -> modes.OperationSummary:
            attempts['n'] += 1
            if attempts['n'] == 1:
                raise RuntimeError('transient db failure')
            return modes.OperationSummary(
                operation_type='merge',
                rows_extracted=3,
                rows_loaded=3,
                duration_seconds=0.01,
                format_used='sql',
            )

        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', _flaky_exec)
        spec = _make_spec(name='flaky_c', initial_value=T0)
        cursor = IncrementalCursor(spec=spec, store=store, upper_bound=T1)

        op1 = SQLMergeOperator(
            task_id='merge_flaky',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cursor,
        )
        with pytest.raises(RuntimeError, match='transient db failure'):
            op1.execute(cast('Any', _make_airflow_ctx(run_id='r1', try_number=1)))
        rec_after_fail = store.get('flaky_c')
        assert rec_after_fail is not None
        assert rec_after_fail.active_lease is None
        assert rec_after_fail.value is None

        op2 = SQLMergeOperator(
            task_id='merge_flaky',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cursor,
        )
        op2.execute(cast('Any', _make_airflow_ctx(run_id='r1', try_number=2)))
        rec_after_ok = store.get('flaky_c')
        assert rec_after_ok is not None
        assert rec_after_ok.value == '2026-01-10T01:00:00Z'

    def test_skip_in_decorated_callable_and_staged_validation_failure_release_lease(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        store = InMemoryCursorStore()
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        sql_dec = SQLDecorators()
        skip_spec = _make_spec(name='skip_c', initial_value=T0)

        with DAG('cursor_skip_dag', start_date=T0, schedule=None):

            @sql_dec.merge(
                output_table=dst,
                conflict_columns=['id'],
                source_conn='postgres_conn',
                cursor=skip_spec,
                cursor_store=store,
            )
            def skip_merge() -> str:
                raise AirflowSkipException('no work')

            op = cast('Any', skip_merge()).operator

        with pytest.raises(AirflowSkipException):
            op.execute(
                cast(
                    'Any',
                    _make_airflow_ctx(dag_id='cursor_skip_dag', task_id='skip_merge'),
                )
            )
        rec_skip = store.get('skip_c')
        assert rec_skip is not None
        assert rec_skip.active_lease is None
        assert rec_skip.value is None

        # Staged validation failure (pre-publish checks= and post_publish_checks=)
        pg_conn = FakePGConn(query_handler=_pg_table_handler())
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        for label, pre_checks, post_checks in (
            (
                'checks',
                [StagedCheck(name='pre_fail', sql='SELECT FALSE')],
                None,
            ),
            (
                'post_publish_checks',
                None,
                [
                    StagedCheck(
                        name='post_fail',
                        sql='SELECT FALSE',
                        phase='post_publish',
                    )
                ],
            ),
        ):
            stg_spec = _make_spec(name=f'stg_{label}', initial_value=T0)

            def _raise_staged(_lbl: str = label, **_k: Any) -> Any:
                raise StagedValidationError(f'{_lbl} failed')

            monkeypatch.setattr(
                'airsql.operators.execute_staged_replace', _raise_staged
            )
            stg_op = SQLReplaceOperator(
                task_id=f'stg_{label}',
                sql='SELECT 1 WHERE {{ cursor_where }}',
                output_table=dst,
                source_conn='postgres_conn',
                cursor=IncrementalCursor(spec=stg_spec, store=store, upper_bound=T1),
                checks=pre_checks,
                post_publish_checks=post_checks,
            )
            with pytest.raises(StagedValidationError):
                stg_op.execute(cast('Any', _make_airflow_ctx(task_id=f'stg_{label}')))
            rec_stg = store.get(f'stg_{label}')
            assert rec_stg is not None
            assert rec_stg.active_lease is None
            assert rec_stg.value is None

    def test_dry_run_operator_makes_zero_cursor_store_mutations(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        store = _SpyCursorStore()
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        pg_conn = FakePGConn(query_handler=_pg_table_handler())
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        op = SQLMergeOperator(
            task_id='dry_merge',
            sql='SELECT id, updated_at FROM public.src WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            dry_run_flag=True,
            cursor=IncrementalCursor(
                spec=_make_spec(name='dry_c', initial_value=T0),
                store=store,
                upper_bound=T1,
            ),
        )
        op.execute(cast('Any', _make_airflow_ctx()))
        assert store.cas_calls == 0
        assert op.last_cursor_result is not None
        assert op.last_cursor_result.is_dry_run is True

    def test_duplicate_retry_policies_on_operators(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        writes = {'n': 0}
        ext_calls = {'n': 0}

        def _count_exec(*_a: Any, **_k: Any) -> modes.OperationSummary:
            writes['n'] += 1
            return modes.OperationSummary(
                operation_type='merge',
                rows_extracted=2,
                rows_loaded=2,
                duration_seconds=0.01,
                format_used='sql',
            )

        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', _count_exec)

        def _extractor(_ctx: CursorCommitContext) -> WatermarkObservation:
            ext_calls['n'] += 1
            return WatermarkObservation(max_value=T1, row_count=2)

        # noop skips write and suppresses auto-outlets
        store_noop = InMemoryCursorStore()
        cur_noop = IncrementalCursor(
            spec=_make_spec(name='op_noop', duplicate_retry_policy='noop'),
            store=store_noop,
            upper_bound=T1,
        )
        op_n1 = SQLMergeOperator(
            task_id='n1',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cur_noop,
        )
        op_n1.execute(cast('Any', _make_airflow_ctx(run_id='same')))
        writes_after_first = writes['n']
        op_n2 = SQLMergeOperator(
            task_id='n2',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cur_noop,
        )
        assert len(op_n2.outlets) == 1
        op_n2.execute(cast('Any', _make_airflow_ctx(run_id='same')))
        assert writes['n'] == writes_after_first
        assert op_n2.outlets == []
        assert op_n2.last_cursor_result is not None
        assert op_n2.last_cursor_result.skipped_write is True

        # replay_window skips watermark_extractor and watermark_sql
        store_rep = InMemoryCursorStore()
        cur_rep = IncrementalCursor(
            spec=_make_spec(name='op_rep', duplicate_retry_policy='replay_window'),
            store=store_rep,
            watermark_extractor=_extractor,
        )
        SQLMergeOperator(
            task_id='r1',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cur_rep,
        ).execute(cast('Any', _make_airflow_ctx(run_id='dup_r')))
        assert ext_calls['n'] == 1
        op_r2 = SQLMergeOperator(
            task_id='r2',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cur_rep,
        )
        op_r2.execute(cast('Any', _make_airflow_ctx(run_id='dup_r')))
        assert ext_calls['n'] == 1  # NOT re-invoked on replay!
        assert op_r2.last_cursor_result is not None
        assert op_r2.last_cursor_result.duplicate_retry is True
        assert op_r2.last_cursor_result.advanced is False

        # fail raises DuplicateCursorRunError
        store_fail = InMemoryCursorStore()
        cur_fail = IncrementalCursor(
            spec=_make_spec(name='op_fail', duplicate_retry_policy='fail'),
            store=store_fail,
            upper_bound=T1,
        )
        SQLMergeOperator(
            task_id='f1',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=cur_fail,
        ).execute(cast('Any', _make_airflow_ctx(run_id='dup_f')))
        with pytest.raises(DuplicateCursorRunError):
            SQLMergeOperator(
                task_id='f2',
                sql='SELECT 1 WHERE {{ cursor_where }}',
                output_table=dst,
                conflict_columns=['id'],
                source_conn='postgres_conn',
                cursor=cur_fail,
            ).execute(cast('Any', _make_airflow_ctx(run_id='dup_f')))

    def test_all_watermark_strategies_including_composite_target_max(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        store = InMemoryCursorStore()
        seen_wm_queries: list[str] = []

        def _wm_handler(sql_text: str, _params: Any) -> dict[str, Any] | None:
            if 'SELECT MAX(updated_at)' in sql_text:
                seen_wm_queries.append(sql_text)
                return {
                    'description': [SimpleNamespace(name='max_val')],
                    'rows': [(T2,)],
                }
            if 'ORDER BY "updated_at" DESC, "id" DESC LIMIT 1' in sql_text:
                seen_wm_queries.append(sql_text)
                return {
                    'description': [
                        SimpleNamespace(name='updated_at'),
                        SimpleNamespace(name='id'),
                    ],
                    'rows': [(T3, 77)],
                }
            if 'SELECT MIN("updated_at"), MAX("updated_at")' in sql_text:
                seen_wm_queries.append(sql_text)
                return {
                    'description': [
                        SimpleNamespace(name='min_val'),
                        SimpleNamespace(name='max_val'),
                    ],
                    'rows': [(T1, T2)],
                }
            return None

        pg_conn = FakePGConn(query_handler=_pg_table_handler(extra_handler=_wm_handler))
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        monkeypatch.setattr(
            PostgresBackend,
            'execute_sql_to_table',
            lambda *_a, **_k: modes.OperationSummary(
                operation_type='merge',
                rows_extracted=2,
                rows_loaded=2,
                duration_seconds=0.01,
                format_used='sql',
            ),
        )

        # extractor
        op_ext = SQLMergeOperator(
            task_id='wm_ext',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=IncrementalCursor(
                spec=_make_spec(name='wm_ext'),
                store=store,
                watermark_strategy='extractor',
                watermark_extractor=lambda _c: WatermarkObservation(
                    max_value=T1, row_count=2
                ),
            ),
        )
        op_ext.execute(cast('Any', _make_airflow_ctx(run_id='r_ext')))
        assert op_ext.last_cursor_result is not None
        assert op_ext.last_cursor_result.new_value == '2026-01-10T01:00:00Z'

        # sql
        op_sql = SQLMergeOperator(
            task_id='wm_sql',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=IncrementalCursor(
                spec=_make_spec(name='wm_sql'),
                store=store,
                watermark_strategy='sql',
                watermark_sql='SELECT MAX(updated_at) FROM {{ output_table }}',
            ),
        )
        op_sql.execute(cast('Any', _make_airflow_ctx(run_id='r_sql')))
        assert op_sql.last_cursor_result is not None
        assert op_sql.last_cursor_result.new_value == '2026-01-10T02:00:00Z'

        # upper_bound
        op_ub = SQLMergeOperator(
            task_id='wm_ub',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=IncrementalCursor(
                spec=_make_spec(name='wm_ub'),
                store=store,
                upper_bound=T1,
                watermark_strategy='upper_bound',
            ),
        )
        op_ub.execute(cast('Any', _make_airflow_ctx(run_id='r_ub')))
        assert op_ub.last_cursor_result is not None
        assert op_ub.last_cursor_result.new_value == '2026-01-10T01:00:00Z'

        # target_max plain strategy
        op_tm = SQLMergeOperator(
            task_id='wm_tm',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=IncrementalCursor(
                spec=_make_spec(name='wm_tm'),
                store=store,
                watermark_strategy='target_max',
            ),
        )
        op_tm.execute(cast('Any', _make_airflow_ctx(run_id='r_tm')))
        assert op_tm.last_cursor_result is not None
        assert op_tm.last_cursor_result.new_value == '2026-01-10T02:00:00Z'

        # target_max composite strategy
        op_tmc = SQLMergeOperator(
            task_id='wm_tmc',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            cursor=IncrementalCursor(
                spec=_make_spec(name='wm_tmc', tie_policy='composite', tie_column='id'),
                store=store,
                watermark_strategy='target_max',
            ),
        )
        op_tmc.execute(cast('Any', _make_airflow_ctx(run_id='r_tmc')))
        assert op_tmc.last_cursor_result is not None
        assert op_tmc.last_cursor_result.new_value == '2026-01-10T03:00:00Z'
        assert op_tmc.last_cursor_result.new_tie_value == 77
        assert any(
            'ORDER BY "updated_at" DESC, "id" DESC' in q for q in seen_wm_queries
        )

    def test_decorated_write_tasks_pass_cursor_vars_and_render_single_pass(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        store = InMemoryCursorStore()
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        executed_sql: list[str] = []

        def _capture_exec(
            _self: Any, sql_text: str, *_a: Any, **_k: Any
        ) -> modes.OperationSummary:
            executed_sql.append(sql_text)
            return modes.OperationSummary(
                operation_type='merge',
                rows_extracted=1,
                rows_loaded=1,
                duration_seconds=0.01,
                format_used='sql',
            )

        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', _capture_exec)
        sql_dec = SQLDecorators()

        with DAG('cursor_dec_dag', start_date=T0, schedule=None):

            @sql_dec.merge(
                output_table=dst,
                conflict_columns=['id'],
                source_conn='postgres_conn',
                cursor=IncrementalCursor(
                    spec=_make_spec(name='dec_merge', initial_value=T0),
                    store=store,
                    upper_bound=T1,
                ),
            )
            def m_task(
                cursor_where: str = '',
                cursor_window: CursorWindow | None = None,
            ) -> str:
                assert cursor_window is not None
                assert cursor_window.lower_bound == '2026-01-10T00:00:00Z'
                assert '"updated_at" >=' in cursor_where
                # Returned Jinja evaluates to literal "{{ literal }}" once; double-render would fail
                return (
                    'SELECT \'{{ "{{ literal }}" }}\' AS tag, id FROM public.src '
                    'WHERE {{ cursor_where }}'
                )

            @sql_dec.append(
                output_table=dst,
                source_conn='postgres_conn',
                cursor=IncrementalCursor(
                    spec=_make_spec(
                        name='dec_append',
                        initial_value=T0,
                        tie_policy='strict',
                    ),
                    store=store,
                    upper_bound=T1,
                ),
            )
            def a_task(cursor_where: str = '') -> str:
                return f'SELECT id FROM public.src WHERE {cursor_where}'  # noqa: S608

            @sql_dec.delete_insert(
                output_table=dst,
                delete_where='{{ cursor_where }}',
                source_conn='postgres_conn',
                cursor=IncrementalCursor(
                    spec=_make_spec(name='dec_di', initial_value=T0),
                    store=store,
                    upper_bound=T1,
                ),
            )
            def di_task(cursor_where: str = '') -> str:
                return f'SELECT id FROM public.src WHERE {cursor_where}'  # noqa: S608

            @sql_dec.extract_and_merge(
                output_table=dst,
                conflict_columns=['id'],
                source_conn='postgres_conn',
                cursor=IncrementalCursor(
                    spec=_make_spec(name='dec_eam', initial_value=T0),
                    store=store,
                    upper_bound=T1,
                ),
            )
            def eam_task(
                cursor_where: str = '',
                cursor_window: CursorWindow | None = None,
            ) -> str:
                assert cursor_window is not None
                assert cursor_window.upper_bound == '2026-01-10T01:00:00Z'
                return f'SELECT id FROM public.src WHERE {cursor_where}'  # noqa: S608

            ops = [
                ('m_task', cast('Any', m_task()).operator),
                ('a_task', cast('Any', a_task()).operator),
                ('di_task', cast('Any', di_task()).operator),
                ('eam_task', cast('Any', eam_task()).operator),
            ]

        for name, op in ops:
            ctx = _make_airflow_ctx(dag_id='cursor_dec_dag', task_id=name)
            op.render_template_fields(ctx)
            op.execute(ctx)
            assert op.last_cursor_result is not None
            assert op.last_cursor_result.new_value == '2026-01-10T01:00:00Z'

        assert '{{ literal }}' in executed_sql[0]
        assert all('"updated_at" >=' in q for q in executed_sql)

    def test_deferrable_bigquery_cursor_handoff_success_error_and_extractor_guard(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        store = InMemoryCursorStore()
        dst = Table(conn_id='bigquery_conn', table_name='proj.ds.orders')
        client = FakeBQClient(project='proj')
        monkeypatch.setattr(
            BigQueryBackend,
            '_get_hook',
            lambda self: FakeBigQueryHook(
                self.conn_id, project_id='proj', location='US', client=client
            ),
        )
        # Stub trigger builder & checkpoint phase to stay strictly offline
        monkeypatch.setattr(
            'airsql.operators.build_bigquery_job_trigger',
            lambda **kw: SimpleNamespace(serialize=lambda: ('fake.Trigger', kw)),
        )
        monkeypatch.setattr(
            BigQueryBackend, 'mark_checkpoint_phase', lambda *_a, **_k: None
        )

        handle = BigQueryJobHandle(
            job_id='job_123',
            project_id='proj',
            location='US',
            conn_id='bigquery_conn',
            operation='merge',
            state='active',
            destination_table_id='proj.ds.orders',
        )
        monkeypatch.setattr(
            BigQueryBackend,
            'submit_sql_to_table',
            lambda *_a, **_k: (handle, None),
        )
        monkeypatch.setattr(
            'airsql.operators._finalize_sql_outcome',
            lambda *_a, **_k: modes.OperationSummary(
                operation_type='merge',
                rows_extracted=5,
                rows_loaded=5,
                duration_seconds=0.02,
                format_used='sql',
            ),
        )

        # deferrable=True + callable watermark_extractor raises ValueError
        bad_op = SQLMergeOperator(
            task_id='def_bad',
            sql='SELECT 1 WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='bigquery_conn',
            deferrable=True,
            cursor=IncrementalCursor(
                spec=_make_spec(name='def_bad_c', dialect='bigquery'),
                store=store,
                watermark_extractor=lambda _c: T1,
            ),
        )
        with pytest.raises(ValueError, match='watermark_extractor'):
            bad_op.execute(cast('Any', _make_airflow_ctx(run_id='r_bad')))

        # Happy-path defer -> lease held -> execute_complete commits cursor
        spec_ok = _make_spec(name='def_ok_c', initial_value=T0, dialect='bigquery')
        cursor_ok = IncrementalCursor(spec=spec_ok, store=store, upper_bound=T1)
        op_ok = SQLMergeOperator(
            task_id='def_ok',
            sql='SELECT id, updated_at FROM `proj.ds.src` WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='bigquery_conn',
            deferrable=True,
            cursor=cursor_ok,
        )
        ctx = _make_airflow_ctx(run_id='r_ok')
        with pytest.raises(TaskDeferred) as exc_info:
            op_ok.execute(cast('Any', ctx))
        deferred_state = dict(
            cast('dict[str, Any]', exc_info.value.kwargs)['deferred_state']
        )
        assert 'cursor_session' in deferred_state
        rec_mid = store.get('def_ok_c')
        assert rec_mid is not None
        assert rec_mid.active_lease is not None
        assert rec_mid.value is None  # NOT prematurely advanced

        fresh_op = SQLMergeOperator(
            task_id='def_ok',
            sql='SELECT id, updated_at FROM `proj.ds.src` WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='bigquery_conn',
            deferrable=True,
            cursor=cursor_ok,
        )
        fresh_op.execute_complete(
            cast('Any', ctx),
            event={'status': 'success', 'job_id': 'job_123'},
            deferred_state=deferred_state,
        )
        rec_done = store.get('def_ok_c')
        assert rec_done is not None
        assert rec_done.active_lease is None
        assert rec_done.value == '2026-01-10T01:00:00Z'

        # Error event releases lease without advancing cursor
        spec_err = _make_spec(name='def_err_c', initial_value=T0, dialect='bigquery')
        cursor_err = IncrementalCursor(spec=spec_err, store=store, upper_bound=T2)
        op_err = SQLMergeOperator(
            task_id='def_err',
            sql='SELECT id, updated_at FROM `proj.ds.src` WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='bigquery_conn',
            deferrable=True,
            cursor=cursor_err,
        )
        with pytest.raises(TaskDeferred) as exc_err:
            op_err.execute(cast('Any', _make_airflow_ctx(run_id='r_err')))
        err_state = dict(cast('dict[str, Any]', exc_err.value.kwargs)['deferred_state'])
        fresh_err = SQLMergeOperator(
            task_id='def_err',
            sql='SELECT id, updated_at FROM `proj.ds.src` WHERE {{ cursor_where }}',
            output_table=dst,
            conflict_columns=['id'],
            source_conn='bigquery_conn',
            deferrable=True,
            cursor=cursor_err,
        )
        with pytest.raises(AirflowException, match='boom'):
            fresh_err.execute_complete(
                cast('Any', _make_airflow_ctx(run_id='r_err')),
                event={'status': 'error', 'message': 'boom'},
                deferred_state=err_state,
            )
        rec_err = store.get('def_err_c')
        assert rec_err is not None
        assert rec_err.active_lease is None
        assert rec_err.value is None
