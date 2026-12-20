"""Unit and async trigger tests for deferrable PostgresSqlSensor (#59)."""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from operator import itemgetter
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pytest
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.postgres.hooks import postgres as pg_hook_mod
from airflow.sdk import DAG, BaseSensorOperator, timezone
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowRescheduleException,
    AirflowSensorTimeout,
    AirflowSkipException,
    TaskDeferred,
)

import airsql.sensors as sensors_pkg
from airsql._extras import MissingExtraError
from airsql.sensors import PostgresSqlSensorTrigger
from airsql.sensors import _postgres_trigger as pg_trigger_mod
from airsql.sensors import postgres as pg_sensor_mod
from airsql.sensors.postgres import PostgresSqlSensor

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping

    from airflow.sdk import Context

_REAL_REQUIRE_MODULE = pg_sensor_mod.require_module


class _FakeTI:
    """Minimal Airflow TaskInstance XCom double for sensor tests."""

    def __init__(
        self,
        *,
        task_id: str = 'task',
        map_index: int = -1,
        try_number: int = 1,
        xcoms: dict[tuple[str, int, str], Any] | None = None,
    ) -> None:
        self.task_id = task_id
        self.map_index = map_index
        self.try_number = try_number
        self.xcoms: dict[str, Any] = {}
        self._scoped_xcoms: dict[tuple[str, int, str], Any] = (
            xcoms if xcoms is not None else {}
        )
        self.pull_calls: list[dict[str, Any]] = []

    def xcom_pull(
        self,
        task_ids: str | None = None,
        key: str = 'return_value',
        map_indexes: int | None = None,
    ) -> Any:
        self.pull_calls.append({
            'task_ids': task_ids,
            'key': key,
            'map_indexes': map_indexes,
        })
        tid = task_ids or self.task_id
        m_idx = self.map_index if map_indexes is None else map_indexes
        return self._scoped_xcoms.get((tid, m_idx, key))

    def xcom_push(self, key: str, value: Any) -> None:
        self.xcoms[key] = value
        self._scoped_xcoms[(self.task_id, self.map_index, key)] = value


class _RescheduleTI(_FakeTI):
    """TI double providing get_first_reschedule_date for reschedule mode."""

    def __init__(
        self,
        *,
        first_reschedule_date: datetime | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.first_reschedule_date = first_reschedule_date

    def get_first_reschedule_date(self, context: Any) -> datetime | None:
        _ = context
        return self.first_reschedule_date


def _ti_ctx(ti: Any, key: str = 'ti') -> Context:
    return cast('Context', {key: ti})


def _forbid_deferrable_kwarg(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Simulate common-sql 2.0.1 SqlSensor.__init__, which rejects deferrable."""
    original_init = SqlSensor.__init__
    seen_kwargs: list[dict[str, Any]] = []

    def _legacy_init(self: Any, *args: Any, **kwargs: Any) -> None:
        seen_kwargs.append(dict(kwargs))
        if 'deferrable' in kwargs:
            raise TypeError("unexpected keyword argument 'deferrable'")
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(SqlSensor, '__init__', _legacy_init)
    return seen_kwargs


class _AsyncStep:
    """Scripted outcome for one fake async psycopg connection check."""

    def __init__(
        self,
        *,
        row: Any = None,
        has_description: bool = True,
        error: BaseException | None = None,
        connect_error: BaseException | None = None,
        hang: bool = False,
        started: asyncio.Event | None = None,
    ) -> None:
        self.row = row
        self.has_description = has_description
        self.error = error
        self.connect_error = connect_error
        self.hang = hang
        self.started = started


class _FakeAsyncCursor:
    def __init__(self, conn: _FakeAsyncConnection) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeAsyncCursor:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    @property
    def description(self) -> list[tuple[str]] | None:
        return [('value',)] if self._conn.step.has_description else None

    async def execute(self, query: Any, *args: Any) -> None:
        self._conn.executed.append((query, args))
        step = self._conn.step
        if step.started is not None:
            step.started.set()
        if step.hang:
            await asyncio.Event().wait()
        if step.error is not None:
            raise step.error
        self._conn.rows = [step.row] if step.row is not None else []

    async def fetchone(self) -> Any:
        self._conn.fetchone_calls += 1
        return self._conn.rows[0] if self._conn.rows else None


class _FakeAsyncConnection:
    def __init__(self, step: _AsyncStep) -> None:
        self.step = step
        self.closed = False
        self.rollbacks = 0
        self.commits = 0
        self.closes = 0
        self.cancel_safe_calls = 0
        self.fetchone_calls = 0
        self.rows: list[Any] = []
        self.executed: list[tuple[Any, tuple[Any, ...]]] = []
        self._cursor = _FakeAsyncCursor(self)

    def cursor(self) -> _FakeAsyncCursor:
        return self._cursor

    async def rollback(self) -> None:
        self.rollbacks += 1

    async def commit(self) -> None:
        self.commits += 1

    async def close(self) -> None:
        self.closes += 1
        self.closed = True

    async def cancel_safe(self, timeout: float | None = None) -> None:
        _ = timeout
        self.cancel_safe_calls += 1


class _PsycopgHarness:
    def __init__(self, steps: list[_AsyncStep]) -> None:
        self.steps = steps
        self.connect_calls: list[dict[str, Any]] = []
        self.connections: list[_FakeAsyncConnection] = []

    async def connect(self, **kwargs: Any) -> _FakeAsyncConnection:
        self.connect_calls.append(dict(kwargs))
        index = len(self.connections)
        step = self.steps[index] if index < len(self.steps) else self.steps[-1]
        if step.connect_error is not None:
            raise step.connect_error
        conn = _FakeAsyncConnection(step)
        self.connections.append(conn)
        return conn


@pytest.fixture
def psycopg_harness(
    monkeypatch: pytest.MonkeyPatch,
) -> Any:
    """Install a fake psycopg.AsyncConnection backed by a scripted harness."""

    def _make(steps: list[_AsyncStep]) -> _PsycopgHarness:
        harness = _PsycopgHarness(steps)

        class _FakeAsyncConnectionApp:
            connect = staticmethod(harness.connect)

        monkeypatch.setattr(psycopg, 'AsyncConnection', _FakeAsyncConnectionApp)
        return harness

    return _make


def _fake_aio_connection(
    *,
    host: str = 'db.internal',
    login: str = 'reader',
    password: str | None = 'conn-s3cr3t',  # noqa: S107
    port: int | None = 5432,
    schema: str | None = 'warehouse',
    extra: Mapping[str, Any] | None = None,
) -> Any:
    return SimpleNamespace(
        host=host,
        login=login,
        password=password,
        port=port,
        schema=schema,
        extra_dejson=dict(extra or {}),
    )


def _patch_aget_connection(monkeypatch: pytest.MonkeyPatch, conn: Any) -> list[str]:
    calls: list[str] = []

    async def _aget_connection(conn_id: str) -> Any:
        calls.append(conn_id)
        return conn

    monkeypatch.setattr(BaseHook, 'aget_connection', staticmethod(_aget_connection))
    return calls


def _base_trigger(**overrides: Any) -> PostgresSqlSensorTrigger:
    kwargs: dict[str, Any] = {
        'sql': 'SELECT 1',
        'conn_id': 'postgres_conn',
        'poke_interval': 0.0,
    }
    kwargs.update(overrides)
    return PostgresSqlSensorTrigger(**kwargs)


def _collect_trigger_events(
    trigger: PostgresSqlSensorTrigger,
) -> list[dict[str, Any]]:
    async def _collect() -> list[dict[str, Any]]:
        return [event.payload async for event in trigger.run()]

    return asyncio.run(_collect())


def _ok_success(value: Any) -> bool:
    return bool(value)


def _never_failure(value: Any) -> bool:
    return False


def _custom_selector(row: Any) -> Any:
    return row


class _Opaque:
    pass


class TestPostgresSqlSensorInitCompat:
    """Verify deferrable opt-in, legacy init compatibility, and lazy exports."""

    def test_deferrable_defaults_false_even_if_airflow_default_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        default_sensor = PostgresSqlSensor(
            task_id='pg_default', conn_id='postgres_conn', sql='SELECT 1'
        )
        assert default_sensor.deferrable is False

        original_init = SqlSensor.__init__

        def _changed_default_init(self: Any, *args: Any, **kwargs: Any) -> None:
            kwargs.setdefault('deferrable', True)
            original_init(self, *args, **kwargs)

        monkeypatch.setattr(SqlSensor, '__init__', _changed_default_init)
        sensor = PostgresSqlSensor(
            task_id='pg_changed_default', conn_id='postgres_conn', sql='SELECT 1'
        )
        assert sensor.deferrable is False

        explicit = PostgresSqlSensor(
            task_id='pg_explicit_true',
            conn_id='postgres_conn',
            sql='SELECT 1',
            deferrable=True,
        )
        assert explicit.deferrable is True

    def test_deferrable_not_forwarded_to_legacy_sql_sensor_init(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen_kwargs = _forbid_deferrable_kwarg(monkeypatch)

        omitted = PostgresSqlSensor(
            task_id='pg_legacy_omitted', conn_id='postgres_conn', sql='SELECT 1'
        )
        explicit_false = PostgresSqlSensor(
            task_id='pg_legacy_false',
            conn_id='postgres_conn',
            sql='SELECT 1',
            deferrable=False,
        )
        explicit_true = PostgresSqlSensor(
            task_id='pg_legacy_true',
            conn_id='postgres_conn',
            sql='SELECT 1',
            deferrable=True,
        )

        assert [
            omitted.deferrable,
            explicit_false.deferrable,
            explicit_true.deferrable,
        ] == [False, False, True]
        assert len(seen_kwargs) == 3
        assert all('deferrable' not in kwargs for kwargs in seen_kwargs)

    def test_dag_parsing_preserves_sensor_deferrable_modes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _build_dag(dag_id: str) -> DAG:
            dag = DAG(
                dag_id=dag_id,
                schedule=None,
                start_date=datetime(2026, 1, 15, tzinfo=UTC),
            )
            PostgresSqlSensor(
                task_id='pg_omitted',
                dag=dag,
                conn_id='postgres_conn',
                sql='SELECT 1',
                timeout=90,
            )
            PostgresSqlSensor(
                task_id='pg_false',
                dag=dag,
                conn_id='postgres_conn',
                sql='SELECT 1',
                timeout=90,
                deferrable=False,
            )
            PostgresSqlSensor(
                task_id='pg_true',
                dag=dag,
                conn_id='postgres_conn',
                sql='SELECT 1',
                timeout=90,
                deferrable=True,
            )
            return dag

        normal_dag = _build_dag('pg_sensor_deferrable_dag_normal')
        assert len(normal_dag.tasks) == 3
        assert [cast('PostgresSqlSensor', t).deferrable for t in normal_dag.tasks] == [
            False,
            False,
            True,
        ]

        _forbid_deferrable_kwarg(monkeypatch)
        legacy_dag = _build_dag('pg_sensor_deferrable_dag_legacy')
        assert len(legacy_dag.tasks) == 3
        assert [cast('PostgresSqlSensor', t).deferrable for t in legacy_dag.tasks] == [
            False,
            False,
            True,
        ]

    def test_trigger_lazy_export_and_all(self) -> None:
        assert 'PostgresSqlSensorTrigger' in sensors_pkg.__all__
        assert sensors_pkg.PostgresSqlSensorTrigger is PostgresSqlSensorTrigger
        assert PostgresSqlSensorTrigger.__module__ == 'airsql.sensors._postgres_trigger'

    def test_missing_psycopg_extra_raises_when_deferrable_executes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _missing_psycopg(
            module_name: str,
            *,
            extra: str,
            feature: str | None = None,
            package: str | None = None,
        ) -> Any:
            if module_name == 'psycopg':
                raise MissingExtraError(
                    package=package or module_name,
                    extra=extra,
                    feature=feature,
                )
            return _REAL_REQUIRE_MODULE(
                module_name, extra=extra, feature=feature, package=package
            )

        monkeypatch.setattr(pg_sensor_mod, 'require_module', _missing_psycopg)
        sensor = PostgresSqlSensor(
            task_id='pg_no_psycopg',
            conn_id='postgres_conn',
            sql='SELECT 1',
            deferrable=True,
        )
        with pytest.raises(MissingExtraError) as exc_info:
            sensor.execute({})
        assert exc_info.value.extra == 'postgres'
        assert exc_info.value.package == 'psycopg'
        assert exc_info.value.feature == 'PostgresSqlSensor (deferrable)'

    def test_hook_params_forwarded_to_postgres_hook(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook_kwargs: list[dict[str, Any]] = []

        class _SpyPostgresHook:
            def __init__(self, **kwargs: Any) -> None:
                hook_kwargs.append(kwargs)

        monkeypatch.setattr(pg_hook_mod, 'PostgresHook', _SpyPostgresHook)
        sensor = PostgresSqlSensor(
            task_id='pg_hook',
            conn_id='custom_pg',
            sql='SELECT 1',
            hook_params={
                'connect_timeout': 9,
                'options': '-c statement_timeout=2000',
            },
        )
        hook = sensor._get_hook()
        assert isinstance(hook, _SpyPostgresHook)
        assert hook_kwargs[-1] == {
            'postgres_conn_id': 'custom_pg',
            'connect_timeout': 9,
            'options': '-c statement_timeout=2000',
        }

        default_sensor = PostgresSqlSensor(
            task_id='pg_hook_default',
            conn_id='default_pg',
            sql='SELECT 1',
        )
        default_sensor._get_hook()
        assert hook_kwargs[-1] == {'postgres_conn_id': 'default_pg'}


class TestRescheduleMode:
    """Verify documented reschedule mode behavior and timeout handling."""

    def test_reschedule_persists_poke_count_and_succeeds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        passed = {'value': False}

        def _fake_poke(self: Any, context: Any) -> bool:
            _ = context
            return bool(passed['value'])

        monkeypatch.setattr(SqlSensor, 'poke', _fake_poke)

        ti = _RescheduleTI(task_id='pg_resched')
        s1 = PostgresSqlSensor(
            task_id='pg_resched',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode='reschedule',
            poke_retries=1,
            poke_interval=30,
            timeout=300,
        )
        before = timezone.utcnow()
        with pytest.raises(AirflowRescheduleException) as exc_info:
            s1.execute(_ti_ctx(ti))
        reschedule_date = exc_info.value.reschedule_date
        assert before + timedelta(seconds=25) <= reschedule_date
        assert reschedule_date <= before + timedelta(seconds=35)
        assert ti.xcoms['_airsql_poke_count:pg_resched:try_1'] == 1

        s2 = PostgresSqlSensor(
            task_id='pg_resched',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode='reschedule',
            poke_retries=1,
            poke_interval=30,
            timeout=300,
        )
        with pytest.raises(AirflowSkipException, match='poke returned False'):
            s2.execute(_ti_ctx(ti))
        assert ti.xcoms['_airsql_poke_count:pg_resched:try_1'] == 2

        ti_ok = _RescheduleTI(task_id='pg_resched_ok')
        s3 = PostgresSqlSensor(
            task_id='pg_resched_ok',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode='reschedule',
            poke_retries=1,
            poke_interval=30,
            timeout=300,
        )
        with pytest.raises(AirflowRescheduleException):
            s3.execute(_ti_ctx(ti_ok))
        assert ti_ok.xcoms['_airsql_poke_count:pg_resched_ok:try_1'] == 1

        passed['value'] = True
        s4 = PostgresSqlSensor(
            task_id='pg_resched_ok',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode='reschedule',
            poke_retries=1,
            poke_interval=30,
            timeout=300,
        )
        assert s4.execute(_ti_ctx(ti_ok)) is None
        assert ti_ok.xcoms['_airsql_poke_count:pg_resched_ok:try_1'] == 2

    def test_reschedule_respects_timeout_and_soft_fail(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(SqlSensor, 'poke', lambda self, ctx: False)
        past_date = timezone.utcnow() - timedelta(seconds=20)

        ti_timeout = _RescheduleTI(
            task_id='pg_resched_timeout', first_reschedule_date=past_date
        )
        sensor_timeout = PostgresSqlSensor(
            task_id='pg_resched_timeout',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode='reschedule',
            poke_retries=10,
            poke_interval=1,
            timeout=10,
        )
        with pytest.raises(AirflowSensorTimeout, match='timed out'):
            sensor_timeout.execute(_ti_ctx(ti_timeout))
        assert ti_timeout.xcoms['_airsql_poke_count:pg_resched_timeout:try_1'] == 1

        ti_soft = _RescheduleTI(
            task_id='pg_resched_soft', first_reschedule_date=past_date
        )
        sensor_soft = PostgresSqlSensor(
            task_id='pg_resched_soft',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode='reschedule',
            poke_retries=10,
            poke_interval=1,
            timeout=10,
            soft_fail=True,
        )
        with pytest.raises(AirflowSkipException, match='timed out'):
            sensor_soft.execute(_ti_ctx(ti_soft))


class TestDeferrableOrchestration:
    """Verify deferral payload, cumulative deadlines, and execute_complete."""

    def test_execute_defers_with_postgres_trigger_payload(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base_now = datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
        monkeypatch.setattr(timezone, 'utcnow', lambda: base_now)

        ti = _FakeTI(task_id='pg_defer')
        sensor = PostgresSqlSensor(
            task_id='pg_defer',
            conn_id='postgres_conn',
            sql='SELECT count(*) FROM t WHERE id = %(id)s',
            parameters={'id': 7},
            hook_params={'database': 'analytics'},
            poke_retries=2,
            poke_interval=15,
            timeout=120,
            fail_on_empty=True,
            deferrable=True,
        )
        with pytest.raises(TaskDeferred) as exc_info:
            sensor.execute(_ti_ctx(ti))

        exc = exc_info.value
        assert exc.method_name == 'execute_complete'
        assert exc.timeout == timedelta(seconds=120)
        assert isinstance(exc.trigger, PostgresSqlSensorTrigger)
        trigger = exc.trigger
        assert trigger.sql == 'SELECT count(*) FROM t WHERE id = %(id)s'
        assert trigger.conn_id == 'postgres_conn'
        assert trigger.poke_interval == 15.0
        assert trigger.parameters == {'id': 7}
        assert trigger.hook_params == {'database': 'analytics'}
        assert trigger.fail_on_empty is True
        assert trigger.max_checks == 3
        expected_deadline = (base_now + timedelta(seconds=120)).isoformat()
        assert trigger.deadline_iso == expected_deadline
        parsed = datetime.fromisoformat(trigger.deadline_iso)
        assert parsed.utcoffset() == timedelta(0)
        assert ti.xcoms['_airsql_sensor_deadline:pg_defer:try_1'] == expected_deadline
        assert '_airsql_poke_count:pg_defer:try_1' not in ti.xcoms

    def test_execute_deadline_decrements_across_restarts_and_expires(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base_now = datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
        clock = {'now': base_now}
        monkeypatch.setattr(timezone, 'utcnow', lambda: clock['now'])

        def _make_sensor(task_id: str, **overrides: Any) -> PostgresSqlSensor:
            kwargs: dict[str, Any] = {
                'conn_id': 'postgres_conn',
                'sql': 'SELECT 1',
                'poke_retries': 5,
                'poke_interval': 30,
                'timeout': 120,
                'deferrable': True,
            }
            kwargs.update(overrides)
            return PostgresSqlSensor(task_id=task_id, **kwargs)

        ti = _FakeTI(task_id='pg_deadline')
        s1 = _make_sensor('pg_deadline')
        with pytest.raises(TaskDeferred) as exc1:
            s1.execute(_ti_ctx(ti))
        assert exc1.value.timeout == timedelta(seconds=120)
        first_deadline = cast(
            'PostgresSqlSensorTrigger', exc1.value.trigger
        ).deadline_iso

        clock['now'] = base_now + timedelta(seconds=50)
        s2 = _make_sensor('pg_deadline')
        with pytest.raises(TaskDeferred) as exc2:
            s2.execute(_ti_ctx(ti))
        assert exc2.value.timeout == timedelta(seconds=70)
        assert (
            cast('PostgresSqlSensorTrigger', exc2.value.trigger).deadline_iso
            == first_deadline
        )

        clock['now'] = base_now + timedelta(seconds=119, milliseconds=500)
        s3 = _make_sensor('pg_deadline')
        with pytest.raises(TaskDeferred) as exc3:
            s3.execute(_ti_ctx(ti))
        assert exc3.value.timeout == timedelta(seconds=1)

        clock['now'] = base_now + timedelta(seconds=121)
        s4 = _make_sensor('pg_deadline')
        with pytest.raises(AirflowSensorTimeout, match='timed out'):
            s4.execute(_ti_ctx(ti))

        ti_soft = _FakeTI(task_id='pg_deadline_soft')
        clock['now'] = base_now
        s_soft = _make_sensor('pg_deadline_soft', timeout=60, soft_fail=True)
        with pytest.raises(TaskDeferred) as soft_exc:
            s_soft.execute(_ti_ctx(ti_soft))
        assert soft_exc.value.timeout == timedelta(seconds=60)
        clock['now'] = base_now + timedelta(seconds=61)
        s_soft_restart = _make_sensor('pg_deadline_soft', timeout=60, soft_fail=True)
        with pytest.raises(AirflowSkipException, match='soft_fail'):
            s_soft_restart.execute(_ti_ctx(ti_soft))

    def test_execute_skips_when_xcom_poke_count_already_exhausted(
        self,
    ) -> None:
        ti = _FakeTI(task_id='pg_exhausted')
        ti.xcom_push('_airsql_poke_count:pg_exhausted:try_1', 2)
        sensor = PostgresSqlSensor(
            task_id='pg_exhausted',
            conn_id='postgres_conn',
            sql='SELECT 1',
            poke_retries=1,
            timeout=60,
            deferrable=True,
        )
        with pytest.raises(AirflowSkipException, match='poke returned False'):
            sensor.execute(_ti_ctx(ti))

    def test_execute_complete_success_advances_poke_count(self) -> None:
        ti = _FakeTI(task_id='pg_done')
        ti.xcom_push('_airsql_poke_count:pg_done:try_1', 1)
        sensor = PostgresSqlSensor(
            task_id='pg_done',
            conn_id='postgres_conn',
            sql='SELECT 1',
            poke_retries=3,
            deferrable=True,
        )
        result = sensor.execute_complete(
            _ti_ctx(ti), {'status': 'success', 'attempts': 2}
        )
        assert result is True
        assert ti.xcoms['_airsql_poke_count:pg_done:try_1'] == 3
        assert sensor.poke_count == 3

    def test_execute_complete_exhausted_advances_count_and_skips(self) -> None:
        ti = _FakeTI(task_id='pg_exhausted_complete')
        sensor = PostgresSqlSensor(
            task_id='pg_exhausted_complete',
            conn_id='postgres_conn',
            sql='SELECT 1',
            poke_retries=1,
            deferrable=True,
        )
        with pytest.raises(AirflowSkipException, match='poke returned False'):
            sensor.execute_complete(_ti_ctx(ti), {'status': 'exhausted', 'attempts': 1})
        assert ti.xcoms['_airsql_poke_count:pg_exhausted_complete:try_1'] == 1

    def test_execute_complete_timeout_honors_soft_fail(self) -> None:
        sensor = PostgresSqlSensor(
            task_id='pg_ec_timeout',
            conn_id='postgres_conn',
            sql='SELECT 1',
            timeout=7,
            deferrable=True,
        )
        with pytest.raises(AirflowSensorTimeout, match='triggered timeout'):
            sensor.execute_complete(
                {},
                {
                    'status': 'timeout',
                    'attempts': 0,
                    'message': 'triggered timeout',
                },
            )
        with pytest.raises(AirflowSensorTimeout, match='timed out after 7'):
            sensor.execute_complete({}, {'status': 'timeout', 'attempts': 0})

        soft_sensor = PostgresSqlSensor(
            task_id='pg_ec_timeout_soft',
            conn_id='postgres_conn',
            sql='SELECT 1',
            timeout=7,
            soft_fail=True,
            deferrable=True,
        )
        with pytest.raises(AirflowSkipException, match='triggered timeout'):
            soft_sensor.execute_complete(
                {},
                {
                    'status': 'timeout',
                    'attempts': 0,
                    'message': 'triggered timeout',
                },
            )

    def test_execute_complete_error_raises_even_with_soft_fail(self) -> None:
        ti = _FakeTI(task_id='pg_ec_error')
        sensor = PostgresSqlSensor(
            task_id='pg_ec_error',
            conn_id='postgres_conn',
            sql='SELECT 1',
            soft_fail=True,
            deferrable=True,
        )
        with pytest.raises(AirflowException) as exc_info:
            sensor.execute_complete(
                _ti_ctx(ti),
                {
                    'status': 'error',
                    'error_type': 'RuntimeError',
                    'attempts': 1,
                    'message': 'db down',
                },
            )
        assert type(exc_info.value) is AirflowException
        assert 'db down' in str(exc_info.value)
        assert ti.xcoms['_airsql_poke_count:pg_ec_error:try_1'] == 1

    def test_execute_complete_rejects_missing_or_unknown_events(self) -> None:
        sensor = PostgresSqlSensor(
            task_id='pg_ec_invalid',
            conn_id='postgres_conn',
            sql='SELECT 1',
            deferrable=True,
        )
        for event in (None, {}):
            with pytest.raises(AirflowException, match='returned no event'):
                sensor.execute_complete({}, event)
        with pytest.raises(
            AirflowException, match='Unexpected PostgreSQL trigger event status'
        ):
            sensor.execute_complete({}, {'status': 'mystery', 'attempts': 0})


class _PokeOverrideSensor(PostgresSqlSensor):
    def poke(self, context: Context) -> bool:
        _ = context
        return True


class _HookOverrideSensor(PostgresSqlSensor):
    def _get_hook(self) -> Any:
        raise AssertionError('hook should not be created during fallback dispatch')


class TestDeferralFallback:
    """Verify unsupported customizations fall back to worker polling."""

    @pytest.mark.parametrize('mode', ['poke', 'reschedule'])
    @pytest.mark.parametrize(
        'sensor_kwargs',
        [
            pytest.param({'success': _ok_success}, id='success-callable'),
            pytest.param({'failure': _never_failure}, id='failure-callable'),
            pytest.param({'selector': _custom_selector}, id='custom-selector'),
            pytest.param({'silent_fail': True}, id='silent-fail'),
            pytest.param({'never_fail': True}, id='never-fail'),
            pytest.param({'exponential_backoff': True}, id='exponential-backoff'),
            pytest.param({'parameters': Decimal('1.5')}, id='parameters-decimal'),
            pytest.param(
                {'parameters': datetime(2026, 1, 15, tzinfo=UTC)},
                id='parameters-datetime',
            ),
            pytest.param({'parameters': _Opaque()}, id='parameters-object'),
            pytest.param(
                {'hook_params': {'connect_timeout': Decimal(5)}},
                id='hook-params-decimal',
            ),
            pytest.param(
                {'hook_params': {'database': _Opaque()}},
                id='hook-params-object',
            ),
        ],
    )
    def test_fallback_logs_warning_and_runs_base_sensor_execute(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
        sensor_kwargs: dict[str, Any],
    ) -> None:
        calls: list[tuple[str, str]] = []
        warnings: list[str] = []

        def _fake_execute(self: Any, context: Any) -> str:
            _ = context
            calls.append((self.task_id, self.mode))
            return 'fallback-ran'

        class _FakeLog:
            def warning(self, message: str, *args: Any) -> None:
                warnings.append(message % args if args else message)

        monkeypatch.setattr(PostgresSqlSensor, 'log', property(lambda self: _FakeLog()))
        monkeypatch.setattr(BaseSensorOperator, 'execute', _fake_execute)
        sensor = PostgresSqlSensor(
            task_id='pg_fallback',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode=mode,
            deferrable=True,
            **sensor_kwargs,
        )
        result = sensor.execute({})
        assert result == 'fallback-ran'
        assert calls == [('pg_fallback', mode)]
        assert any(
            'Cannot defer pg_fallback' in message and mode in message
            for message in warnings
        )

    @pytest.mark.parametrize('mode', ['poke', 'reschedule'])
    @pytest.mark.parametrize(
        'override_cls',
        [
            pytest.param(_PokeOverrideSensor, id='poke-override'),
            pytest.param(_HookOverrideSensor, id='hook-override'),
        ],
    )
    def test_fallback_when_subclass_overrides_poke_or_get_hook(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
        override_cls: type[PostgresSqlSensor],
    ) -> None:
        calls: list[tuple[str, str]] = []
        warnings: list[str] = []

        def _fake_execute(self: Any, context: Any) -> str:
            _ = context
            calls.append((self.task_id, self.mode))
            return 'fallback-ran'

        class _FakeLog:
            def warning(self, message: str, *args: Any) -> None:
                warnings.append(message % args if args else message)

        monkeypatch.setattr(PostgresSqlSensor, 'log', property(lambda self: _FakeLog()))
        monkeypatch.setattr(BaseSensorOperator, 'execute', _fake_execute)
        sensor = override_cls(
            task_id='pg_subclass',
            conn_id='postgres_conn',
            sql='SELECT 1',
            mode=mode,
            deferrable=True,
        )
        result = sensor.execute({})
        assert result == 'fallback-ran'
        assert calls == [('pg_subclass', mode)]
        assert any('overrides poke or _get_hook' in message for message in warnings)

    def test_explicit_default_itemgetter_selector_still_defers(self) -> None:
        sensor = PostgresSqlSensor(
            task_id='pg_itemgetter',
            conn_id='postgres_conn',
            sql='SELECT 1',
            selector=itemgetter(0),
            deferrable=True,
        )
        with pytest.raises(TaskDeferred) as exc_info:
            sensor.execute({})
        assert isinstance(exc_info.value.trigger, PostgresSqlSensorTrigger)


class TestPostgresSqlSensorTriggerSerialization:
    """Verify trigger serialization carries no credentials and roundtrips JSON."""

    def test_serialize_roundtrip_and_no_secrets(self) -> None:
        trigger = PostgresSqlSensorTrigger(
            sql='SELECT count(*) FROM t WHERE id = %s AND kind = %s',
            conn_id='postgres_conn',
            poke_interval=15,
            parameters=('abc', 2),
            hook_params={
                'database': 'analytics',
                'options': '-c statement_timeout=1000',
            },
            fail_on_empty=True,
            deadline_iso='2026-01-15T12:00:00+00:00',
            max_checks=4,
        )
        path, kwargs = trigger.serialize()
        assert path == 'airsql.sensors._postgres_trigger.PostgresSqlSensorTrigger'
        assert kwargs == {
            'sql': 'SELECT count(*) FROM t WHERE id = %s AND kind = %s',
            'conn_id': 'postgres_conn',
            'poke_interval': 15.0,
            'parameters': ['abc', 2],
            'hook_params': {
                'database': 'analytics',
                'options': '-c statement_timeout=1000',
            },
            'fail_on_empty': True,
            'deadline_iso': '2026-01-15T12:00:00+00:00',
            'max_checks': 4,
        }
        assert json.loads(json.dumps(kwargs)) == kwargs
        dumped = json.dumps(kwargs).lower()
        for forbidden in (
            'password',
            'secret',
            'postgresql://',
            'postgres://',
            'dsn',
            'sslpassword',
        ):
            assert forbidden not in dumped


class TestPostgresSqlSensorTriggerConnectionSecurity:
    """Verify connection argument merging, extra stripping, and IAM auth."""

    @pytest.mark.parametrize(
        ('hook_params', 'expected_dbname', 'expected_options'),
        [
            (
                {
                    'schema': 'analytics',
                    'options': '-c statement_timeout=1500',
                },
                'analytics',
                '-c statement_timeout=1500',
            ),
            ({'database': 'explicit_db'}, 'explicit_db', None),
            (None, 'warehouse', None),
        ],
    )
    def test_build_conn_args_forwards_ssl_and_strips_ignored_options(
        self,
        monkeypatch: pytest.MonkeyPatch,
        hook_params: dict[str, Any] | None,
        expected_dbname: str,
        expected_options: str | None,
    ) -> None:
        conn = _fake_aio_connection(
            password='conn-s3cr3t',  # noqa: S106
            extra={
                'sslmode': 'verify-full',
                'sslrootcert': '/certs/root.crt',
                'sslcert': '/certs/client.crt',
                'sslkey': '/certs/client.key',
                'connect_timeout': 7,
                'cursor': 'dictcursor',
                'iam': False,
                'sqlalchemy_scheme': 'postgresql+psycopg2',
                'autocommit': True,
                'row_factory': 'dict_row',
                'cursor_factory': 'dict_cursor',
                'context': 'ctx',
                'sqlalchemy_query': 'x',
                'azure_conn_id': 'az',
                'workgroup-name': 'wg',
                'redshift': True,
                'aws_conn_id': 'aws',
                'cluster-identifier': 'cid',
                'redshift-serverless': False,
            },
        )
        calls = _patch_aget_connection(monkeypatch, conn)
        trigger = _base_trigger(hook_params=hook_params)
        conn_args, secrets = asyncio.run(trigger._build_conn_args())

        assert calls == ['postgres_conn']
        assert conn_args['host'] == 'db.internal'
        assert conn_args['user'] == 'reader'
        assert conn_args['password'] == 'conn-s3cr3t'  # noqa: S105
        assert conn_args['dbname'] == expected_dbname
        assert conn_args['port'] == 5432
        assert conn_args['sslmode'] == 'verify-full'
        assert conn_args['sslrootcert'] == '/certs/root.crt'
        assert conn_args['sslcert'] == '/certs/client.crt'
        assert conn_args['sslkey'] == '/certs/client.key'
        assert conn_args['connect_timeout'] == 7
        if expected_options is None:
            assert 'options' not in conn_args
        else:
            assert conn_args['options'] == expected_options
        for ignored in (
            'cursor',
            'iam',
            'sqlalchemy_scheme',
            'autocommit',
            'row_factory',
            'cursor_factory',
            'context',
            'sqlalchemy_query',
            'azure_conn_id',
            'workgroup-name',
            'redshift',
            'aws_conn_id',
            'cluster-identifier',
            'redshift-serverless',
        ):
            assert ignored not in conn_args
        assert secrets == ('conn-s3cr3t',)

    def test_build_conn_args_uses_iam_token_from_worker_thread(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = _fake_aio_connection(
            password='static-password',  # noqa: S106
            extra={'iam': True, 'region_name': 'us-east-1'},
        )
        _patch_aget_connection(monkeypatch, conn)
        seen: dict[str, Any] = {}

        def _fake_iam(conn_id: str, passed_conn: Any) -> tuple[str, str, int]:
            seen['conn_id'] = conn_id
            seen['conn'] = passed_conn
            seen['thread'] = threading.get_ident()
            return ('iam_user', 'iam-token-value', 6543)

        monkeypatch.setattr(pg_trigger_mod, '_resolve_iam_credentials', _fake_iam)
        trigger = _base_trigger()
        conn_args, secrets = asyncio.run(trigger._build_conn_args())

        assert seen['conn_id'] == 'postgres_conn'
        assert seen['conn'] is conn
        assert seen['thread'] != threading.get_ident()
        assert conn_args['user'] == 'iam_user'
        assert conn_args['password'] == 'iam-token-value'  # noqa: S105
        assert conn_args['port'] == 6543
        assert conn_args['region_name'] == 'us-east-1'
        assert 'iam' not in conn_args
        assert secrets == ('iam-token-value',)


class TestPostgresSqlSensorTriggerRedactionAndTimeouts:
    """Verify hardened secret redaction, inner timeouts, and deadlines."""

    def test_error_redacts_all_secrets_in_event_and_log(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn_secret = 'conn-pass-s3cr3t'  # noqa: S105
        extra_secret = 'conn-pass-s3cr3t-extra'  # noqa: S105
        ssl_secret = 'conn-pass-s3cr3t-extra-ssl'  # noqa: S105
        conn = _fake_aio_connection(
            password=conn_secret,
            extra={'password': extra_secret, 'sslpassword': ssl_secret},
        )
        _patch_aget_connection(monkeypatch, conn)
        error = RuntimeError(
            f'failed with {conn_secret}, {extra_secret}, and {ssl_secret}'
        )
        psycopg_harness([_AsyncStep(error=error)])
        logged: list[str] = []

        class _FakeLog:
            def error(self, message: str, *args: Any) -> None:
                logged.append(message % args if args else message)

        monkeypatch.setattr(
            PostgresSqlSensorTrigger,
            'log',
            property(lambda self: _FakeLog()),
        )
        trigger = _base_trigger(max_checks=1)
        events = _collect_trigger_events(trigger)

        assert len(events) == 1
        event = events[0]
        assert event['status'] == 'error'
        assert event['error_type'] == 'RuntimeError'
        assert event['attempts'] == 1
        message = event['message']
        assert message == 'failed with ***, ***, and ***'
        assert logged
        assert logged[0] == (f'PostgreSQL sensor check failed on attempt 1: {message}')
        for secret in (conn_secret, extra_secret, ssl_secret):
            assert secret not in message
            assert secret not in logged[0]

    def test_inner_network_timeout_before_deadline_is_error_not_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([
            _AsyncStep(error=TimeoutError('network read timed out'))
        ])
        deadline = (timezone.utcnow() + timedelta(seconds=60)).isoformat()
        trigger = _base_trigger(poke_interval=1.0, deadline_iso=deadline, max_checks=2)
        events = _collect_trigger_events(trigger)

        assert events == [
            {
                'status': 'error',
                'error_type': 'TimeoutError',
                'attempts': 1,
                'message': 'network read timed out',
            }
        ]
        assert len(harness.connections) == 1
        sensor = PostgresSqlSensor(
            task_id='pg_net_timeout',
            conn_id='postgres_conn',
            sql='SELECT 1',
            soft_fail=True,
            deferrable=True,
        )
        with pytest.raises(AirflowException, match='network read timed out') as exc:
            sensor.execute_complete({}, events[0])
        assert type(exc.value) is AirflowException

    def test_deadline_already_expired_before_checks_yields_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([_AsyncStep(row=(True,))])
        past = (timezone.utcnow() - timedelta(seconds=1)).isoformat()
        trigger = _base_trigger(deadline_iso=past, max_checks=3)
        events = _collect_trigger_events(trigger)

        assert events == [
            {
                'status': 'timeout',
                'attempts': 0,
                'message': f'PostgreSQL sensor timed out after deadline {past}.',
            }
        ]
        assert harness.connect_calls == []

    def test_deadline_during_slow_query_cancels_connection_and_times_out(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([_AsyncStep(hang=True)])
        deadline = (timezone.utcnow() + timedelta(seconds=0.15)).isoformat()
        trigger = _base_trigger(poke_interval=5.0, deadline_iso=deadline, max_checks=2)
        events = _collect_trigger_events(trigger)

        assert len(events) == 1
        event = events[0]
        assert event['status'] == 'timeout'
        assert event['attempts'] == 1
        assert deadline in event['message']
        assert len(harness.connections) == 1
        fake_conn = harness.connections[0]
        assert fake_conn.cancel_safe_calls == 1
        assert fake_conn.closes == 1
        assert fake_conn.closed is True
        assert fake_conn.commits == 0
        assert fake_conn.rollbacks == 0

    def test_deadline_during_sleep_yields_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([_AsyncStep(row=(False,))])
        deadline = (timezone.utcnow() + timedelta(seconds=0.3)).isoformat()
        trigger = _base_trigger(
            poke_interval=0.1, deadline_iso=deadline, max_checks=None
        )
        events = _collect_trigger_events(trigger)

        assert len(events) == 1
        event = events[0]
        assert event['status'] == 'timeout'
        assert isinstance(event['attempts'], int)
        assert event['attempts'] >= 1
        assert len(harness.connections) == event['attempts']
        for fake_conn in harness.connections:
            assert fake_conn.rollbacks == 1
            assert fake_conn.closes == 1
            assert fake_conn.commits == 0


class TestPostgresSqlSensorTriggerPolling:
    """Verify async polling outcomes and connection cleanup semantics."""

    def test_run_immediate_truthy_result_with_parameters(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([_AsyncStep(row=(1,))])
        trigger = _base_trigger(
            sql='SELECT count(*) FROM t WHERE id = %s',
            parameters=('abc', 2),
        )
        events = _collect_trigger_events(trigger)

        assert events == [{'status': 'success', 'attempts': 1}]
        assert harness.connect_calls[0]['autocommit'] is False
        assert harness.connect_calls[0]['password'] == 'conn-s3cr3t'  # noqa: S105
        fake_conn = harness.connections[0]
        assert fake_conn.executed == [
            ('SELECT count(*) FROM t WHERE id = %s', (('abc', 2),))
        ]
        assert fake_conn.fetchone_calls == 1
        assert fake_conn.rollbacks == 1
        assert fake_conn.closes == 1
        assert fake_conn.commits == 0

    def test_run_false_false_true_uses_fresh_rolled_back_connections(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([
            _AsyncStep(row=(False,)),
            _AsyncStep(row=(False,)),
            _AsyncStep(row=(True,)),
        ])
        trigger = _base_trigger()
        events = _collect_trigger_events(trigger)

        assert events == [{'status': 'success', 'attempts': 3}]
        assert len(harness.connections) == 3
        for fake_conn in harness.connections:
            assert fake_conn.executed == [('SELECT 1', ())]
            assert fake_conn.rollbacks == 1
            assert fake_conn.closes == 1
            assert fake_conn.commits == 0

    def test_run_exhausts_max_checks(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([_AsyncStep(row=(False,))])
        trigger = _base_trigger(max_checks=2)
        events = _collect_trigger_events(trigger)

        assert events == [{'status': 'exhausted', 'attempts': 2}]
        assert len(harness.connections) == 2
        for fake_conn in harness.connections:
            assert fake_conn.rollbacks == 1
            assert fake_conn.closes == 1
            assert fake_conn.commits == 0

    @pytest.mark.parametrize(
        ('fail_on_empty', 'has_description'),
        [
            pytest.param(False, True, id='row-none-empty-allowed'),
            pytest.param(False, False, id='no-description-empty-allowed'),
            pytest.param(True, True, id='row-none-empty-fails'),
            pytest.param(True, False, id='no-description-empty-fails'),
        ],
    )
    def test_fail_on_empty_handles_none_row_and_no_description(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
        fail_on_empty: bool,
        has_description: bool,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([
            _AsyncStep(row=None, has_description=has_description)
        ])
        trigger = _base_trigger(
            fail_on_empty=fail_on_empty,
            max_checks=1 if not fail_on_empty else None,
        )
        events = _collect_trigger_events(trigger)

        assert len(events) == 1
        event = events[0]
        if fail_on_empty:
            assert event['status'] == 'error'
            assert event['error_type'] == 'EmptyResult'
            assert event['attempts'] == 1
            assert 'No rows returned' in event['message']
        else:
            assert event == {'status': 'exhausted', 'attempts': 1}
        fake_conn = harness.connections[0]
        expected_fetchone = 1 if has_description else 0
        assert fake_conn.fetchone_calls == expected_fetchone
        assert fake_conn.rollbacks == 1
        assert fake_conn.closes == 1
        assert fake_conn.commits == 0

    def test_connection_error_yields_error_event(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        harness = psycopg_harness([
            _AsyncStep(connect_error=RuntimeError('connection refused'))
        ])
        trigger = _base_trigger(max_checks=1)
        events = _collect_trigger_events(trigger)

        assert events == [
            {
                'status': 'error',
                'error_type': 'RuntimeError',
                'attempts': 1,
                'message': 'connection refused',
            }
        ]
        assert harness.connections == []
        assert len(harness.connect_calls) == 1
        assert harness.connect_calls[0]['autocommit'] is False

    def test_cancelled_error_propagates_after_cancel_safe_and_close(
        self,
        monkeypatch: pytest.MonkeyPatch,
        psycopg_harness: Any,
    ) -> None:
        conn = _fake_aio_connection()
        _patch_aget_connection(monkeypatch, conn)
        started = asyncio.Event()
        harness = psycopg_harness([_AsyncStep(hang=True, started=started)])
        trigger = _base_trigger(poke_interval=1.0, max_checks=2)

        async def _exercise() -> None:
            agen = cast('AsyncGenerator[Any, None]', trigger.run())

            async def _next_event() -> Any:
                return await anext(agen)

            task = asyncio.create_task(_next_event())
            await asyncio.wait_for(started.wait(), timeout=1.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert task.cancelled()
            await agen.aclose()

        asyncio.run(_exercise())
        assert len(harness.connections) == 1
        fake_conn = harness.connections[0]
        assert fake_conn.cancel_safe_calls == 1
        assert fake_conn.closes == 1
        assert fake_conn.closed is True
        assert fake_conn.commits == 0
        assert fake_conn.rollbacks == 0
