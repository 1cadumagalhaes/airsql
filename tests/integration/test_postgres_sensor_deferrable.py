"""PostgreSQL 16 integration tests for PostgresSqlSensor deferrable & reschedule."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import json
import socket
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest
from airflow.sdk import timezone
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowRescheduleException,
    AirflowSensorTimeout,
    AirflowSkipException,
    TaskDeferred,
)
from sqlalchemy import text

from airsql.sensors._postgres_trigger import PostgresSqlSensorTrigger
from airsql.sensors.postgres import PostgresSqlSensor

if TYPE_CHECKING:
    from collections.abc import Callable

    from airflow.sdk import Context
    from sqlalchemy import Engine

pytestmark = pytest.mark.integration


class _FakeTI:
    """Minimal Airflow TaskInstance XCom double for integration tests."""

    def __init__(
        self,
        *,
        task_id: str = 'pg_sensor',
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

    def xcom_pull(
        self,
        task_ids: str | None = None,
        key: str = 'return_value',
        map_indexes: int | None = None,
    ) -> Any:
        tid = task_ids or self.task_id
        m_idx = self.map_index if map_indexes is None else map_indexes
        return self._scoped_xcoms.get((tid, m_idx, key))

    def xcom_push(self, key: str, value: Any) -> None:
        self.xcoms[key] = value
        self._scoped_xcoms[(self.task_id, self.map_index, key)] = value

    def get_first_reschedule_date(self, context: Context) -> Any:
        return None


def _ti_ctx(ti: _FakeTI) -> Context:
    return cast('Context', {'ti': ti})


async def _run_first_event(trigger: PostgresSqlSensorTrigger) -> dict[str, Any]:
    async for event in trigger.run():
        return cast('dict[str, Any]', event.payload)
    raise AssertionError('Trigger exited without yielding an event')


def _unused_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return int(sock.getsockname()[1])


def _count_pg_stat(pg_engine: Engine, predicate_sql: str) -> int:
    query = (
        'SELECT count(*) FROM pg_stat_activity '  # noqa: S608
        'WHERE datname = current_database() '
        'AND pid <> pg_backend_pid() '
        f'AND {predicate_sql}'
    )
    with pg_engine.connect() as conn:
        return int(conn.execute(text(query)).scalar_one())


def _wait_for_pg_stat_zero(
    pg_engine: Engine,
    predicate_sql: str,
    *,
    timeout_s: float = 1.0,
) -> int:
    deadline = time.monotonic() + timeout_s
    remaining = _count_pg_stat(pg_engine, predicate_sql)
    while remaining > 0 and time.monotonic() < deadline:
        time.sleep(0.05)
        remaining = _count_pg_stat(pg_engine, predicate_sql)
    return remaining


class TestDeferrablePollingAndParams:
    """True path polling and parameterized SQL against real PostgreSQL 16."""

    def test_deferrable_polling_waits_for_row_update(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.sensor_ready (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    ready BOOLEAN NOT NULL
                );
                INSERT INTO public.sensor_ready (id, name, ready)
                VALUES (1, 'job_a', false);
            """)
            )

        ti = _FakeTI(task_id='pg_defer_ready')
        ctx = _ti_ctx(ti)
        sensor = PostgresSqlSensor(
            task_id='pg_defer_ready',
            conn_id='postgres_default',
            sql='SELECT ready FROM public.sensor_ready WHERE id = %s',
            parameters=(1,),
            deferrable=True,
            poke_interval=0.05,
            poke_retries=20,
            timeout=10,
        )

        with pytest.raises(TaskDeferred) as exc_info:
            sensor.execute(ctx)

        trigger = cast('PostgresSqlSensorTrigger', exc_info.value.trigger)
        assert isinstance(trigger, PostgresSqlSensorTrigger)

        async def _scenario() -> dict[str, Any]:
            async def _mark_ready() -> None:
                await asyncio.sleep(0.15)
                async with await psycopg.AsyncConnection.connect(
                    pg_conn_url, autocommit=True
                ) as conn:
                    await conn.execute(
                        'UPDATE public.sensor_ready SET ready = true WHERE id = 1'
                    )

            updater = asyncio.create_task(_mark_ready())
            try:
                return await _run_first_event(trigger)
            finally:
                await updater

        event = asyncio.run(_scenario())
        assert event['status'] == 'success'
        assert event['attempts'] >= 2

        assert sensor.execute_complete(ctx, event) is True
        assert ti.xcoms[sensor._poke_count_xcom_key(ti)] == event['attempts']

    @pytest.mark.parametrize(
        ('sql', 'parameters', 'expected_status'),
        [
            (
                'SELECT ready FROM public.sensor_params WHERE id = %s AND name = %s',
                (1, 'alpha'),
                'success',
            ),
            (
                'SELECT ready FROM public.sensor_params WHERE id = %s AND name = %s',
                [1, 'alpha'],
                'success',
            ),
            (
                (
                    'SELECT ready FROM public.sensor_params '
                    'WHERE id = %(id)s AND name = %(name)s'
                ),
                {'id': 1, 'name': 'alpha'},
                'success',
            ),
            (
                'SELECT ready FROM public.sensor_params WHERE id = %s AND name = %s',
                (2, 'beta'),
                'exhausted',
            ),
            (
                (
                    'SELECT ready FROM public.sensor_params '
                    'WHERE id = %(id)s AND name = %(name)s'
                ),
                {'id': 2, 'name': 'beta'},
                'exhausted',
            ),
        ],
    )
    def test_parameterized_sql_positional_and_named(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        sql: str,
        parameters: tuple[Any, ...] | list[Any] | dict[str, Any],
        expected_status: str,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.sensor_params (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    ready BOOLEAN NOT NULL
                );
                INSERT INTO public.sensor_params (id, name, ready) VALUES
                    (1, 'alpha', true),
                    (2, 'beta', false);
            """)
            )

        trigger = PostgresSqlSensorTrigger(
            sql=sql,
            conn_id='postgres_default',
            parameters=parameters,
            poke_interval=0.02,
            max_checks=1,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=10)).isoformat(),
        )
        event = asyncio.run(_run_first_event(trigger))
        assert event['status'] == expected_status
        assert event['attempts'] == 1


class TestPokeLimitAndEmptyResult:
    """Retry-before-skip exhaustion and fail_on_empty behavior against PG16."""

    def test_false_exhausts_at_poke_retries_plus_one_and_skips(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.sensor_false (ready BOOLEAN NOT NULL);
                INSERT INTO public.sensor_false (ready) VALUES (false);
            """)
            )

        ti = _FakeTI(task_id='pg_exhaust')
        ctx = _ti_ctx(ti)
        sensor = PostgresSqlSensor(
            task_id='pg_exhaust',
            conn_id='postgres_default',
            sql='SELECT ready FROM public.sensor_false',
            deferrable=True,
            poke_interval=0.02,
            poke_retries=2,
            timeout=10,
        )

        with pytest.raises(TaskDeferred) as exc_info:
            sensor.execute(ctx)

        trigger = cast('PostgresSqlSensorTrigger', exc_info.value.trigger)
        assert trigger.max_checks == 3

        event = asyncio.run(_run_first_event(trigger))
        assert event == {'status': 'exhausted', 'attempts': 3}

        with pytest.raises(AirflowSkipException):
            sensor.execute_complete(ctx, event)
        assert ti.xcoms[sensor._poke_count_xcom_key(ti)] == 3

    def test_empty_result_respects_fail_on_empty(self) -> None:
        ti_ok = _FakeTI(task_id='pg_empty_ok')
        sensor_ok = PostgresSqlSensor(
            task_id='pg_empty_ok',
            conn_id='postgres_default',
            sql='SELECT 1 WHERE false',
            fail_on_empty=False,
            deferrable=True,
            poke_interval=0.02,
            poke_retries=1,
            timeout=10,
        )
        trigger_ok = PostgresSqlSensorTrigger(
            sql=sensor_ok.sql,
            conn_id='postgres_default',
            poke_interval=0.02,
            fail_on_empty=False,
            max_checks=2,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=10)).isoformat(),
        )
        event_ok = asyncio.run(_run_first_event(trigger_ok))
        assert event_ok == {'status': 'exhausted', 'attempts': 2}
        with pytest.raises(AirflowSkipException):
            sensor_ok.execute_complete(_ti_ctx(ti_ok), event_ok)

        ti_fail = _FakeTI(task_id='pg_empty_fail')
        sensor_fail = PostgresSqlSensor(
            task_id='pg_empty_fail',
            conn_id='postgres_default',
            sql='SELECT 1 WHERE false',
            fail_on_empty=True,
            deferrable=True,
            poke_interval=0.02,
            poke_retries=1,
            timeout=10,
        )
        trigger_fail = PostgresSqlSensorTrigger(
            sql=sensor_fail.sql,
            conn_id='postgres_default',
            poke_interval=0.02,
            fail_on_empty=True,
            max_checks=2,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=10)).isoformat(),
        )
        event_fail = asyncio.run(_run_first_event(trigger_fail))
        assert event_fail['status'] == 'error'
        assert event_fail['error_type'] == 'EmptyResult'
        assert event_fail['attempts'] == 1
        with pytest.raises(AirflowException, match='No rows returned'):
            sensor_fail.execute_complete(_ti_ctx(ti_fail), event_fail)


class TestRescheduleMode:
    """Documented mode='reschedule' behavior against real PostgreSQL 16."""

    def test_reschedule_persists_xcom_skips_after_retries_and_succeeds_when_ready(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.sensor_reschedule (
                    id INTEGER PRIMARY KEY,
                    ready BOOLEAN NOT NULL
                );
                INSERT INTO public.sensor_reschedule (id, ready) VALUES (1, false);
            """)
            )

        skip_store: dict[tuple[str, int, str], Any] = {}
        s1 = PostgresSqlSensor(
            task_id='pg_resched_skip',
            conn_id='postgres_default',
            sql='SELECT ready FROM public.sensor_reschedule WHERE id = 1',
            mode='reschedule',
            poke_interval=1,
            poke_retries=1,
            timeout=30,
        )
        ti1 = _FakeTI(task_id='pg_resched_skip', xcoms=skip_store)
        with pytest.raises(AirflowRescheduleException):
            s1.execute(_ti_ctx(ti1))
        assert skip_store[('pg_resched_skip', -1, s1._poke_count_xcom_key(ti1))] == 1

        s2 = PostgresSqlSensor(
            task_id='pg_resched_skip',
            conn_id='postgres_default',
            sql='SELECT ready FROM public.sensor_reschedule WHERE id = 1',
            mode='reschedule',
            poke_interval=1,
            poke_retries=1,
            timeout=30,
        )
        ti2 = _FakeTI(task_id='pg_resched_skip', xcoms=skip_store)
        with pytest.raises(AirflowSkipException):
            s2.execute(_ti_ctx(ti2))
        assert skip_store[('pg_resched_skip', -1, s2._poke_count_xcom_key(ti2))] == 2

        ok_store: dict[tuple[str, int, str], Any] = {}
        o1 = PostgresSqlSensor(
            task_id='pg_resched_ok',
            conn_id='postgres_default',
            sql='SELECT ready FROM public.sensor_reschedule WHERE id = 1',
            mode='reschedule',
            poke_interval=1,
            poke_retries=2,
            timeout=30,
        )
        ok_ti1 = _FakeTI(task_id='pg_resched_ok', xcoms=ok_store)
        with pytest.raises(AirflowRescheduleException):
            o1.execute(_ti_ctx(ok_ti1))
        assert ok_store[('pg_resched_ok', -1, o1._poke_count_xcom_key(ok_ti1))] == 1

        with pg_engine.begin() as conn:
            conn.execute(
                text('UPDATE public.sensor_reschedule SET ready = true WHERE id = 1')
            )

        o2 = PostgresSqlSensor(
            task_id='pg_resched_ok',
            conn_id='postgres_default',
            sql='SELECT ready FROM public.sensor_reschedule WHERE id = 1',
            mode='reschedule',
            poke_interval=1,
            poke_retries=2,
            timeout=30,
        )
        ok_ti2 = _FakeTI(task_id='pg_resched_ok', xcoms=ok_store)
        o2.execute(_ti_ctx(ok_ti2))
        assert ok_store[('pg_resched_ok', -1, o2._poke_count_xcom_key(ok_ti2))] == 2


class TestTimeoutAndCancellation:
    """Deadline timeout and backend query cancellation against real PG16."""

    def test_timeout_event_raises_timeout_or_skip_with_soft_fail(self) -> None:
        trigger = PostgresSqlSensorTrigger(
            sql='SELECT false',
            conn_id='postgres_default',
            poke_interval=0.1,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=0.25)).isoformat(),
        )
        event = asyncio.run(_run_first_event(trigger))
        assert event['status'] == 'timeout'

        hard_sensor = PostgresSqlSensor(
            task_id='pg_timeout_hard',
            conn_id='postgres_default',
            sql='SELECT false',
            deferrable=True,
            timeout=1,
        )
        with pytest.raises(AirflowSensorTimeout):
            hard_sensor.execute_complete(
                _ti_ctx(_FakeTI(task_id='pg_timeout_hard')), event
            )

        soft_sensor = PostgresSqlSensor(
            task_id='pg_timeout_soft',
            conn_id='postgres_default',
            sql='SELECT false',
            deferrable=True,
            soft_fail=True,
            timeout=1,
        )
        with pytest.raises(AirflowSkipException):
            soft_sensor.execute_complete(
                _ti_ctx(_FakeTI(task_id='pg_timeout_soft')), event
            )

    def test_slow_query_cancels_cleanly_on_deadline(
        self,
        pg_engine: Engine,
    ) -> None:
        trigger = PostgresSqlSensorTrigger(
            sql='SELECT pg_sleep(5), true',
            conn_id='postgres_default',
            poke_interval=0.05,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=0.4)).isoformat(),
        )
        start = time.monotonic()
        event = asyncio.run(_run_first_event(trigger))
        elapsed = time.monotonic() - start

        assert event['status'] == 'timeout'
        assert elapsed < 3.0

        active_sleep = _wait_for_pg_stat_zero(
            pg_engine,
            "state <> 'idle' AND query ILIKE '%pg_sleep%'",
            timeout_s=1.0,
        )
        assert active_sleep == 0


class TestConnectionErrors:
    """Secret redaction, unreachable port, and missing conn_id against PG16."""

    def test_bad_password_redacts_secret_and_raises_airflow_exception(
        self,
        pg_conn_url: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        secret = 's3cr3t-pg-pass-xyz'  # noqa: S105
        parts = urlsplit(pg_conn_url)
        user = parts.username or 'postgres'
        host = parts.hostname or '127.0.0.1'
        port = f':{parts.port}' if parts.port is not None else ''
        bad_url = urlunsplit((
            parts.scheme,
            f'{user}:{secret}@{host}{port}',
            parts.path,
            parts.query,
            parts.fragment,
        ))
        monkeypatch.setenv('AIRFLOW_CONN_PG_BAD_PASS_59', bad_url)

        trigger = PostgresSqlSensorTrigger(
            sql='SELECT true',
            conn_id='pg_bad_pass_59',
            poke_interval=0.05,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=10)).isoformat(),
        )
        event = asyncio.run(_run_first_event(trigger))
        assert event['status'] == 'error'
        assert secret not in event['message']

        sensor = PostgresSqlSensor(
            task_id='pg_bad_pass_sensor',
            conn_id='pg_bad_pass_59',
            sql='SELECT true',
            deferrable=True,
        )
        with pytest.raises(AirflowException) as exc_info:
            sensor.execute_complete(
                _ti_ctx(_FakeTI(task_id='pg_bad_pass_sensor')), event
            )
        assert secret not in str(exc_info.value)

    def test_unreachable_port_yields_error_not_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dead_port = _unused_local_port()
        conn_json = json.dumps({
            'conn_type': 'postgres',
            'host': '127.0.0.1',
            'port': dead_port,
            'login': 'test',
            'password': 'unused-password-59',
            'schema': 'test',
            'extra': {'connect_timeout': 1},
        })
        monkeypatch.setenv('AIRFLOW_CONN_PG_DEAD_PORT_59', conn_json)

        trigger = PostgresSqlSensorTrigger(
            sql='SELECT true',
            conn_id='pg_dead_port_59',
            poke_interval=0.05,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=15)).isoformat(),
        )
        event = asyncio.run(_run_first_event(trigger))
        assert event['status'] == 'error'

        sensor = PostgresSqlSensor(
            task_id='pg_dead_port_sensor',
            conn_id='pg_dead_port_59',
            sql='SELECT true',
            deferrable=True,
        )
        with pytest.raises(AirflowException):
            sensor.execute_complete(
                _ti_ctx(_FakeTI(task_id='pg_dead_port_sensor')), event
            )

    def test_missing_conn_id_yields_error_and_raises_airflow_exception(self) -> None:
        missing_conn = 'airsql_missing_pg_conn_59'
        trigger = PostgresSqlSensorTrigger(
            sql='SELECT true',
            conn_id=missing_conn,
            poke_interval=0.05,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=10)).isoformat(),
        )
        event = asyncio.run(_run_first_event(trigger))
        assert event['status'] == 'error'

        sensor = PostgresSqlSensor(
            task_id='pg_missing_conn_sensor',
            conn_id=missing_conn,
            sql='SELECT true',
            deferrable=True,
        )
        with pytest.raises(AirflowException):
            sensor.execute_complete(
                _ti_ctx(_FakeTI(task_id='pg_missing_conn_sensor')), event
            )


class TestEventLoopAndRestart:
    """Non-blocking event loop proof and trigger restart roundtrip on real PG16."""

    def test_pg_sleep_does_not_block_triggerer_event_loop(self) -> None:
        trigger = PostgresSqlSensorTrigger(
            sql='SELECT pg_sleep(0.4), true',
            conn_id='postgres_default',
            poke_interval=0.05,
            max_checks=1,
            deadline_iso=(timezone.utcnow() + timedelta(seconds=10)).isoformat(),
        )

        async def _scenario() -> tuple[dict[str, Any], int]:
            ticks = 0
            done = asyncio.Event()

            async def _heartbeat() -> None:
                nonlocal ticks
                while not done.is_set():
                    await asyncio.sleep(0.02)
                    ticks += 1

            hb = asyncio.create_task(_heartbeat())
            try:
                event = await _run_first_event(trigger)
            finally:
                done.set()
                await hb
            return event, ticks

        event, ticks = asyncio.run(_scenario())
        assert event['attempts'] == 1
        assert ticks >= 5

    def test_trigger_restart_roundtrip_leaves_no_idle_tx_and_resumes(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.sensor_restart (
                    id INTEGER PRIMARY KEY,
                    ready BOOLEAN NOT NULL
                );
                INSERT INTO public.sensor_restart (id, ready) VALUES (1, false);
            """)
            )

        deadline_iso = (timezone.utcnow() + timedelta(seconds=15)).isoformat()
        trigger1 = PostgresSqlSensorTrigger(
            sql='SELECT ready FROM public.sensor_restart WHERE id = 1',
            conn_id='postgres_default',
            poke_interval=0.05,
            deadline_iso=deadline_iso,
            max_checks=20,
        )

        poll_done = asyncio.Event()
        orig_check = trigger1._check_once

        async def _observed_check(secret_box: list[str]) -> bool:
            result = await orig_check(secret_box)
            poll_done.set()
            return result

        monkeypatch.setattr(trigger1, '_check_once', _observed_check)

        async def _run_and_cancel() -> None:
            task = asyncio.create_task(_run_first_event(trigger1))
            await asyncio.wait_for(poll_done.wait(), timeout=5.0)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

        asyncio.run(_run_and_cancel())

        idle_in_tx = _wait_for_pg_stat_zero(
            pg_engine,
            "state = 'idle in transaction'",
            timeout_s=1.0,
        )
        assert idle_in_tx == 0

        classpath, kwargs = trigger1.serialize()
        serialized_json = json.dumps(kwargs)
        assert 'postgresql://' not in serialized_json.lower()
        assert pg_conn_url not in serialized_json
        conn_password = urlsplit(pg_conn_url).password
        if conn_password:
            assert conn_password not in serialized_json

        roundtripped_kwargs = json.loads(serialized_json)
        module_name, cls_name = classpath.rsplit('.', 1)
        trigger_cls = getattr(importlib.import_module(module_name), cls_name)
        trigger2 = trigger_cls(**roundtripped_kwargs)

        with pg_engine.begin() as conn:
            conn.execute(
                text('UPDATE public.sensor_restart SET ready = true WHERE id = 1')
            )

        event = asyncio.run(_run_first_event(trigger2))
        assert event['status'] == 'success'

        sensor = PostgresSqlSensor(
            task_id='pg_restart_sensor',
            conn_id='postgres_default',
            sql='SELECT ready FROM public.sensor_restart WHERE id = 1',
            deferrable=True,
        )
        assert sensor.execute_complete(
            _ti_ctx(_FakeTI(task_id='pg_restart_sensor')), event
        )

    def test_trigger_restart_after_deadline_immediately_times_out(self) -> None:
        expired_iso = (timezone.utcnow() - timedelta(seconds=1)).isoformat()
        trigger1 = PostgresSqlSensorTrigger(
            sql='SELECT true',
            conn_id='postgres_default',
            poke_interval=0.05,
            deadline_iso=expired_iso,
            max_checks=5,
        )
        classpath, kwargs = trigger1.serialize()
        roundtripped_kwargs = json.loads(json.dumps(kwargs))
        module_name, cls_name = classpath.rsplit('.', 1)
        trigger_cls = getattr(importlib.import_module(module_name), cls_name)
        trigger2 = trigger_cls(**roundtripped_kwargs)

        event = asyncio.run(_run_first_event(trigger2))
        assert event['status'] == 'timeout'
        assert event['attempts'] == 0
