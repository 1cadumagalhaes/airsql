"""PostgreSQL 16 integration tests for multi-transfer watcher mode (#91)."""

from __future__ import annotations

import asyncio
import copy
import threading
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pytest
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowException
from sqlalchemy import text

from airsql import _recovery as recovery
from airsql.transfers import gcs_postgres
from airsql.transfers import watcher as watcher_mod
from airsql.transfers.watcher import (
    MultiTransferTaskGroup,
    MultiTransferWatcherSensor,
    MultiTransferWatcherTrigger,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from airflow.sdk import Context
    from sqlalchemy import Engine

    from tests.integration.conftest import FakeGCSHook, FakeGCSStore

pytestmark = pytest.mark.integration


class _InMemoryTaskStateStore:
    """Thread-safe in-memory stand-in for Airflow's task_state_store."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.data: dict[str, Any] = {}

    def get(self, key: str) -> Any:
        with self._lock:
            val = self.data.get(key)
            return copy.deepcopy(val) if val is not None else None

    def set(self, key: str, value: Any, retention: Any = None) -> None:
        _ = retention
        with self._lock:
            self.data[key] = copy.deepcopy(value)

    def delete(self, key: str) -> None:
        with self._lock:
            self.data.pop(key, None)


class _InMemoryXComBus:
    """Thread-safe in-memory XCom bus scoped by dag/run/task/key/map index."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: dict[tuple[str, str, str, str, int], Any] = {}

    def clear(self) -> None:
        with self._lock:
            self._values.clear()

    def xcom_push(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
        value: Any,
        map_index: int = -1,
    ) -> None:
        with self._lock:
            self._values[(dag_id, run_id, task_id, key, map_index)] = copy.deepcopy(
                value
            )

    def xcom_pull(
        self,
        task_ids: Any = None,
        key: str = 'return_value',
        map_indexes: Any = None,
        dag_id: str | None = None,
        run_id: str | None = None,
    ) -> Any:
        if dag_id is None or run_id is None or task_ids is None:
            return None
        task_list = [task_ids] if isinstance(task_ids, str) else list(task_ids)
        map_index = _normalize_map_index(map_indexes)
        with self._lock:
            for task_id in task_list:
                lookup = (dag_id, run_id, str(task_id), key, map_index)
                if lookup in self._values:
                    return copy.deepcopy(self._values[lookup])
        return None

    async def axcom_pull(
        self,
        task_ids: Any = None,
        key: str = 'return_value',
        map_indexes: Any = None,
        dag_id: str | None = None,
        run_id: str | None = None,
    ) -> Any:
        return self.xcom_pull(
            task_ids=task_ids,
            key=key,
            map_indexes=map_indexes,
            dag_id=dag_id,
            run_id=run_id,
        )


def _normalize_map_index(value: Any) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, (list, tuple)) and value:
        first = value[0]
        if isinstance(first, int) and not isinstance(first, bool):
            return first
    return -1


class _FakeTaskInstance:
    """Minimal TaskInstance exposing xcom_push/xcom_pull/axcom_pull."""

    def __init__(
        self,
        bus: _InMemoryXComBus,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int = 1,
        map_index: int = -1,
    ) -> None:
        self._bus = bus
        self.dag_id = dag_id
        self.run_id = run_id
        self.task_id = task_id
        self.try_number = try_number
        self.map_index = map_index

    def xcom_push(self, key: str, value: Any) -> None:
        self._bus.xcom_push(
            dag_id=self.dag_id,
            run_id=self.run_id,
            task_id=self.task_id,
            key=key,
            value=value,
            map_index=self.map_index,
        )

    def xcom_pull(
        self,
        task_ids: Any = None,
        key: str = 'return_value',
        map_indexes: Any = None,
        dag_id: str | None = None,
        run_id: str | None = None,
    ) -> Any:
        return self._bus.xcom_pull(
            task_ids=task_ids,
            key=key,
            map_indexes=map_indexes,
            dag_id=dag_id or self.dag_id,
            run_id=run_id or self.run_id,
        )

    async def axcom_pull(
        self,
        task_ids: Any = None,
        key: str = 'return_value',
        map_indexes: Any = None,
        dag_id: str | None = None,
        run_id: str | None = None,
    ) -> Any:
        return self.xcom_pull(
            task_ids=task_ids,
            key=key,
            map_indexes=map_indexes,
            dag_id=dag_id or self.dag_id,
            run_id=run_id or self.run_id,
        )


def _patch_gcs(monkeypatch: pytest.MonkeyPatch, fake_gcs_hook: FakeGCSHook) -> None:
    monkeypatch.setattr(
        'airsql.transfers._pg_copy.GCSHook',
        lambda *args, **kwargs: fake_gcs_hook,
    )


def _patch_producer_state(
    monkeypatch: pytest.MonkeyPatch,
    *,
    state: str,
) -> None:
    def _get_task_states(
        *,
        dag_id: str,
        task_ids: list[str],
        run_ids: list[str],
        **kwargs: Any,
    ) -> dict[str, dict[str, str]]:
        _ = dag_id, kwargs
        return {run_id: {task_id: state for task_id in task_ids} for run_id in run_ids}

    monkeypatch.setattr(
        watcher_mod.RuntimeTaskInstance,
        'get_task_states',
        staticmethod(_get_task_states),
    )


def _make_context(
    ti: _FakeTaskInstance,
    *,
    store: _InMemoryTaskStateStore | None = None,
) -> Context:
    context: dict[str, Any] = {
        'ti': ti,
        'task_instance': ti,
        'dag_id': ti.dag_id,
        'run_id': ti.run_id,
        'task_id': ti.task_id,
        'try_number': ti.try_number,
    }
    if store is not None:
        context['task_state_store'] = store
    return cast('Context', context)


def _build_watcher_group(
    dag_id: str,
    transfers: list[dict[str, Any]],
    **options: Any,
) -> MultiTransferTaskGroup:
    dag = DAG(
        dag_id,
        schedule=None,
        start_date=datetime(2025, 1, 1, tzinfo=UTC),
    )
    with dag:
        return MultiTransferTaskGroup(
            'mt',
            transfers,
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            **options,
        )


def _watchers_by_index(
    group: MultiTransferTaskGroup,
) -> dict[int, MultiTransferWatcherSensor]:
    return {watcher.item_index: watcher for watcher in group.watcher_list}


def _run_trigger(trigger: MultiTransferWatcherTrigger) -> dict[str, Any]:
    async def _collect() -> list[Any]:
        return [event.payload async for event in trigger.run()]

    events = asyncio.run(_collect())
    assert len(events) == 1
    payload = events[0]
    assert isinstance(payload, dict)
    return cast('dict[str, Any]', payload)


def _run_watcher(
    sensor: MultiTransferWatcherSensor,
    *,
    bus: _InMemoryXComBus,
    dag_id: str,
    run_id: str,
    try_number: int = 1,
    store: _InMemoryTaskStateStore | None = None,
) -> dict[str, Any]:
    ti = _FakeTaskInstance(
        bus,
        dag_id=dag_id,
        run_id=run_id,
        task_id=sensor.task_id,
        try_number=try_number,
    )
    trigger = MultiTransferWatcherTrigger(
        producer_task_id=sensor.producer_task_id,
        item_id=sensor.item_id,
        item_index=sensor.item_index,
        xcom_key=sensor.xcom_key,
        poke_interval=0.01,
        producer_map_index=-1,
        dag_id=dag_id,
        run_id=run_id,
        try_number=try_number,
    )
    cast('Any', trigger).task_instance = ti
    event = _run_trigger(trigger)
    return sensor.execute_complete(_make_context(ti, store=store), event)


def _item_payload(
    bus: _InMemoryXComBus,
    *,
    dag_id: str,
    run_id: str,
    producer_task_id: str,
    sensor: MultiTransferWatcherSensor,
) -> dict[str, Any]:
    raw = bus.xcom_pull(
        task_ids=producer_task_id,
        key=sensor.xcom_key,
        map_indexes=-1,
        dag_id=dag_id,
        run_id=run_id,
    )
    assert isinstance(raw, dict)
    return cast('dict[str, Any]', raw)


def _record_load_calls(
    monkeypatch: pytest.MonkeyPatch,
    *,
    before: Callable[[str], None] | None = None,
    after: Callable[[str, BaseException | None], None] | None = None,
) -> list[str]:
    real_load = gcs_postgres.load_gcs_to_postgres
    lock = threading.Lock()
    calls: list[str] = []

    def _wrapped(*args: Any, **kwargs: Any) -> Any:
        target = str(args[2] if len(args) > 2 else kwargs['target_table'])
        with lock:
            calls.append(target)
        if before is not None:
            before(target)
        err: BaseException | None = None
        try:
            return real_load(*args, **kwargs)
        except BaseException as exc:
            err = exc
            raise
        finally:
            if after is not None:
                after(target, err)

    monkeypatch.setattr(gcs_postgres, 'load_gcs_to_postgres', _wrapped)
    return calls


def _read_table(pg_engine: Engine, table: str, columns: str) -> list[tuple[Any, ...]]:
    query = f'SELECT {columns} FROM {table} ORDER BY id'  # noqa: S608
    with pg_engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(query)).fetchall()]


def _build_multirow_csv(table_idx: int, num_rows: int) -> bytes:
    lines = ['id,name,val']
    base = table_idx * 1000
    lines.extend(
        f'{row_id},t{table_idx:02d}_r{row_id},{base + row_id}'
        for row_id in range(1, num_rows + 1)
    )
    return ('\n'.join(lines) + '\n').encode('utf-8')


def _expected_multirow(table_idx: int, num_rows: int) -> list[tuple[Any, ...]]:
    base = table_idx * 1000
    return [
        (row_id, f't{table_idx:02d}_r{row_id}', base + row_id)
        for row_id in range(1, num_rows + 1)
    ]


def _create_watcher_tables(
    pg_engine: Engine,
    gcs_store: FakeGCSStore,
) -> tuple[list[dict[str, Any]], list[int]]:
    ddl: list[str] = []
    transfers: list[dict[str, Any]] = []
    row_counts: list[int] = []
    for idx in range(6):
        table = f'public.mtw_{idx}'
        obj = f'mtw_{idx}.csv'
        if idx == 2:
            ddl.append(
                f'CREATE TABLE {table} (id INTEGER PRIMARY KEY, '
                'score INTEGER NOT NULL CHECK (score > 0));'
            )
            gcs_store.put('bkt', obj, b'id,score\n1,10\n2,-5\n')
            row_counts.append(3)
        else:
            num_rows = idx + 2
            ddl.append(
                f'CREATE TABLE {table} (id INTEGER PRIMARY KEY, '
                'name TEXT NOT NULL, val INTEGER NOT NULL);'
            )
            gcs_store.put('bkt', obj, _build_multirow_csv(idx, num_rows))
            row_counts.append(num_rows)
        transfers.append({
            'direction': 'gcs_to_postgres',
            'target_table_name': table,
            'object_name': obj,
            'replace': True,
        })
    with pg_engine.begin() as conn:
        conn.execute(text('\n'.join(ddl)))
    return transfers, row_counts


def _assert_watcher_tables(pg_engine: Engine) -> None:
    for idx in range(6):
        if idx == 2:
            rows = _read_table(pg_engine, 'public.mtw_2', 'id, score')
            assert rows == [(1, 10), (2, 20), (3, 30)]
        else:
            rows = _read_table(pg_engine, f'public.mtw_{idx}', 'id, name, val')
            assert rows == _expected_multirow(idx, idx + 2)


def _create_checkpoint_tables(
    pg_engine: Engine,
    gcs_store: FakeGCSStore,
) -> list[dict[str, Any]]:
    with pg_engine.begin() as conn:
        conn.execute(
            text("""
                CREATE TABLE public.mtck_0 (
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL
                );
                CREATE TABLE public.mtck_1 (
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL
                );
                CREATE TABLE public.mtck_2 (
                    id INTEGER PRIMARY KEY,
                    score INTEGER NOT NULL CHECK (score > 0)
                );
                CREATE TABLE public.mtck_3 (
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL
                );
            """)
        )
    gcs_store.put('bkt', 'mtck_0.csv', b'id,name\n1,a\n2,b\n')
    gcs_store.put('bkt', 'mtck_1.csv', b'id,name\n1,c\n2,d\n3,e\n')
    gcs_store.put('bkt', 'mtck_2.csv', b'id,score\n1,10\n2,-5\n')
    gcs_store.put('bkt', 'mtck_3.csv', b'id,name\n1,final\n')
    return [
        {
            'direction': 'gcs_to_postgres',
            'target_table_name': f'public.mtck_{idx}',
            'object_name': f'mtck_{idx}.csv',
            'replace': True,
        }
        for idx in range(4)
    ]


def _assert_checkpoint_tables(pg_engine: Engine) -> None:
    assert _read_table(pg_engine, 'public.mtck_0', 'id, name') == [(1, 'a'), (2, 'b')]
    assert _read_table(pg_engine, 'public.mtck_1', 'id, name') == [
        (1, 'c'),
        (2, 'd'),
        (3, 'e'),
    ]
    assert _read_table(pg_engine, 'public.mtck_2', 'id, score') == [
        (1, 10),
        (2, 20),
        (3, 30),
    ]
    assert _read_table(pg_engine, 'public.mtck_3', 'id, name') == [(1, 'final')]


def _create_cancel_tables(
    pg_engine: Engine,
    gcs_store: FakeGCSStore,
) -> list[dict[str, Any]]:
    ddl: list[str] = []
    transfers: list[dict[str, Any]] = []
    for idx in range(6):
        table = f'public.mtc_{idx}'
        obj = f'mtc_{idx}.csv'
        ddl.append(
            f'CREATE TABLE {table} (id INTEGER PRIMARY KEY, name TEXT NOT NULL);'
        )
        gcs_store.put('bkt', obj, f'id,name\n1,c{idx}_a\n2,c{idx}_b\n'.encode())
        transfers.append({
            'direction': 'gcs_to_postgres',
            'target_table_name': table,
            'object_name': obj,
            'replace': True,
        })
    with pg_engine.begin() as conn:
        conn.execute(text('\n'.join(ddl)))
    return transfers


def _expected_cancel_rows(table_idx: int) -> list[tuple[Any, ...]]:
    return [(1, f'c{table_idx}_a'), (2, f'c{table_idx}_b')]


class TestMultiTransferWatcherPostgres:
    """#91: watcher-mode batch execution against real PostgreSQL 16."""

    def test_partial_failure_and_single_item_watcher_retry_postgres(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _patch_producer_state(monkeypatch, state='success')
        transfers, row_counts = _create_watcher_tables(pg_engine, gcs_store)
        dag_id = 'dag_mt_watcher_s1'
        run_id = 'run_mt_watcher_s1'
        group = _build_watcher_group(
            dag_id,
            transfers,
            max_workers=4,
            on_item_failure='continue',
            fail_producer_on_item_failure=False,
        )
        store = _InMemoryTaskStateStore()
        bus = _InMemoryXComBus()
        producer_ti = _FakeTaskInstance(
            bus,
            dag_id=dag_id,
            run_id=run_id,
            task_id=group.producer.task_id,
            try_number=1,
        )
        results = group.producer.execute(_make_context(producer_ti, store=store))
        assert [r['status'] for r in results] == [
            'success',
            'success',
            'failed',
            'success',
            'success',
            'success',
        ]
        assert group.producer.last_results == results
        watchers = _watchers_by_index(group)
        for idx in range(6):
            if idx == 2:
                with pytest.raises(AirflowException, match='failed'):
                    _run_watcher(
                        watchers[idx],
                        bus=bus,
                        dag_id=dag_id,
                        run_id=run_id,
                        store=store,
                    )
                continue
            watched = _run_watcher(
                watchers[idx],
                bus=bus,
                dag_id=dag_id,
                run_id=run_id,
                store=store,
            )
            assert watched['status'] == 'success'
            assert watched['rows_loaded'] == row_counts[idx]

        gcs_store.put('bkt', 'mtw_2.csv', b'id,score\n1,10\n2,20\n3,30\n')
        retry_calls = _record_load_calls(monkeypatch)
        retried = _run_watcher(
            watchers[2],
            bus=bus,
            dag_id=dag_id,
            run_id=run_id,
            try_number=2,
            store=store,
        )
        assert retry_calls == ['public.mtw_2']
        assert retried['status'] == 'success'
        assert retried['rows_loaded'] == 3
        assert retried['fallback_executed'] is True
        _assert_watcher_tables(pg_engine)

    def test_checkpoint_reuse_across_producer_retry_with_watchers_postgres(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _patch_producer_state(monkeypatch, state='success')
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
        transfers = _create_checkpoint_tables(pg_engine, gcs_store)
        dag_id = 'dag_mt_watcher_s2'
        run_id = 'run_mt_watcher_s2'
        group = _build_watcher_group(
            dag_id,
            transfers,
            max_workers=1,
            on_item_failure='fail_fast',
        )
        store = _InMemoryTaskStateStore()
        bus = _InMemoryXComBus()
        producer_ti = _FakeTaskInstance(
            bus,
            dag_id=dag_id,
            run_id=run_id,
            task_id=group.producer.task_id,
            try_number=1,
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            group.producer.execute(_make_context(producer_ti, store=store))

        watchers = _watchers_by_index(group)
        first_payloads = {
            idx: _item_payload(
                bus,
                dag_id=dag_id,
                run_id=run_id,
                producer_task_id=group.producer.task_id,
                sensor=watchers[idx],
            )
            for idx in range(4)
        }
        assert first_payloads[0]['status'] == 'success'
        assert first_payloads[1]['status'] == 'success'
        assert first_payloads[2]['status'] == 'failed'
        assert first_payloads[3]['status'] == 'cancelled'
        assert first_payloads[3]['not_started'] is True

        gcs_store.put('bkt', 'mtck_2.csv', b'id,score\n1,10\n2,20\n3,30\n')
        bus.clear()
        attempt_2_calls = _record_load_calls(monkeypatch)
        retry_ti = _FakeTaskInstance(
            bus,
            dag_id=dag_id,
            run_id=run_id,
            task_id=group.producer.task_id,
            try_number=2,
        )
        retry_results = group.producer.execute(_make_context(retry_ti, store=store))
        assert attempt_2_calls == ['public.mtck_2', 'public.mtck_3']
        assert [r['index'] for r in retry_results] == [0, 1, 2, 3]
        assert [r['status'] for r in retry_results] == ['success'] * 4
        assert [r['rows_loaded'] for r in retry_results] == [2, 3, 3, 1]
        second_payloads = {
            idx: _item_payload(
                bus,
                dag_id=dag_id,
                run_id=run_id,
                producer_task_id=group.producer.task_id,
                sensor=watchers[idx],
            )
            for idx in range(4)
        }
        assert second_payloads[0]['from_checkpoint'] is True
        assert second_payloads[1]['from_checkpoint'] is True
        assert second_payloads[2]['from_checkpoint'] is False
        assert second_payloads[3]['from_checkpoint'] is False

        for idx in range(4):
            watched = _run_watcher(
                watchers[idx],
                bus=bus,
                dag_id=dag_id,
                run_id=run_id,
                store=store,
            )
            assert watched['status'] == 'success'
            assert watched['rows_loaded'] == [2, 3, 3, 1][idx]
        _assert_checkpoint_tables(pg_engine)

    def test_cooperative_cancellation_notifies_watchers_postgres(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _patch_producer_state(monkeypatch, state='failed')
        transfers = _create_cancel_tables(pg_engine, gcs_store)
        dag_id = 'dag_mt_watcher_s3'
        run_id = 'run_mt_watcher_s3'
        group = _build_watcher_group(
            dag_id,
            transfers,
            max_workers=2,
            on_item_failure='continue',
            fail_producer_on_item_failure=False,
        )
        store = _InMemoryTaskStateStore()
        bus = _InMemoryXComBus()
        second_started = threading.Event()
        release_second = threading.Event()

        def _before(target: str) -> None:
            if target == 'public.mtc_1':
                second_started.set()
                assert release_second.wait(timeout=5.0)
            elif target == 'public.mtc_0':
                assert second_started.wait(timeout=5.0)

        def _after(target: str, err: BaseException | None) -> None:
            _ = err
            if target == 'public.mtc_0':
                group.producer.on_kill()
                release_second.set()

        _record_load_calls(monkeypatch, before=_before, after=_after)
        producer_ti = _FakeTaskInstance(
            bus,
            dag_id=dag_id,
            run_id=run_id,
            task_id=group.producer.task_id,
            try_number=1,
        )
        with pytest.raises(AirflowException, match='cancelled'):
            group.producer.execute(_make_context(producer_ti, store=store))

        watchers = _watchers_by_index(group)
        payloads = {
            idx: _item_payload(
                bus,
                dag_id=dag_id,
                run_id=run_id,
                producer_task_id=group.producer.task_id,
                sensor=watchers[idx],
            )
            for idx in range(6)
        }
        for idx in (0, 1):
            assert payloads[idx]['status'] == 'success'
            assert payloads[idx]['rows_loaded'] == 2
            watched = _run_watcher(
                watchers[idx],
                bus=bus,
                dag_id=dag_id,
                run_id=run_id,
                store=store,
            )
            assert watched['status'] == 'success'
            assert watched['rows_loaded'] == 2
            assert _read_table(pg_engine, f'public.mtc_{idx}', 'id, name') == (
                _expected_cancel_rows(idx)
            )
        for idx in range(2, 6):
            assert payloads[idx]['status'] == 'cancelled'
            assert payloads[idx]['not_started'] is True
            with pytest.raises(AirflowException, match='cancelled'):
                _run_watcher(
                    watchers[idx],
                    bus=bus,
                    dag_id=dag_id,
                    run_id=run_id,
                    store=store,
                )
            assert _read_table(pg_engine, f'public.mtc_{idx}', 'id, name') == []
