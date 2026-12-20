"""Unit tests for watcher-mode multi-transfer execution (#91)."""

from __future__ import annotations

import asyncio
import json
import sys
import threading
from collections import deque
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, ClassVar, cast

import pytest
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset, TaskGroup
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowSensorTimeout,
    AirflowSkipException,
    TaskDeferred,
)
from airflow.serialization.serialized_objects import DagSerialization
from airflow.triggers.base import BaseTrigger, TriggerEvent

import airsql._recovery as recovery
import airsql.transfers as transfers_pkg
import airsql.transfers.multi as multi_module
import airsql.transfers.watcher as watcher_module
from airsql.modes import OperationSummary
from airsql.transfers import (
    MultiTransferExecutionMode,
    MultiTransferOperator,
    MultiTransferTaskGroup,
    MultiTransferWatcherSensor,
    MultiTransferWatcherTrigger,
    build_multi_transfer,
)
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.multi import (
    AmbiguousNonIdempotentRetryError,
    watcher_item_xcom_key,
)
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator


@pytest.fixture(autouse=True)
def _supported_airflow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')


class FakeTI:
    """Fake task instance sharing in-memory XCom state."""

    def __init__(
        self,
        *,
        dag_id: str = 'watch_dag',
        run_id: str = 'manual__2026-01-01',
        task_id: str = 'watch_task',
        map_index: int = -1,
        try_number: int = 1,
        xcom: dict[str, Any] | None = None,
    ) -> None:
        self.dag_id = dag_id
        self.run_id = run_id
        self.task_id = task_id
        self.map_index = map_index
        self.try_number = try_number
        self.xcom: dict[str, Any] = dict(xcom or {})
        self.pushed: list[tuple[str, Any]] = []
        self.push_threads: list[int] = []
        self.xcom_pull_calls: list[tuple[Any, Any, Any]] = []

    def xcom_push(self, key: str, value: Any, **kwargs: Any) -> None:
        _ = kwargs
        self.push_threads.append(threading.get_ident())
        self.pushed.append((key, value))
        self.xcom[key] = value

    def xcom_pull(
        self,
        task_ids: Any = None,
        key: Any = None,
        map_indexes: Any = None,
        **kwargs: Any,
    ) -> Any:
        _ = kwargs
        self.xcom_pull_calls.append((task_ids, key, map_indexes))
        return self.xcom.get(key)


class LegacyTI:
    """Task instance whose xcom_pull does not accept map_indexes."""

    def __init__(self, *, xcom: dict[str, Any] | None = None) -> None:
        self.dag_id = 'watch_dag'
        self.run_id = 'run_1'
        self.task_id = 'watch_task'
        self.map_index = -1
        self.try_number = 1
        self.xcom: dict[str, Any] = dict(xcom or {})
        self.pushed: list[tuple[str, Any]] = []
        self.xcom_pull_calls: list[tuple[Any, Any]] = []

    def xcom_push(self, key: str, value: Any) -> None:
        self.pushed.append((key, value))
        self.xcom[key] = value

    def xcom_pull(self, task_ids: Any = None, key: Any = None) -> Any:
        self.xcom_pull_calls.append((task_ids, key))
        return self.xcom.get(key)


class FakeStore:
    """In-memory task-state store with retention keyword support."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(
        self,
        key: str,
        value: Any,
        *,
        retention: Any = None,
    ) -> None:
        _ = retention
        self.data[key] = value

    def delete(self, key: str) -> None:
        self.data.pop(key, None)


class RecordingLog:
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
        _ = kwargs
        self.warnings.append(msg % args if args else msg)

    def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
        _ = msg, args, kwargs

    def error(self, msg: str, *args: Any, **kwargs: Any) -> None:
        _ = msg, args, kwargs


class DummyTrigger(BaseTrigger):
    def serialize(self) -> tuple[str, dict[str, Any]]:
        return ('dummy.Trigger', {})

    async def run(self):
        yield TriggerEvent({'status': 'success'})


def _ctx(*, ti: Any = None, store: Any = None, **extra: Any) -> Any:
    context: dict[str, Any] = {'ti': ti if ti is not None else FakeTI(), **extra}
    if store is not None:
        context['task_state_store'] = store
    return context


def _gcs_cfg(target: str = 'public.users', **extra: Any) -> dict[str, Any]:
    cfg: dict[str, Any] = {
        'target_table_name': target,
        'bucket_name': 'raw-bkt',
        'object_name': f'{target.rsplit(".", 1)[-1]}.parquet',
        'postgres_conn_id': 'pg_conn',
        'replace': True,
    }
    cfg.update(extra)
    return cfg


def _bq_pg_cfg(target: str = 'public.events', **extra: Any) -> dict[str, Any]:
    cfg: dict[str, Any] = {
        'source_project_dataset_table': 'proj.ds.events',
        'destination_table': target,
        'postgres_conn_id': 'pg_conn',
        'gcs_bucket': 'staging-bkt',
    }
    cfg.update(extra)
    return cfg


def _pg_bq_cfg(dest: str = 'proj.ds.orders', **extra: Any) -> dict[str, Any]:
    cfg: dict[str, Any] = {
        'source_project_dataset_table': 'public.orders',
        'destination_project_dataset_table': dest,
        'postgres_conn_id': 'pg_conn',
        'gcs_bucket': 'staging-bkt',
    }
    cfg.update(extra)
    return cfg


def _pg_gcs_cfg(source: str = 'public.invoices', **extra: Any) -> dict[str, Any]:
    cfg: dict[str, Any] = {
        'source_table': source,
        'bucket_name': 'export-bkt',
        'object_name': f'{source.rsplit(".", 1)[-1]}.csv',
        'postgres_conn_id': 'pg_conn',
    }
    cfg.update(extra)
    return cfg


def _gcs_item(target: str = 'public.users', **extra: Any) -> dict[str, Any]:
    return {'direction': 'gcs_to_postgres', **_gcs_cfg(target), **extra}


def _bq_item(target: str = 'public.events', **extra: Any) -> dict[str, Any]:
    return {'direction': 'bigquery_to_postgres', **_bq_pg_cfg(target), **extra}


def _pg_bq_item(dest: str = 'proj.ds.orders', **extra: Any) -> dict[str, Any]:
    return {'direction': 'postgres_to_bigquery', **_pg_bq_cfg(dest), **extra}


def _pg_gcs_item(source: str = 'public.invoices', **extra: Any) -> dict[str, Any]:
    return {'direction': 'postgres_to_gcs', **_pg_gcs_cfg(source), **extra}


def _build_group(
    transfers: list[dict[str, Any]],
    *,
    dag_id: str = 'watch_dag',
    **kwargs: Any,
) -> tuple[DAG, MultiTransferTaskGroup]:
    mode = kwargs.pop('execution_mode', 'watcher')
    with DAG(dag_id, schedule=None) as dag:
        group = build_multi_transfer(
            'mt',
            transfers,
            execution_mode=mode,
            **kwargs,
        )
        assert isinstance(group, MultiTransferTaskGroup)
        return dag, group


def _sensor(**kwargs: Any) -> MultiTransferWatcherSensor:
    defaults: dict[str, Any] = {
        'task_id': 'watch_x',
        'producer_task_id': 'producer',
        'item_id': 'item_x',
        'item_index': 0,
        'direction': 'gcs_to_postgres',
        'item_config': _gcs_cfg(),
        'emit_asset': False,
        'deferrable': False,
    }
    defaults.update(kwargs)
    return MultiTransferWatcherSensor(**defaults)


def _trigger(**overrides: Any) -> MultiTransferWatcherTrigger:
    defaults: dict[str, Any] = {
        'producer_task_id': 'producer',
        'item_id': 'item_x',
        'item_index': 0,
        'xcom_key': watcher_item_xcom_key('item_x'),
        'poke_interval': 0.01,
        'dag_id': 'trigger_dag',
        'run_id': 'run_1',
    }
    defaults.update(overrides)
    return MultiTransferWatcherTrigger(**defaults)


async def _drive_trigger(trigger: BaseTrigger) -> TriggerEvent:
    async for event in trigger.run():
        assert isinstance(event, TriggerEvent)
        return event
    raise AssertionError('trigger yielded no event')


def _event(trigger: BaseTrigger) -> TriggerEvent:
    return asyncio.run(_drive_trigger(trigger))


def _install_state(
    trigger: MultiTransferWatcherTrigger,
    monkeypatch: pytest.MonkeyPatch,
    state: str,
) -> list[tuple[str, str]]:
    calls: list[tuple[str, str]] = []

    async def fake_state(dag_id: str, run_id: str) -> str:
        calls.append((dag_id, run_id))
        return state

    monkeypatch.setattr(trigger, '_fetch_producer_state', fake_state)
    return calls


def _install_xcom_sequences(
    trigger: MultiTransferWatcherTrigger,
    monkeypatch: pytest.MonkeyPatch,
    sequences: dict[str, list[Any]],
) -> list[str]:
    queues = {key: deque(values) for key, values in sequences.items()}
    last: dict[str, Any] = {}
    calls: list[str] = []

    async def fake_fetch(dag_id: str, run_id: str, key: str) -> Any:
        _ = dag_id, run_id
        calls.append(key)
        queue = queues.get(key)
        if queue:
            value = queue.popleft()
            last[key] = value
            return value
        return last.get(key)

    monkeypatch.setattr(trigger, '_fetch_xcom', fake_fetch)
    return calls


def _install_sleep(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail: bool = False,
) -> list[float]:
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        if fail:
            raise AssertionError('asyncio.sleep should not be called')

    monkeypatch.setattr(asyncio, 'sleep', fake_sleep)
    return sleeps


def _dedup_uris(assets: list[Asset]) -> list[str]:
    seen: set[str] = set()
    uris: list[str] = []
    for asset in assets:
        if asset.uri not in seen:
            seen.add(asset.uri)
            uris.append(asset.uri)
    return uris


class TestExportsAndFactory:
    def test_lazy_exports_and_all(self) -> None:
        expected = (
            'MultiTransferExecutionMode',
            'MultiTransferTaskGroup',
            'MultiTransferWatcherSensor',
            'MultiTransferWatcherTrigger',
            'build_multi_transfer',
        )
        for symbol in expected:
            assert symbol in transfers_pkg.__all__
            assert getattr(transfers_pkg, symbol) is getattr(
                watcher_module,
                symbol,
            )
        assert MultiTransferExecutionMode.WATCHER == 'watcher'
        assert MultiTransferExecutionMode.SINGLE_TASK == 'single_task'
        missing_name = 'MissingWatcherSymbol'
        with pytest.raises(AttributeError):
            _ = getattr(transfers_pkg, missing_name)

    def test_build_defaults_to_single_task(self) -> None:
        op = build_multi_transfer('mt', [_gcs_item()])
        assert isinstance(op, MultiTransferOperator)
        assert op.on_item_failure == 'fail_fast'
        assert op.fail_on_item_failure is True
        assert op.publish_item_xcom is False

    @pytest.mark.parametrize(
        'mode',
        ['watcher', MultiTransferExecutionMode.WATCHER],
    )
    def test_build_watcher_mode_returns_task_group(self, mode: Any) -> None:
        dag, group = _build_group([_gcs_item()], execution_mode=mode)
        assert isinstance(group, MultiTransferTaskGroup)
        assert dag.task_dict
        assert group.producer.on_item_failure == 'continue'
        assert group.producer.fail_on_item_failure is False

    @pytest.mark.parametrize('mode', ['invalid', 'watcher_typo'])
    def test_build_invalid_mode_raises(self, mode: str) -> None:
        with pytest.raises(ValueError, match='Invalid execution_mode'):
            build_multi_transfer('mt', [_gcs_item()], execution_mode=mode)

    @pytest.mark.parametrize(
        ('kwarg', 'value'),
        [
            ('watcher_executor', 'CeleryExecutor'),
            ('watcher_executor_config', {'queue': 'w'}),
            ('producer_executor', 'KubernetesExecutor'),
            ('producer_executor_config', {'pod': 'p'}),
            ('start_from_trigger', True),
            ('fail_producer_on_item_failure', True),
            ('producer_kwargs', {'retries': 3}),
            ('watcher_kwargs', {'retries': 2}),
            ('poke_interval', 10.0),
            ('timeout', 120.0),
            ('producer_task_id', 'custom_producer'),
            ('watcher_task_id_prefix', 'custom_watch_'),
            ('prefix_group_id', False),
            ('parent_group', object()),
            ('tooltip', 'hello'),
            ('ui_color', '#ffffff'),
        ],
    )
    def test_build_single_task_rejects_watcher_only_kwargs(
        self,
        kwarg: str,
        value: Any,
    ) -> None:
        with pytest.raises(ValueError, match='Watcher-only option'):
            build_multi_transfer('mt', [_gcs_item()], **{kwarg: value})

    def test_build_single_task_allows_watcher_default_values(self) -> None:
        op = build_multi_transfer(
            'mt',
            [_gcs_item()],
            poke_interval=5.0,
            timeout=timedelta(seconds=3600),
            producer_task_id='producer',
            watcher_task_id_prefix='watch_',
            prefix_group_id=True,
            tooltip='',
            ui_color='#2b5b84',
        )
        assert isinstance(op, MultiTransferOperator)

    def test_build_single_task_rejects_deferrable_when_unaccepted(self) -> None:
        with pytest.raises(
            ValueError,
            match=r"Unknown shared transfer parameter\(s\): \['deferrable'\]",
        ):
            build_multi_transfer('mt', [_gcs_item()], deferrable=True)

    def test_build_single_task_forwards_deferrable_when_accepted(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        accepted = multi_module._ACCEPTED_PARAMS['gcs_to_postgres']
        monkeypatch.setitem(
            multi_module._ACCEPTED_PARAMS,
            'gcs_to_postgres',
            accepted | {'deferrable'},
        )
        monkeypatch.setattr(
            multi_module,
            '_instantiate_item_operator',
            lambda *args, **kwargs: SimpleNamespace(inlets=[], outlets=[]),
        )
        op = build_multi_transfer('mt', [_gcs_item()], deferrable=True)
        assert isinstance(op, MultiTransferOperator)
        assert op.shared_defaults == {'deferrable': True}


class TestMultiTransferTaskGroup:
    def test_topology_producer_and_watchers(self) -> None:
        dag, group = _build_group(
            [_gcs_item('public.a'), _gcs_item('public.b')],
            max_workers=3,
        )
        producer = group.producer
        assert len(group.watchers) == 2
        assert group.watcher_list == list(group.watchers.values())
        assert producer.task_id == 'mt.producer'
        assert producer.emit_asset is False
        assert producer.publish_item_xcom is True
        assert producer.inlets == []
        assert producer.outlets == []
        assert producer.max_workers == 3
        assert all('item_id' in t for t in producer.transfers)
        assert len(dag.task_dict) == 3
        for item_id, sensor in group.watchers.items():
            assert sensor.item_id == item_id
            assert sensor.xcom_key == watcher_item_xcom_key(item_id)
            assert sensor.producer_task_id == producer.task_id
            assert sensor.task_id == f'mt.watch_{item_id}'
            assert sensor.deferrable is True
            assert sensor.downstream_task_ids == set()
            assert sensor.upstream_task_ids == set()
        assert producer.downstream_task_ids == set()

    @pytest.mark.parametrize(
        ('on_item_failure', 'override', 'expected'),
        [
            ('continue', None, False),
            ('fail_fast', None, True),
            ('continue', True, True),
            ('fail_fast', False, False),
        ],
    )
    def test_producer_failure_flags(
        self,
        on_item_failure: str,
        override: bool | None,
        expected: bool,
    ) -> None:
        _dag, group = _build_group(
            [_gcs_item()],
            on_item_failure=on_item_failure,
            fail_producer_on_item_failure=override,
        )
        assert group.producer.on_item_failure == on_item_failure
        assert group.producer.fail_on_item_failure is expected

    def test_group_root_leaf_and_per_table_wiring(self) -> None:
        with DAG('wire_dag', schedule=None) as dag:
            upstream = EmptyOperator(task_id='upstream')
            group = build_multi_transfer(
                'mt',
                [_gcs_item('public.a'), _gcs_item('public.b')],
                execution_mode='watcher',
            )
            assert isinstance(group, MultiTransferTaskGroup)
            downstream = EmptyOperator(task_id='downstream')
            upstream >> group >> downstream
            per_table: dict[str, EmptyOperator] = {}
            for item_id in group.item_ids:
                next_op = EmptyOperator(task_id=f'after_{item_id}')
                group.watchers[item_id] >> next_op
                per_table[item_id] = next_op
        producer = group.producer
        all_group_tasks = {producer.task_id, *[w.task_id for w in group.watcher_list]}
        assert upstream.downstream_task_ids == all_group_tasks
        assert downstream.upstream_task_ids == all_group_tasks
        assert producer.downstream_task_ids == {'downstream'}
        for item_id, next_op in per_table.items():
            sensor = group.watchers[item_id]
            assert group[item_id] is sensor
            assert group.get_watcher(item_id) is sensor
            assert next_op.upstream_task_ids == {sensor.task_id}
            assert sensor.downstream_task_ids == {'downstream', next_op.task_id}
        assert set(dag.task_dict) >= all_group_tasks

    def test_dag_serialization_roundtrip(self) -> None:
        dag, group = _build_group(
            [_gcs_item()],
            start_from_trigger=True,
            poke_interval=7.5,
            timeout=timedelta(seconds=90),
            producer_executor='KubernetesExecutor',
            watcher_executor='CeleryExecutor',
            producer_executor_config={'p': 1},
            watcher_executor_config={'w': 2},
        )
        blob = DagSerialization.to_dict(dag)
        assert json.dumps(blob)
        decoded = DagSerialization.from_dict(blob)
        producer = decoded.task_dict['mt.producer']
        sensor_task_id = group.watcher_list[0].task_id
        decoded_watcher = decoded.task_dict[sensor_task_id]
        assert getattr(producer, 'executor', None) == 'KubernetesExecutor'
        assert getattr(producer, 'executor_config', None) == {'p': 1}
        assert getattr(decoded_watcher, 'start_from_trigger', None) is True
        start_args = getattr(decoded_watcher, 'start_trigger_args', None)
        assert start_args is not None
        assert (
            start_args.trigger_cls
            == 'airsql.transfers.watcher.MultiTransferWatcherTrigger'
        )
        assert start_args.next_method == 'execute_complete'
        assert getattr(decoded_watcher, 'executor', None) == 'CeleryExecutor'
        assert getattr(decoded_watcher, 'executor_config', None) == {'w': 2}

    def test_multi_executor_separation_and_timedelta_intervals(self) -> None:
        _dag, group = _build_group(
            [_gcs_item()],
            producer_executor='KubernetesExecutor',
            watcher_executor='CeleryExecutor',
            producer_executor_config={'p': 1},
            watcher_executor_config={'w': 2},
            producer_kwargs={'retries': 4},
            watcher_kwargs={'retries': 2},
            poke_interval=timedelta(seconds=30),
            timeout=timedelta(minutes=2),
        )
        producer = group.producer
        sensor = group.watcher_list[0]
        assert producer.executor == 'KubernetesExecutor'
        assert sensor.executor == 'CeleryExecutor'
        assert producer.executor_config == {'p': 1}
        assert sensor.executor_config == {'w': 2}
        assert producer.retries == 4
        assert sensor.retries == 2
        assert sensor.poke_interval == 30.0
        assert sensor.timeout == 120.0
        start_args = sensor.start_trigger_args
        assert start_args is not None
        assert start_args.timeout == timedelta(seconds=120)
        trigger_kwargs = start_args.trigger_kwargs
        assert trigger_kwargs is not None
        assert trigger_kwargs['poke_interval'] == 30.0

    def test_parse_time_and_runtime_item_id_parity_with_templates(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        item = _gcs_item('public.{{ suffix }}', object_name='orders.parquet')
        dag, group = _build_group([item])
        sensor = group.watcher_list[0]
        executed: list[str] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.target_table_name))
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        ti = FakeTI(dag_id=dag.dag_id, run_id='run_1', task_id=group.producer.task_id)
        group.producer.execute(_ctx(ti=ti, suffix='orders'))
        assert executed == ['public.orders']
        assert group.producer.last_results[0]['item_id'] == sensor.item_id
        item_pushes = [
            (key, value)
            for key, value in ti.pushed
            if key.startswith('airsql_mt_item_')
        ]
        assert len(item_pushes) == 1
        assert item_pushes[0][0] == sensor.xcom_key
        assert item_pushes[0][1]['item_id'] == sensor.item_id

    @pytest.mark.parametrize(
        ('version', 'expected'),
        [('3.4.1', True), ('2.10.0', True), ('2.9.9', False)],
    )
    def test_start_from_trigger_version_gating(
        self,
        monkeypatch: pytest.MonkeyPatch,
        version: str,
        expected: bool,
    ) -> None:
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: version)
        _dag, group = _build_group([_gcs_item()])
        sensor = group.watcher_list[0]
        assert sensor.start_from_trigger is expected
        if expected:
            assert sensor.start_trigger_args is not None
            assert sensor.start_trigger_args.trigger_cls == (
                'airsql.transfers.watcher.MultiTransferWatcherTrigger'
            )
        else:
            assert sensor.start_trigger_args is None

    def test_start_from_trigger_explicit_false(self) -> None:
        _dag, group = _build_group([_gcs_item()], start_from_trigger=False)
        sensor = group.watcher_list[0]
        assert sensor.start_from_trigger is False
        assert sensor.start_trigger_args is None

    def test_deferrable_false_disables_start_from_trigger(self) -> None:
        _dag, group = _build_group([_gcs_item()], deferrable=False)
        sensor = group.watcher_list[0]
        assert sensor.deferrable is False
        assert sensor.start_from_trigger is False
        assert sensor.start_trigger_args is None

    def test_deferrable_false_with_start_from_trigger_raises(self) -> None:
        with (
            DAG('bad_sft', schedule=None),
            pytest.raises(
                ValueError,
                match='start_from_trigger=True requires deferrable=True',
            ),
        ):
            build_multi_transfer(
                'mt',
                [_gcs_item()],
                execution_mode='watcher',
                deferrable=False,
                start_from_trigger=True,
            )

    def test_duplicate_destination_raises(self) -> None:
        with (
            DAG('dup_dest', schedule=None),
            pytest.raises(
                ValueError,
                match='Duplicate destination',
            ),
        ):
            build_multi_transfer(
                'mt',
                [
                    _gcs_item('public.same', object_name='a.parquet'),
                    _gcs_item('public.same', object_name='b.parquet'),
                ],
                execution_mode='watcher',
            )

    def test_duplicate_watcher_task_id_raises(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(
            watcher_module,
            '_resolve_item_id',
            lambda *args, **kwargs: 'same',
        )
        with (
            DAG('dup_task', schedule=None),
            pytest.raises(
                ValueError,
                match='Duplicate watcher task_id',
            ),
        ):
            build_multi_transfer(
                'mt',
                [_gcs_item('public.a'), _gcs_item('public.b')],
                execution_mode='watcher',
            )

    def test_watcher_task_id_colliding_with_producer_raises(self) -> None:
        with (
            DAG('collide_task', schedule=None),
            pytest.raises(
                ValueError,
                match='collides with producer task_id',
            ),
        ):
            build_multi_transfer(
                'mt',
                [_gcs_item('public.a', item_id='prod')],
                execution_mode='watcher',
                producer_task_id='watch_prod',
            )

    def test_max_workers_with_deferrable_item_raises(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        accepted = multi_module._ACCEPTED_PARAMS['gcs_to_postgres']
        monkeypatch.setitem(
            multi_module._ACCEPTED_PARAMS,
            'gcs_to_postgres',
            accepted | {'deferrable'},
        )
        with (
            DAG('defer_workers', schedule=None),
            pytest.raises(
                ValueError,
                match='max_workers > 1',
            ),
        ):
            build_multi_transfer(
                'mt',
                [_gcs_item(deferrable=True)],
                execution_mode='watcher',
                max_workers=2,
            )

    def test_nested_parent_group_works(self) -> None:
        with DAG('nested_dag', schedule=None) as dag:
            outer = TaskGroup(group_id='outer')
            group = build_multi_transfer(
                'mt',
                [_gcs_item()],
                execution_mode='watcher',
                parent_group=outer,
            )
            assert isinstance(group, MultiTransferTaskGroup)
        assert set(dag.task_dict) == {
            group.producer.task_id,
            group.watcher_list[0].task_id,
        }
        assert 'outer.mt' in outer.children

    def test_prefix_group_id_false(self) -> None:
        _dag, group = _build_group([_gcs_item()], prefix_group_id=False)
        sensor = group.watcher_list[0]
        assert group.producer.task_id == 'producer'
        assert sensor.task_id == f'watch_{sensor.item_id}'
        assert sensor.producer_task_id == 'producer'


class TestMultiTransferWatcherTrigger:
    def test_serialize_json_primitives(self) -> None:
        trigger = _trigger(
            poke_interval=2.5,
            producer_map_index=2,
            try_number=3,
            deadline_iso='2026-01-01T00:00:00+00:00',
        )
        classpath, payload = trigger.serialize()
        assert classpath == 'airsql.transfers.watcher.MultiTransferWatcherTrigger'
        assert json.loads(json.dumps(payload)) == payload
        assert payload['poke_interval'] == 2.5
        assert payload['producer_map_index'] == 2
        assert payload['try_number'] == 3
        assert payload['deadline_iso'] == '2026-01-01T00:00:00+00:00'
        for value in payload.values():
            assert value is None or isinstance(value, (str, int, bool, float))

    def test_try_number_greater_than_one_retry_fallback(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        trigger = _trigger(try_number=2)

        async def fail_fetch(*args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            raise AssertionError('XCom must not be fetched')

        async def fail_state(*args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            raise AssertionError('producer state must not be fetched')

        monkeypatch.setattr(trigger, '_fetch_xcom', fail_fetch)
        monkeypatch.setattr(trigger, '_fetch_producer_state', fail_state)
        event = _event(trigger)
        assert event.payload['status'] == 'retry_fallback'
        assert event.payload['try_number'] == 2
        assert event.payload['item_id'] == 'item_x'

    @pytest.mark.parametrize('status', ['success', 'skipped', 'failed', 'cancelled'])
    def test_terminal_item_status_streams_immediately(
        self,
        monkeypatch: pytest.MonkeyPatch,
        status: str,
    ) -> None:
        _install_sleep(monkeypatch, fail=True)
        trigger = _trigger()
        payload = {
            'status': status,
            'item_id': 'item_x',
            'reason': 'why',
            'error': 'bad',
        }
        _install_xcom_sequences(
            trigger,
            monkeypatch,
            {trigger.xcom_key: [payload]},
        )

        async def fail_state(dag_id: str, run_id: str) -> Any:
            _ = dag_id, run_id
            raise AssertionError('producer state must not be checked')

        monkeypatch.setattr(trigger, '_fetch_producer_state', fail_state)
        event = _event(trigger)
        assert event.payload['status'] == status
        assert event.payload['item_id'] == 'item_x'
        assert event.payload['item_index'] == 0
        assert event.payload['payload'] == payload

    @pytest.mark.parametrize('state', ['up_for_retry', 'running', 'deferred'])
    def test_non_terminal_producer_states_keep_polling(
        self,
        monkeypatch: pytest.MonkeyPatch,
        state: str,
    ) -> None:
        sleeps = _install_sleep(monkeypatch)
        trigger = _trigger()
        payload = {'status': 'success', 'item_id': 'item_x'}
        _install_xcom_sequences(
            trigger,
            monkeypatch,
            {trigger.xcom_key: [None, payload]},
        )
        state_calls = _install_state(trigger, monkeypatch, state)
        event = _event(trigger)
        assert event.payload['status'] == 'success'
        assert len(state_calls) == 1
        assert sleeps == [trigger.poke_interval]

    @pytest.mark.parametrize('state', ['failed', 'upstream_failed', 'removed'])
    def test_producer_crash_rechecks_item_xcom_first(
        self,
        monkeypatch: pytest.MonkeyPatch,
        state: str,
    ) -> None:
        trigger = _trigger()
        payload = {'status': 'success', 'item_id': 'item_x'}
        calls = _install_xcom_sequences(
            trigger,
            monkeypatch,
            {trigger.xcom_key: [None, payload]},
        )
        _install_state(trigger, monkeypatch, state)
        event = _event(trigger)
        assert event.payload['status'] == 'success'
        assert calls == [trigger.xcom_key, trigger.xcom_key]

    @pytest.mark.parametrize(
        ('key', 'batch_value'),
        [
            (
                'multi_transfer_results',
                [{'item_id': 'item_x', 'status': 'failed', 'error': 'batch-boom'}],
            ),
            (
                'return_value',
                {
                    'item_id': 'item_x',
                    'status': 'success',
                    'rows_loaded': 3,
                },
            ),
        ],
    )
    def test_producer_crash_falls_back_to_batch_xcom(
        self,
        monkeypatch: pytest.MonkeyPatch,
        key: str,
        batch_value: Any,
    ) -> None:
        trigger = _trigger()
        sequences: dict[str, list[Any]] = {
            trigger.xcom_key: [None, None],
            key: [batch_value],
        }
        calls = _install_xcom_sequences(trigger, monkeypatch, sequences)
        _install_state(trigger, monkeypatch, 'failed')
        event = _event(trigger)
        expected_status = 'failed' if key == 'multi_transfer_results' else 'success'
        assert event.payload['status'] == expected_status
        assert event.payload['payload']['item_id'] == 'item_x'
        assert calls[:3] == [
            trigger.xcom_key,
            trigger.xcom_key,
            'multi_transfer_results',
        ]

    @pytest.mark.parametrize('state', ['failed', 'upstream_failed', 'removed'])
    def test_producer_crash_without_results_yields_producer_failed(
        self,
        monkeypatch: pytest.MonkeyPatch,
        state: str,
    ) -> None:
        trigger = _trigger()
        _install_xcom_sequences(
            trigger,
            monkeypatch,
            {
                trigger.xcom_key: [None],
                'multi_transfer_results': [None],
                'return_value': [None],
            },
        )
        _install_state(trigger, monkeypatch, state)
        event = _event(trigger)
        assert event.payload['status'] == 'producer_failed'
        assert event.payload['producer_state'] == state

    def test_producer_skipped_without_item_xcom(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        trigger = _trigger()
        _install_xcom_sequences(trigger, monkeypatch, {trigger.xcom_key: [None]})
        _install_state(trigger, monkeypatch, 'skipped')
        event = _event(trigger)
        assert event.payload['status'] == 'producer_skipped'
        assert event.payload['producer_state'] == 'skipped'

    def test_producer_success_without_item_xcom(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        trigger = _trigger()
        _install_xcom_sequences(trigger, monkeypatch, {trigger.xcom_key: [None]})
        _install_state(trigger, monkeypatch, 'success')
        event = _event(trigger)
        assert event.payload['status'] == 'missing_result'
        assert event.payload['producer_state'] == 'success'

    def test_deadline_expired_yields_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        past = (datetime.now(tz=UTC) - timedelta(seconds=5)).isoformat()
        trigger = _trigger(deadline_iso=past)

        async def fail_fetch(*args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            raise AssertionError('XCom must not be fetched after deadline')

        monkeypatch.setattr(trigger, '_fetch_xcom', fail_fetch)
        event = _event(trigger)
        assert event.payload['status'] == 'timeout'
        assert event.payload['item_id'] == 'item_x'
        assert past in event.payload['message']

    @pytest.mark.parametrize(
        ('overrides', 'expected_fragment'),
        [
            ({'dag_id': None}, 'dag_id'),
            ({'run_id': None}, 'run_id'),
        ],
    )
    def test_missing_dag_or_run_id_yields_error(
        self,
        overrides: dict[str, Any],
        expected_fragment: str,
    ) -> None:
        trigger = _trigger(**overrides)
        event = _event(trigger)
        assert event.payload['status'] == 'error'
        assert event.payload['error_type'] == 'ValueError'
        assert expected_fragment in event.payload['message']

    def test_cancelled_error_is_reraised(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        trigger = _trigger()

        async def cancel(*args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            raise asyncio.CancelledError

        monkeypatch.setattr(trigger, '_fetch_xcom', cancel)
        with pytest.raises(asyncio.CancelledError):
            _event(trigger)

    def test_unexpected_error_is_redacted(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        trigger = _trigger()

        async def boom(*args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            raise RuntimeError(
                'Bearer secret-token failed at postgres://user:pass@host/db'
            )

        monkeypatch.setattr(trigger, '_fetch_xcom', boom)
        event = _event(trigger)
        assert event.payload['status'] == 'error'
        assert event.payload['error_type'] == 'RuntimeError'
        message = event.payload['message']
        assert 'secret-token' not in message
        assert 'user:pass' not in message
        assert '[REDACTED]' in message
        assert '://[REDACTED]@host/db' in message

    def test_mapped_producer_state_key(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        trigger = _trigger(producer_map_index=2)

        class FakeRTI:
            calls: ClassVar[list[dict[str, Any]]] = []

            @staticmethod
            def get_task_states(
                *,
                dag_id: str,
                task_ids: list[str],
                run_ids: list[str],
            ) -> dict[str, dict[str, Any]]:
                FakeRTI.calls.append({
                    'dag_id': dag_id,
                    'task_ids': task_ids,
                    'run_ids': run_ids,
                })
                return {
                    'run_1': {
                        'producer': 'running',
                        'producer_2': SimpleNamespace(value='FAILED'),
                    }
                }

        monkeypatch.setattr(watcher_module, 'RuntimeTaskInstance', FakeRTI)
        _install_sleep(monkeypatch, fail=True)
        _install_xcom_sequences(
            trigger,
            monkeypatch,
            {
                trigger.xcom_key: [None],
                'multi_transfer_results': [None],
                'return_value': [None],
            },
        )
        event = _event(trigger)
        assert event.payload['status'] == 'producer_failed'
        assert event.payload['producer_state'] == 'failed'
        assert FakeRTI.calls == [
            {
                'dag_id': 'trigger_dag',
                'task_ids': ['producer'],
                'run_ids': ['run_1'],
            }
        ]


class TestWatcherSensorCompleteAndDeferral:
    def test_execute_complete_success_sets_result(self) -> None:
        sensor = _sensor()
        payload = {'status': 'success', 'item_id': 'item_x', 'rows_loaded': 4}
        result = sensor.execute_complete(
            _ctx(),
            event={'status': 'success', 'payload': payload},
        )
        assert result == payload
        assert sensor.last_result == payload

    @pytest.mark.parametrize(
        ('event', 'exc_type', 'match'),
        [
            (
                {'status': 'skipped', 'payload': {'reason': 'no rows'}},
                AirflowSkipException,
                'no rows',
            ),
            (
                {'status': 'producer_skipped'},
                AirflowSkipException,
                'was skipped',
            ),
            (
                {'status': 'failed', 'payload': {'error': 'boom'}},
                AirflowException,
                'failed: boom',
            ),
            (
                {'status': 'cancelled', 'payload': {'reason': 'stopped'}},
                AirflowException,
                'cancelled: stopped',
            ),
            (
                {'status': 'producer_failed', 'producer_state': 'failed'},
                AirflowException,
                "ended in state 'failed'",
            ),
            (
                {'status': 'missing_result'},
                AirflowException,
                'succeeded without publishing item',
            ),
            (
                {'status': 'error', 'message': 'trigger exploded'},
                AirflowException,
                'watcher error: trigger exploded',
            ),
        ],
    )
    def test_execute_complete_non_success_events(
        self,
        event: dict[str, Any],
        exc_type: type[BaseException],
        match: str,
    ) -> None:
        sensor = _sensor()
        with pytest.raises(exc_type, match=match):
            sensor.execute_complete(_ctx(), event=event)

    def test_execute_complete_timeout_hard_and_soft(self) -> None:
        event = {'status': 'timeout', 'message': 'deadline reached'}
        with pytest.raises(AirflowSensorTimeout, match='deadline reached'):
            _sensor().execute_complete(_ctx(), event=event)
        with pytest.raises(AirflowSkipException, match='deadline reached'):
            _sensor(soft_fail=True).execute_complete(_ctx(), event=event)

    def test_execute_complete_rejects_missing_payload_and_invalid_events(self) -> None:
        sensor = _sensor()
        with pytest.raises(AirflowException, match='success without a payload'):
            sensor.execute_complete(ctx := _ctx(), event={'status': 'success'})
        with pytest.raises(AirflowException, match='no event'):
            sensor.execute_complete(ctx, event=cast('Any', None))
        with pytest.raises(AirflowException, match='no event'):
            sensor.execute_complete(ctx, event=cast('Any', ['bad']))
        with pytest.raises(AirflowException, match='Unexpected multi-transfer'):
            sensor.execute_complete(ctx, event={'status': 'weird'})

    def test_execute_complete_retry_fallback_event(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sensor = _sensor()
        calls: list[Any] = []

        def fake_fallback(context: Any) -> dict[str, Any]:
            calls.append(context)
            return {'fallback_executed': True}

        monkeypatch.setattr(sensor, '_execute_fallback_item', fake_fallback)
        context = _ctx()
        result = sensor.execute_complete(
            context,
            event={'status': 'retry_fallback'},
        )
        assert result == {'fallback_executed': True}
        assert calls == [context]

    def test_try_number_guard_in_execute(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sensor = _sensor(deferrable=True)
        calls: list[Any] = []

        def fake_fallback(context: Any) -> dict[str, Any]:
            calls.append(context)
            return {'fallback_executed': True}

        monkeypatch.setattr(sensor, '_execute_fallback_item', fake_fallback)
        context = _ctx(ti=FakeTI(try_number=2))
        assert sensor.execute(context) == {'fallback_executed': True}
        assert calls == [context]

    def test_try_number_guard_in_execute_complete_even_without_event(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sensor = _sensor()
        calls: list[Any] = []

        def fake_fallback(context: Any) -> dict[str, Any]:
            calls.append(context)
            return {'fallback_executed': True}

        monkeypatch.setattr(sensor, '_execute_fallback_item', fake_fallback)
        context = _ctx(ti=FakeTI(try_number=2))
        assert sensor.execute_complete(context, event=None) == {
            'fallback_executed': True
        }
        assert calls == [context]

    def test_execute_deferrable_defers_to_trigger(self) -> None:
        sensor = _sensor(
            deferrable=True,
            poke_interval=2.0,
            timeout=timedelta(seconds=30),
        )
        ti = FakeTI(dag_id='defer_dag', run_id='run_1', try_number=1)
        with pytest.raises(TaskDeferred) as exc_info:
            sensor.execute(_ctx(ti=ti))
        deferred = exc_info.value
        assert deferred.method_name == 'execute_complete'
        trigger = deferred.trigger
        assert isinstance(trigger, MultiTransferWatcherTrigger)
        assert trigger.producer_task_id == 'producer'
        assert trigger.item_id == 'item_x'
        assert trigger.xcom_key == sensor.xcom_key
        assert trigger.dag_id == 'defer_dag'
        assert trigger.run_id == 'run_1'
        assert trigger.poke_interval == 2.0
        assert trigger.deadline_iso is not None
        assert deferred.timeout == timedelta(seconds=30)

    def test_sensor_validation_errors(self) -> None:
        with pytest.raises(ValueError, match='Unknown transfer direction'):
            _sensor(direction='mysql_to_pg')
        with pytest.raises(ValueError, match='Invalid non_idempotent_retry_policy'):
            _sensor(non_idempotent_retry_policy='bogus')
        with pytest.raises(
            ValueError,
            match='start_from_trigger=True requires deferrable=True',
        ):
            _sensor(deferrable=False, start_from_trigger=True)

    def test_sensor_start_from_trigger_flags(self) -> None:
        enabled = _sensor(deferrable=True)
        assert enabled.start_from_trigger is True
        args = enabled.start_trigger_args
        assert args is not None
        assert (
            args.trigger_cls == 'airsql.transfers.watcher.MultiTransferWatcherTrigger'
        )
        trigger_kwargs = args.trigger_kwargs
        assert trigger_kwargs is not None
        assert trigger_kwargs['item_id'] == 'item_x'
        assert trigger_kwargs['xcom_key'] == enabled.xcom_key
        disabled = _sensor(deferrable=True, start_from_trigger=False)
        assert disabled.start_from_trigger is False
        assert disabled.start_trigger_args is None
        non_deferrable = _sensor(deferrable=False)
        assert non_deferrable.start_from_trigger is False


class TestWatcherSensorFallback:
    def test_partial_failure_retry_executes_only_failed_item(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dag, group = _build_group(
            [
                _bq_item('public.{{ suffix }}'),
                _bq_item('public.other'),
            ],
        )
        failed_sensor = group.watcher_list[0]
        sibling_sensor = group.watcher_list[1]
        assert failed_sensor is not sibling_sensor
        producer_calls: list[Any] = []
        child_calls: list[dict[str, Any]] = []

        def fail_producer(*args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            producer_calls.append(True)
            raise AssertionError('producer must not re-run')

        def fake_exec(op: BigQueryToPostgresOperator, ctx: Any) -> dict[str, Any]:
            _ = ctx
            op.last_summary = OperationSummary(
                operation_type='bigquery_to_postgres',
                rows_extracted=11,
                rows_loaded=7,
                duration_seconds=0.2,
                format_used='parquet',
            )
            child_calls.append({
                'task_id': op.task_id,
                'destination': op.destination_table,
                'temp_path': op.gcs_temp_path,
                'isolated': getattr(op, '_temp_path_isolated', False),
            })
            return {'loaded': 7}

        monkeypatch.setattr(MultiTransferOperator, 'execute', fail_producer)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_exec)
        ctx = _ctx(
            ti=FakeTI(
                dag_id=dag.dag_id,
                run_id='run_1',
                task_id=failed_sensor.task_id,
                try_number=2,
            ),
            suffix='rendered',
        )
        result = failed_sensor.execute(ctx)
        assert producer_calls == []
        assert len(child_calls) == 1
        call = child_calls[0]
        assert call['task_id'] == f'{failed_sensor.task_id}_item_0'
        assert call['task_id'] != f'{sibling_sensor.task_id}_item_1'
        assert call['destination'] == 'public.rendered'
        temp_path = str(call['temp_path'])
        assert temp_path.startswith('temp/multi_transfer_watcher/')
        assert 'item_000' in temp_path
        assert temp_path.endswith('data.parquet')
        assert call['isolated'] is True
        assert result['status'] == 'success'
        assert result['fallback_executed'] is True
        assert result['result'] == {'loaded': 7}
        assert result['rows_loaded'] == 7
        assert failed_sensor.last_result is result

    def test_prepare_fallback_config_forces_deferrable_false(self) -> None:
        sensor = _sensor(item_config=_gcs_cfg(deferrable=True))
        run_cfg, effective_dry_run = sensor._prepare_fallback_config(_ctx())
        assert run_cfg['deferrable'] is False
        assert effective_dry_run is False

    def test_task_deferred_from_child_is_converted_to_airflow_exception(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sensor = _sensor()

        def deferred_exec(op: GCSToPostgresOperator, ctx: Any) -> Any:
            _ = op, ctx
            raise TaskDeferred(trigger=DummyTrigger(), method_name='execute_complete')

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', deferred_exec)
        with pytest.raises(
            AirflowException,
            match='cannot defer inside watcher single-item fallback',
        ) as exc_info:
            sensor._execute_fallback_item(_ctx())
        assert isinstance(exc_info.value.__cause__, TaskDeferred)
        assert sensor._active_child_op is None

    @pytest.mark.parametrize(
        ('direction', 'item_config', 'operator_cls'),
        [
            (
                'gcs_to_postgres',
                _gcs_cfg(replace=False),
                GCSToPostgresOperator,
            ),
            (
                'postgres_to_bigquery',
                _pg_bq_cfg(write_disposition='WRITE_APPEND'),
                PostgresToBigQueryOperator,
            ),
        ],
    )
    def test_non_idempotent_retry_fail_policy(
        self,
        monkeypatch: pytest.MonkeyPatch,
        direction: str,
        item_config: dict[str, Any],
        operator_cls: type[Any],
    ) -> None:
        executed: list[str] = []

        def fake_exec(op: Any, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return 'ok'

        monkeypatch.setattr(operator_cls, 'execute', fake_exec)
        sensor = _sensor(
            direction=direction,
            item_config=item_config,
            non_idempotent_retry_policy='fail',
        )
        with pytest.raises(AmbiguousNonIdempotentRetryError):
            sensor._execute_fallback_item(_ctx())
        assert executed == []

    def test_non_idempotent_retry_skip_policy(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sensor = _sensor(
            item_config=_gcs_cfg(replace=False),
            non_idempotent_retry_policy='skip',
        )
        with pytest.raises(AirflowSkipException, match='Skipped ambiguous'):
            sensor._execute_fallback_item(_ctx())

    def test_non_idempotent_retry_replay_policy_warns_and_runs(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        executed: list[str] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return 'ok'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        log = RecordingLog()
        monkeypatch.setattr(
            MultiTransferWatcherSensor,
            'log',
            property(lambda _self: log),
        )
        sensor = _sensor(
            item_config=_gcs_cfg(replace=False),
            non_idempotent_retry_policy='replay',
        )
        result = sensor._execute_fallback_item(_ctx())
        assert result['status'] == 'success'
        assert executed == ['watch_x_item_0']
        assert any('REPLAYING' in msg for msg in log.warnings)

    @pytest.mark.parametrize(
        ('prior', 'should_run'),
        [
            ({'status': 'cancelled', 'not_started': True}, True),
            ({'status': 'cancelled', 'not_started': False}, False),
            ({'status': 'cancelled'}, False),
        ],
    )
    def test_prior_cancelled_skips_ambiguity_only_when_not_started_true(
        self,
        monkeypatch: pytest.MonkeyPatch,
        prior: dict[str, Any],
        should_run: bool,
    ) -> None:
        executed: list[str] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return 'ok'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        sensor = _sensor(
            item_config=_gcs_cfg(replace=False),
            non_idempotent_retry_policy='fail',
        )
        ti = FakeTI(xcom={sensor.xcom_key: prior})
        if should_run:
            result = sensor._execute_fallback_item(_ctx(ti=ti))
            assert result['status'] == 'success'
            assert executed == ['watch_x_item_0']
        else:
            with pytest.raises(AmbiguousNonIdempotentRetryError):
                sensor._execute_fallback_item(_ctx(ti=ti))
            assert executed == []

    def test_read_prior_item_payload_tolerates_xcom_pull_without_map_indexes(
        self,
    ) -> None:
        prior = {'status': 'cancelled', 'not_started': True}
        sensor = _sensor()
        ti = LegacyTI(xcom={sensor.xcom_key: prior})
        payload = sensor._read_prior_item_payload(_ctx(ti=ti))
        assert payload == prior
        assert ti.xcom_pull_calls == [('producer', sensor.xcom_key)]


class TestWatcherSensorPoke:
    def _context(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        xcom: dict[str, Any] | None = None,
        producer_state: str | None = 'running',
    ) -> Any:
        calls: list[str] = []

        def fake_state(context: Any, *, task_id: str, map_index: int) -> str | None:
            _ = context, map_index
            calls.append(task_id)
            return producer_state

        monkeypatch.setattr(watcher_module, '_sync_fetch_producer_state', fake_state)
        ti = FakeTI(xcom=xcom)
        context = _ctx(ti=ti)
        context['_state_calls'] = calls
        return context

    def test_poke_returns_false_while_active(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sensor = _sensor()
        context = self._context(monkeypatch, xcom={}, producer_state='running')
        assert sensor.poke(context) is False

    def test_poke_success_returns_true_and_execute_returns_last_result(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        payload = {'status': 'success', 'item_id': 'item_x', 'index': 0}
        xcom = {watcher_item_xcom_key('item_x'): payload}
        context = self._context(monkeypatch, xcom=xcom, producer_state='running')
        sensor = _sensor()
        assert sensor.poke(context) is True
        assert sensor.last_result == payload
        other = _sensor(task_id='watch_y', item_id='item_y')
        other_context = _ctx(
            ti=FakeTI(xcom={watcher_item_xcom_key('item_y'): payload}),
        )
        assert other.execute(other_context) == payload
        assert other.last_result == payload

    @pytest.mark.parametrize(
        ('payload', 'exc_type', 'match'),
        [
            (
                {'status': 'skipped', 'reason': 'no rows'},
                AirflowSkipException,
                'no rows',
            ),
            (
                {'status': 'failed', 'error': 'boom'},
                AirflowException,
                'failed: boom',
            ),
            (
                {'status': 'cancelled', 'reason': 'stopped'},
                AirflowException,
                'cancelled: stopped',
            ),
        ],
    )
    def test_poke_terminal_non_success_payloads(
        self,
        monkeypatch: pytest.MonkeyPatch,
        payload: dict[str, Any],
        exc_type: type[BaseException],
        match: str,
    ) -> None:
        context = self._context(
            monkeypatch,
            xcom={watcher_item_xcom_key('item_x'): payload},
        )
        with pytest.raises(exc_type, match=match):
            _sensor().poke(context)

    @pytest.mark.parametrize('batch_key', ['multi_transfer_results', 'return_value'])
    def test_poke_race_condition_batch_xcom(
        self,
        monkeypatch: pytest.MonkeyPatch,
        batch_key: str,
    ) -> None:
        batch_value = [{'item_id': 'item_x', 'status': 'success', 'rows_loaded': 2}]
        context = self._context(
            monkeypatch,
            xcom={watcher_item_xcom_key('item_x'): None, batch_key: batch_value},
            producer_state='failed',
        )
        sensor = _sensor()
        assert sensor.poke(context) is True
        assert sensor.last_result is not None
        assert sensor.last_result['status'] == 'success'
        assert sensor.last_result['item_id'] == 'item_x'

    @pytest.mark.parametrize(
        ('producer_state', 'exc_type', 'match'),
        [
            ('skipped', AirflowSkipException, 'was skipped'),
            ('failed', AirflowException, "ended in state 'failed'"),
            ('upstream_failed', AirflowException, "ended in state 'upstream_failed'"),
            ('removed', AirflowException, "ended in state 'removed'"),
            ('success', AirflowException, 'succeeded without publishing item'),
        ],
    )
    def test_poke_producer_terminal_without_item_xcom(
        self,
        monkeypatch: pytest.MonkeyPatch,
        producer_state: str,
        exc_type: type[BaseException],
        match: str,
    ) -> None:
        context = self._context(
            monkeypatch,
            xcom={watcher_item_xcom_key('item_x'): None},
            producer_state=producer_state,
        )
        with pytest.raises(exc_type, match=match):
            _sensor().poke(context)


class TestProducerWatcherXComAndCheckpoints:
    def test_checkpoint_reuse_republishes_completed_item_without_reexecution(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [_gcs_item('public.a'), _gcs_item('public.b')]
        store = FakeStore()
        ti = FakeTI(dag_id='retry_dag', run_id='run_1', task_id='prod')
        executed: list[str] = []
        fail_second = {'value': True}

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.target_table_name))
            if fail_second['value'] and op.target_table_name == 'public.b':
                raise RuntimeError('first failure')
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            publish_item_xcom=True,
            on_item_failure='continue',
            fail_on_item_failure=False,
        )
        first = op.execute(_ctx(ti=ti, store=store))
        assert [r['status'] for r in first] == ['success', 'failed']
        assert executed == ['public.a', 'public.b']

        executed.clear()
        fail_second['value'] = False
        ti.pushed.clear()
        op2 = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            publish_item_xcom=True,
            on_item_failure='continue',
            fail_on_item_failure=False,
        )
        second = op2.execute(_ctx(ti=ti, store=store))
        assert [r['status'] for r in second] == ['success', 'success']
        assert executed == ['public.b']
        payloads = {
            key: value for key, value in ti.pushed if key.startswith('airsql_mt_item_')
        }
        item_a = second[0]['item_id']
        item_b = second[1]['item_id']
        assert payloads[watcher_item_xcom_key(item_a)]['from_checkpoint'] is True
        assert payloads[watcher_item_xcom_key(item_b)]['from_checkpoint'] is False

    def test_non_idempotent_skip_policy_publishes_skipped(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [
            _gcs_item('public.a'),
            _gcs_item('public.b', replace=False),
        ]
        store = FakeStore()
        ti = FakeTI(dag_id='skip_dag', run_id='run_1', task_id='prod')
        executed: list[str] = []
        fail_append = {'value': True}

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.target_table_name))
            if fail_append['value'] and op.target_table_name == 'public.b':
                raise RuntimeError('append crashed')
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            publish_item_xcom=True,
            on_item_failure='continue',
            fail_on_item_failure=False,
        )
        first = op.execute(_ctx(ti=ti, store=store))
        assert [r['status'] for r in first] == ['success', 'failed']
        executed.clear()
        fail_append['value'] = False
        ti.pushed.clear()
        op2 = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            publish_item_xcom=True,
            on_item_failure='continue',
            fail_on_item_failure=False,
            non_idempotent_retry_policy='skip',
        )
        second = op2.execute(_ctx(ti=ti, store=store))
        assert [r['status'] for r in second] == ['success', 'skipped']
        assert executed == []
        payloads = {
            key: value for key, value in ti.pushed if key.startswith('airsql_mt_item_')
        }
        skipped_id = second[1]['item_id']
        assert payloads[watcher_item_xcom_key(skipped_id)]['status'] == 'skipped'
        assert payloads[watcher_item_xcom_key(skipped_id)]['from_checkpoint'] is True

    def test_fail_fast_publishes_failed_and_unstarted_cancelled(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [
            _gcs_item('public.a'),
            _gcs_item('public.b'),
            _gcs_item('public.c'),
        ]
        ti = FakeTI(dag_id='ff_dag', run_id='run_1', task_id='prod')

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if op.target_table_name == 'public.a':
                raise RuntimeError('boom')
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            publish_item_xcom=True,
            on_item_failure='fail_fast',
            fail_on_item_failure=False,
        )
        with pytest.raises(RuntimeError, match='boom'):
            op.execute(_ctx(ti=ti, store=FakeStore()))
        item_pushes = [
            (key, value)
            for key, value in ti.pushed
            if key.startswith('airsql_mt_item_')
        ]
        assert len(item_pushes) == 3
        statuses = [value['status'] for _key, value in item_pushes]
        assert statuses == ['failed', 'cancelled', 'cancelled']
        assert item_pushes[0][1].get('not_started') is None
        assert item_pushes[1][1]['not_started'] is True
        assert item_pushes[2][1]['not_started'] is True

    def test_checkpoint_value_error_keeps_original_result_and_sanitizes_xcom(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            cast('Any', op).last_summary = SimpleNamespace(
                to_dict=lambda: {
                    'operation_type': 'postgres://user:secret@host/db',
                    'rows_loaded': 4,
                }
            )
            return 'original-result'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        seen_payload_inputs: list[dict[str, Any]] = []
        original_builder = multi_module._build_item_xcom_payload

        def spy_builder(
            res: Any,
            *,
            from_checkpoint: bool = False,
        ) -> dict[str, Any]:
            seen_payload_inputs.append(dict(res))
            return original_builder(res, from_checkpoint=from_checkpoint)

        monkeypatch.setattr(multi_module, '_build_item_xcom_payload', spy_builder)
        ti = FakeTI(dag_id='value_err_dag', run_id='run_1', task_id='prod')
        store = FakeStore()
        op = MultiTransferOperator(
            task_id='prod',
            transfers=[_gcs_item('public.a')],
            publish_item_xcom=True,
            on_item_failure='continue',
            fail_on_item_failure=False,
        )
        results = op.execute(_ctx(ti=ti, store=store))
        assert results[0]['result'] == 'original-result'
        assert results[0]['summary']['operation_type'] == (
            'postgres://user:secret@host/db'
        )
        assert op.last_results[0]['result'] == 'original-result'
        sanitized = seen_payload_inputs[0]
        assert sanitized['summary'] is None
        assert sanitized['result'] is None
        published = next(
            value for key, value in ti.pushed if key.startswith('airsql_mt_item_')
        )
        assert 'summary' not in published
        assert 'result' not in published
        assert 'secret' not in json.dumps(published)
        assert 'secret' not in json.dumps(store.data)

    def test_on_kill_publishes_cancelled_xcoms_and_raises(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [
            _gcs_item('public.a'),
            _gcs_item('public.b'),
            _gcs_item('public.c'),
        ]
        holder: list[MultiTransferOperator] = []
        killed: list[str] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if op.target_table_name == 'public.a':
                holder[0].on_kill()
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'on_kill',
            lambda self: killed.append(self.task_id),
            raising=False,
        )
        ti = FakeTI(dag_id='kill_dag', run_id='run_1', task_id='prod')
        op = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            publish_item_xcom=True,
            on_item_failure='continue',
            fail_on_item_failure=False,
        )
        holder.append(op)
        with pytest.raises(AirflowException, match='cancelled'):
            op.execute(_ctx(ti=ti, store=FakeStore()))
        assert killed == ['prod_item_0']
        payloads = [
            value for key, value in ti.pushed if key.startswith('airsql_mt_item_')
        ]
        assert [p['status'] for p in payloads] == [
            'success',
            'cancelled',
            'cancelled',
        ]
        assert payloads[1]['not_started'] is True
        assert payloads[2]['not_started'] is True
        assert 'cancelled' in payloads[1]['reason']

    def test_keyboard_interrupt_uses_cancelled_reason_and_not_started_flags(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [
            _gcs_item('public.a'),
            _gcs_item('public.b'),
            _gcs_item('public.c'),
        ]

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if op.target_table_name == 'public.b':
                raise KeyboardInterrupt
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        ti = FakeTI(dag_id='kb_dag', run_id='run_1', task_id='prod')
        op = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            publish_item_xcom=True,
            on_item_failure='fail_fast',
            fail_on_item_failure=False,
        )
        with pytest.raises(KeyboardInterrupt):
            op.execute(_ctx(ti=ti, store=FakeStore()))
        payloads = {
            key: value for key, value in ti.pushed if key.startswith('airsql_mt_item_')
        }
        assert len(payloads) == 3
        values = list(payloads.values())
        assert values[0]['status'] == 'success'
        assert values[1]['status'] == 'cancelled'
        assert values[1]['not_started'] is False
        assert values[1]['reason'] == 'producer cancelled before item completed'
        assert values[2]['status'] == 'cancelled'
        assert values[2]['not_started'] is True
        assert values[2]['reason'] == 'producer cancelled before item completed'

    def test_watcher_fallback_on_kill_propagates_to_active_child(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        killed: list[str] = []
        sensor_holder: list[MultiTransferWatcherSensor] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            sensor_holder[0].on_kill()
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'on_kill',
            lambda self: killed.append(self.task_id),
            raising=False,
        )
        sensor = _sensor()
        sensor_holder.append(sensor)
        sensor.on_kill()
        assert killed == []
        result = sensor._execute_fallback_item(_ctx())
        assert result['status'] == 'success'
        assert killed == ['watch_x_item_0']
        assert sensor._active_child_op is None

    def test_xcom_push_only_on_coordinator_thread(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        exec_threads: list[int] = []
        exec_lock = threading.Lock()

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            with exec_lock:
                exec_threads.append(threading.get_ident())
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        transfers = [_gcs_item(f'public.t{i}') for i in range(6)]
        ti = FakeTI(dag_id='thread_dag', run_id='run_1', task_id='prod')
        op = MultiTransferOperator(
            task_id='prod',
            transfers=transfers,
            max_workers=4,
            publish_item_xcom=True,
        )
        results = op.execute(_ctx(ti=ti, store=FakeStore()))
        assert len(results) == 6
        main_thread = threading.get_ident()
        assert len(exec_threads) == 6
        assert any(tid != main_thread for tid in exec_threads)
        assert len(ti.pushed) == 6
        assert set(ti.push_threads) == {main_thread}
        expected_keys = {
            watcher_item_xcom_key(str(result['item_id'])) for result in results
        }
        assert {key for key, _value in ti.pushed} == expected_keys


def _install_fake_openlineage(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeDataset:
        def __init__(
            self,
            namespace: str,
            name: str,
            facets: dict[str, Any] | None = None,
        ) -> None:
            self.namespace = namespace
            self.name = name
            self.facets = facets or {}

    class FakeOperatorLineage:
        def __init__(self, inputs: list[Any], outputs: list[Any]) -> None:
            self.inputs = inputs
            self.outputs = outputs

    monkeypatch.setitem(sys.modules, 'openlineage', SimpleNamespace())
    monkeypatch.setitem(sys.modules, 'openlineage.client', SimpleNamespace())
    monkeypatch.setitem(
        sys.modules,
        'openlineage.client.event_v2',
        SimpleNamespace(Dataset=FakeDataset),
    )
    monkeypatch.setitem(sys.modules, 'airflow.providers.openlineage', SimpleNamespace())
    monkeypatch.setitem(
        sys.modules,
        'airflow.providers.openlineage.extractors',
        SimpleNamespace(),
    )
    monkeypatch.setitem(
        sys.modules,
        'airflow.providers.openlineage.extractors.base',
        SimpleNamespace(OperatorLineage=FakeOperatorLineage),
    )


def _lineage_signature(obj: Any) -> Any:
    if obj is None:
        return None
    return (
        [(dataset.namespace, dataset.name) for dataset in obj.inputs],
        [(dataset.namespace, dataset.name) for dataset in obj.outputs],
    )


class TestAssetAndOpenLineageParity:
    @staticmethod
    def _parity_items() -> list[dict[str, Any]]:
        return [
            _bq_item('public.bq_pg'),
            _pg_bq_item('proj.ds.pg_bq'),
            _gcs_item('public.gcs_pg'),
            _pg_gcs_item('public.pg_gcs'),
            _gcs_item(
                'public.no_asset',
                object_name='no_asset.parquet',
                emit_asset=False,
            ),
        ]

    def test_asset_parity_across_all_directions_and_disabled_item(self) -> None:
        items = self._parity_items()
        single = MultiTransferOperator(task_id='single_mt', transfers=items)
        _dag, group = _build_group(items)
        producer = group.producer
        assert producer.inlets == []
        assert producer.outlets == []
        watcher_inlets = [
            asset for sensor in group.watcher_list for asset in (sensor.inlets or [])
        ]
        watcher_outlets = [
            asset for sensor in group.watcher_list for asset in (sensor.outlets or [])
        ]
        assert _dedup_uris(watcher_inlets) == _dedup_uris(single.inlets)
        assert _dedup_uris(watcher_outlets) == _dedup_uris(single.outlets)
        assert _dedup_uris(group.all_inlets) == _dedup_uris(single.inlets)
        assert _dedup_uris(group.all_outlets) == _dedup_uris(single.outlets)
        no_asset_sensor = group.watcher_list[-1]
        assert no_asset_sensor.inlets == []
        assert no_asset_sensor.outlets == []
        assert len(single.inlets) > 0
        assert len(single.outlets) > 0

    def test_openlineage_parity_across_modes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _install_fake_openlineage(monkeypatch)
        items = self._parity_items()
        single = MultiTransferOperator(task_id='single_mt', transfers=items)
        _dag, group = _build_group(items)
        single_start = _lineage_signature(single.get_openlineage_facets_on_start())
        single_complete = _lineage_signature(
            single.get_openlineage_facets_on_complete()
        )
        assert single_start == single_complete
        producer_signature = _lineage_signature(
            group.producer.get_openlineage_facets_on_start()
        )
        assert producer_signature == ([], [])
        watcher_inputs: list[tuple[str, str]] = []
        watcher_outputs: list[tuple[str, str]] = []
        for sensor in group.watcher_list:
            start = _lineage_signature(sensor.get_openlineage_facets_on_start())
            complete = _lineage_signature(sensor.get_openlineage_facets_on_complete())
            assert start == complete
            assert start is not None
            watcher_inputs.extend(start[0])
            watcher_outputs.extend(start[1])
        assert single_start is not None
        assert (watcher_inputs, watcher_outputs) == single_start
