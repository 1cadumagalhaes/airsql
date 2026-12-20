"""Unit tests for bounded concurrent multi-transfer execution (#76)."""

from __future__ import annotations

import concurrent.futures
import threading
import time
import types
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk.exceptions import AirflowException, TaskDeferred

import airsql._recovery as recovery
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.multi import MultiTransferOperator
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator

if TYPE_CHECKING:
    from datetime import timedelta


@pytest.fixture(autouse=True)
def _supported_airflow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')


class ThreadStore:
    """In-memory store recording which thread performs each operation."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.get_threads: list[int] = []
        self.set_threads: list[int] = []
        self.delete_threads: list[int] = []

    def get(self, key: str, default: Any = None) -> Any:
        self.get_threads.append(threading.get_ident())
        return self.data.get(key, default)

    def set(
        self,
        key: str,
        value: Any,
        *,
        retention: timedelta | None = None,
    ) -> None:
        _ = retention
        self.set_threads.append(threading.get_ident())
        self.data[key] = value

    def delete(self, key: str) -> None:
        self.delete_threads.append(threading.get_ident())
        self.data.pop(key, None)


class FakeTI:
    def __init__(self, **overrides: Any) -> None:
        self.dag_id = overrides.get('dag_id', 'conc_dag')
        self.run_id = overrides.get('run_id', 'manual__2026-01-01')
        self.task_id = overrides.get('task_id', 'ckpt_task')
        self.map_index = overrides.get('map_index', -1)
        self.try_number = overrides.get('try_number', 1)
        self.pushed: list[tuple[str, Any]] = []
        self.push_threads: list[int] = []

    def xcom_push(self, key: str, value: Any) -> None:
        self.push_threads.append(threading.get_ident())
        self.pushed.append((key, value))


def _item(idx: int, **extra: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'gcs_to_postgres',
        'target_table_name': f'public.tbl_{idx}',
        'bucket_name': 'raw-bkt',
        'object_name': f'obj_{idx}.parquet',
        'postgres_conn_id': 'pg_conn',
        'replace': True,
    }
    base.update(extra)
    return base


def _bq_item(target: str, **extra: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'bigquery_to_postgres',
        'source_project_dataset_table': 'proj.ds.events',
        'destination_table': target,
        'postgres_conn_id': 'pg_conn',
        'gcs_bucket': 'staging-bkt',
    }
    base.update(extra)
    return base


def _pg_bq_item(dest: str, **extra: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'postgres_to_bigquery',
        'source_project_dataset_table': 'public.orders',
        'destination_project_dataset_table': dest,
        'postgres_conn_id': 'pg_conn',
        'gcs_bucket': 'staging-bkt',
    }
    base.update(extra)
    return base


def _ctx(
    store: Any = None,
    *,
    ti: FakeTI | None = None,
    **extra: Any,
) -> dict[str, Any]:
    context: dict[str, Any] = {'ti': ti or FakeTI(), **extra}
    if store is not None:
        context['task_state_store'] = store
    return context


def _index(op: Any) -> int:
    return int(str(op.task_id).rsplit('_', 1)[1])


def _item_checkpoints(store: Any) -> list[recovery.JobCheckpoint]:
    parsed: list[recovery.JobCheckpoint] = []
    for value in store.data.values():
        checkpoint = recovery.JobCheckpoint.from_dict(value)
        if checkpoint is not None and checkpoint.phase_key.startswith('item:'):
            parsed.append(checkpoint)
    return parsed


def _meta_int(value: object) -> int:
    assert isinstance(value, int)
    assert not isinstance(value, bool)
    return value


def _item_by_index(store: Any, index: int) -> recovery.JobCheckpoint:
    matches = [
        cp for cp in _item_checkpoints(store) if cp.metadata.get('index') == index
    ]
    assert len(matches) == 1
    return matches[0]


class TestSerialAndBoundedConcurrency:
    def test_default_max_workers_executes_strictly_serially(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        state = {'active': 0, 'peak': 0}
        lock = threading.Lock()
        started: list[int] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            with lock:
                state['active'] += 1
                state['peak'] = max(state['peak'], state['active'])
                started.append(idx)
            try:
                time.sleep(0.001)
            finally:
                with lock:
                    state['active'] -= 1
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        transfers = [_item(i) for i in range(30)]
        op = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        assert op.max_workers == 1
        results = op.execute({})
        assert state['peak'] == 1
        assert started == list(range(30))
        assert [r['index'] for r in results] == list(range(30))
        assert [r['status'] for r in results] == ['success'] * 30

    def test_max_workers_4_overlaps_and_never_exceeds_bound(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        barrier = threading.Barrier(4, timeout=5.0)
        lock = threading.Lock()
        state = {'active': 0, 'peak': 0}
        started: list[int] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            with lock:
                state['active'] += 1
                state['peak'] = max(state['peak'], state['active'])
                started.append(idx)
            try:
                if idx < 4:
                    barrier.wait()
                time.sleep(0.005)
            finally:
                with lock:
                    state['active'] -= 1
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        transfers = [_item(i) for i in range(30)]
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        results = op.execute({})
        assert state['peak'] == 4
        assert sorted(started) == list(range(30))
        assert [r['index'] for r in results] == list(range(30))
        assert [r['status'] for r in results] == ['success'] * 30

    def test_results_stay_in_input_order_with_out_of_order_completion(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        lock = threading.Lock()
        completion: list[int] = []
        first_finished = threading.Event()

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            if idx == 0:
                assert first_finished.wait(5.0)
            with lock:
                completion.append(idx)
            if idx == 1:
                first_finished.set()
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        transfers = [_item(i) for i in range(30)]
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        results = op.execute({})
        assert completion
        assert completion[0] != 0
        assert sorted(completion) == list(range(30))
        assert [r['index'] for r in results] == list(range(30))
        assert [r['result'] for r in results] == [f'public.tbl_{i}' for i in range(30)]


class TestItemIsolation:
    def test_child_instances_connections_and_staging_paths_isolated(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        lock = threading.Lock()
        captured: list[dict[str, Any]] = []

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            with lock:
                captured.append({
                    'task_id': op.task_id,
                    'instance_id': id(op),
                    'path': str(op.gcs_temp_path),
                    'pg': op.postgres_conn_id,
                    'bucket': op.gcs_bucket,
                    'dest': op.destination_table,
                })
                cast('Any', op)._isolated_marker = op.destination_table
            return str(op.destination_table)

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            with lock:
                captured.append({
                    'task_id': op.task_id,
                    'instance_id': id(op),
                    'path': str(op.gcs_temp_path),
                    'pg': op.postgres_conn_id,
                    'gcp': op.gcp_conn_id,
                    'bucket': op.gcs_bucket,
                    'dest': op.destination_table,
                })
                cast('Any', op)._isolated_marker = op.destination_table
            return str(op.destination_table)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)
        transfers = [
            _bq_item(
                'public.bq_a',
                postgres_conn_id='pg_a',
                gcs_bucket='bkt_a',
            ),
            _bq_item(
                'public.bq_b',
                postgres_conn_id='pg_b',
                gcs_bucket='bkt_b',
            ),
            _pg_bq_item(
                'proj.ds.a',
                postgres_conn_id='pg_a',
                gcp_conn_id='gcp_a',
                gcs_bucket='bkt_a',
            ),
            _pg_bq_item(
                'proj.ds.b',
                postgres_conn_id='pg_b',
                gcp_conn_id='gcp_b',
                gcs_bucket='bkt_b',
            ),
        ]
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        results = op.execute({})
        assert len(results) == 4
        assert len(captured) == 4
        assert len({entry['instance_id'] for entry in captured}) == 4
        assert len({entry['path'] for entry in captured}) == 4
        by_task = {entry['task_id']: entry for entry in captured}
        assert by_task['ckpt_task_item_0']['pg'] == 'pg_a'
        assert by_task['ckpt_task_item_0']['bucket'] == 'bkt_a'
        assert by_task['ckpt_task_item_1']['pg'] == 'pg_b'
        assert by_task['ckpt_task_item_1']['bucket'] == 'bkt_b'
        assert by_task['ckpt_task_item_2']['gcp'] == 'gcp_a'
        assert by_task['ckpt_task_item_3']['gcp'] == 'gcp_b'
        for entry in captured:
            idx = int(entry['task_id'].rsplit('_', 1)[1])
            assert f'/item_{idx:03d}/' in entry['path']

    def test_parse_time_duplicates_rejected_with_workers(self) -> None:
        with pytest.raises(ValueError, match='Duplicate destination'):
            MultiTransferOperator(
                task_id='ckpt_task',
                max_workers=4,
                transfers=[
                    _item(0),
                    _item(1, target_table_name='public.tbl_0'),
                ],
            )
        with pytest.raises(ValueError, match='Duplicate gcs_temp_path'):
            MultiTransferOperator(
                task_id='ckpt_task',
                max_workers=4,
                transfers=[
                    _bq_item(
                        'public.a',
                        gcs_bucket='shared-bkt',
                        gcs_temp_path='/shared/x.parquet',
                    ),
                    _pg_bq_item(
                        'proj.ds.b',
                        gcs_bucket='shared-bkt',
                        gcs_temp_path='shared/x.parquet',
                    ),
                ],
            )

    def test_rendered_duplicate_destination_rejected_before_item_0(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        executed: list[str] = []

        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return str(op.target_table_name)

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return str(op.destination_table)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=4,
            transfers=[
                _bq_item('public.events_{{ ds_nodash }}'),
                _item(0, target_table_name='events_20260115'),
                _item(1),
            ],
        )
        with pytest.raises(ValueError, match='Duplicate destination'):
            op.execute({'ds_nodash': '20260115'})
        assert executed == []

    def test_rendered_staging_collision_rejected_before_item_0(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        executed: list[str] = []

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return str(op.destination_table)

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return str(op.destination_table)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=4,
            transfers=[
                _bq_item(
                    'public.a',
                    gcs_bucket='shared-bkt',
                    gcs_temp_path='temp/{{ ds }}/shared.parquet',
                ),
                _pg_bq_item(
                    'proj.ds.b',
                    gcs_bucket='shared-bkt',
                    gcs_temp_path='temp/20260115/shared.parquet',
                ),
            ],
        )
        with pytest.raises(ValueError, match='Duplicate gcs_temp_path'):
            op.execute({'ds': '20260115'})
        assert executed == []


class TestCoordinatorOnlyInvariants:
    def test_worker_context_proxy_excludes_coordinator_objects(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        lock = threading.Lock()
        captured: list[dict[str, Any]] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            with lock:
                captured.append(ctx)
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        ti = FakeTI(dag_id='inv_dag', run_id='inv_run')
        store = ThreadStore()
        context = _ctx(
            store,
            ti=ti,
            ds='2026-01-01',
            outlet_events=SimpleNamespace(),
            inlet_events=SimpleNamespace(),
            dag=SimpleNamespace(dag_id='inv_dag'),
            dag_run=SimpleNamespace(dag_id='inv_dag', run_id='inv_run'),
            task=SimpleNamespace(task_id='ckpt_task'),
            on_execute_callback=lambda: None,
            on_failure_callback=lambda: None,
            callbacks=[lambda: None],
        )
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=4,
            transfers=[_item(0), _item(1)],
        )
        op.execute(cast('Any', context))
        assert len(captured) == 2
        forbidden = {
            'ti',
            'task_instance',
            'task_state_store',
            'outlet_events',
            'inlet_events',
            'dag',
            'dag_run',
            'task',
            'on_execute_callback',
            'on_failure_callback',
            'callbacks',
        }
        for worker_ctx in captured:
            assert isinstance(worker_ctx, types.MappingProxyType)
            with pytest.raises(TypeError):
                cast('Any', worker_ctx)['mutated'] = True
            assert forbidden.isdisjoint(worker_ctx)
            assert worker_ctx['ds'] == '2026-01-01'
            assert worker_ctx['dag_id'] == 'inv_dag'
            assert worker_ctx['run_id'] == 'inv_run'

    def test_child_render_hints_have_no_live_context_objects(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        lock = threading.Lock()
        hints: list[dict[str, Any]] = []

        def fake_exec(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            with lock:
                hints.append(dict(getattr(op, '_render_hints', {})))
            return str(op.destination_table)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_exec)
        ti = FakeTI(dag_id='hint_dag', run_id='hint_run')
        context = _ctx(
            None,
            ti=ti,
            dag=SimpleNamespace(dag_id='hint_dag'),
            dag_run=SimpleNamespace(dag_id='hint_dag', run_id='hint_run'),
            task=SimpleNamespace(task_id='ckpt_task'),
            ds='2026-01-01',
        )
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=4,
            transfers=[_bq_item('public.bq_a'), _bq_item('public.bq_b')],
        )
        op.execute(cast('Any', context))
        assert len(hints) == 2
        forbidden = {
            'ti',
            'task_instance',
            'task_state_store',
            'dag',
            'dag_run',
            'task',
            'callbacks',
        }
        for render_hints in hints:
            assert forbidden.isdisjoint(render_hints)
            assert set(render_hints) <= {
                'dag_id',
                'task_id',
                'run_id',
                'map_index',
                'try_number',
            }
            assert all(
                isinstance(value, (str, int, float, bool))
                for value in render_hints.values()
            )

    def test_store_and_xcom_only_touched_by_coordinator_thread(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        worker_threads: list[int] = []
        lock = threading.Lock()

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            with lock:
                worker_threads.append(threading.get_ident())
            if idx in {1, 4}:
                raise RuntimeError(f'bad-{idx}')
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        coordinator = threading.get_ident()
        store = ThreadStore()
        ti = FakeTI()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=4,
            on_item_failure='continue',
            transfers=[_item(i) for i in range(6)],
        )
        with pytest.raises(RuntimeError, match='2/6 transfer'):
            op.execute(cast('Any', _ctx(store, ti=ti)))
        assert worker_threads
        assert all(thread != coordinator for thread in worker_threads)
        assert store.get_threads
        assert set(store.get_threads) == {coordinator}
        assert store.set_threads
        assert set(store.set_threads) == {coordinator}
        assert set(store.delete_threads) <= {coordinator}
        assert ti.push_threads == [coordinator]
        assert len(ti.pushed) == 1


class TestFailurePoliciesAndDraining:
    @pytest.mark.parametrize('retry_workers', [4, 1])
    def test_fail_fast_drains_inflight_and_retry_resumes_remaining(
        self,
        monkeypatch: pytest.MonkeyPatch,
        retry_workers: int,
    ) -> None:
        barrier = threading.Barrier(4, timeout=5.0)
        item_1_failed = threading.Event()
        state = {'first': True}
        started_first: list[int] = []
        completed_first: list[int] = []
        retried: list[int] = []
        lock = threading.Lock()

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            if state['first']:
                with lock:
                    started_first.append(idx)
                if idx < 4:
                    barrier.wait()
                if idx == 1:
                    item_1_failed.set()
                    raise RuntimeError('item 1 boom')
                assert item_1_failed.wait(5.0)
                with lock:
                    completed_first.append(idx)
                return str(op.target_table_name)
            with lock:
                retried.append(idx)
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        transfers = [_item(i) for i in range(12)]
        store = ThreadStore()
        context = _ctx(store)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
            on_item_failure='fail_fast',
        )
        with pytest.raises(RuntimeError, match='item 1 boom'):
            op.execute(cast('Any', context))
        assert sorted(started_first) == [0, 1, 2, 3]
        assert sorted(completed_first) == [0, 2, 3]
        assert _item_by_index(store, 0).phase == 'completed'
        assert _item_by_index(store, 2).phase == 'completed'
        assert _item_by_index(store, 3).phase == 'completed'
        assert _item_by_index(store, 1).phase == 'failed'
        stored_indices = {
            _meta_int(cp.metadata['index']) for cp in _item_checkpoints(store)
        }
        assert stored_indices == {0, 1, 2, 3}

        state['first'] = False
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=retry_workers,
            on_item_failure='fail_fast',
        )
        results = op2.execute(cast('Any', context))
        assert sorted(retried) == [1, *range(4, 12)]
        assert [r['index'] for r in results] == list(range(12))
        assert [r['status'] for r in results] == ['success'] * 12

    def test_lowest_index_failure_wins_in_same_done_batch(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        barrier = threading.Barrier(4, timeout=5.0)

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            barrier.wait()
            if idx in {1, 3}:
                raise ValueError(f'fail-{idx}')
            return str(op.target_table_name)

        real_wait = concurrent.futures.wait

        def all_completed_wait(
            fs: Any,
            timeout: Any = None,
            return_when: Any = None,
        ) -> Any:
            _ = timeout, return_when
            return real_wait(
                fs,
                timeout=5.0,
                return_when=concurrent.futures.ALL_COMPLETED,
            )

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        monkeypatch.setattr(concurrent.futures, 'wait', all_completed_wait)
        store = ThreadStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=4,
            on_item_failure='fail_fast',
            transfers=[_item(i) for i in range(4)],
        )
        with pytest.raises(ValueError, match='fail-1'):
            op.execute(cast('Any', _ctx(store)))
        assert _item_by_index(store, 0).phase == 'completed'
        assert _item_by_index(store, 2).phase == 'completed'
        assert _item_by_index(store, 1).phase == 'failed'
        assert _item_by_index(store, 3).phase == 'failed'

    def test_continue_runs_all_and_retry_only_failed(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        failing = {1, 4, 9}
        state = {'first': True}
        executed: list[int] = []
        retried: list[int] = []
        lock = threading.Lock()

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            if state['first']:
                with lock:
                    executed.append(idx)
                if idx in failing:
                    raise RuntimeError(f'bad-{idx}')
                return str(op.target_table_name)
            with lock:
                retried.append(idx)
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        transfers = [_item(i) for i in range(12)]
        store = ThreadStore()
        ti = FakeTI()
        context = _ctx(store, ti=ti)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
            on_item_failure='continue',
        )
        with pytest.raises(RuntimeError, match='3/12 transfer'):
            op.execute(cast('Any', context))
        assert sorted(executed) == list(range(12))
        assert len(ti.pushed) == 1
        xcom_key, pushed_results = ti.pushed[0]
        assert xcom_key == 'multi_transfer_results'
        assert [r['index'] for r in pushed_results] == list(range(12))
        assert [
            r['index'] for r in pushed_results if r['status'] == 'failed'
        ] == sorted(failing)

        state['first'] = False
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
            on_item_failure='continue',
        )
        results = op2.execute(cast('Any', context))
        assert sorted(retried) == sorted(failing)
        assert [r['status'] for r in results] == ['success'] * 12
        assert len(ti.pushed) == 1


class TestCancellation:
    def test_on_kill_during_concurrent_execution(  # noqa: PLR0915
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        lock = threading.Lock()
        state = {'blocking': True, 'active': 0}
        started: list[int] = []
        killed: list[str] = []
        retried: list[int] = []
        all_started = threading.Event()
        kill_events: dict[str, threading.Event] = {}

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            if state['blocking']:
                killed_event = threading.Event()
                with lock:
                    kill_events[op.task_id] = killed_event
                    started.append(idx)
                    state['active'] += 1
                    if state['active'] == 4:
                        all_started.set()
                assert killed_event.wait(5.0)
                return str(op.target_table_name)
            with lock:
                retried.append(idx)
            return str(op.target_table_name)

        def fake_on_kill(op: GCSToPostgresOperator) -> None:
            with lock:
                killed.append(op.task_id)
                killed_event = kill_events.get(op.task_id)
            if killed_event is not None:
                killed_event.set()

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'on_kill',
            fake_on_kill,
            raising=False,
        )
        transfers = [_item(i) for i in range(12)]
        store = ThreadStore()
        context = _ctx(store)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        result_box: dict[str, Any] = {}

        def run_execute() -> None:
            try:
                result_box['results'] = op.execute(cast('Any', context))
            except BaseException as exc:  # noqa: BLE001
                result_box['exc'] = exc

        thread = threading.Thread(target=run_execute, daemon=True)
        thread.start()
        assert all_started.wait(5.0)
        op.on_kill()
        thread.join(10.0)
        assert not thread.is_alive()
        assert isinstance(result_box.get('exc'), AirflowException)
        assert sorted(started) == [0, 1, 2, 3]
        assert sorted(killed) == [
            'ckpt_task_item_0',
            'ckpt_task_item_1',
            'ckpt_task_item_2',
            'ckpt_task_item_3',
        ]
        stored_indices = {
            _meta_int(cp.metadata['index'])
            for cp in _item_checkpoints(store)
            if cp.phase == 'completed'
        }
        assert stored_indices == {0, 1, 2, 3}

        state['blocking'] = False
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        results = op2.execute(cast('Any', context))
        assert sorted(retried) == list(range(4, 12))
        assert [r['status'] for r in results] == ['success'] * 12

    def test_on_kill_during_sequential_execution(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        executed: list[int] = []
        killed: list[str] = []
        parent_holder: list[MultiTransferOperator] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            executed.append(idx)
            if idx == 0:
                parent_holder[0].on_kill()
            return str(op.target_table_name)

        def fake_on_kill(op: GCSToPostgresOperator) -> None:
            killed.append(op.task_id)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'on_kill',
            fake_on_kill,
            raising=False,
        )
        store = ThreadStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_item(i) for i in range(4)],
        )
        parent_holder.append(op)
        with pytest.raises(AirflowException, match='cancelled'):
            op.execute(cast('Any', _ctx(store)))
        assert executed == [0]
        assert killed == ['ckpt_task_item_0']

    def test_coordinator_keyboard_interrupt_drains_and_rethrows(  # noqa: PLR0915
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        lock = threading.Lock()
        state = {'blocking': True, 'active': 0}
        started: list[int] = []
        killed: list[str] = []
        retried: list[int] = []
        all_started = threading.Event()
        interrupt_state = {'raised': False}
        kill_events: dict[str, threading.Event] = {}

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            if state['blocking']:
                killed_event = threading.Event()
                with lock:
                    kill_events[op.task_id] = killed_event
                    started.append(idx)
                    state['active'] += 1
                    if state['active'] == 4:
                        all_started.set()
                assert killed_event.wait(5.0)
                return str(op.target_table_name)
            with lock:
                retried.append(idx)
            return str(op.target_table_name)

        def fake_on_kill(op: GCSToPostgresOperator) -> None:
            with lock:
                killed.append(op.task_id)
                killed_event = kill_events.get(op.task_id)
            if killed_event is not None:
                killed_event.set()

        real_wait = concurrent.futures.wait

        def interrupt_once_wait(
            fs: Any,
            timeout: Any = None,
            return_when: Any = concurrent.futures.ALL_COMPLETED,
        ) -> Any:
            if not interrupt_state['raised']:
                assert all_started.wait(5.0)
                interrupt_state['raised'] = True
                raise KeyboardInterrupt
            return real_wait(fs, timeout=timeout, return_when=return_when)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'on_kill',
            fake_on_kill,
            raising=False,
        )
        monkeypatch.setattr(concurrent.futures, 'wait', interrupt_once_wait)
        transfers = [_item(i) for i in range(12)]
        store = ThreadStore()
        context = _ctx(store)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        caught: BaseException | None = None
        try:
            op.execute(cast('Any', context))
        except BaseException as exc:  # noqa: BLE001
            caught = exc
        assert isinstance(caught, KeyboardInterrupt)
        assert sorted(started) == [0, 1, 2, 3]
        assert sorted(killed) == [
            'ckpt_task_item_0',
            'ckpt_task_item_1',
            'ckpt_task_item_2',
            'ckpt_task_item_3',
        ]
        stored_indices = {
            _meta_int(cp.metadata['index'])
            for cp in _item_checkpoints(store)
            if cp.phase == 'completed'
        }
        assert stored_indices == {0, 1, 2, 3}

        state['blocking'] = False
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        results = op2.execute(cast('Any', context))
        assert sorted(retried) == list(range(4, 12))
        assert [r['status'] for r in results] == ['success'] * 12


class TestUnsupportedDeferralConcurrency:
    def test_parse_time_rejects_deferrable_with_max_workers(
        self,
    ) -> None:
        with pytest.raises(ValueError, match='max_workers > 1'):
            MultiTransferOperator(
                task_id='ckpt_task',
                max_workers=4,
                transfers=[_item(0, deferrable=True)],
            )

    def test_preflight_post_render_rejects_deferrable_with_max_workers(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        executed: list[str] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(op.task_id)
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = ThreadStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=4,
            transfers=[_item(0), _item(1)],
        )
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'deferrable',
            True,
            raising=False,
        )
        with pytest.raises(ValueError, match='max_workers > 1'):
            op.execute(cast('Any', _ctx(store)))
        assert executed == []
        assert store.data == {}
        assert store.set_threads == []

    def test_runtime_worker_deferred_drains_checkpoints_and_raises(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        barrier = threading.Barrier(4, timeout=5.0)
        lock = threading.Lock()
        started: list[int] = []
        completed: list[int] = []

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = _index(op)
            with lock:
                started.append(idx)
            if idx < 4:
                barrier.wait()
            if idx == 1:
                raise TaskDeferred(
                    trigger=cast('Any', object()),
                    method_name='resume',
                )
            if idx < 4:
                time.sleep(0.02)
                with lock:
                    completed.append(idx)
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        transfers = [_item(i) for i in range(8)]
        store = ThreadStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            max_workers=4,
        )
        with pytest.raises(RuntimeError, match='max_workers=1') as exc_info:
            op.execute(cast('Any', _ctx(store)))
        assert 'item 1' in str(exc_info.value)
        assert sorted(started) == [0, 1, 2, 3]
        assert sorted(completed) == [0, 2, 3]
        assert _item_by_index(store, 0).phase == 'completed'
        assert _item_by_index(store, 2).phase == 'completed'
        assert _item_by_index(store, 3).phase == 'completed'
        assert _item_by_index(store, 1).phase == 'deferred'
        stored_indices = {
            _meta_int(cp.metadata['index']) for cp in _item_checkpoints(store)
        }
        assert stored_indices == {0, 1, 2, 3}

    def test_execute_complete_rejects_max_workers_gt_1(self) -> None:
        op = MultiTransferOperator(
            task_id='ckpt_task',
            max_workers=2,
            transfers=[_item(0)],
        )
        with pytest.raises(
            ValueError,
            match='not supported with max_workers > 1',
        ):
            op.execute_complete(
                cast('Any', {}),
                event={},
                multi_transfer_resume={},
            )
