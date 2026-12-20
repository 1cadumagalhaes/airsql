"""Unit tests for MultiTransferOperator checkpointing and recovery (#58)."""

from __future__ import annotations

import json
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, cast

import pytest
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowSkipException, TaskDeferred

import airsql._recovery as recovery
from airsql.modes import OperationSummary
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.multi import (
    AmbiguousNonIdempotentRetryError,
    CheckpointPlanMismatchError,
    MultiTransferCheckpointError,
    MultiTransferOperator,
)
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator

if TYPE_CHECKING:
    from datetime import timedelta


@pytest.fixture(autouse=True)
def _supported_airflow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')


class SimulatedKill(BaseException):
    """Simulated hard kill that bypasses except Exception handlers."""


class RichStore:
    """In-memory task state store with retention keyword support."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.get_calls: list[str] = []
        self.set_calls: list[tuple[str, Any]] = []
        self.delete_calls: list[str] = []
        self.retention_calls: list[tuple[str, timedelta | None]] = []

    def get(self, key: str, default: Any = None) -> Any:
        self.get_calls.append(key)
        return self.data.get(key, default)

    def set(
        self,
        key: str,
        value: Any,
        *,
        retention: timedelta | None = None,
    ) -> None:
        self.set_calls.append((key, value))
        self.retention_calls.append((key, retention))
        self.data[key] = value

    def delete(self, key: str) -> None:
        self.delete_calls.append(key)
        self.data.pop(key, None)


class MinimalStore:
    """In-memory task state store without a retention parameter."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.set_calls: list[tuple[str, Any]] = []

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self.set_calls.append((key, value))
        self.data[key] = value


class FakeTI:
    def __init__(
        self,
        *,
        dag_id: str = 'checkpoint_dag',
        run_id: str = 'manual__2026-01-01',
        task_id: str = 'ckpt_task',
        map_index: int = -1,
        try_number: int = 1,
    ) -> None:
        self.dag_id = dag_id
        self.run_id = run_id
        self.task_id = task_id
        self.map_index = map_index
        self.try_number = try_number
        self.pushed: list[tuple[str, Any]] = []

    def xcom_push(self, key: str, value: Any) -> None:
        self.pushed.append((key, value))


class RecordingLog:
    def __init__(self) -> None:
        self.infos: list[str] = []
        self.warnings: list[str] = []
        self.errors: list[str] = []

    def _fmt(self, msg: str, args: tuple[Any, ...]) -> str:
        return msg % args if args else msg

    def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
        _ = kwargs
        self.infos.append(self._fmt(msg, args))

    def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
        _ = kwargs
        self.warnings.append(self._fmt(msg, args))

    def error(self, msg: str, *args: Any, **kwargs: Any) -> None:
        _ = kwargs
        self.errors.append(self._fmt(msg, args))


def _gcs_item(
    target: str,
    *,
    replace: bool = True,
    object_name: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'gcs_to_postgres',
        'target_table_name': target,
        'bucket_name': 'raw-bkt',
        'object_name': object_name or f'{target.replace("public.", "")}.parquet',
        'postgres_conn_id': 'pg_conn',
        'replace': replace,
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


def _pg_gcs_item(
    source: str,
    *,
    object_name: str = 'out.csv',
    bucket_name: str = 'export-bkt',
    **extra: Any,
) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'postgres_to_gcs',
        'source_table': source,
        'bucket_name': bucket_name,
        'object_name': object_name,
        'postgres_conn_id': 'pg_conn',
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


def _checkpoints(store: Any) -> list[recovery.JobCheckpoint]:
    parsed: list[recovery.JobCheckpoint] = []
    for value in store.data.values():
        checkpoint = recovery.JobCheckpoint.from_dict(value)
        if checkpoint is not None:
            parsed.append(checkpoint)
    return parsed


def _item_checkpoint(
    store: Any,
    item_id: str,
) -> recovery.JobCheckpoint:
    matches = [
        cp
        for cp in _checkpoints(store)
        if cp.phase_key.startswith('item:') and cp.metadata.get('item_id') == item_id
    ]
    assert len(matches) == 1
    return matches[0]


def _plan_checkpoint(store: Any) -> recovery.JobCheckpoint:
    matches = [cp for cp in _checkpoints(store) if cp.phase_key == 'plan']
    assert len(matches) == 1
    return matches[0]


def _meta_int(value: object) -> int:
    assert isinstance(value, int)
    assert not isinstance(value, bool)
    return value


def _deferred_payload(
    op: MultiTransferOperator, context: dict[str, Any]
) -> dict[str, Any]:
    with pytest.raises(TaskDeferred) as exc_info:
        op.execute(cast('Any', context))
    deferred = cast('Any', exc_info.value)
    return cast('dict[str, Any]', deferred.kwargs['multi_transfer_resume'])


def _resume_payload(resume: dict[str, Any]) -> dict[str, Any]:
    return dict(resume)


class TestCrashRecovery:
    def test_sigkill_preparing_checkpoint_resumes_without_replay(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [
            _gcs_item('public.t0'),
            _gcs_item('public.t1'),
            _gcs_item('public.t2'),
        ]
        store = RichStore()
        context = _ctx(store)
        executed: list[int] = []
        should_kill = True

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = int(op.task_id.rsplit('_', 1)[1])
            executed.append(idx)
            if idx == 2 and should_kill:
                raise SimulatedKill
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op1 = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        with pytest.raises(SimulatedKill):
            op1.execute(cast('Any', context))

        assert executed == [0, 1, 2]
        item_id_2 = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 2
        )
        assert _item_checkpoint(store, str(item_id_2)).phase == 'preparing'

        executed.clear()
        should_kill = False
        op2 = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        results = op2.execute(cast('Any', context))
        assert executed == [2]
        assert [r['index'] for r in results] == [0, 1, 2]
        assert [r['status'] for r in results] == ['success', 'success', 'success']

    def test_exception_failed_checkpoint_resumes_without_replay(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [
            _gcs_item('public.t0'),
            _gcs_item('public.t1'),
            _gcs_item('public.t2'),
        ]
        store = RichStore()
        context = _ctx(store)
        executed: list[int] = []
        should_fail = True

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = int(op.task_id.rsplit('_', 1)[1])
            executed.append(idx)
            if idx == 2 and should_fail:
                raise ValueError('transient failure')
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op1 = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        with pytest.raises(ValueError, match='transient failure'):
            op1.execute(cast('Any', context))

        assert executed == [0, 1, 2]
        item_id_2 = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 2
        )
        assert str(_item_checkpoint(store, str(item_id_2)).phase) == 'failed'

        executed.clear()
        should_fail = False
        op2 = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        results = op2.execute(cast('Any', context))
        assert executed == [2]
        assert [r['status'] for r in results] == ['success', 'success', 'success']
        assert results[2]['error'] is None

    @pytest.mark.parametrize('mode', ['fail_fast', 'continue'])
    def test_crash_retry_under_both_failure_policies(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        transfers = [_gcs_item(f'public.t{i}') for i in range(5)]
        store = RichStore()
        context = _ctx(store)
        executed: list[int] = []
        fail_item_3 = True

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = int(op.task_id.rsplit('_', 1)[1])
            executed.append(idx)
            if idx == 3 and fail_item_3:
                raise ValueError('item 3 failed')
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op1 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            on_item_failure=cast('Any', mode),
        )
        if mode == 'fail_fast':
            with pytest.raises(ValueError, match='item 3 failed'):
                op1.execute(cast('Any', context))
        else:
            with pytest.raises(RuntimeError, match='1/5 transfer'):
                op1.execute(cast('Any', context))

        if mode == 'fail_fast':
            assert executed == [0, 1, 2, 3]
        else:
            assert executed == [0, 1, 2, 3, 4]
        completed_before = {
            _meta_int(cp.metadata['index'])
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.phase == 'completed'
        }
        assert {0, 1, 2}.issubset(completed_before)

        executed.clear()
        fail_item_3 = False
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            on_item_failure=cast('Any', mode),
        )
        results = op2.execute(cast('Any', context))
        expected = [3] if mode == 'continue' else [3, 4]
        assert executed == expected
        assert [r['status'] for r in results] == ['success'] * 5

    def test_minimal_store_without_retention_works(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = MinimalStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.t0'), _gcs_item('public.t1')],
        )
        results = op.execute(cast('Any', _ctx(store)))
        assert [r['status'] for r in results] == ['success', 'success']
        assert store.data
        assert store.set_calls


class TestBoundedCheckpoints:
    def test_all_stored_checkpoints_are_json_safe(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if op.target_table_name == 'public.skip':
                raise AirflowSkipException('nothing to load')
            return str(op.target_table_name)

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            return f'gs://{op.bucket_name}/{op.object_name}'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        store = RichStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[
                _gcs_item('public.ok'),
                _gcs_item('public.skip'),
                _pg_gcs_item('public.orders'),
            ],
        )
        results = op.execute(cast('Any', _ctx(store)))
        assert [r['status'] for r in results] == ['success', 'skipped', 'success']
        assert store.data
        for value in store.data.values():
            encoded = json.dumps(value, sort_keys=True)
            assert encoded
            assert isinstance(value, dict)
            assert recovery.JobCheckpoint.from_dict(value) is not None
            assert 'Bearer ' not in encoded
            assert 'private_key' not in encoded.lower()

    @pytest.mark.parametrize('mode', ['fail_fast', 'continue'])
    def test_b1_bearer_error_redacted_without_masking_exception(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx, op
            raise RuntimeError('Bearer abc123 rejected')

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = RichStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.bad')],
            on_item_failure=cast('Any', mode),
        )
        with pytest.raises(RuntimeError) as exc_info:
            op.execute(cast('Any', _ctx(store)))

        assert 'Bearer abc123 rejected' in str(exc_info.value)
        if mode == 'continue':
            assert op.last_results[0]['error'] == 'Bearer abc123 rejected'
        item_cp = next(
            cp for cp in _checkpoints(store) if cp.phase_key.startswith('item:')
        )
        assert item_cp.metadata['error'] == '[REDACTED] rejected'
        stored = store.data[
            next(
                key
                for key, value in store.data.items()
                if value.get('phase') == 'failed'
                and value.get('phase_key', '').startswith('item:')
            )
        ]
        assert 'abc123' not in json.dumps(store.data)
        raw = recovery.JobCheckpoint.from_dict(stored)
        assert raw is not None
        assert raw.to_dict()['metadata']['error'] == '[REDACTED] rejected'

    def test_no_row_payloads_and_result_omitted_on_restore(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rows = [{'id': i, 'blob': 'x' * 200} for i in range(500)]

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> list[dict[str, Any]]:
            _ = ctx, op
            return rows

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = RichStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.rows')],
        )
        results = op.execute(cast('Any', _ctx(store)))
        assert results[0]['result'] == rows
        encoded = json.dumps(store.data)
        assert 'x' * 100 not in encoded
        assert 'blob' not in encoded
        item_cp = next(
            cp for cp in _checkpoints(store) if cp.phase_key.startswith('item:')
        )
        assert item_cp.metadata['result_kind'] == 'omitted'

        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.rows')],
        )
        restored = op2.execute(cast('Any', _ctx(store)))
        assert restored[0]['result'] is None
        assert restored[0]['status'] == 'success'

    def test_truncates_error_reason_and_scalar_result(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        long_result = 'r' * 2000
        long_reason = 's' * 2000
        long_error = 'e' * 2000

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            target = op.target_table_name
            if target == 'public.ok':
                return long_result
            if target == 'public.skip':
                raise AirflowSkipException(long_reason)
            raise RuntimeError(long_error)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = RichStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[
                _gcs_item('public.ok'),
                _gcs_item('public.skip'),
                _gcs_item('public.fail'),
            ],
            on_item_failure='continue',
        )
        with pytest.raises(RuntimeError):
            op.execute(cast('Any', _ctx(store)))

        item_cps = {
            _meta_int(cp.metadata['index']): cp
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:')
        }
        assert len(str(item_cps[0].metadata['result_str'])) == 1024
        assert len(str(item_cps[1].metadata['reason'])) == 512
        assert len(str(item_cps[2].metadata['error'])) == 1024

        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[
                _gcs_item('public.ok'),
                _gcs_item('public.skip'),
                _gcs_item('public.fail'),
            ],
            on_item_failure='fail_fast',
        )

        def fake_exec_ok(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            return 'recovered'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec_ok)
        results = op2.execute(cast('Any', _ctx(store)))
        assert results[0]['result'] == 'r' * 1024
        assert results[2]['error'] is None

    def test_plan_checkpoint_is_bounded_and_o1(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = RichStore()
        transfers = [_gcs_item(f'public.t{i}') for i in range(30)]
        op = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        op.execute(cast('Any', _ctx(store)))
        plan = _plan_checkpoint(store)
        assert set(plan.metadata) <= {'item_count', 'on_item_failure', 'dry_run'}
        assert plan.metadata['item_count'] == 30
        plan_payload = plan.to_dict()
        encoded = json.dumps(plan_payload, sort_keys=True)
        assert len(encoded) < 600
        assert 'public.t0' not in encoded
        assert 'items' not in plan_payload['metadata']


class TestCheckpointPlanMismatch:
    @staticmethod
    def _base_transfers() -> list[dict[str, Any]]:
        return [
            _gcs_item('public.t0', item_id='load0'),
            _pg_gcs_item('public.orders', object_name='orders.csv'),
            _pg_bq_item('proj.ds.out'),
        ]

    @staticmethod
    def _mutated(kind: str) -> list[dict[str, Any]]:
        items = TestCheckpointPlanMismatch._base_transfers()
        if kind == 'destination':
            items[0]['target_table_name'] = 'public.changed'
        elif kind == 'sql':
            items[1]['sql'] = 'SELECT 2'
            items[1].pop('source_table', None)
        elif kind == 'reordered':
            items[0], items[1] = items[1], items[0]
        elif kind == 'added':
            items.append(_gcs_item('public.extra'))
        elif kind == 'removed':
            items.pop()
        elif kind == 'item_id':
            items[0]['item_id'] = 'loadX'
        elif kind == 'write_strategy':
            items[0]['replace'] = False
            items[0]['conflict_columns'] = ['id']
        else:
            raise AssertionError(kind)
        return items

    @pytest.mark.parametrize(
        'kind',
        [
            'destination',
            'sql',
            'reordered',
            'added',
            'removed',
            'item_id',
            'write_strategy',
        ],
    )
    def test_mismatched_plan_is_refused_without_mutating_store(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        def fake_gcs(op: Any, ctx: Any) -> str:
            _ = ctx
            return str(getattr(op, 'target_table_name', 'ok'))

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            return f'gs://{op.bucket_name}/{op.object_name}'

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            return str(op.destination_table)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)
        store = RichStore()
        context = _ctx(store)
        baseline = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=self._base_transfers(),
        )
        baseline.execute(cast('Any', context))
        snapshot = json.loads(json.dumps(store.data))
        set_count = len(store.set_calls)

        mutated = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=self._mutated(kind),
        )
        with pytest.raises(CheckpointPlanMismatchError):
            mutated.execute(cast('Any', context))
        assert store.data == snapshot
        assert len(store.set_calls) == set_count


class TestAmbiguousNonIdempotentRetry:
    @staticmethod
    def _ambiguous_item(kind: str) -> dict[str, Any]:
        if kind == 'gcs_append':
            return _gcs_item('public.ambig', replace=False)
        if kind == 'bq_append':
            return _bq_item('public.ambig', replace=False)
        if kind == 'pg_bq_append':
            return _pg_bq_item('proj.ds.ambig', write_disposition='WRITE_APPEND')
        if kind == 'templated_append':
            return _pg_bq_item('proj.ds.ambig', write_disposition='{{ wd }}')
        raise AssertionError(kind)

    @staticmethod
    def _destination_label(kind: str) -> str:
        return (
            'proj.ds.ambig'
            if kind in {'pg_bq_append', 'templated_append'}
            else 'public.ambig'
        )

    @staticmethod
    def _patch_successful_execs(
        monkeypatch: pytest.MonkeyPatch,
        executed: list[str],
    ) -> None:
        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.target_table_name))
            return str(op.target_table_name)

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.destination_table))
            return str(op.destination_table)

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.destination_table))
            return str(op.destination_table)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)

    def _setup_ambiguous(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
        *,
        hard_kill: bool = False,
        render_wd: str = 'WRITE_APPEND',
    ) -> tuple[list[dict[str, Any]], RichStore, dict[str, Any], RecordingLog]:
        transfers = [_gcs_item('public.done'), self._ambiguous_item(kind)]
        store = RichStore()
        log = RecordingLog()
        monkeypatch.setattr(
            MultiTransferOperator,
            'log',
            property(lambda _self: log),
        )

        def crash() -> None:
            if hard_kill:
                raise SimulatedKill
            raise RuntimeError('ambiguous crash')

        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if op.target_table_name == 'public.ambig':
                crash()
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        op = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        context = _ctx(store, wd=render_wd)

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if op.destination_table == 'public.ambig':
                crash()
            return str(op.destination_table)

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            if op.destination_table == 'proj.ds.ambig':
                crash()
            return str(op.destination_table)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)
        if hard_kill:
            with pytest.raises(SimulatedKill):
                op.execute(cast('Any', context))
        else:
            with pytest.raises(RuntimeError, match='ambiguous crash'):
                op.execute(cast('Any', context))
        return transfers, store, context, log

    @pytest.mark.parametrize(
        'kind',
        ['gcs_append', 'bq_append', 'pg_bq_append', 'templated_append'],
    )
    def test_fail_policy_raises_ambiguous_error(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        transfers, store, context, _log = self._setup_ambiguous(monkeypatch, kind)
        snapshot = json.loads(json.dumps(store.data))
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='fail',
        )
        with pytest.raises(AmbiguousNonIdempotentRetryError) as exc_info:
            op.execute(cast('Any', context))
        message = str(exc_info.value)
        assert 'item 1' in message
        assert self._destination_label(kind) in message
        assert "non_idempotent_retry_policy='replay'" in message
        assert "'skip'" in message
        assert store.data == snapshot

    @pytest.mark.parametrize(
        'kind',
        ['gcs_append', 'bq_append', 'pg_bq_append', 'templated_append'],
    )
    def test_replay_policy_warns_and_replays(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        transfers, store, context, log = self._setup_ambiguous(monkeypatch, kind)
        executed: list[str] = []
        dest = self._destination_label(kind)

        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.target_table_name))
            return str(op.target_table_name)

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.destination_table))
            return str(op.destination_table)

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.destination_table))
            return str(op.destination_table)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='replay',
        )
        results = op.execute(cast('Any', context))
        assert executed == [dest]
        assert [r['status'] for r in results] == ['success', 'success']
        assert any('REPLAYING' in msg for msg in log.warnings)
        item_id = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 1
        )
        assert _item_checkpoint(store, str(item_id)).phase == 'completed'

    @pytest.mark.parametrize(
        'kind',
        ['gcs_append', 'bq_append', 'pg_bq_append', 'templated_append'],
    )
    def test_skip_policy_warns_marks_skipped_and_persists(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        transfers, store, context, log = self._setup_ambiguous(monkeypatch, kind)
        executed: list[str] = []

        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.target_table_name))
            return str(op.target_table_name)

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.destination_table))
            return str(op.destination_table)

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            executed.append(str(op.destination_table))
            return str(op.destination_table)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='skip',
        )
        results = op.execute(cast('Any', context))
        assert executed == []
        assert results[1]['status'] == 'skipped'
        assert 'Skipped ambiguous' in str(results[1]['reason'])
        assert any('skipped' in msg for msg in log.warnings)
        item_id = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 1
        )
        persisted = _item_checkpoint(store, str(item_id))
        assert persisted.phase == 'completed'
        assert persisted.metadata['status'] == 'skipped'

        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='fail',
        )
        results2 = op2.execute(cast('Any', context))
        assert [r['status'] for r in results2] == ['success', 'skipped']
        assert executed == []

    @pytest.mark.parametrize(
        'kind',
        ['gcs_append', 'bq_append', 'pg_bq_append', 'templated_append'],
    )
    def test_preparing_fail_policy_raises_ambiguous_error(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        transfers, store, context, _log = self._setup_ambiguous(
            monkeypatch,
            kind,
            hard_kill=True,
        )
        item_id = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 1
        )
        assert _item_checkpoint(store, str(item_id)).phase == 'preparing'
        snapshot = json.loads(json.dumps(store.data))
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='fail',
        )
        with pytest.raises(AmbiguousNonIdempotentRetryError) as exc_info:
            op.execute(cast('Any', context))
        message = str(exc_info.value)
        assert "prior_phase='preparing'" in message
        assert 'item 1' in message
        assert self._destination_label(kind) in message
        assert store.data == snapshot

    @pytest.mark.parametrize(
        'kind',
        ['gcs_append', 'bq_append', 'pg_bq_append', 'templated_append'],
    )
    def test_preparing_skip_policy_skips_without_replay(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        transfers, store, context, log = self._setup_ambiguous(
            monkeypatch,
            kind,
            hard_kill=True,
        )
        executed: list[str] = []
        self._patch_successful_execs(monkeypatch, executed)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='skip',
        )
        results = op.execute(cast('Any', context))
        assert executed == []
        assert results[1]['status'] == 'skipped'
        assert 'prior phase: preparing' in str(results[1]['reason'])
        assert any('skipped' in msg and 'preparing' in msg for msg in log.warnings)
        item_id = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 1
        )
        persisted = _item_checkpoint(store, str(item_id))
        assert persisted.phase == 'completed'
        assert persisted.metadata['status'] == 'skipped'

    @pytest.mark.parametrize(
        'kind',
        ['gcs_append', 'bq_append', 'pg_bq_append', 'templated_append'],
    )
    def test_preparing_replay_policy_warns_and_replays(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        transfers, store, context, log = self._setup_ambiguous(
            monkeypatch,
            kind,
            hard_kill=True,
        )
        executed: list[str] = []
        dest = self._destination_label(kind)
        self._patch_successful_execs(monkeypatch, executed)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='replay',
        )
        results = op.execute(cast('Any', context))
        assert executed == [dest]
        assert [r['status'] for r in results] == ['success', 'success']
        assert any('REPLAYING' in msg and "'preparing'" in msg for msg in log.warnings)
        item_id = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 1
        )
        assert _item_checkpoint(store, str(item_id)).phase == 'completed'

    @pytest.mark.parametrize('hard_kill', [False, True])
    def test_templated_write_truncate_is_treated_as_idempotent(
        self,
        monkeypatch: pytest.MonkeyPatch,
        hard_kill: bool,
    ) -> None:
        transfers, store, context, log = self._setup_ambiguous(
            monkeypatch,
            'templated_append',
            hard_kill=hard_kill,
            render_wd='WRITE_TRUNCATE',
        )
        item_id = next(
            cp.metadata['item_id']
            for cp in _checkpoints(store)
            if cp.phase_key.startswith('item:') and cp.metadata.get('index') == 1
        )
        expected_phase = 'preparing' if hard_kill else 'failed'
        assert _item_checkpoint(store, str(item_id)).phase == expected_phase

        executed: list[str] = []
        self._patch_successful_execs(monkeypatch, executed)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='fail',
        )
        results = op.execute(cast('Any', context))
        assert executed == ['proj.ds.ambig']
        assert [r['status'] for r in results] == ['success', 'success']
        assert _item_checkpoint(store, str(item_id)).phase == 'completed'
        assert not any('REPLAYING' in msg for msg in log.warnings)

    def test_completed_append_not_replayed_and_unstarted_append_runs(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        transfers = [
            _gcs_item('public.append_done', replace=False),
            _gcs_item('public.idem', replace=True),
            _gcs_item('public.append_new', replace=False),
        ]
        store = RichStore()
        context = _ctx(store)
        executed: list[int] = []
        fail_idem = True

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            idx = int(op.task_id.rsplit('_', 1)[1])
            executed.append(idx)
            if idx == 1 and fail_idem:
                raise RuntimeError('transient')
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        with pytest.raises(RuntimeError, match='transient'):
            op.execute(cast('Any', context))
        assert executed == [0, 1]

        executed.clear()
        fail_idem = False
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            non_idempotent_retry_policy='fail',
        )
        results = op2.execute(cast('Any', context))
        assert executed == [1, 2]
        assert [r['status'] for r in results] == ['success'] * 3


class TestDeferredResumption:
    deployments: ClassVar[list[tuple[str, str]]] = [
        ('keyword', 'resume_kw'),
        ('positional_only', 'resume_pos'),
        ('var_kwargs', 'resume_var'),
    ]

    def _defer_setup(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        method_name: str,
        mode: str = 'fail_fast',
        first_item_failure: bool = False,
    ) -> dict[str, Any]:
        transfers = [
            _gcs_item('public.first'),
            _bq_item('public.deferred'),
            _pg_gcs_item('public.orders'),
        ]
        store = RichStore()
        context = _ctx(store)
        executed_first: list[str] = []
        captured_path: dict[str, str] = {}

        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if first_item_failure and op.target_table_name == 'public.first':
                executed_first.append(str(op.target_table_name))
                raise ValueError('prior failure')
            executed_first.append(str(op.target_table_name))
            return str(op.target_table_name)

        def fake_bq_initial(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            captured_path['path'] = str(op.gcs_temp_path)
            raise TaskDeferred(
                trigger=cast('Any', object()),
                method_name=method_name,
                kwargs={'cursor': 'abc'},
            )

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            return f'gs://{op.bucket_name}/{op.object_name}'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_initial)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
            on_item_failure=cast('Any', mode),
        )
        resume = _deferred_payload(op, context)
        return {
            'transfers': transfers,
            'store': store,
            'context': context,
            'resume': resume,
            'captured_path': captured_path['path'],
            'executed_first': executed_first,
            'mode': mode,
        }

    @pytest.mark.parametrize(
        ('signature_kind', 'method_name'),
        deployments,
    )
    def test_deferred_resumption_preserves_prior_and_signatures(  # noqa: PLR0915
        self,
        monkeypatch: pytest.MonkeyPatch,
        signature_kind: str,
        method_name: str,
    ) -> None:
        setup = self._defer_setup(monkeypatch, method_name=method_name)
        store: RichStore = setup['store']
        context: dict[str, Any] = setup['context']
        resume: dict[str, Any] = setup['resume']
        event = {'status': 'success', 'job_id': 'job-1'}
        seen: dict[str, Any] = {}

        if signature_kind == 'keyword':

            def resume_kw(
                self: BigQueryToPostgresOperator,
                ctx: Any,
                event: Any = None,
                **kwargs: Any,
            ) -> str:
                seen['ctx'] = ctx
                seen['event'] = event
                seen['kwargs'] = kwargs
                seen['path'] = self.gcs_temp_path
                return 'resumed'

            monkeypatch.setattr(
                BigQueryToPostgresOperator,
                method_name,
                resume_kw,
                raising=False,
            )
        elif signature_kind == 'positional_only':

            def resume_pos(
                self: BigQueryToPostgresOperator,
                ctx: Any,
                event: Any,
                /,
                cursor: str = '',
            ) -> str:
                seen['ctx'] = ctx
                seen['event'] = event
                seen['cursor'] = cursor
                seen['path'] = self.gcs_temp_path
                return 'resumed'

            monkeypatch.setattr(
                BigQueryToPostgresOperator,
                method_name,
                resume_pos,
                raising=False,
            )
        else:

            def resume_var(
                self: BigQueryToPostgresOperator,
                ctx: Any,
                **kwargs: Any,
            ) -> str:
                seen['ctx'] = ctx
                seen['kwargs'] = kwargs
                seen['path'] = self.gcs_temp_path
                return 'resumed'

            monkeypatch.setattr(
                BigQueryToPostgresOperator,
                method_name,
                resume_var,
                raising=False,
            )

        executed_resume: list[str] = []

        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_resume.append(str(op.target_table_name))
            return str(op.target_table_name)

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            executed_resume.append(str(op.object_name))
            return f'gs://{op.bucket_name}/{op.object_name}'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        assert setup['executed_first'] == ['public.first']
        assert resume['item_index'] == 1
        assert resume['gcs_temp_path'] == setup['captured_path']

        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
        )
        results = op2.execute_complete(
            cast('Any', context),
            event=event,
            multi_transfer_resume=_resume_payload(resume),
        )
        assert seen['path'] == setup['captured_path']
        if signature_kind == 'keyword':
            assert seen['event'] == event
            assert seen['kwargs']['cursor'] == 'abc'
            assert 'self' not in seen['kwargs']
        elif signature_kind == 'positional_only':
            assert seen['event'] == event
            assert seen['cursor'] == 'abc'
        else:
            assert seen['kwargs']['event'] == event
            assert seen['kwargs']['cursor'] == 'abc'
        assert executed_resume == ['out.csv']
        assert [r['status'] for r in results] == ['success', 'success', 'success']
        assert results[1]['result'] == 'resumed'
        assert results[0]['destination'] == 'public.first'
        item_id_0 = results[0]['item_id']
        assert _item_checkpoint(store, str(item_id_0)).phase == 'completed'

    def test_multi_hop_deferral(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        setup = self._defer_setup(monkeypatch, method_name='resume_hop1')
        context: dict[str, Any] = setup['context']
        resume1: dict[str, Any] = setup['resume']

        def resume_hop1(
            self: BigQueryToPostgresOperator,
            ctx: Any,
            event: Any = None,
            **kwargs: Any,
        ) -> str:
            _ = self, ctx, event, kwargs
            raise TaskDeferred(
                trigger=cast('Any', object()),
                method_name='resume_hop2',
                kwargs={'stage': 2},
            )

        def resume_hop2(
            self: BigQueryToPostgresOperator,
            ctx: Any,
            event: Any = None,
            **kwargs: Any,
        ) -> str:
            _ = self, ctx, event, kwargs
            return 'hop2-done'

        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'resume_hop1',
            resume_hop1,
            raising=False,
        )
        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'resume_hop2',
            resume_hop2,
            raising=False,
        )
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
        )
        with pytest.raises(TaskDeferred) as exc_info:
            op2.execute_complete(
                cast('Any', context),
                event={'hop': 1},
                multi_transfer_resume=_resume_payload(resume1),
            )
        resume2 = cast('Any', exc_info.value).kwargs['multi_transfer_resume']
        assert resume2['item_index'] == 1
        assert resume2['child_method_name'] == 'resume_hop2'

        op3 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
        )
        results = op3.execute_complete(
            cast('Any', context),
            event={'hop': 2},
            multi_transfer_resume=_resume_payload(resume2),
        )
        assert results[1]['result'] == 'hop2-done'
        assert [r['status'] for r in results] == ['success', 'success', 'success']

    def test_deferred_child_skip_exception(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        setup = self._defer_setup(monkeypatch, method_name='resume_skip')

        def resume_skip(
            self: BigQueryToPostgresOperator,
            ctx: Any,
            event: Any = None,
            **kwargs: Any,
        ) -> str:
            _ = self, ctx, event, kwargs
            raise AirflowSkipException('deferred skipped')

        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'resume_skip',
            resume_skip,
            raising=False,
        )
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
        )
        results = op2.execute_complete(
            setup['context'],
            event={},
            multi_transfer_resume=_resume_payload(setup['resume']),
        )
        assert results[1]['status'] == 'skipped'
        assert results[1]['reason'] == 'deferred skipped'
        assert [r['status'] for r in results] == ['success', 'skipped', 'success']

    @pytest.mark.parametrize('mode', ['fail_fast', 'continue'])
    def test_deferred_child_failure_under_both_policies(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        setup = self._defer_setup(
            monkeypatch,
            method_name='resume_fail',
            mode=mode,
        )
        executed_remaining: list[str] = []

        def resume_fail(
            self: BigQueryToPostgresOperator,
            ctx: Any,
            event: Any = None,
            **kwargs: Any,
        ) -> str:
            _ = self, ctx, event, kwargs
            raise ValueError('resume failed')

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            executed_remaining.append(str(op.object_name))
            return f'gs://{op.bucket_name}/{op.object_name}'

        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'resume_fail',
            resume_fail,
            raising=False,
        )
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
            on_item_failure=cast('Any', mode),
        )
        resume_payload = _resume_payload(setup['resume'])
        if mode == 'fail_fast':
            with pytest.raises(ValueError, match='resume failed'):
                op2.execute_complete(
                    setup['context'],
                    event={},
                    multi_transfer_resume=resume_payload,
                )
            assert executed_remaining == []
        else:
            with pytest.raises(RuntimeError, match='resume failed'):
                op2.execute_complete(
                    setup['context'],
                    event={},
                    multi_transfer_resume=resume_payload,
                )
            assert executed_remaining == ['out.csv']

    def test_prior_failed_item_continue_resume_aggregates_and_pushes_xcom(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        setup = self._defer_setup(
            monkeypatch,
            method_name='resume_continue',
            mode='continue',
            first_item_failure=True,
        )
        assert setup['executed_first'] == ['public.first']
        pushed: list[tuple[str, Any]] = []

        class PushTI(FakeTI):
            def xcom_push(self, key: str, value: Any) -> None:
                pushed.append((key, value))

        ti = PushTI()
        context = _ctx(setup['store'], ti=ti)
        executed_remaining: list[str] = []

        def resume_continue(
            self: BigQueryToPostgresOperator,
            ctx: Any,
            event: Any = None,
            **kwargs: Any,
        ) -> str:
            _ = self, ctx, event, kwargs
            return 'continued'

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            executed_remaining.append(str(op.object_name))
            return f'gs://{op.bucket_name}/{op.object_name}'

        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'resume_continue',
            resume_continue,
            raising=False,
        )
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
            on_item_failure='continue',
        )
        with pytest.raises(RuntimeError, match='1/3 transfer\\(s\\) failed'):
            op2.execute_complete(
                cast('Any', context),
                event={},
                multi_transfer_resume=_resume_payload(setup['resume']),
            )
        assert executed_remaining == ['out.csv']
        assert [r['status'] for r in op2.last_results] == [
            'failed',
            'success',
            'success',
        ]
        assert op2.last_results[1]['result'] == 'continued'
        assert len(pushed) == 1
        assert pushed[0][0] == 'multi_transfer_results'
        assert pushed[0][1] == op2.last_results

    def test_execute_complete_plan_mismatch_raises(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        setup = self._defer_setup(monkeypatch, method_name='resume_mismatch')
        changed = [dict(item) for item in setup['transfers']]
        changed[0]['target_table_name'] = 'public.changed'
        op2 = MultiTransferOperator(task_id='ckpt_task', transfers=changed)
        with pytest.raises(CheckpointPlanMismatchError):
            op2.execute_complete(
                setup['context'],
                event={},
                multi_transfer_resume=_resume_payload(setup['resume']),
            )

    def test_execute_complete_requires_active_store_and_prior_checkpoints(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        setup = self._defer_setup(monkeypatch, method_name='resume_missing')
        op_inactive = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
        )
        with pytest.raises(MultiTransferCheckpointError, match='active task state'):
            op_inactive.execute_complete(
                cast('Any', _ctx(None)),
                event={},
                multi_transfer_resume=_resume_payload(setup['resume']),
            )

        fresh_store = RichStore()
        op_missing = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
        )
        with pytest.raises(MultiTransferCheckpointError, match='Missing checkpoint'):
            op_missing.execute_complete(
                cast('Any', _ctx(fresh_store)),
                event={},
                multi_transfer_resume=_resume_payload(setup['resume']),
            )

    def test_on_kill_reaches_resumed_child(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        setup = self._defer_setup(monkeypatch, method_name='resume_kill')
        killed: list[str] = []
        parent_holder: list[MultiTransferOperator] = []

        def fake_child_on_kill(self: BigQueryToPostgresOperator) -> None:
            killed.append(self.task_id)

        def resume_kill(
            self: BigQueryToPostgresOperator,
            ctx: Any,
            event: Any = None,
            **kwargs: Any,
        ) -> str:
            _ = ctx, event, kwargs
            parent_holder[0].on_kill()
            return str(self.destination_table)

        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'on_kill',
            fake_child_on_kill,
            raising=False,
        )
        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'resume_kill',
            resume_kill,
            raising=False,
        )
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=setup['transfers'],
        )
        parent_holder.append(op2)
        results = op2.execute_complete(
            setup['context'],
            event={},
            multi_transfer_resume=_resume_payload(setup['resume']),
        )
        assert killed == ['ckpt_task_item_1']
        assert results[1]['status'] == 'success'


class TestDynamicMappingAndParity:
    def test_dynamic_mapping_checkpoint_isolation(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        batch_0 = [
            _gcs_item('public.m0a', item_id='m0i0'),
            _gcs_item('public.m0b', item_id='m0i1'),
        ]
        batch_1 = [
            _gcs_item('public.m1a', item_id='m1i0'),
            _gcs_item('public.m1b', item_id='m1i1'),
        ]
        with DAG('map_dag', schedule=None) as dag:
            mapped = MultiTransferOperator.partial(task_id='mapped_mt').expand(
                transfers=[batch_0, batch_1],
            )
        assert list(dag.task_dict) == ['mapped_mt']
        store = RichStore()
        executed: list[str] = []
        crash_map0 = True

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            target = str(op.target_table_name)
            executed.append(target)
            if target == 'public.m0b' and crash_map0:
                raise SimulatedKill
            return target

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        ti0 = FakeTI(
            dag_id='map_dag',
            run_id='map_run',
            task_id='mapped_mt',
            map_index=0,
            try_number=1,
        )
        ti1 = FakeTI(
            dag_id='map_dag',
            run_id='map_run',
            task_id='mapped_mt',
            map_index=1,
            try_number=1,
        )
        op_map0 = mapped.unmap({'transfers': batch_0})
        op_map1 = mapped.unmap({'transfers': batch_1})
        with pytest.raises(SimulatedKill):
            op_map0.execute(cast('Any', _ctx(store, ti=ti0)))
        assert executed == ['public.m0a', 'public.m0b']
        executed.clear()
        results1 = op_map1.execute(cast('Any', _ctx(store, ti=ti1)))
        assert executed == ['public.m1a', 'public.m1b']
        assert [r['status'] for r in results1] == ['success', 'success']

        item_cps = [
            cp for cp in _checkpoints(store) if cp.phase_key.startswith('item:')
        ]
        assert len(item_cps) == 4
        map1_snapshot = {
            key: json.dumps(value, sort_keys=True)
            for key, value in store.data.items()
            if 'm1i' in json.dumps(value)
        }
        assert map1_snapshot

        executed.clear()
        crash_map0 = False
        ti0_retry = FakeTI(
            dag_id='map_dag',
            run_id='map_run',
            task_id='mapped_mt',
            map_index=0,
            try_number=2,
        )
        op_map0_retry = mapped.unmap({'transfers': batch_0})
        results0 = op_map0_retry.execute(cast('Any', _ctx(store, ti=ti0_retry)))
        assert executed == ['public.m0b']
        assert [r['status'] for r in results0] == ['success', 'success']
        for key, encoded in map1_snapshot.items():
            assert json.dumps(store.data[key], sort_keys=True) == encoded

    @staticmethod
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
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.openlineage',
            SimpleNamespace(),
        )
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

    @staticmethod
    def _lineage_signature(op: MultiTransferOperator) -> tuple[Any, Any]:
        def sig(obj: Any) -> Any:
            if obj is None:
                return None
            return (
                [(d.namespace, d.name) for d in obj.inputs],
                [(d.namespace, d.name) for d in obj.outputs],
            )

        return (
            sig(op.get_openlineage_facets_on_start()),
            sig(op.get_openlineage_facets_on_complete()),
        )

    @staticmethod
    def _strip_durations(obj: Any) -> Any:
        if isinstance(obj, dict):
            return {
                k: TestDynamicMappingAndParity._strip_durations(v)
                for k, v in obj.items()
                if k != 'duration_seconds'
            }
        if isinstance(obj, list):
            return [TestDynamicMappingAndParity._strip_durations(v) for v in obj]
        return obj

    @staticmethod
    def _parity_transfers() -> list[dict[str, Any]]:
        return [
            _gcs_item('public.users'),
            _pg_gcs_item('public.orders', object_name='orders.csv'),
            _bq_item('public.events'),
        ]

    @staticmethod
    def _summary(kind: str) -> OperationSummary:
        if kind == 'gcs':
            return OperationSummary(
                operation_type='gcs_to_postgres',
                rows_extracted=12,
                rows_loaded=12,
                duration_seconds=0.5,
                format_used='parquet',
            )
        if kind == 'pg_gcs':
            return OperationSummary(
                operation_type='postgres_to_gcs',
                rows_extracted=7,
                duration_seconds=0.2,
                format_used='csv',
            )
        return OperationSummary(
            operation_type='bigquery_to_postgres',
            rows_extracted=3,
            rows_loaded=3,
            duration_seconds=0.3,
            format_used='parquet',
        )

    def test_summary_asset_and_lineage_parity_across_modes(  # noqa: PLR0915
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self._install_fake_openlineage(monkeypatch)
        transfers = self._parity_transfers()
        summary_map = {
            'gcs': self._summary('gcs'),
            'pg_gcs': self._summary('pg_gcs'),
            'bq': self._summary('bq'),
        }
        state = {'mode': 'normal'}

        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            op.last_summary = summary_map['gcs']
            return str(op.target_table_name)

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            op.last_summary = summary_map['pg_gcs']
            return f'gs://{op.bucket_name}/{op.object_name}'

        def fake_bq(op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            if state['mode'] == 'crash' and op.destination_table == 'public.events':
                raise SimulatedKill
            if state['mode'] == 'defer' and op.destination_table == 'public.events':
                raise TaskDeferred(
                    trigger=cast('Any', object()),
                    method_name='resume_parity',
                    kwargs={},
                )
            op.last_summary = summary_map['bq']
            return str(op.destination_table)

        def resume_parity(
            self: BigQueryToPostgresOperator,
            ctx: Any,
            event: Any = None,
            **kwargs: Any,
        ) -> str:
            _ = ctx, event, kwargs
            self.last_summary = summary_map['bq']
            return str(self.destination_table)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq)
        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            'resume_parity',
            resume_parity,
            raising=False,
        )

        store_normal = RichStore()
        state['mode'] = 'normal'
        op_normal = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        normal_results = op_normal.execute(cast('Any', _ctx(store_normal)))

        store_crash = RichStore()
        state['mode'] = 'crash'
        op_crash = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        with pytest.raises(SimulatedKill):
            op_crash.execute(cast('Any', _ctx(store_crash)))
        state['mode'] = 'normal'
        op_resume = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        crash_results = op_resume.execute(cast('Any', _ctx(store_crash)))

        store_defer = RichStore()
        state['mode'] = 'defer'
        op_defer = MultiTransferOperator(task_id='ckpt_task', transfers=transfers)
        resume = _deferred_payload(op_defer, _ctx(store_defer))
        state['mode'] = 'normal'
        op_defer_resume = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=transfers,
        )
        defer_results = op_defer_resume.execute_complete(
            cast('Any', _ctx(store_defer)),
            event={},
            multi_transfer_resume=_resume_payload(resume),
        )

        expected_results = self._strip_durations(normal_results)
        assert self._strip_durations(crash_results) == expected_results
        assert self._strip_durations(defer_results) == expected_results
        for op in (op_normal, op_resume, op_defer_resume):
            assert op.inlets == op_normal.inlets
            assert op.outlets == op_normal.outlets
            assert self._lineage_signature(op) == self._lineage_signature(op_normal)


class TestGracefulDegradation:
    def test_durable_false_performs_no_store_writes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = RichStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.t0')],
            durable=False,
        )
        results = op.execute(cast('Any', _ctx(store)))
        assert [r['status'] for r in results] == ['success']
        assert store.data == {}
        assert store.set_calls == []
        assert store.get_calls == []

    def test_missing_task_state_store_executes_cleanly(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.t0'), _gcs_item('public.t1')],
        )
        results = op.execute(cast('Any', _ctx(None)))
        assert [r['status'] for r in results] == ['success', 'success']

    def test_airflow_lt_3_3_performs_no_store_writes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.2.0')

        def fake_exec(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            return str(op.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_exec)
        store = RichStore()
        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.t0')],
        )
        results = op.execute(cast('Any', _ctx(store)))
        assert [r['status'] for r in results] == ['success']
        assert store.data == {}
        assert store.set_calls == []
        assert store.get_calls == []


class TestPlanFingerprintingIntegration:
    """Integration tests for versioned plan fingerprinting in MultiTransferOperator (#86)."""

    @staticmethod
    def _patch_all_execs(
        monkeypatch: pytest.MonkeyPatch,
        executed: list[str] | None = None,
    ) -> None:
        def fake_gcs(op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            label = str(op.target_table_name)
            if executed is not None:
                executed.append(label)
            return label

        def fake_pg_gcs(op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            label = f'gs://{op.bucket_name}/{op.object_name}'
            if executed is not None:
                executed.append(label)
            return label

        def fake_pg_bq(op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            label = str(op.destination_table)
            if executed is not None:
                executed.append(label)
            return label

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq)

    def test_semantic_sql_equivalence_resumes_completed_items(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        executed: list[str] = []
        self._patch_all_execs(monkeypatch, executed)
        store = RichStore()
        context = _ctx(store)

        transfers_v1 = [
            _pg_gcs_item(
                '',
                item_id='export_orders',
                object_name='orders.csv',
                sql='SELECT id, total FROM public.orders WHERE total > 0',
            ),
            _gcs_item('public.t1', item_id='load_t1'),
        ]
        transfers_v1[0].pop('source_table', None)

        MultiTransferOperator(task_id='ckpt_task', transfers=transfers_v1).execute(
            cast('Any', context)
        )
        assert executed == ['gs://export-bkt/orders.csv', 'public.t1']

        executed.clear()
        transfers_v2 = [
            _pg_gcs_item(
                '',
                item_id='export_orders',
                object_name='orders.csv',
                sql=(
                    '-- retry comment\n'
                    'SELECT   id,\n'
                    '         total /* inline */\n'
                    'FROM     public.orders\n'
                    'WHERE    total > 0;'
                ),
            ),
            _gcs_item('public.t1', item_id='load_t1'),
        ]
        transfers_v2[0].pop('source_table', None)

        results = MultiTransferOperator(
            task_id='ckpt_task', transfers=transfers_v2
        ).execute(cast('Any', context))
        assert executed == []
        assert [r['status'] for r in results] == ['success', 'success']

    @staticmethod
    def _base_fingerprint_transfers() -> list[dict[str, Any]]:
        pg_gcs = _pg_gcs_item(
            '',
            item_id='export_orders',
            object_name='orders.csv',
            sql='SELECT id, total FROM public.orders WHERE total > 0',
        )
        pg_gcs.pop('source_table', None)
        return [
            _gcs_item('public.t0', item_id='load0'),
            pg_gcs,
            _pg_bq_item('proj.ds.out', item_id='bq_out'),
        ]

    @staticmethod
    def _mutated_with_component(kind: str) -> tuple[list[dict[str, Any]], set[str]]:
        from airsql.planner.fingerprint import PlanComponent  # noqa: PLC0415

        items = TestPlanFingerprintingIntegration._base_fingerprint_transfers()
        expected: dict[str, PlanComponent] = {
            'sql': PlanComponent.SQL,
            'bindings_table': PlanComponent.BINDINGS,
            'bindings_object': PlanComponent.BINDINGS,
            'schema_overrides': PlanComponent.SCHEMA,
            'schema_evolve': PlanComponent.SCHEMA,
            'policy_dry_run': PlanComponent.POLICY,
            'write_mode': PlanComponent.WRITE_MODE,
            'artifacts_added': PlanComponent.ARTIFACTS,
            'artifacts_removed': PlanComponent.ARTIFACTS,
            'artifacts_reordered': PlanComponent.ARTIFACTS,
        }
        mutations: dict[str, Any] = {
            'sql': lambda: items[1].__setitem__(
                'sql', 'SELECT id FROM public.orders WHERE total > 10'
            ),
            'bindings_table': lambda: items[0].__setitem__(
                'target_table_name', 'public.t0_renamed'
            ),
            'bindings_object': lambda: items[1].__setitem__(
                'object_name', 'orders_v2.csv'
            ),
            'schema_overrides': lambda: items[1].__setitem__(
                'schema_overrides', {'total': 'NUMERIC'}
            ),
            'schema_evolve': lambda: items[0].__setitem__('evolve_schema', True),
            'policy_dry_run': lambda: items[0].__setitem__('dry_run', True),
            'write_mode': lambda: items[0].update({
                'replace': False,
                'conflict_columns': ['id'],
            }),
            'artifacts_added': lambda: items.append(
                _gcs_item('public.extra', item_id='extra')
            ),
            'artifacts_removed': items.pop,
        }
        if kind == 'artifacts_reordered':
            items[0], items[1] = items[1], items[0]
        else:
            mutations[kind]()
        return items, {expected[kind].value}

    @pytest.mark.parametrize(
        'kind',
        [
            'sql',
            'bindings_table',
            'bindings_object',
            'schema_overrides',
            'schema_evolve',
            'policy_dry_run',
            'write_mode',
            'artifacts_added',
            'artifacts_removed',
            'artifacts_reordered',
        ],
    )
    def test_plan_mismatch_reports_changed_components_without_mutating_store(
        self,
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        self._patch_all_execs(monkeypatch)
        store = RichStore()
        context = _ctx(store)

        MultiTransferOperator(
            task_id='ckpt_task',
            transfers=self._base_fingerprint_transfers(),
        ).execute(cast('Any', context))
        snapshot = json.loads(json.dumps(store.data))
        set_count = len(store.set_calls)

        mutated_items, expected_components = self._mutated_with_component(kind)
        with pytest.raises(CheckpointPlanMismatchError) as exc_info:
            MultiTransferOperator(
                task_id='ckpt_task',
                transfers=mutated_items,
            ).execute(cast('Any', context))

        actual_components = {comp.value for comp in exc_info.value.changed_components}
        assert actual_components == expected_components
        assert exc_info.value.comparison is not None
        assert exc_info.value.comparison.matched is False
        assert store.data == snapshot
        assert len(store.set_calls) == set_count

    def test_schema_contract_dict_order_invariance(self) -> None:
        from airsql.schema import SchemaContract  # noqa: PLC0415
        from airsql.transfers.multi import (  # noqa: PLC0415
            _compute_plan_fingerprint_obj,
        )

        c1 = SchemaContract(type_overrides={'a': 'text', 'b': 'int'})
        c2 = SchemaContract(type_overrides={'b': 'int', 'a': 'text'})
        op1 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.t0', item_id='load0', schema_contract=c1)],
        )
        op2 = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.t0', item_id='load0', schema_contract=c2)],
        )
        ctx = cast('Any', _ctx(RichStore()))
        p1 = op1._prepare_runtime_items(ctx)
        p2 = op2._prepare_runtime_items(ctx)
        assert p1[0].item_plan_fingerprint.digest == p2[0].item_plan_fingerprint.digest
        assert (
            _compute_plan_fingerprint_obj(p1).digest
            == _compute_plan_fingerprint_obj(p2).digest
        )

    def test_v022_checkpoint_prefix_and_legacy_plan_fail_closed(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from airsql.transfers.multi import _build_checkpoint_prefix  # noqa: PLC0415

        self._patch_all_execs(monkeypatch)
        ti_try1 = FakeTI(
            dag_id='legacy_dag',
            run_id='run_legacy',
            task_id='ckpt_task',
            map_index=2,
            try_number=1,
        )
        ti_try3 = FakeTI(
            dag_id='legacy_dag',
            run_id='run_legacy',
            task_id='ckpt_task',
            map_index=2,
            try_number=3,
        )
        expected_scope = recovery.compute_operation_fingerprint(
            'legacy_dag', 'run_legacy', 'ckpt_task', 2
        )[:16]
        expected_prefix = (
            f'{recovery.DEFAULT_CHECKPOINT_PREFIX}:multi_transfer:{expected_scope}'
        )
        prefix_1 = _build_checkpoint_prefix('ckpt_task', _ctx(ti=ti_try1))
        prefix_3 = _build_checkpoint_prefix('ckpt_task', _ctx(ti=ti_try3))
        assert prefix_1 == expected_prefix
        assert prefix_3 == expected_prefix

        store = RichStore()
        legacy_plan_digest = 'deadbeef' * 4
        store.data[f'{expected_prefix}:plan'] = recovery.JobCheckpoint(
            backend='multi_transfer',
            operation='plan',
            phase='completed',
            job_id=f'plan_{legacy_plan_digest[:16]}',
            fingerprint=legacy_plan_digest,
            phase_key='plan',
            metadata={
                'item_count': 1,
                'on_item_failure': 'fail_fast',
                'dry_run': False,
            },
        ).to_dict()
        snapshot = json.loads(json.dumps(store.data))

        op = MultiTransferOperator(
            task_id='ckpt_task',
            transfers=[_gcs_item('public.t0', item_id='load0')],
        )
        with pytest.raises(CheckpointPlanMismatchError) as exc_info:
            op.execute(cast('Any', _ctx(store, ti=ti_try3)))
        assert exc_info.value.comparison is not None
        assert exc_info.value.comparison.matched is False
        assert store.data == snapshot

    def test_new_dag_run_with_identical_plan_runs_all_items_fresh(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        executed: list[str] = []
        self._patch_all_execs(monkeypatch, executed)
        shared_store = RichStore()
        transfers = self._base_fingerprint_transfers()

        ctx_run_1 = _ctx(shared_store, ti=FakeTI(run_id='run_1'))
        ctx_run_2 = _ctx(shared_store, ti=FakeTI(run_id='run_2'))

        MultiTransferOperator(task_id='ckpt_task', transfers=transfers).execute(
            cast('Any', ctx_run_1)
        )
        assert len(executed) == 3

        executed.clear()
        results = MultiTransferOperator(
            task_id='ckpt_task', transfers=transfers
        ).execute(cast('Any', ctx_run_2))
        assert len(executed) == 3
        assert [r['status'] for r in results] == ['success', 'success', 'success']

    def test_mapped_task_isolation_uses_separate_prefixes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from airsql.transfers.multi import _build_checkpoint_prefix  # noqa: PLC0415

        executed: list[str] = []
        self._patch_all_execs(monkeypatch, executed)
        shared_store = RichStore()
        transfers = [_gcs_item('public.t0', item_id='load0')]

        ti_0 = FakeTI(task_id='mapped_ckpt', map_index=0)
        ti_1 = FakeTI(task_id='mapped_ckpt', map_index=1)
        prefix_0 = _build_checkpoint_prefix('mapped_ckpt', _ctx(ti=ti_0))
        prefix_1 = _build_checkpoint_prefix('mapped_ckpt', _ctx(ti=ti_1))
        assert prefix_0 != prefix_1

        MultiTransferOperator(task_id='mapped_ckpt', transfers=transfers).execute(
            cast('Any', _ctx(shared_store, ti=ti_0))
        )
        assert executed == ['public.t0']

        executed.clear()
        MultiTransferOperator(task_id='mapped_ckpt', transfers=transfers).execute(
            cast('Any', _ctx(shared_store, ti=ti_1))
        )
        assert executed == ['public.t0']
        assert f'{prefix_0}:plan' in shared_store.data
        assert f'{prefix_1}:plan' in shared_store.data

    def test_stored_checkpoint_invariants_and_no_credential_leaks(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from airsql.planner.fingerprint import (  # noqa: PLC0415
            PLAN_FINGERPRINT_VERSION,
            PlanComponent,
        )

        self._patch_all_execs(monkeypatch)
        store = RichStore()
        marker = 's3cr3t-sql-marker-999'
        pg_gcs = _pg_gcs_item(
            '',
            item_id='export_secret',
            object_name='secret.csv',
            sql="SELECT 's3cr3t-sql-marker-999' AS token FROM public.orders",
        )
        pg_gcs.pop('source_table', None)
        transfers = [_gcs_item('public.t0', item_id='load0'), pg_gcs]

        MultiTransferOperator(task_id='ckpt_task', transfers=transfers).execute(
            cast('Any', _ctx(store))
        )
        plan = _plan_checkpoint(store)
        plan_payload = plan.to_dict()
        assert plan.fingerprint_version == PLAN_FINGERPRINT_VERSION
        assert 'component_digests' not in plan_payload
        assert set(plan.metadata) == {'item_count', 'on_item_failure', 'dry_run'}
        assert len(json.dumps(plan_payload, sort_keys=True)) < 600

        valid_components = {comp.value for comp in PlanComponent}
        item_cps = [
            cp for cp in _checkpoints(store) if cp.phase_key.startswith('item:')
        ]
        assert len(item_cps) == 2
        for item_cp in item_cps:
            assert item_cp.fingerprint_version == PLAN_FINGERPRINT_VERSION
            assert item_cp.component_digests is not None
            assert set(item_cp.component_digests) == valid_components
            assert all(
                len(digest) == 16 and digest == digest.lower()
                for digest in item_cp.component_digests.values()
            )
            encoded_item = json.dumps(item_cp.to_dict(), sort_keys=True)
            assert len(encoded_item) < 1200

        encoded_all = json.dumps(store.data)
        assert marker not in encoded_all
        assert 'Bearer ' not in encoded_all
        assert 'private_key' not in encoded_all.lower()

        mutated = list(transfers)
        mutated[1] = {
            **mutated[1],
            'sql': "SELECT 'Bearer leaked-token-777' AS tok FROM public.orders",
        }
        with pytest.raises(CheckpointPlanMismatchError) as exc_info:
            MultiTransferOperator(task_id='ckpt_task', transfers=mutated).execute(
                cast('Any', _ctx(store))
            )
        err_msg = str(exc_info.value)
        assert marker not in err_msg
        assert 'leaked-token-777' not in err_msg
