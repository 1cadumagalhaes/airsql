"""Opt-in watcher-mode execution for MultiTransferOperator batches."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, Literal, NoReturn, cast

from airflow.sdk import Asset, BaseSensorOperator, TaskGroup
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowSensorTimeout,
    AirflowSkipException,
    TaskDeferred,
)
from airflow.triggers.base import BaseTrigger, TriggerEvent

from airsql import _recovery
from airsql._assets import (
    AssetPartitionKeyInput,
    WriteMetrics,
    init_auto_outlets,
    publish_write_metrics,
)
from airsql._lineage import build_openlineage_facets
from airsql._recovery import _parse_version_tuple
from airsql.operators import split_operator_kwargs
from airsql.transfers import _common as cmn
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.multi import (
    _DIRECTION_REGISTRY,
    _MAX_ERROR_LEN,
    _STAGING_DIRECTIONS,
    _VALID_RETRY_POLICIES,
    AmbiguousNonIdempotentRetryError,
    MultiTransferOperator,
    _apply_temp_path,
    _base_item_result,
    _build_item_config,
    _build_item_xcom_payload,
    _config_gcs_write_paths,
    _dedup_assets,
    _extract_child_schemas,
    _extract_child_summary,
    _extract_rows_loaded,
    _instantiate_item_operator,
    _is_rendered_item_idempotent,
    _item_export_format,
    _register_gcs_write_paths,
    _rendered_destination_info,
    _resolve_destination,
    _resolve_item_id,
    _resolve_operator_partition_key,
    _sanitize_bounded_text,
    _strip_outlet_events,
    _validate_shared_defaults,
    _validate_transfers_arg,
    watcher_item_xcom_key,
)

if TYPE_CHECKING:
    from collections.abc import Collection

    from airflow.sdk import DAG, BaseOperator, Context

try:
    from airflow.triggers.base import StartTriggerArgs as _StartTriggerArgs
except ImportError:  # pragma: no cover - optional on early Airflow 2.10 builds
    _StartTriggerArgs = None
StartTriggerArgs: Any = _StartTriggerArgs

try:
    from airflow.sdk.bases.xcom import BaseXCom as _SdkBaseXCom
except ImportError:  # pragma: no cover - Airflow 2.10 fallback
    _SdkBaseXCom = None

if _SdkBaseXCom is not None:
    BaseXCom: Any = _SdkBaseXCom
else:  # pragma: no cover - Airflow 2.10 fallback
    from airflow.models.xcom import BaseXCom

RuntimeTaskInstance: Any = None
try:
    from airflow.sdk.execution_time.task_runner import (
        RuntimeTaskInstance as _RuntimeTaskInstance,
    )
except ImportError:  # pragma: no cover - Airflow 2.10 fallback
    pass
else:
    RuntimeTaskInstance = _RuntimeTaskInstance

TaskInstance: Any = None
create_session: Any = None
try:
    from airflow.models.taskinstance import TaskInstance as _TaskInstance
    from airflow.utils.session import create_session as _create_session
except ImportError:  # pragma: no cover - optional fallback
    pass
else:
    TaskInstance = _TaskInstance
    create_session = _create_session

_ORIGINAL_READ_AIRFLOW_VERSION = _recovery._read_airflow_version
_read_airflow_version = _ORIGINAL_READ_AIRFLOW_VERSION

_TRIGGER_CLASSPATH = 'airsql.transfers.watcher.MultiTransferWatcherTrigger'
_ITEM_TERMINAL_STATUSES = frozenset({'success', 'skipped', 'failed', 'cancelled'})
_PRODUCER_TERMINAL_STATES = frozenset({
    'skipped',
    'failed',
    'upstream_failed',
    'removed',
    'success',
})
_BATCH_XCOM_KEYS = ('multi_transfer_results', 'return_value')
_VALID_MODES = frozenset({'single_task', 'watcher'})
_UNSET_PARTITION_KEY: Final[object] = object()
_WATCHER_ONLY_DEFAULTS: dict[str, object] = {
    'poke_interval': 5.0,
    'timeout': 3600.0,
    'producer_task_id': 'producer',
    'watcher_task_id_prefix': 'watch_',
    'prefix_group_id': True,
    'tooltip': '',
}


class MultiTransferExecutionMode(StrEnum):
    """Execution mode for a multi-transfer batch."""

    SINGLE_TASK = 'single_task'
    WATCHER = 'watcher'


def _get_airflow_version() -> str | None:
    reader = _read_airflow_version
    if reader is _ORIGINAL_READ_AIRFLOW_VERSION:
        reader = _recovery._read_airflow_version
    return reader()


def _supports_start_from_trigger() -> bool:
    """Whether Airflow supports launching this sensor directly from the triggerer."""
    version = _parse_version_tuple(_get_airflow_version())
    if version is None or version < (2, 10, 0):
        return False
    if not hasattr(BaseSensorOperator, 'start_from_trigger'):
        return False
    return StartTriggerArgs is not None


def _safe_attr(obj: object, name: str) -> object:
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get(name)
    return getattr(obj, name, None)


def _first_str(*values: object) -> str | None:
    for value in values:
        if isinstance(value, str) and value:
            return value
    return None


def _normalize_state(raw: object) -> str | None:
    if raw is None:
        return None
    value = getattr(raw, 'value', raw)
    if isinstance(value, str):
        return value.lower()
    return None


def _extract_task_state(
    states: object,
    *,
    run_id: str,
    task_id: str,
    map_index: int,
) -> str | None:
    if not isinstance(states, Mapping):
        return None
    run_states = states.get(run_id)
    if not isinstance(run_states, Mapping):
        return None
    key = f'{task_id}_{map_index}' if map_index >= 0 else task_id
    raw = run_states.get(key)
    if raw is None:
        raw = run_states.get(task_id)
    return _normalize_state(raw)


def _parse_deadline_iso(value: str | None) -> datetime | None:
    if value is None:
        return None
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _deadline_remaining(deadline: datetime | None) -> float | None:
    if deadline is None:
        return None
    return (deadline - datetime.now(tz=UTC)).total_seconds()


def _is_item_terminal_payload(payload: object) -> bool:
    if not isinstance(payload, Mapping):
        return False
    status = payload.get('status')
    return isinstance(status, str) and status.lower() in _ITEM_TERMINAL_STATUSES


def _find_batch_item(batch_value: object, item_id: str) -> Mapping[str, Any] | None:
    if isinstance(batch_value, Mapping):
        entries: Sequence[object] = (batch_value,)
    elif isinstance(batch_value, Sequence) and not isinstance(
        batch_value, (str, bytes, bytearray)
    ):
        entries = batch_value
    else:
        return None
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        if entry.get('item_id') != item_id:
            continue
        status = entry.get('status')
        if isinstance(status, str) and status.lower() in _ITEM_TERMINAL_STATUSES:
            return entry
    return None


async def _fetch_xcom_base(
    *,
    dag_id: str,
    run_id: str,
    task_id: str,
    key: str,
    map_index: int,
) -> Any:  # noqa: ANN401
    aget_one = getattr(BaseXCom, 'aget_one', None)
    if callable(aget_one):
        try:
            return await aget_one(
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                map_index=map_index,
            )
        except Exception:  # noqa: BLE001
            aget_one = None
    return await asyncio.to_thread(
        BaseXCom.get_one,
        key=key,
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        map_index=map_index,
    )


def _fetch_producer_state_airflow2(
    *,
    dag_id: str,
    task_id: str,
    run_id: str,
    map_index: int,
) -> object:
    if create_session is None or TaskInstance is None:
        return None
    with create_session() as session:
        row = (
            session
            .query(TaskInstance)
            .filter(
                TaskInstance.dag_id == dag_id,
                TaskInstance.task_id == task_id,
                TaskInstance.run_id == run_id,
                TaskInstance.map_index == map_index,
            )
            .one_or_none()
        )
    return _safe_attr(row, 'state')


class MultiTransferWatcherTrigger(BaseTrigger):
    """Trigger that watches a producer batch for one transfer item outcome."""

    def __init__(
        self,
        *,
        producer_task_id: str,
        item_id: str,
        item_index: int,
        xcom_key: str,
        poke_interval: float = 5.0,
        producer_map_index: int = -1,
        dag_id: str | None = None,
        run_id: str | None = None,
        try_number: int | None = None,
        deadline_iso: str | None = None,
    ) -> None:
        super().__init__()
        self.producer_task_id = producer_task_id
        self.item_id = item_id
        self.item_index = item_index
        self.xcom_key = xcom_key
        self.poke_interval = max(0.0, float(poke_interval))
        self.producer_map_index = producer_map_index
        self.dag_id = dag_id
        self.run_id = run_id
        self.try_number = try_number
        self.deadline_iso = deadline_iso

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the trigger with JSON primitives only."""
        return (
            _TRIGGER_CLASSPATH,
            {
                'producer_task_id': self.producer_task_id,
                'item_id': self.item_id,
                'item_index': int(self.item_index),
                'xcom_key': self.xcom_key,
                'poke_interval': float(self.poke_interval),
                'producer_map_index': int(self.producer_map_index),
                'dag_id': self.dag_id,
                'run_id': self.run_id,
                'try_number': self.try_number,
                'deadline_iso': self.deadline_iso,
            },
        )

    def _resolve_dag_run(self) -> tuple[object, object]:
        ti = self.task_instance
        dag_id = self.dag_id or _safe_attr(ti, 'dag_id')
        run_id = self.run_id or _safe_attr(ti, 'run_id')
        return dag_id, run_id

    def _resolve_try_number(self) -> int | None:
        raw = self.try_number
        if raw is None:
            raw = _safe_attr(self.task_instance, 'try_number')
        if isinstance(raw, int) and not isinstance(raw, bool):
            return raw
        return None

    def _error_event(self, message: str, error_type: str) -> TriggerEvent:
        return TriggerEvent({
            'status': 'error',
            'item_id': self.item_id,
            'item_index': self.item_index,
            'error_type': error_type,
            'message': message,
        })

    def _timeout_event(self) -> TriggerEvent:
        return TriggerEvent({
            'status': 'timeout',
            'item_id': self.item_id,
            'item_index': self.item_index,
            'message': (
                f'Timed out waiting for transfer item {self.item_id!r} '
                f'after deadline {self.deadline_iso}'
            ),
        })

    def _item_event(self, payload: Mapping[str, Any]) -> TriggerEvent:
        return TriggerEvent({
            'status': str(payload['status']).lower(),
            'item_id': self.item_id,
            'item_index': self.item_index,
            'payload': dict(payload),
        })

    def _producer_terminal_event(self, producer_state: str) -> TriggerEvent:
        if producer_state == 'skipped':
            event_status = 'producer_skipped'
        elif producer_state == 'success':
            event_status = 'missing_result'
        else:
            event_status = 'producer_failed'
        return TriggerEvent({
            'status': event_status,
            'item_id': self.item_id,
            'item_index': self.item_index,
            'producer_state': producer_state,
        })

    async def _fetch_xcom(self, dag_id: str, run_id: str, key: str) -> Any:  # noqa: ANN401
        ti = self.task_instance
        axcom_pull = getattr(ti, 'axcom_pull', None)
        if callable(axcom_pull):
            return await axcom_pull(
                task_ids=self.producer_task_id,
                key=key,
                map_indexes=self.producer_map_index,
                dag_id=dag_id,
                run_id=run_id,
            )
        return await _fetch_xcom_base(
            dag_id=dag_id,
            run_id=run_id,
            task_id=self.producer_task_id,
            key=key,
            map_index=self.producer_map_index,
        )

    async def _fetch_producer_state(self, dag_id: str, run_id: str) -> str | None:
        rti_cls = RuntimeTaskInstance
        if rti_cls is not None:
            states = await asyncio.to_thread(
                rti_cls.get_task_states,
                dag_id=dag_id,
                task_ids=[self.producer_task_id],
                run_ids=[run_id],
            )
            return _extract_task_state(
                states,
                run_id=run_id,
                task_id=self.producer_task_id,
                map_index=self.producer_map_index,
            )
        raw_state = await asyncio.to_thread(
            _fetch_producer_state_airflow2,
            dag_id=dag_id,
            task_id=self.producer_task_id,
            run_id=run_id,
            map_index=self.producer_map_index,
        )
        return _normalize_state(raw_state)

    async def _resolve_terminal_producer(
        self,
        dag_id: str,
        run_id: str,
        producer_state: str,
    ) -> TriggerEvent:
        payload = await self._fetch_xcom(dag_id, run_id, self.xcom_key)
        if _is_item_terminal_payload(payload):
            return self._item_event(cast('Mapping[str, Any]', payload))
        for key in _BATCH_XCOM_KEYS:
            batch_value = await self._fetch_xcom(dag_id, run_id, key)
            entry = _find_batch_item(batch_value, self.item_id)
            if entry is not None:
                normalized = _build_item_xcom_payload(entry)
                if normalized['status'] in _ITEM_TERMINAL_STATUSES:
                    return self._item_event(normalized)
        return self._producer_terminal_event(producer_state)

    def _sleep_seconds(self, remaining: float | None) -> float:
        if remaining is None:
            return self.poke_interval
        return max(0.0, min(self.poke_interval, remaining))

    async def _run_loop(self, dag_id: str, run_id: str) -> TriggerEvent:
        deadline = _parse_deadline_iso(self.deadline_iso)
        while True:
            remaining = _deadline_remaining(deadline)
            if remaining is not None and remaining <= 0:
                return self._timeout_event()
            payload = await self._fetch_xcom(dag_id, run_id, self.xcom_key)
            if _is_item_terminal_payload(payload):
                return self._item_event(cast('Mapping[str, Any]', payload))
            producer_state = await self._fetch_producer_state(dag_id, run_id)
            if producer_state in _PRODUCER_TERMINAL_STATES:
                return await self._resolve_terminal_producer(
                    dag_id, run_id, producer_state
                )
            await asyncio.sleep(self._sleep_seconds(remaining))

    async def run(self):  # noqa: ANN201 - Airflow BaseTrigger contract
        """Yield exactly one trigger event for the watched item."""
        try:
            dag_id, run_id = self._resolve_dag_run()
            try_number = self._resolve_try_number()
            if try_number is not None and try_number > 1:
                yield TriggerEvent({
                    'status': 'retry_fallback',
                    'item_id': self.item_id,
                    'item_index': self.item_index,
                    'try_number': try_number,
                })
                return
            if not isinstance(dag_id, str) or not dag_id:
                yield self._error_event(
                    'Missing dag_id for multi-transfer watcher trigger',
                    'ValueError',
                )
                return
            if not isinstance(run_id, str) or not run_id:
                yield self._error_event(
                    'Missing run_id for multi-transfer watcher trigger',
                    'ValueError',
                )
                return
            yield await self._run_loop(dag_id, run_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            safe_msg = _sanitize_bounded_text(str(exc), _MAX_ERROR_LEN)
            yield self._error_event(safe_msg, type(exc).__name__)


def _context_ti(context: object) -> object | None:
    if not isinstance(context, Mapping):
        return None
    return context.get('ti') or context.get('task_instance')


def _context_identity(context: object) -> tuple[str | None, str | None]:
    if not isinstance(context, Mapping):
        return None, None
    ti = _context_ti(context)
    dag = context.get('dag')
    dag_run = context.get('dag_run')
    dag_id = _first_str(
        _safe_attr(ti, 'dag_id'),
        context.get('dag_id'),
        _safe_attr(dag, 'dag_id'),
        _safe_attr(dag_run, 'dag_id'),
    )
    run_id = _first_str(
        _safe_attr(ti, 'run_id'),
        context.get('run_id'),
        _safe_attr(dag_run, 'run_id'),
    )
    return dag_id, run_id


def _sync_base_xcom_get(
    context: object,
    *,
    task_id: str,
    key: str,
    map_index: int,
) -> Any:  # noqa: ANN401
    dag_id, run_id = _context_identity(context)
    if dag_id is None or run_id is None:
        return None
    return BaseXCom.get_one(
        key=key,
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        map_index=map_index,
    )


def _sync_fetch_xcom(
    context: object,
    *,
    task_id: str,
    key: str,
    map_index: int,
) -> Any:  # noqa: ANN401
    ti = _context_ti(context)
    xcom_pull = getattr(ti, 'xcom_pull', None)
    if callable(xcom_pull):
        try:
            return xcom_pull(
                task_ids=task_id,
                key=key,
                map_indexes=map_index,
            )
        except TypeError:
            return xcom_pull(task_ids=task_id, key=key)
    return _sync_base_xcom_get(
        context,
        task_id=task_id,
        key=key,
        map_index=map_index,
    )


def _sync_fetch_producer_state(
    context: object,
    *,
    task_id: str,
    map_index: int,
) -> str | None:
    dag_id, run_id = _context_identity(context)
    if dag_id is None or run_id is None:
        return None
    rti_cls = RuntimeTaskInstance
    if rti_cls is not None:
        states = rti_cls.get_task_states(
            dag_id=dag_id,
            task_ids=[task_id],
            run_ids=[run_id],
        )
        return _extract_task_state(
            states,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
        )
    raw_state = _fetch_producer_state_airflow2(
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        map_index=map_index,
    )
    return _normalize_state(raw_state)


def _coerce_seconds(value: timedelta | float | int | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, timedelta):
        return value.total_seconds()
    return float(value)


def _timeout_timedelta(timeout: float | int | timedelta | None) -> timedelta | None:
    if timeout is None:
        return None
    if isinstance(timeout, timedelta):
        return timeout
    return timedelta(seconds=float(timeout))


class MultiTransferWatcherSensor(BaseSensorOperator):
    """Watch one MultiTransferOperator item and expose its outcome as a task."""

    template_fields: Collection[str] = ()
    ui_color = '#4a86a8'

    def __init__(
        self,
        *,
        producer_task_id: str,
        item_id: str,
        item_index: int,
        direction: str,
        item_config: Mapping[str, Any],
        explicit_temp_path: bool = False,
        dry_run: bool = False,
        emit_asset: bool = True,
        durable: bool = True,
        non_idempotent_retry_policy: Literal['fail', 'replay', 'skip'] = 'fail',
        deferrable: bool = True,
        start_from_trigger: bool | None = None,
        producer_map_index: int = -1,
        poke_interval: timedelta | float = 5.0,
        timeout: timedelta | float | None = 3600.0,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if direction not in _DIRECTION_REGISTRY:
            raise ValueError(
                f'Unknown transfer direction {direction!r}; '
                f'expected one of {sorted(_DIRECTION_REGISTRY)}'
            )
        if non_idempotent_retry_policy not in _VALID_RETRY_POLICIES:
            raise ValueError(
                f'Invalid non_idempotent_retry_policy '
                f'{non_idempotent_retry_policy!r}; '
                f'expected one of {sorted(_VALID_RETRY_POLICIES)}'
            )
        if not deferrable and start_from_trigger is True:
            raise ValueError('start_from_trigger=True requires deferrable=True')
        user_supplied_outlets = 'outlets' in kwargs
        super().__init__(
            poke_interval=poke_interval,
            timeout=timeout,
            **kwargs,
        )
        self.producer_task_id = producer_task_id
        self.item_id = item_id
        self.item_index = item_index
        self.direction = direction
        self.item_config = dict(item_config)
        self.explicit_temp_path = explicit_temp_path
        self.is_dry_run = dry_run
        self.emit_asset = emit_asset
        self.durable = durable
        self.non_idempotent_retry_policy = non_idempotent_retry_policy
        self.deferrable = deferrable
        self.producer_map_index = producer_map_index
        self.xcom_key = watcher_item_xcom_key(item_id)
        self.last_result: dict[str, Any] | None = None
        self._active_child_op: BaseOperator | None = None
        self._openlineage_schema_map: dict[str, dict[str, str]] = {}
        self._target_outlets: tuple[Asset, ...] = ()
        self._configure_start_from_trigger(deferrable, start_from_trigger)
        self._init_asset_parity(
            emit_asset,
            user_supplied_outlets=user_supplied_outlets,
        )

    def _configure_start_from_trigger(
        self,
        deferrable: bool,
        start_from_trigger: bool | None,
    ) -> None:
        effective_sft = (
            (deferrable and _supports_start_from_trigger())
            if start_from_trigger is None
            else bool(start_from_trigger)
        )
        self.start_from_trigger = effective_sft
        self.start_trigger_args = None
        if not effective_sft:
            return
        if StartTriggerArgs is None:
            raise ValueError(
                'start_from_trigger is not supported by this Airflow version'
            )
        self.start_trigger_args = StartTriggerArgs(
            trigger_cls=_TRIGGER_CLASSPATH,
            trigger_kwargs={
                'producer_task_id': self.producer_task_id,
                'item_id': self.item_id,
                'item_index': int(self.item_index),
                'xcom_key': self.xcom_key,
                'poke_interval': float(self.poke_interval),
                'producer_map_index': int(self.producer_map_index),
                'deadline_iso': None,
            },
            next_method='execute_complete',
            next_kwargs=None,
            timeout=_timeout_timedelta(self.timeout),
        )

    def _init_asset_parity(
        self,
        emit_asset: bool,
        *,
        user_supplied_outlets: bool = False,
    ) -> None:
        if not emit_asset or self.item_config.get('emit_asset', True) is False:
            init_auto_outlets(self, (), user_supplied=True)
            return
        child = _instantiate_item_operator(
            self.item_index,
            self.task_id,
            self.direction,
            self.item_config,
        )
        if not self.inlets:
            self.inlets = _dedup_assets(child.inlets or [])
        child_outlets = _dedup_assets(child.outlets or [])
        self._target_outlets = tuple(child_outlets)
        if not self.outlets:
            self.outlets = child_outlets
        init_auto_outlets(self, child_outlets, user_supplied=user_supplied_outlets)
        self._openlineage_schema_map.update(_extract_child_schemas(child))

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        if self._openlineage_schema_map:
            return build_openlineage_facets(
                self.inlets or [],
                self.outlets or [],
                schemas=self._openlineage_schema_map,
            )
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        if self._openlineage_schema_map:
            return build_openlineage_facets(
                self.inlets or [],
                self.outlets or [],
                schemas=self._openlineage_schema_map,
            )
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def on_kill(self) -> None:
        """Propagate cancellation to an actively executing fallback child."""
        op = self._active_child_op
        if op is None:
            return
        on_kill = getattr(op, 'on_kill', None)
        if not callable(on_kill):
            return
        try:
            on_kill()
        except Exception as exc:  # noqa: BLE001
            self.log.warning(
                'Failed to call on_kill on child operator %r: %s',
                getattr(op, 'task_id', '<unknown>'),
                exc,
            )

    def _get_try_number(self, context: Context) -> int:
        ti = _context_ti(context)
        raw = _safe_attr(ti, 'try_number')
        if raw is None and isinstance(context, Mapping):
            raw = context.get('try_number')
        if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 1:
            return raw
        return 1

    def _read_prior_item_payload(self, context: Context) -> Mapping[str, Any] | None:
        raw: Any = None
        with contextlib.suppress(Exception):
            raw = _sync_fetch_xcom(
                context,
                task_id=self.producer_task_id,
                key=self.xcom_key,
                map_index=self.producer_map_index,
            )
        if not isinstance(raw, Mapping):
            return None
        return raw

    def _prepare_fallback_config(
        self,
        context: Context,
    ) -> tuple[dict[str, Any], bool]:
        run_cfg = dict(self.item_config)
        effective_dry_run = bool(self.is_dry_run or run_cfg.get('dry_run', False))
        run_cfg['dry_run'] = effective_dry_run
        if 'deferrable' in run_cfg or run_cfg.get('deferrable'):
            run_cfg['deferrable'] = False
        if self.direction in _STAGING_DIRECTIONS and not self.explicit_temp_path:
            ctx_map: Mapping[str, Any] = context if isinstance(context, Mapping) else {}
            run_cfg['gcs_temp_path'] = cmn.build_attempt_temp_path(
                'temp/multi_transfer_watcher',
                getattr(self, 'dag_id', None),
                self.task_id,
                ctx_map,
                _item_export_format(self.direction, run_cfg),
                item_index=self.item_index,
            )
        return run_cfg, effective_dry_run

    def _instantiate_fallback_operator(
        self,
        context: Context,
        run_cfg: Mapping[str, Any],
    ) -> BaseOperator:
        op = _instantiate_item_operator(
            self.item_index,
            self.task_id,
            self.direction,
            run_cfg,
        )
        if (
            self.direction in _STAGING_DIRECTIONS
            and not self.explicit_temp_path
            and isinstance(op, BigQueryToPostgresOperator)
        ):
            op._temp_path_isolated = True
        op.render_template_fields(context)
        return op

    def _check_fallback_non_idempotent(
        self,
        context: Context,
        op: BaseOperator,
    ) -> None:
        if _is_rendered_item_idempotent(self.direction, op):
            return
        prior_payload = self._read_prior_item_payload(context)
        if (
            isinstance(prior_payload, Mapping)
            and str(prior_payload.get('status') or '').lower() == 'cancelled'
            and prior_payload.get('not_started') is True
        ):
            return
        policy = self.non_idempotent_retry_policy
        if policy == 'fail':
            raise AmbiguousNonIdempotentRetryError(
                f'Ambiguous retry for non-idempotent transfer item '
                f'{self.item_index} (item_id={self.item_id!r}); set '
                "non_idempotent_retry_policy='replay' to re-run or 'skip' to skip"
            )
        if policy == 'skip':
            raise AirflowSkipException(
                f'Skipped ambiguous non-idempotent retry for item {self.item_id!r}'
            )
        self.log.warning(
            'REPLAYING non-idempotent transfer item %d (item_id=%r) in '
            'watcher fallback; duplicates may occur.',
            self.item_index,
            self.item_id,
        )

    def _fallback_destination(self, op: BaseOperator) -> str:
        info = _rendered_destination_info(self.direction, op)
        return info[1] if info is not None else ''

    def _publish_watcher_outcome(
        self,
        context: Context,
        result: Mapping[str, Any] | None,
        *,
        partition_key: object = _UNSET_PARTITION_KEY,
    ) -> None:
        if not self.emit_asset or self.item_config.get('emit_asset', True) is False:
            return
        summary = (
            result.get('summary')
            if isinstance(result, Mapping)
            and isinstance(result.get('summary'), Mapping)
            else None
        )
        is_dry = bool(
            self.is_dry_run
            or self.item_config.get('dry_run', False)
            or (isinstance(result, Mapping) and result.get('dry_run'))
            or (summary is not None and summary.get('dry_run'))
        )
        target_assets = self._target_outlets or tuple(
            a for a in (self.outlets or ()) if isinstance(a, Asset)
        )
        if is_dry:
            publish_write_metrics(
                self,
                context,
                summary=summary,
                target_assets=target_assets,
                dry_run=True,
            )
            return
        if not isinstance(result, Mapping):
            return
        resolved_pk: AssetPartitionKeyInput = (
            cast('AssetPartitionKeyInput', partition_key)
            if partition_key is not _UNSET_PARTITION_KEY
            else _resolve_operator_partition_key(
                self,
                cast(
                    'AssetPartitionKeyInput',
                    self.item_config.get('asset_partition_key'),
                ),
                context,
            )
        )
        prefer_extracted = self.direction == 'postgres_to_gcs'
        if summary is not None:
            op_fallback = (
                None
                if summary.get('operation_type')
                else (str(result.get('operation_type') or self.direction) or None)
            )
            dur_fallback = (
                None
                if summary.get('duration_seconds') is not None
                else result.get('duration_seconds')
            )
            publish_write_metrics(
                self,
                context,
                summary=summary,
                target_assets=target_assets,
                dry_run=False,
                metrics=WriteMetrics(
                    operation=op_fallback,
                    duration=(
                        dur_fallback
                        if isinstance(dur_fallback, (int, float))
                        and not isinstance(dur_fallback, bool)
                        else None
                    ),
                    prefer_extracted_rows=prefer_extracted,
                ),
                partition_key=resolved_pk,
            )
            return
        op_name = str(result.get('operation_type') or self.direction) or None
        publish_write_metrics(
            self,
            context,
            summary=result,
            target_assets=target_assets,
            dry_run=False,
            metrics=WriteMetrics(
                operation=op_name,
                prefer_extracted_rows=prefer_extracted,
            ),
            partition_key=resolved_pk,
        )

    def _execute_fallback_item(self, context: Context) -> dict[str, Any]:
        run_cfg, effective_dry_run = self._prepare_fallback_config(context)
        op = self._instantiate_fallback_operator(context, run_cfg)
        self._check_fallback_non_idempotent(context, op)
        destination = self._fallback_destination(op)
        t0 = time.monotonic()
        self._active_child_op = op
        try:
            exec_result = op.execute(_strip_outlet_events(context))
        except TaskDeferred as exc:
            raise AirflowException(
                f'Deferrable child transfer {self.item_id!r} cannot defer '
                'inside watcher single-item fallback'
            ) from exc
        finally:
            self._active_child_op = None
        duration = round(time.monotonic() - t0, 4)
        if self.emit_asset and self.item_config.get('emit_asset', True) is not False:
            self._openlineage_schema_map.update(_extract_child_schemas(op))
        summary = _extract_child_summary(op)
        result = _base_item_result(
            self.item_index,
            self.item_id,
            self.direction,
            op.task_id,
            destination,
            'success',
            duration,
            dry_run=effective_dry_run,
            rows_loaded=_extract_rows_loaded(summary),
        )
        result['summary'] = summary
        result['result'] = exec_result
        result['error'] = None
        result['fallback_executed'] = True
        self.last_result = result
        self._publish_watcher_outcome(
            context,
            result,
            partition_key=getattr(op, 'asset_partition_key', None),
        )
        return result

    def execute(self, context: Context) -> Any:  # noqa: ANN401
        """Defer to a triggerer watcher (or run fallback on a retry)."""
        if self._get_try_number(context) > 1:
            return self._execute_fallback_item(context)
        if self.deferrable:
            deadline_iso = None
            if self.timeout is not None:
                deadline = datetime.now(tz=UTC) + timedelta(seconds=float(self.timeout))
                deadline_iso = deadline.isoformat()
            dag_id, run_id = _context_identity(context)
            trigger = MultiTransferWatcherTrigger(
                producer_task_id=self.producer_task_id,
                item_id=self.item_id,
                item_index=self.item_index,
                xcom_key=self.xcom_key,
                poke_interval=float(self.poke_interval),
                producer_map_index=self.producer_map_index,
                dag_id=dag_id,
                run_id=run_id,
                try_number=self._get_try_number(context),
                deadline_iso=deadline_iso,
            )
            self.defer(
                trigger=trigger,
                method_name='execute_complete',
                timeout=_timeout_timedelta(self.timeout),
            )
            return None
        super().execute(context)
        self._publish_watcher_outcome(context, self.last_result)
        return self.last_result

    def _sync_fetch_batch_payload(
        self,
        context: Context,
    ) -> dict[str, Any] | None:
        for key in _BATCH_XCOM_KEYS:
            value = _sync_fetch_xcom(
                context,
                task_id=self.producer_task_id,
                key=key,
                map_index=self.producer_map_index,
            )
            entry = _find_batch_item(value, self.item_id)
            if entry is not None:
                normalized = _build_item_xcom_payload(entry)
                if normalized['status'] in _ITEM_TERMINAL_STATUSES:
                    return normalized
        return None

    def _apply_poke_payload(self, payload: Mapping[str, Any]) -> bool:
        status = str(payload.get('status') or '').lower()
        if status == 'success':
            self.last_result = dict(payload)
            return True
        if status == 'skipped':
            raise AirflowSkipException(
                str(payload.get('reason') or f'Transfer item {self.item_id!r} skipped')
            )
        if status == 'failed':
            raise AirflowException(
                f'Transfer item {self.item_id!r} failed: '
                f'{payload.get("error") or "unknown error"}'
            )
        raise AirflowException(
            f'Transfer item {self.item_id!r} cancelled: '
            f'{payload.get("reason") or "producer stopped"}'
        )

    def _apply_poke_producer_terminal(self, producer_state: str) -> NoReturn:
        if producer_state == 'skipped':
            raise AirflowSkipException(
                f'Producer task {self.producer_task_id!r} was skipped'
            )
        if producer_state == 'success':
            raise AirflowException(
                f'Producer task {self.producer_task_id!r} succeeded without '
                f'publishing item {self.item_id!r}'
            )
        raise AirflowException(
            f'Producer task {self.producer_task_id!r} ended in state '
            f'{producer_state!r} without publishing item {self.item_id!r}'
        )

    def poke(self, context: Context) -> bool:
        """Check one item XCom and producer state for polling mode."""
        payload = _sync_fetch_xcom(
            context,
            task_id=self.producer_task_id,
            key=self.xcom_key,
            map_index=self.producer_map_index,
        )
        if _is_item_terminal_payload(payload):
            return self._apply_poke_payload(cast('Mapping[str, Any]', payload))
        producer_state = _sync_fetch_producer_state(
            context,
            task_id=self.producer_task_id,
            map_index=self.producer_map_index,
        )
        if producer_state not in _PRODUCER_TERMINAL_STATES:
            return False
        payload = _sync_fetch_xcom(
            context,
            task_id=self.producer_task_id,
            key=self.xcom_key,
            map_index=self.producer_map_index,
        )
        if _is_item_terminal_payload(payload):
            return self._apply_poke_payload(cast('Mapping[str, Any]', payload))
        batch_payload = self._sync_fetch_batch_payload(context)
        if batch_payload is not None:
            return self._apply_poke_payload(batch_payload)
        return self._apply_poke_producer_terminal(producer_state)

    def _raise_timeout_event(self, message: str) -> NoReturn:
        if self.soft_fail:
            raise AirflowSkipException(message)
        raise AirflowSensorTimeout(message)

    def _raise_non_success_event(
        self,
        event: Mapping[str, Any],
        status: object,
        payload: Mapping[str, Any],
    ) -> NoReturn:
        if status == 'skipped':
            raise AirflowSkipException(
                str(payload.get('reason') or f'Transfer item {self.item_id!r} skipped')
            )
        if status == 'producer_skipped':
            raise AirflowSkipException(
                f'Producer task {self.producer_task_id!r} was skipped'
            )
        if status == 'failed':
            raise AirflowException(
                f'Transfer item {self.item_id!r} failed: '
                f'{payload.get("error") or "unknown error"}'
            )
        if status == 'cancelled':
            raise AirflowException(
                f'Transfer item {self.item_id!r} cancelled: '
                f'{payload.get("reason") or "producer stopped"}'
            )
        if status == 'producer_failed':
            raise AirflowException(
                f'Producer task {self.producer_task_id!r} ended in state '
                f'{event.get("producer_state")!r} without publishing item '
                f'{self.item_id!r}'
            )
        if status == 'missing_result':
            raise AirflowException(
                f'Producer task {self.producer_task_id!r} succeeded without '
                f'publishing item {self.item_id!r}'
            )
        if status == 'timeout':
            self._raise_timeout_event(
                str(
                    event.get('message')
                    or f'Transfer item {self.item_id!r} watcher timed out'
                )
            )
        if status == 'error':
            message = str(
                event.get('message')
                or event.get('error_type')
                or 'watcher trigger error'
            )
            raise AirflowException(
                f'Transfer item {self.item_id!r} watcher error: {message}'
            )
        raise AirflowException(
            f'Unexpected multi-transfer watcher event status {status!r} '
            f'for item {self.item_id!r}'
        )

    def execute_complete(
        self,
        context: Context,
        event: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Apply a watcher trigger event to the sensor task outcome."""
        if self._get_try_number(context) > 1:
            return self._execute_fallback_item(context)
        if not isinstance(event, Mapping):
            raise AirflowException(
                f'Transfer item {self.item_id!r} watcher returned no event'
            )
        status = event.get('status')
        payload_raw = event.get('payload')
        payload = dict(payload_raw) if isinstance(payload_raw, Mapping) else {}
        if status == 'retry_fallback':
            return self._execute_fallback_item(context)
        if status == 'success':
            if not isinstance(payload_raw, Mapping):
                raise AirflowException(
                    f'Transfer item {self.item_id!r} watcher returned '
                    'success without a payload'
                )
            self.last_result = dict(payload_raw)
            self._publish_watcher_outcome(context, self.last_result)
            return self.last_result
        self._raise_non_success_event(event, status, payload)
        raise AssertionError('unreachable')


class MultiTransferTaskGroup(TaskGroup):
    """Task group running one producer plus one watcher sensor per item."""

    def __init__(
        self,
        group_id: str,
        transfers: Sequence[Mapping[str, Any]],
        *,
        on_item_failure: Literal['fail_fast', 'continue'] = 'continue',
        dry_run: bool = False,
        emit_asset: bool = True,
        max_workers: int = 1,
        durable: bool = True,
        non_idempotent_retry_policy: Literal['fail', 'replay', 'skip'] = 'fail',
        deferrable: bool = True,
        start_from_trigger: bool | None = None,
        poke_interval: timedelta | float = 5.0,
        timeout: timedelta | float | None = 3600.0,
        producer_task_id: str = 'producer',
        watcher_task_id_prefix: str = 'watch_',
        producer_executor: str | None = None,
        watcher_executor: str | None = None,
        producer_executor_config: dict[str, Any] | None = None,
        watcher_executor_config: dict[str, Any] | None = None,
        fail_producer_on_item_failure: bool | None = None,
        producer_kwargs: Mapping[str, Any] | None = None,
        watcher_kwargs: Mapping[str, Any] | None = None,
        prefix_group_id: bool = True,
        parent_group: TaskGroup | None = None,
        dag: DAG | None = None,
        tooltip: str = '',
        ui_color: str = '#2b5b84',
        **shared_defaults: object,
    ) -> None:
        if not deferrable and start_from_trigger is True:
            raise ValueError('start_from_trigger=True requires deferrable=True')
        items, explicit_item_ids = _validate_transfers_arg(
            transfers,
            on_item_failure,
            max_workers,
            non_idempotent_retry_policy,
        )
        op_kw, transfer_defaults = split_operator_kwargs(shared_defaults)
        _validate_shared_defaults(transfer_defaults, items)
        plan = self._validate_plan(
            items,
            explicit_item_ids,
            transfer_defaults,
            watcher_task_id_prefix=watcher_task_id_prefix,
            producer_task_id=producer_task_id,
        )
        super_kwargs: dict[str, Any] = {
            'group_id': group_id,
            'prefix_group_id': prefix_group_id,
            'tooltip': tooltip,
            'ui_color': ui_color,
        }
        if parent_group is not None:
            super_kwargs['parent_group'] = parent_group
        if dag is not None:
            super_kwargs['dag'] = dag
        super().__init__(**super_kwargs)
        self.item_ids = [entry[0] for entry in plan]
        producer_transfers = [dict(entry[1]) for entry in plan]
        dag_ctx: contextlib.AbstractContextManager[object] = (
            dag if dag is not None else contextlib.nullcontext()
        )
        with dag_ctx, self:
            self.producer = self._create_producer(
                producer_task_id=producer_task_id,
                producer_transfers=producer_transfers,
                on_item_failure=on_item_failure,
                dry_run=dry_run,
                max_workers=max_workers,
                durable=durable,
                non_idempotent_retry_policy=non_idempotent_retry_policy,
                fail_producer_on_item_failure=fail_producer_on_item_failure,
                producer_kwargs=producer_kwargs,
                producer_executor=producer_executor,
                producer_executor_config=producer_executor_config,
                shared_op_kw=op_kw,
                transfer_defaults=transfer_defaults,
            )
            resolved_producer_task_id = self.producer.task_id
            self.watchers = self._create_watchers(
                plan=plan,
                resolved_producer_task_id=resolved_producer_task_id,
                producer_task_id=producer_task_id,
                watcher_task_id_prefix=watcher_task_id_prefix,
                dry_run=dry_run,
                emit_asset=emit_asset,
                durable=durable,
                non_idempotent_retry_policy=non_idempotent_retry_policy,
                deferrable=deferrable,
                start_from_trigger=start_from_trigger,
                poke_interval=poke_interval,
                timeout=timeout,
                watcher_executor=watcher_executor,
                watcher_executor_config=watcher_executor_config,
                watcher_kwargs=watcher_kwargs,
                shared_op_kw=op_kw,
            )
        self.watcher_list = list(self.watchers.values())
        self.all_inlets = _dedup_assets([
            asset for sensor in self.watcher_list for asset in (sensor.inlets or [])
        ])
        self.all_outlets = _dedup_assets([
            asset for sensor in self.watcher_list for asset in (sensor.outlets or [])
        ])

    def _validate_plan(
        self,
        items: Sequence[Mapping[str, object]],
        explicit_item_ids: Mapping[int, str],
        transfer_defaults: Mapping[str, object],
        *,
        watcher_task_id_prefix: str,
        producer_task_id: str,
    ) -> list[tuple[str, dict[str, Any], int, dict[str, Any], bool, str]]:
        seen_dests: set[tuple[str, ...]] = set()
        seen_temp_paths: set[str] = set()
        seen_gcs_writes: dict[tuple[str, str], tuple[int, str]] = {}
        seen_task_ids: set[str] = set()
        plan: list[tuple[str, dict[str, Any], int, dict[str, Any], bool, str]] = []
        for idx, raw_item in enumerate(items):
            direction = str(raw_item['direction'])
            cfg = _build_item_config(idx, direction, raw_item, transfer_defaults)
            is_explicit_temp = _apply_temp_path(
                idx,
                producer_task_id,
                direction,
                cfg,
                seen_temp_paths,
            )
            dest_info = _resolve_destination(direction, cfg)
            dest_key = dest_info[0] if dest_info is not None else None
            if dest_key is not None:
                if dest_key in seen_dests:
                    label = dest_info[1] if dest_info is not None else ''
                    raise ValueError(f'Duplicate destination {label!r} at item {idx}')
                seen_dests.add(dest_key)
            _register_gcs_write_paths(
                idx,
                _config_gcs_write_paths(
                    direction,
                    cfg,
                    is_explicit_temp=is_explicit_temp,
                ),
                seen_gcs_writes,
            )
            item_id = explicit_item_ids.get(idx) or _resolve_item_id(
                idx,
                direction,
                None,
                dest_key,
            )
            watcher_task_id = f'{watcher_task_id_prefix}{item_id}'
            if watcher_task_id == producer_task_id:
                raise ValueError(
                    f'Watcher task_id {watcher_task_id!r} collides with '
                    f'producer task_id {producer_task_id!r}'
                )
            if watcher_task_id in seen_task_ids:
                raise ValueError(f'Duplicate watcher task_id {watcher_task_id!r}')
            seen_task_ids.add(watcher_task_id)
            producer_transfer = {**dict(raw_item), 'item_id': item_id}
            plan.append((
                item_id,
                producer_transfer,
                idx,
                cfg,
                is_explicit_temp,
                direction,
            ))
        return plan

    def _create_producer(
        self,
        *,
        producer_task_id: str,
        producer_transfers: Sequence[Mapping[str, Any]],
        on_item_failure: Literal['fail_fast', 'continue'],
        dry_run: bool,
        max_workers: int,
        durable: bool,
        non_idempotent_retry_policy: Literal['fail', 'replay', 'skip'],
        fail_producer_on_item_failure: bool | None,
        producer_kwargs: Mapping[str, Any] | None,
        producer_executor: str | None,
        producer_executor_config: dict[str, Any] | None,
        shared_op_kw: Mapping[str, Any],
        transfer_defaults: Mapping[str, Any],
    ) -> MultiTransferOperator:
        producer_kw: dict[str, Any] = {
            **shared_op_kw,
            **transfer_defaults,
            **(dict(producer_kwargs) if producer_kwargs else {}),
        }
        for key in (
            'task_id',
            'transfers',
            'on_item_failure',
            'dry_run',
            'emit_asset',
            'max_workers',
            'durable',
            'non_idempotent_retry_policy',
            'publish_item_xcom',
            'fail_on_item_failure',
        ):
            producer_kw.pop(key, None)
        if producer_executor is not None:
            producer_kw['executor'] = producer_executor
        if producer_executor_config is not None:
            producer_kw['executor_config'] = dict(producer_executor_config)
        resolved_fail = (
            (on_item_failure == 'fail_fast')
            if fail_producer_on_item_failure is None
            else fail_producer_on_item_failure
        )
        return MultiTransferOperator(
            task_id=producer_task_id,
            transfers=producer_transfers,
            on_item_failure=on_item_failure,
            dry_run=dry_run,
            emit_asset=False,
            max_workers=max_workers,
            durable=durable,
            non_idempotent_retry_policy=non_idempotent_retry_policy,
            publish_item_xcom=True,
            fail_on_item_failure=resolved_fail,
            **producer_kw,
        )

    def _create_watchers(
        self,
        *,
        plan: Sequence[tuple[str, dict[str, Any], int, dict[str, Any], bool, str]],
        resolved_producer_task_id: str,
        producer_task_id: str,
        watcher_task_id_prefix: str,
        dry_run: bool,
        emit_asset: bool,
        durable: bool,
        non_idempotent_retry_policy: Literal['fail', 'replay', 'skip'],
        deferrable: bool,
        start_from_trigger: bool | None,
        poke_interval: timedelta | float,
        timeout: timedelta | float | None,
        watcher_executor: str | None,
        watcher_executor_config: dict[str, Any] | None,
        watcher_kwargs: Mapping[str, Any] | None,
        shared_op_kw: Mapping[str, Any],
    ) -> dict[str, MultiTransferWatcherSensor]:
        sensor_kw: dict[str, Any] = {
            **shared_op_kw,
            **(dict(watcher_kwargs) if watcher_kwargs else {}),
        }
        for key in (
            'task_id',
            'producer_task_id',
            'item_id',
            'item_index',
            'direction',
            'item_config',
            'explicit_temp_path',
            'dry_run',
            'emit_asset',
            'durable',
            'non_idempotent_retry_policy',
            'deferrable',
            'start_from_trigger',
            'producer_map_index',
            'poke_interval',
            'timeout',
        ):
            sensor_kw.pop(key, None)
        if watcher_executor is not None:
            sensor_kw['executor'] = watcher_executor
        if watcher_executor_config is not None:
            sensor_kw['executor_config'] = dict(watcher_executor_config)
        watchers: dict[str, MultiTransferWatcherSensor] = {}
        seen_task_ids: set[str] = set()
        for item_id, _transfer, idx, cfg, is_explicit_temp, direction in plan:
            task_id = f'{watcher_task_id_prefix}{item_id}'
            if task_id == producer_task_id or task_id in seen_task_ids:
                raise ValueError(
                    f'Watcher task_id {task_id!r} collides with another task'
                )
            seen_task_ids.add(task_id)
            watchers[item_id] = MultiTransferWatcherSensor(
                task_id=task_id,
                producer_task_id=resolved_producer_task_id,
                item_id=item_id,
                item_index=idx,
                direction=direction,
                item_config=cfg,
                explicit_temp_path=is_explicit_temp,
                dry_run=dry_run,
                emit_asset=emit_asset,
                durable=durable,
                non_idempotent_retry_policy=non_idempotent_retry_policy,
                deferrable=deferrable,
                start_from_trigger=start_from_trigger,
                producer_map_index=-1,
                poke_interval=poke_interval,
                timeout=timeout,
                **sensor_kw,
            )
        return watchers

    def get_watcher(self, item_id: str) -> MultiTransferWatcherSensor:
        """Return the watcher sensor for a resolved item id."""
        return self.watchers[item_id]

    def __getitem__(self, label: str) -> MultiTransferWatcherSensor:
        return self.get_watcher(label)


def _reject_watcher_only_kwargs(
    *,
    watcher_executor: object,
    watcher_executor_config: object,
    producer_executor: object,
    producer_executor_config: object,
    start_from_trigger: object,
    fail_producer_on_item_failure: object,
    producer_kwargs: object,
    watcher_kwargs: object,
    poke_interval: object,
    timeout: object,
    producer_task_id: object,
    watcher_task_id_prefix: object,
    prefix_group_id: object,
    parent_group: object,
    tooltip: object,
    ui_color: object,
) -> None:
    supplied: list[str] = []
    for name, value in (
        ('watcher_executor', watcher_executor),
        ('watcher_executor_config', watcher_executor_config),
        ('producer_executor', producer_executor),
        ('producer_executor_config', producer_executor_config),
        ('start_from_trigger', start_from_trigger),
        ('fail_producer_on_item_failure', fail_producer_on_item_failure),
        ('producer_kwargs', producer_kwargs),
        ('watcher_kwargs', watcher_kwargs),
        ('poke_interval', poke_interval),
        ('timeout', timeout),
        ('producer_task_id', producer_task_id),
        ('watcher_task_id_prefix', watcher_task_id_prefix),
        ('prefix_group_id', prefix_group_id),
        ('parent_group', parent_group),
        ('tooltip', tooltip),
        ('ui_color', ui_color),
    ):
        if value is None:
            continue
        default = _WATCHER_ONLY_DEFAULTS.get(name)
        if name in _WATCHER_ONLY_DEFAULTS and default is not None:
            if name in ('poke_interval', 'timeout'):
                normalized = _coerce_seconds(cast('timedelta | float | int', value))
                if normalized == default:
                    continue
            elif value == default:
                continue
        if name == 'ui_color' and value == '#2b5b84':
            continue
        supplied.append(name)
    if supplied:
        raise ValueError(
            'Watcher-only option(s) cannot be used with '
            f"execution_mode='single_task': {supplied}"
        )


def build_multi_transfer(
    task_id: str,
    transfers: Sequence[Mapping[str, Any]],
    execution_mode: MultiTransferExecutionMode | str = (
        MultiTransferExecutionMode.SINGLE_TASK
    ),
    *,
    on_item_failure: Literal['fail_fast', 'continue'] | None = None,
    dry_run: bool = False,
    emit_asset: bool = True,
    max_workers: int = 1,
    durable: bool = True,
    non_idempotent_retry_policy: Literal['fail', 'replay', 'skip'] = 'fail',
    publish_item_xcom: bool = False,
    fail_on_item_failure: bool | None = None,
    deferrable: bool | None = None,
    start_from_trigger: bool | None = None,
    poke_interval: timedelta | float | None = None,
    timeout: timedelta | float | None = None,
    producer_task_id: str | None = None,
    watcher_task_id_prefix: str | None = None,
    producer_executor: str | None = None,
    watcher_executor: str | None = None,
    producer_executor_config: dict[str, Any] | None = None,
    watcher_executor_config: dict[str, Any] | None = None,
    fail_producer_on_item_failure: bool | None = None,
    producer_kwargs: Mapping[str, Any] | None = None,
    watcher_kwargs: Mapping[str, Any] | None = None,
    prefix_group_id: bool | None = None,
    parent_group: TaskGroup | None = None,
    dag: Any = None,  # noqa: ANN401
    tooltip: str | None = None,
    ui_color: str | None = None,
    **shared_defaults: object,
) -> MultiTransferOperator | MultiTransferTaskGroup:
    """Build a single-task or watcher-mode multi-transfer entry point."""
    try:
        mode = MultiTransferExecutionMode(execution_mode)
    except ValueError as exc:
        raise ValueError(
            f'Invalid execution_mode {execution_mode!r}; '
            f'expected one of {sorted(_VALID_MODES)}'
        ) from exc
    if mode is MultiTransferExecutionMode.SINGLE_TASK:
        _reject_watcher_only_kwargs(
            watcher_executor=watcher_executor,
            watcher_executor_config=watcher_executor_config,
            producer_executor=producer_executor,
            producer_executor_config=producer_executor_config,
            start_from_trigger=start_from_trigger,
            fail_producer_on_item_failure=fail_producer_on_item_failure,
            producer_kwargs=producer_kwargs,
            watcher_kwargs=watcher_kwargs,
            poke_interval=poke_interval,
            timeout=timeout,
            producer_task_id=producer_task_id,
            watcher_task_id_prefix=watcher_task_id_prefix,
            prefix_group_id=prefix_group_id,
            parent_group=parent_group,
            tooltip=tooltip,
            ui_color=ui_color,
        )
        single_kwargs: dict[str, Any] = dict(shared_defaults)
        if deferrable is not None:
            single_kwargs['deferrable'] = deferrable
        if dag is not None:
            single_kwargs['dag'] = dag
        resolved_failure = (
            True if fail_on_item_failure is None else fail_on_item_failure
        )
        return MultiTransferOperator(
            task_id=task_id,
            transfers=transfers,
            on_item_failure=(
                'fail_fast' if on_item_failure is None else on_item_failure
            ),
            dry_run=dry_run,
            emit_asset=emit_asset,
            max_workers=max_workers,
            durable=durable,
            non_idempotent_retry_policy=non_idempotent_retry_policy,
            publish_item_xcom=publish_item_xcom,
            fail_on_item_failure=resolved_failure,
            **single_kwargs,
        )
    resolved_fail_producer = fail_producer_on_item_failure
    if resolved_fail_producer is None:
        resolved_fail_producer = fail_on_item_failure
    return MultiTransferTaskGroup(
        group_id=task_id,
        transfers=transfers,
        on_item_failure=('continue' if on_item_failure is None else on_item_failure),
        dry_run=dry_run,
        emit_asset=emit_asset,
        max_workers=max_workers,
        durable=durable,
        non_idempotent_retry_policy=non_idempotent_retry_policy,
        deferrable=True if deferrable is None else deferrable,
        start_from_trigger=start_from_trigger,
        poke_interval=(
            cast('float', _WATCHER_ONLY_DEFAULTS['poke_interval'])
            if poke_interval is None
            else poke_interval
        ),
        timeout=(
            cast('float', _WATCHER_ONLY_DEFAULTS['timeout'])
            if timeout is None
            else timeout
        ),
        producer_task_id=(
            cast('str', _WATCHER_ONLY_DEFAULTS['producer_task_id'])
            if producer_task_id is None
            else producer_task_id
        ),
        watcher_task_id_prefix=(
            cast('str', _WATCHER_ONLY_DEFAULTS['watcher_task_id_prefix'])
            if watcher_task_id_prefix is None
            else watcher_task_id_prefix
        ),
        producer_executor=producer_executor,
        watcher_executor=watcher_executor,
        producer_executor_config=producer_executor_config,
        watcher_executor_config=watcher_executor_config,
        fail_producer_on_item_failure=resolved_fail_producer,
        producer_kwargs=producer_kwargs,
        watcher_kwargs=watcher_kwargs,
        prefix_group_id=(
            cast('bool', _WATCHER_ONLY_DEFAULTS['prefix_group_id'])
            if prefix_group_id is None
            else prefix_group_id
        ),
        parent_group=parent_group,
        dag=dag,
        tooltip=(
            cast('str', _WATCHER_ONLY_DEFAULTS['tooltip'])
            if tooltip is None
            else tooltip
        ),
        ui_color='#2b5b84' if ui_color is None else ui_color,
        **shared_defaults,
    )


__all__ = [
    'MultiTransferExecutionMode',
    'MultiTransferTaskGroup',
    'MultiTransferWatcherSensor',
    'MultiTransferWatcherTrigger',
    'build_multi_transfer',
]
