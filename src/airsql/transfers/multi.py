"""Multi-transfer Airflow operator for batching heterogeneous transfers."""

from __future__ import annotations

import collections
import concurrent.futures
import contextlib
import inspect
import logging
import math
import re
import threading
import time
import types
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, cast

from airflow.sdk import Asset, BaseOperator, XComArg
from airflow.sdk.exceptions import AirflowException, AirflowSkipException, TaskDeferred

from airsql import enums
from airsql._assets import (
    AssetPartitionKeyInput,
    WriteMetrics,
    init_auto_outlets,
    publish_write_metrics,
    redact_secret_text,
    render_asset_partition_key,
    suppress_auto_outlets,
)
from airsql._lineage import build_openlineage_facets, is_transient_staging_uri
from airsql._recovery import (
    DEFAULT_CHECKPOINT_PREFIX,
    CheckpointPrimitive,
    JobCheckpoint,
    RecoveryPhase,
    TaskStateCheckpointStore,
    compare_checkpoint_plan,
    compute_operation_fingerprint,
    extract_task_identity,
)
from airsql.operators import split_operator_kwargs
from airsql.planner.fingerprint import (
    ComponentDiff,
    ExecutionPlanSpec,
    PlanComparison,
    PlanComponent,
    RunFreshnessIdentity,
    compare_plan_fingerprints,
    fingerprint_execution_plan,
)
from airsql.transfers import _common as cmn
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator

if TYPE_CHECKING:
    from collections.abc import Collection, Generator, Iterable
    from concurrent.futures import Future

    from airflow.sdk import Context

    from airsql.planner.fingerprint import ExecutionPlanFingerprint

_DagContext: type[Any] | None
try:
    from airflow.sdk.definitions._internal.contextmanager import (
        DagContext as _ImportedDagContext,
    )

    _DagContext = _ImportedDagContext
except ImportError:
    _DagContext = None


class MultiTransferCheckpointError(RuntimeError):
    """Raised when multi-transfer checkpoint state is missing or invalid."""


class CheckpointPlanMismatchError(MultiTransferCheckpointError):
    """Raised when stored checkpoint state does not match the runtime plan."""

    comparison: PlanComparison | None
    changed_components: tuple[PlanComponent, ...]

    def __init__(
        self,
        message: str,
        *,
        comparison: PlanComparison | None = None,
        changed_components: tuple[PlanComponent, ...] = (),
    ) -> None:
        self.comparison = comparison
        self.changed_components = changed_components or (
            comparison.changed_components if comparison is not None else ()
        )
        super().__init__(message)


class AmbiguousNonIdempotentRetryError(MultiTransferCheckpointError):
    """Raised when retrying a non-idempotent item with an ambiguous prior state."""


_logger = logging.getLogger(__name__)
_DAG_SLUG = "{{ dag_id | default('default_dag') }}"
_RUN_SLUG = "{{ run_id | default('no_run') | replace(':', '_') | replace('+', '_') }}"
_MAP_SLUG = 'map_{{ map_index | default(-1) }}'
_TRY_SLUG = 'try_{{ try_number | default(1) }}'
_STAGING_DIRECTIONS = frozenset({'bigquery_to_postgres', 'postgres_to_bigquery'})
_VALID_FAILURE_MODES = frozenset({'fail_fast', 'continue'})
_VALID_RETRY_POLICIES = frozenset({'fail', 'replay', 'skip'})
WATCHER_ITEM_XCOM_PREFIX = 'airsql_mt_item_'
_ITEM_ID_RE = re.compile(r'^[A-Za-z0-9._-]+$')
_MAX_ITEM_ID_LEN = 64
_MAX_ERROR_LEN = 1024
_MAX_REASON_LEN = 512
_MAX_RESULT_STR_LEN = 1024
_MIN_QUOTED_LEN = 2
_SIMPLE_LOWER_PG_ID_RE = re.compile(r'^[a-z_][a-z0-9_]*$')
_DRAIN_TIMEOUT_SECONDS = 0.1
_DEFERRABLE_CONCURRENCY_MSG = (
    'deferrable transfers are not supported with max_workers > 1; '
    'use max_workers=1 or disable deferrable'
)
_AMBIGUOUS_PHASES = frozenset({'preparing', 'failed', 'deferred'})
_RESERVED_ITEM_KEYS = frozenset({'direction', 'item_id'})
_COORDINATOR_ONLY_CONTEXT_KEYS = frozenset({
    'ti',
    'task_instance',
    'task_state_store',
    'outlet_events',
    'inlet_events',
    'outlets',
    'inlets',
    'dag',
    'dag_run',
    'task',
    'on_execute_callback',
    'on_failure_callback',
    'on_retry_callback',
    'on_skipped_callback',
    'on_success_callback',
    'callbacks',
})
_IDENTITY_SCALAR_KEYS = ('dag_id', 'task_id', 'run_id', 'map_index', 'try_number')
_PRIVATE_KEY_RE = re.compile(r'-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----')
_BEARER_RE = re.compile(r'\bbearer\s+\S+', re.IGNORECASE)
_URI_CRED_RE = re.compile(r'://[^/\s:@]+:[^/\s@]+@')
_CHECKPOINT_BACKEND = 'multi_transfer'
_PLAN_PHASE_KEY = 'plan'
_DIRECTION_SOURCE_ENGINE: dict[str, str | None] = {
    'bigquery_to_postgres': 'bigquery',
    'postgres_to_bigquery': 'postgres',
    'postgres_to_gcs': 'postgres',
    'gcs_to_postgres': None,
}
_SQL_FINGERPRINT_FIELDS = ('sql', 'where', 'source_table_check_sql')
_BINDINGS_FINGERPRINT_FIELDS = (
    'source_project_dataset_table',
    'source_table',
    'bucket_name',
    'object_name',
    'schema_filename',
    'postgres_conn_id',
    'gcp_conn_id',
    'gcs_bucket',
)
_SCHEMA_FINGERPRINT_FIELDS = (
    'schema_overrides',
    'postgres_type_overrides',
    'create_if_empty',
    'create_if_missing',
    'evolve_schema',
    'primary_key',
)
_POLICY_FINGERPRINT_FIELDS = (
    'allow_empty_snapshot',
    'replace_writer_lock',
    'transfer_mode',
    'location',
    'dataset_location',
)
_WRITE_MODE_FINGERPRINT_FIELDS = (
    'replace',
    'replace_mode',
    'conflict_columns',
    'partition_column',
    'delete_where',
    'update_where',
    'write_disposition',
    'create_disposition',
)

_DIRECTION_REGISTRY: dict[str, type[BaseOperator]] = {
    'bigquery_to_postgres': BigQueryToPostgresOperator,
    'postgres_to_bigquery': PostgresToBigQueryOperator,
    'gcs_to_postgres': GCSToPostgresOperator,
    'postgres_to_gcs': PostgresToGCSOperator,
}


def _accepted_params(op_cls: type[BaseOperator]) -> frozenset[str]:
    return frozenset(
        name
        for name, param in inspect.signature(op_cls.__init__).parameters.items()
        if name != 'self'
        and param.kind
        not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
    )


_ACCEPTED_PARAMS: dict[str, frozenset[str]] = {
    direction: _accepted_params(op_cls)
    for direction, op_cls in _DIRECTION_REGISTRY.items()
}


@dataclass(frozen=True, slots=True)
class _PreparedItem:
    index: int
    item_id: str
    item_fingerprint: str
    item_plan_fingerprint: ExecutionPlanFingerprint
    direction: str
    op: BaseOperator
    destination: str
    dry_run: bool
    idempotent: bool
    isolated_temp: bool
    outlets: tuple[Asset, ...] = ()

    def __getitem__(self, pos: int) -> int | str | BaseOperator | bool:
        return (
            self.index,
            self.direction,
            self.op,
            self.destination,
            self.dry_run,
        )[pos]


@dataclass(frozen=True, slots=True)
class _WorkerOutcome:
    index: int
    status: Literal['success', 'skipped', 'failed', 'deferred', 'cancelled']
    duration: float
    summary: dict[str, Any] | None
    result: object
    error: str | None
    reason: str | None
    exc: BaseException | None
    schemas: dict[str, dict[str, str]] | None = None


@dataclass(frozen=True, slots=True)
class _RunState:
    store: TaskStateCheckpointStore
    plan_fingerprint: str
    fingerprint_version: int
    generations: dict[int, int]
    results_by_index: dict[int, dict[str, Any]]
    resumed_count: int = 0
    published_indices: set[int] = field(default_factory=set)
    started_indices: set[int] = field(default_factory=set)


@contextlib.contextmanager
def _detached_dag_context() -> Generator[None]:
    """Prevent child operator instantiation from auto-registering onto an active DAG."""
    if _DagContext is None:
        yield
        return
    _DagContext.push(cast('Any', None))
    try:
        yield
    finally:
        _DagContext.pop()


def _resolve_operator_partition_key(
    op: BaseOperator,
    raw_pk: AssetPartitionKeyInput,
    context: Mapping[str, Any] | None,
) -> AssetPartitionKeyInput:
    """Render templated partition keys via ``op`` while preserving callables."""
    if raw_pk is None or callable(raw_pk) or not isinstance(context, Mapping):
        return raw_pk
    return render_asset_partition_key(
        raw_pk,
        lambda item: op.render_template(item, cast('Context', context)),
    )


def _strip_outlet_events(context: Context) -> Context:
    if isinstance(context, Mapping) and 'outlet_events' in context:
        return cast(
            'Context',
            {k: v for k, v in context.items() if k != 'outlet_events'},
        )
    return context


def _is_transient_asset(asset: object) -> bool:
    uri = getattr(asset, 'uri', None)
    return isinstance(uri, str) and is_transient_staging_uri(uri)


def _strip_transient_assets(assets: Iterable[Any] | None) -> list[Any]:
    return [asset for asset in (assets or ()) if not _is_transient_asset(asset)]


def _dedup_assets(assets: Sequence[Asset]) -> list[Asset]:
    seen: set[str] = set()
    unique: list[Asset] = []
    for asset in assets:
        uri = getattr(asset, 'uri', None)
        if not isinstance(uri, str) or is_transient_staging_uri(uri) or uri in seen:
            continue
        seen.add(uri)
        unique.append(asset)
    return unique


def _extract_child_schemas(op: BaseOperator) -> dict[str, dict[str, str]]:
    if not getattr(op, 'emit_asset', True):
        return {}
    fn = getattr(op, '_openlineage_schemas', None)
    if not callable(fn):
        return {}
    raw = fn()
    if not isinstance(raw, Mapping):
        return {}
    out: dict[str, dict[str, str]] = {}
    for uri, col_map in raw.items():
        if (
            isinstance(uri, str)
            and uri
            and not is_transient_staging_uri(uri)
            and isinstance(col_map, Mapping)
            and col_map
        ):
            filtered = {
                str(col): str(dtype) for col, dtype in col_map.items() if col and dtype
            }
            if filtered:
                out[uri] = filtered
    return out


def _validate_item_id(
    idx: int,
    raw_item: Mapping[str, object],
    seen_item_ids: set[str],
) -> str | None:
    if 'item_id' not in raw_item or raw_item['item_id'] is None:
        return None
    val = raw_item['item_id']
    if (
        not isinstance(val, str)
        or not val
        or len(val) > _MAX_ITEM_ID_LEN
        or _ITEM_ID_RE.fullmatch(val) is None
    ):
        raise ValueError(
            f'Invalid item_id {val!r} at item {idx}; '
            f'expected non-empty string up to {_MAX_ITEM_ID_LEN} chars matching '
            f'{_ITEM_ID_RE.pattern!r}'
        )
    if val in seen_item_ids:
        raise ValueError(f'Duplicate item_id {val!r} at item {idx}')
    seen_item_ids.add(val)
    return val


def _validate_transfers_arg(
    transfers: object,
    on_item_failure: str,
    max_workers: object,
    non_idempotent_retry_policy: str,
) -> tuple[list[Mapping[str, object]], dict[int, str]]:
    if (
        isinstance(transfers, XComArg)
        or not isinstance(transfers, Sequence)
        or isinstance(transfers, (str, bytes, bytearray, Mapping))
        or len(transfers) == 0
    ):
        raise ValueError(
            'transfers must be a non-empty sequence of transfer mappings '
            '(XComArg is not supported)'
        )
    if on_item_failure not in _VALID_FAILURE_MODES:
        raise ValueError(
            f'Invalid on_item_failure {on_item_failure!r}; '
            f'expected one of {sorted(_VALID_FAILURE_MODES)}'
        )
    if (
        isinstance(max_workers, bool)
        or not isinstance(max_workers, int)
        or max_workers < 1
    ):
        raise ValueError('max_workers must be a positive integer')
    if non_idempotent_retry_policy not in _VALID_RETRY_POLICIES:
        raise ValueError(
            f'Invalid non_idempotent_retry_policy {non_idempotent_retry_policy!r}; '
            f'expected one of {sorted(_VALID_RETRY_POLICIES)}'
        )
    items: list[Mapping[str, object]] = []
    explicit_item_ids: dict[int, str] = {}
    seen_item_ids: set[str] = set()
    for idx, raw_item in enumerate(transfers):
        if not isinstance(raw_item, Mapping):
            raise TypeError(f'Transfer item {idx} must be a mapping')
        direction = raw_item.get('direction')
        if not isinstance(direction, str) or direction not in _DIRECTION_REGISTRY:
            raise ValueError(
                f'Unknown transfer direction {direction!r} at item {idx}; '
                f'expected one of {sorted(_DIRECTION_REGISTRY)}'
            )
        explicit_id = _validate_item_id(idx, raw_item, seen_item_ids)
        if explicit_id is not None:
            explicit_item_ids[idx] = explicit_id
        items.append(raw_item)
    return items, explicit_item_ids


def _validate_shared_defaults(
    transfer_defaults: Mapping[str, object],
    items: Sequence[Mapping[str, object]],
) -> None:
    if not transfer_defaults:
        return
    used_params: set[str] = set()
    for item in items:
        direction = str(item['direction'])
        used_params.update(_ACCEPTED_PARAMS[direction])
    unknown = sorted(set(transfer_defaults) - used_params)
    if unknown:
        raise ValueError(f'Unknown shared transfer parameter(s): {unknown}')


def _build_item_config(
    idx: int,
    direction: str,
    raw_item: Mapping[str, object],
    transfer_defaults: Mapping[str, object],
) -> dict[str, Any]:
    accepted = _ACCEPTED_PARAMS[direction]
    for key in raw_item:
        if key not in _RESERVED_ITEM_KEYS and key not in accepted:
            raise ValueError(
                f'Unknown parameter {key!r} for direction {direction!r} at item {idx}'
            )
    defaults = {k: v for k, v in transfer_defaults.items() if k in accepted}
    overrides = {k: v for k, v in raw_item.items() if k not in _RESERVED_ITEM_KEYS}
    return {**defaults, **overrides}


def _item_export_format(direction: str, cfg: Mapping[str, Any]) -> str:
    default_fmt = (
        enums.BigQueryExportFormat.PARQUET
        if direction == 'bigquery_to_postgres'
        else enums.PostgresExportFormat.CSV
    )
    return str(cfg.get('export_format', default_fmt)).lower()


def _normalize_gcs_path(value: object) -> str:
    return str(value or '').strip().lstrip('/')


def _apply_temp_path(
    idx: int,
    task_id: str,
    direction: str,
    cfg: dict[str, Any],
    seen_temp_paths: set[str],
) -> bool:
    if direction not in _STAGING_DIRECTIONS:
        return False
    explicit = cfg.get('gcs_temp_path')
    if explicit:
        path_str = _normalize_gcs_path(explicit)
        if path_str:
            if path_str in seen_temp_paths:
                raise ValueError(f'Duplicate gcs_temp_path {path_str!r} at item {idx}')
            seen_temp_paths.add(path_str)
            cfg['gcs_temp_path'] = path_str
            return True
    fmt = _item_export_format(direction, cfg)
    safe_task = cmn.sanitize_gcs_segment(task_id, 'default_task')
    cfg['gcs_temp_path'] = (
        f'temp/multi_transfer/{_DAG_SLUG}/{safe_task}/{_RUN_SLUG}/'
        f'{_MAP_SLUG}/{_TRY_SLUG}/item_{idx:03d}/data.{fmt}'
    )
    return False


def _normalize_pg_part(part: str) -> str:
    stripped = part.strip()
    if (
        len(stripped) >= _MIN_QUOTED_LEN
        and stripped.startswith('"')
        and stripped.endswith('"')
    ):
        inner = stripped[1:-1]
        if _SIMPLE_LOWER_PG_ID_RE.fullmatch(inner):
            return inner
        return stripped
    return stripped.lower()


def _normalize_destination(
    direction: str,
    *,
    pg_table: str = '',
    bq_table: str = '',
    conn_id: str = '',
    bucket: str = '',
    object_name: str = '',
) -> tuple[tuple[str, ...], str] | None:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        raw = pg_table.strip()
        if not raw:
            return None
        schema, table = cmn.parse_pg_table(raw)
        norm_schema = _normalize_pg_part(schema)
        norm_table = _normalize_pg_part(table)
        return ('postgres', conn_id, f'{norm_schema}.{norm_table}'), raw
    if direction == 'postgres_to_bigquery':
        raw = bq_table.strip()
        normalized = raw.strip('`')
        if not normalized:
            return None
        return ('bigquery', conn_id or 'google_cloud_default', normalized), raw
    bkt = bucket.strip()
    obj = object_name.strip().lstrip('/')
    if not bkt or not obj:
        return None
    uri = f'gs://{bkt}/{obj}'
    return ('gcs', uri), uri


def _resolve_destination(
    direction: str,
    cfg: Mapping[str, Any],
) -> tuple[tuple[str, ...], str] | None:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        key = (
            'destination_table'
            if direction == 'bigquery_to_postgres'
            else 'target_table_name'
        )
        return _normalize_destination(
            direction,
            pg_table=str(cfg.get(key) or ''),
            conn_id=str(cfg.get('postgres_conn_id') or ''),
        )
    if direction == 'postgres_to_bigquery':
        return _normalize_destination(
            direction,
            bq_table=str(cfg.get('destination_project_dataset_table') or ''),
            conn_id=str(cfg.get('gcp_conn_id') or ''),
        )
    return _normalize_destination(
        direction,
        bucket=str(cfg.get('bucket_name') or cfg.get('bucket') or ''),
        object_name=str(cfg.get('object_name') or cfg.get('filename') or ''),
    )


def _register_gcs_write_paths(
    idx: int,
    paths: Sequence[tuple[str, str, str]],
    seen_gcs_writes: dict[tuple[str, str], tuple[int, str]],
) -> None:
    for bucket, obj_path, kind in paths:
        norm_bucket = bucket.strip()
        norm_path = _normalize_gcs_path(obj_path)
        if not norm_bucket or not norm_path:
            continue
        key = (norm_bucket, norm_path)
        existing = seen_gcs_writes.get(key)
        if existing is not None:
            owner_idx, owner_kind = existing
            raise ValueError(
                f'GCS path collision gs://{norm_bucket}/{norm_path} at item {idx} '
                f'(already used by item {owner_idx} {owner_kind})'
            )
        seen_gcs_writes[key] = (idx, kind)


def _config_gcs_write_paths(
    direction: str,
    cfg: Mapping[str, Any],
    *,
    is_explicit_temp: bool,
) -> list[tuple[str, str, str]]:
    if direction == 'postgres_to_gcs':
        bucket = str(cfg.get('bucket_name') or cfg.get('bucket') or '')
        obj = str(cfg.get('object_name') or cfg.get('filename') or '')
        paths = [(bucket, obj, 'object_name')]
        schema_file = str(cfg.get('schema_filename') or '')
        if schema_file:
            paths.append((bucket, schema_file, 'schema_filename'))
        return paths
    if direction in _STAGING_DIRECTIONS:
        bucket = str(cfg.get('gcs_bucket') or '')
        paths = []
        if is_explicit_temp:
            temp_path = str(cfg.get('gcs_temp_path') or '')
            if temp_path:
                paths.append((bucket, temp_path, 'gcs_temp_path'))
        if direction == 'postgres_to_bigquery':
            schema_file = str(cfg.get('schema_filename') or '')
            if schema_file:
                paths.append((bucket, schema_file, 'schema_filename'))
        return paths
    return []


def _rendered_gcs_write_paths(
    direction: str,
    op: BaseOperator,
) -> list[tuple[str, str, str]]:
    if direction == 'postgres_to_gcs':
        bucket = str(getattr(op, 'bucket_name', '') or '')
        obj = str(getattr(op, 'object_name', '') or '')
        paths = [(bucket, obj, 'object_name')]
        schema_file = str(getattr(op, 'schema_filename', '') or '')
        if schema_file:
            paths.append((bucket, schema_file, 'schema_filename'))
        return paths
    if direction in _STAGING_DIRECTIONS:
        bucket = str(getattr(op, 'gcs_bucket', '') or '')
        paths = []
        temp_path = str(getattr(op, 'gcs_temp_path', '') or '')
        if temp_path:
            paths.append((bucket, temp_path, 'gcs_temp_path'))
        if direction == 'postgres_to_bigquery':
            schema_file = str(getattr(op, 'schema_filename', '') or '')
            if schema_file:
                paths.append((bucket, schema_file, 'schema_filename'))
        return paths
    return []


def _is_item_idempotent(direction: str, cfg: Mapping[str, Any]) -> bool:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        default_replace = direction == 'bigquery_to_postgres'
        return bool(
            cfg.get('replace', default_replace)
            or cfg.get('conflict_columns')
            or cfg.get('partition_column')
            or cfg.get('delete_where')
        )
    if direction == 'postgres_to_bigquery':
        wd = str(
            cfg.get('write_disposition', enums.WriteDisposition.WRITE_TRUNCATE)
        ).upper()
        return wd != enums.WriteDisposition.WRITE_APPEND
    return True


def _is_rendered_item_idempotent(direction: str, op: BaseOperator) -> bool:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        return bool(
            getattr(op, 'replace', False)
            or getattr(op, 'conflict_columns', None)
            or getattr(op, 'partition_column', None)
            or getattr(op, 'delete_where', None)
        )
    if direction == 'postgres_to_bigquery':
        wd = str(
            getattr(op, 'write_disposition', None)
            or enums.WriteDisposition.WRITE_TRUNCATE
        ).upper()
        return wd != enums.WriteDisposition.WRITE_APPEND
    return True


def _warn_if_non_idempotent(
    idx: int,
    direction: str,
    cfg: Mapping[str, Any],
    destination: str,
) -> None:
    if _is_item_idempotent(direction, cfg):
        return
    if direction == 'postgres_to_bigquery':
        _logger.warning(
            'Item %d (%s -> %s) uses non-idempotent WRITE_APPEND semantics; '
            'retries may duplicate rows.',
            idx,
            direction,
            destination,
        )
        return
    _logger.warning(
        'Item %d (%s -> %s) uses non-idempotent append semantics; '
        'retries may duplicate rows.',
        idx,
        direction,
        destination,
    )


def _is_op_deferrable(op: BaseOperator) -> bool:
    return bool(getattr(op, 'deferrable', False))


def _instantiate_item_operator(
    idx: int,
    task_id: str,
    direction: str,
    cfg: Mapping[str, Any],
) -> BaseOperator:
    op_cls = _DIRECTION_REGISTRY[direction]
    with _detached_dag_context():
        return op_cls(task_id=f'{task_id}_item_{idx}', **cfg)


def _rendered_destination_info(
    direction: str,
    op: BaseOperator,
) -> tuple[tuple[str, ...], str] | None:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        attr = (
            'destination_table'
            if direction == 'bigquery_to_postgres'
            else 'target_table_name'
        )
        return _normalize_destination(
            direction,
            pg_table=str(getattr(op, attr, '') or ''),
            conn_id=str(getattr(op, 'postgres_conn_id', '') or ''),
        )
    if direction == 'postgres_to_bigquery':
        return _normalize_destination(
            direction,
            bq_table=str(getattr(op, 'destination_table', '') or ''),
            conn_id=str(getattr(op, 'gcp_conn_id', '') or ''),
        )
    return _normalize_destination(
        direction,
        bucket=str(getattr(op, 'bucket_name', '') or ''),
        object_name=str(getattr(op, 'object_name', '') or ''),
    )


def _validate_rendered_item(
    idx: int,
    direction: str,
    op: BaseOperator,
    fallback_dest: str,
    seen_dests: set[tuple[str, ...]],
    seen_temp_paths: set[str],
    seen_gcs_writes: dict[tuple[str, str], tuple[int, str]],
) -> tuple[tuple[str, ...] | None, str]:
    dest_info = _rendered_destination_info(direction, op)
    dest_key = dest_info[0] if dest_info is not None else None
    dest_label = dest_info[1] if dest_info is not None else fallback_dest
    if dest_key is not None:
        if dest_key in seen_dests:
            raise ValueError(f'Duplicate destination {dest_label!r} at item {idx}')
        seen_dests.add(dest_key)
    if direction in _STAGING_DIRECTIONS:
        temp_path = _normalize_gcs_path(getattr(op, 'gcs_temp_path', ''))
        if temp_path:
            if temp_path in seen_temp_paths:
                raise ValueError(f'Duplicate gcs_temp_path {temp_path!r} at item {idx}')
            seen_temp_paths.add(temp_path)
    _register_gcs_write_paths(
        idx,
        _rendered_gcs_write_paths(direction, op),
        seen_gcs_writes,
    )
    return dest_key, dest_label


def _collect_op_attrs(
    op: BaseOperator,
    attrs: tuple[str, ...],
) -> dict[str, Any]:
    return {attr: getattr(op, attr) for attr in attrs if hasattr(op, attr)}


def _compute_item_plan_fingerprint(
    idx: int,
    direction: str,
    explicit_item_id: str | None,
    dest_key: tuple[str, ...] | None,
    op: BaseOperator,
    *,
    effective_dry_run: bool,
    isolated_temp: bool,
) -> ExecutionPlanFingerprint:
    bindings: dict[str, Any] = {
        'direction': direction,
        'destination_key': list(dest_key) if dest_key is not None else None,
        'explicit_gcs_temp_path': (
            _normalize_gcs_path(getattr(op, 'gcs_temp_path', '')) or None
            if direction in _STAGING_DIRECTIONS and not isolated_temp
            else None
        ),
        **_collect_op_attrs(op, _BINDINGS_FINGERPRINT_FIELDS),
    }
    engine: dict[str, Any] = {'direction': direction}
    source_engine = _DIRECTION_SOURCE_ENGINE.get(direction)
    if source_engine is not None:
        engine['source_engine'] = source_engine
    if hasattr(op, 'export_format'):
        engine['export_format'] = op.export_format
    schema_contract = (
        getattr(op, 'schema_contract', None) if hasattr(op, 'schema_contract') else None
    )
    spec = ExecutionPlanSpec(
        sql=_collect_op_attrs(op, _SQL_FINGERPRINT_FIELDS),
        bindings=bindings,
        schema=_collect_op_attrs(op, _SCHEMA_FINGERPRINT_FIELDS),
        schema_contract=schema_contract,
        policy={
            'dry_run': effective_dry_run,
            **_collect_op_attrs(op, _POLICY_FINGERPRINT_FIELDS),
        },
        engine=engine,
        write_mode=_collect_op_attrs(op, _WRITE_MODE_FINGERPRINT_FIELDS),
        artifacts={
            'index': idx,
            'explicit_item_id': explicit_item_id,
        },
    )
    return fingerprint_execution_plan(spec)


def _resolve_item_id(
    idx: int,
    direction: str,
    explicit_item_id: str | None,
    dest_key: tuple[str, ...] | None,
) -> str:
    if explicit_item_id is not None:
        return explicit_item_id
    digest = compute_operation_fingerprint(direction, dest_key or ())[:8]
    return f'item_{idx:03d}_{digest}'


def _batch_component_entries(
    prepared: Sequence[_PreparedItem],
    component: PlanComponent,
) -> list[tuple[str, str]]:
    return sorted(
        (p.item_id, p.item_plan_fingerprint.component_digest(component))
        for p in prepared
    )


def _compute_plan_fingerprint_obj(
    prepared: Sequence[_PreparedItem],
) -> ExecutionPlanFingerprint:
    spec = ExecutionPlanSpec(
        sql=_batch_component_entries(prepared, PlanComponent.SQL),
        bindings=_batch_component_entries(prepared, PlanComponent.BINDINGS),
        schema=_batch_component_entries(prepared, PlanComponent.SCHEMA),
        policy=_batch_component_entries(prepared, PlanComponent.POLICY),
        engine=_batch_component_entries(prepared, PlanComponent.ENGINE),
        write_mode=_batch_component_entries(prepared, PlanComponent.WRITE_MODE),
        artifacts={
            'item_count': len(prepared),
            'items': [
                (
                    p.index,
                    p.item_id,
                    p.item_plan_fingerprint.component_digest(PlanComponent.ARTIFACTS),
                )
                for p in prepared
            ],
        },
    )
    return fingerprint_execution_plan(spec)


def _build_checkpoint_prefix(task_id: str, context: Mapping[str, Any]) -> str:
    identity = extract_task_identity(context, fallback_task_id=task_id)
    if identity is not None:
        # Keep the 0.22 scope hash format so mid-run 0.22 -> 0.23 upgrades still
        # locate legacy checkpoints and fail closed with CheckpointPlanMismatchError.
        run_identity = RunFreshnessIdentity.from_task_identity(identity)
        scope = compute_operation_fingerprint(
            run_identity.dag_id,
            run_identity.run_id,
            run_identity.task_id,
            run_identity.map_index,
        )[:16]
        return f'{DEFAULT_CHECKPOINT_PREFIX}:multi_transfer:{scope}'
    safe_task = cmn.sanitize_gcs_segment(task_id, 'task')[:32]
    return f'{DEFAULT_CHECKPOINT_PREFIX}:multi_transfer:{safe_task}'


def _sanitize_bounded_text(value: str, max_len: int) -> str:
    redacted = _PRIVATE_KEY_RE.sub('[REDACTED_KEY]', value)
    redacted = _BEARER_RE.sub('[REDACTED]', redacted)
    redacted = _URI_CRED_RE.sub('://[REDACTED]@', redacted)
    if len(redacted) > max_len:
        return redacted[:max_len]
    return redacted


def watcher_item_xcom_key(item_id: str) -> str:
    """Return the per-item XCom key consumed by watcher tasks."""
    return f'{WATCHER_ITEM_XCOM_PREFIX}{item_id}'


def _extract_rows_loaded(summary: object) -> int | None:
    if not isinstance(summary, Mapping):
        return None
    val = summary.get('rows_loaded')
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    return None


def _base_item_result(
    idx: int,
    item_id: str,
    direction: str,
    task_id: str,
    destination: str,
    status: str,
    duration: float,
    *,
    dry_run: bool,
    rows_loaded: int | None = None,
) -> dict[str, Any]:
    return {
        'index': idx,
        'item_id': item_id,
        'direction': direction,
        'task_id': task_id,
        'destination': destination,
        'status': status,
        'duration_seconds': duration,
        'dry_run': dry_run,
        'rows_loaded': rows_loaded,
        'summary': None,
        'result': None,
        'error': None,
    }


def _build_item_xcom_payload(
    res: Mapping[str, Any],
    *,
    from_checkpoint: bool = False,
) -> dict[str, Any]:
    """Build a bounded, credential-safe per-item XCom payload."""
    raw_duration = res.get('duration_seconds')
    duration_seconds: float | int = 0.0
    if isinstance(raw_duration, (int, float)) and not isinstance(raw_duration, bool):
        duration_seconds = (
            float(raw_duration) if math.isfinite(float(raw_duration)) else 0.0
        )
    raw_error = res.get('error')
    error_text = (
        _sanitize_bounded_text(str(raw_error), _MAX_ERROR_LEN)
        if raw_error is not None
        else None
    )
    raw_reason = res.get('reason')
    reason_text = (
        _sanitize_bounded_text(str(raw_reason), _MAX_REASON_LEN)
        if raw_reason is not None
        else None
    )
    raw_summary = res.get('summary')
    summary_map = raw_summary if isinstance(raw_summary, Mapping) else None
    raw_op_type = summary_map.get('operation_type') if summary_map is not None else None
    if not isinstance(raw_op_type, str) or not raw_op_type.strip():
        raw_op_type = res.get('operation_type')
    operation_type = (
        redact_secret_text(raw_op_type.strip())
        if isinstance(raw_op_type, str) and raw_op_type.strip()
        else ''
    )
    rows_extracted = _as_optional_int(
        summary_map.get('rows_extracted') if summary_map is not None else None
    )
    if rows_extracted is None:
        rows_extracted = _as_optional_int(res.get('rows_extracted'))
    bytes_processed = _as_optional_int(
        summary_map.get('bytes_processed') if summary_map is not None else None
    )
    if bytes_processed is None:
        bytes_processed = _as_optional_int(res.get('bytes_processed'))
    file_size_mb = _as_optional_float(
        summary_map.get('file_size_mb') if summary_map is not None else None
    )
    if file_size_mb is None:
        file_size_mb = _as_optional_float(res.get('file_size_mb'))
    payload: dict[str, Any] = {
        'schema_version': 1,
        'index': res.get('index'),
        'item_id': str(res.get('item_id') or ''),
        'direction': str(res.get('direction') or ''),
        'task_id': str(res.get('task_id') or ''),
        'destination': str(res.get('destination') or ''),
        'status': str(res.get('status') or ''),
        'duration_seconds': duration_seconds,
        'dry_run': bool(res.get('dry_run', False)),
        'rows_loaded': _as_optional_int(res.get('rows_loaded')),
        'error': error_text,
        'reason': reason_text,
        'from_checkpoint': bool(from_checkpoint),
        **(
            {'not_started': res['not_started']}
            if isinstance(res.get('not_started'), bool)
            else {}
        ),
    }
    if operation_type:
        payload['operation_type'] = operation_type
    if rows_extracted is not None:
        payload['rows_extracted'] = rows_extracted
    if bytes_processed is not None:
        payload['bytes_processed'] = bytes_processed
    if file_size_mb is not None:
        payload['file_size_mb'] = file_size_mb
    return payload


def _push_item_status_xcom(
    context: Context,
    item_id: str,
    payload: Mapping[str, Any],
) -> None:
    """Push one per-item status XCom from the coordinator thread."""
    if not isinstance(context, Mapping):
        return
    ti = context.get('ti') or context.get('task_instance')
    xcom_push = getattr(ti, 'xcom_push', None)
    if callable(xcom_push):
        xcom_push(key=watcher_item_xcom_key(item_id), value=dict(payload))


def _encode_result_metadata(value: object) -> dict[str, CheckpointPrimitive]:
    encoded: dict[str, CheckpointPrimitive]
    if value is None:
        encoded = {'result_kind': 'none'}
    elif isinstance(value, bool):
        encoded = {'result_kind': 'bool', 'result_bool': value}
    elif isinstance(value, int):
        encoded = {'result_kind': 'int', 'result_int': value}
    elif isinstance(value, float) and math.isfinite(value):
        encoded = {'result_kind': 'float', 'result_float': value}
    elif isinstance(value, str):
        encoded = {
            'result_kind': 'str',
            'result_str': _sanitize_bounded_text(value, _MAX_RESULT_STR_LEN),
        }
    else:
        encoded = {'result_kind': 'omitted'}
    return encoded


def _decode_result_metadata(meta: Mapping[str, CheckpointPrimitive]) -> object:
    kind = meta.get('result_kind')
    if kind == 'bool':
        val = meta.get('result_bool')
        return val if isinstance(val, bool) else None
    if kind == 'int':
        val = meta.get('result_int')
        return val if isinstance(val, int) and not isinstance(val, bool) else None
    if kind == 'float':
        val = meta.get('result_float')
        return (
            val if isinstance(val, (int, float)) and not isinstance(val, bool) else None
        )
    if kind == 'str':
        val = meta.get('result_str')
        return val if isinstance(val, str) else None
    return None


def _as_optional_int(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _as_optional_float(value: object) -> float | None:
    if (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    ):
        return float(value)
    return None


def _encode_summary_metadata(
    status: str,
    summary: Mapping[str, Any] | None,
    reason: str | None,
) -> dict[str, CheckpointPrimitive]:
    if status == 'skipped':
        safe_reason = _sanitize_bounded_text(reason or '', _MAX_REASON_LEN)
        return {'has_summary': True, 'reason': safe_reason}
    if summary is None:
        return {'has_summary': False}
    return {
        'has_summary': True,
        'summary_operation_type': str(summary.get('operation_type') or ''),
        'summary_rows_extracted': _as_optional_int(summary.get('rows_extracted')) or 0,
        'summary_rows_loaded': _as_optional_int(summary.get('rows_loaded')) or 0,
        'summary_rows_skipped': _as_optional_int(summary.get('rows_skipped')) or 0,
        'summary_duration_seconds': (
            _as_optional_float(summary.get('duration_seconds')) or 0.0
        ),
        'summary_file_size_mb': _as_optional_float(summary.get('file_size_mb')),
        'summary_format_used': str(summary.get('format_used') or ''),
        'summary_dry_run': bool(summary.get('dry_run', False)),
        'summary_bytes_processed': _as_optional_int(summary.get('bytes_processed')),
    }


def _decode_summary_metadata(
    status: str,
    meta: Mapping[str, CheckpointPrimitive],
) -> tuple[dict[str, Any] | None, str | None]:
    if status == 'skipped':
        raw_reason = meta.get('reason')
        reason = raw_reason if isinstance(raw_reason, str) else ''
        return {'reason': reason}, reason
    if not meta.get('has_summary'):
        return None, None
    return {
        'operation_type': str(meta.get('summary_operation_type') or ''),
        'rows_extracted': _as_optional_int(meta.get('summary_rows_extracted')) or 0,
        'rows_loaded': _as_optional_int(meta.get('summary_rows_loaded')) or 0,
        'rows_skipped': _as_optional_int(meta.get('summary_rows_skipped')) or 0,
        'duration_seconds': (
            _as_optional_float(meta.get('summary_duration_seconds')) or 0.0
        ),
        'file_size_mb': _as_optional_float(meta.get('summary_file_size_mb')),
        'format_used': str(meta.get('summary_format_used') or ''),
        'validation_errors': [],
        'validation_warnings': [],
        'dry_run': bool(meta.get('summary_dry_run', False)),
        'bytes_processed': _as_optional_int(meta.get('summary_bytes_processed')),
    }, None


def _item_phase_key(item_id: str) -> str:
    return f'item:{item_id}'


def _build_item_checkpoint(
    item: _PreparedItem,
    plan_fingerprint: str,
    phase: RecoveryPhase,
    generation: int,
    *,
    result_dict: Mapping[str, Any] | None = None,
    error_text: str | None = None,
    deferred_method_name: str | None = None,
    deferred_gcs_temp_path: str | None = None,
) -> JobCheckpoint:
    """Build an item checkpoint.

    ``fingerprint`` stores the batch ``plan_fingerprint`` digest while
    ``component_digests`` stores the item's own component digests; callers must
    NOT pass an item checkpoint to ``compare_checkpoint_plan(..., plan_fp)``
    directly.
    """
    meta: dict[str, CheckpointPrimitive] = {
        'index': item.index,
        'item_id': item.item_id,
        'item_fingerprint': item.item_fingerprint,
        'direction': item.direction,
        'item_task_id': item.op.task_id,
        'destination': item.destination,
        'dry_run': item.dry_run,
    }
    if result_dict is not None:
        status = str(result_dict['status'])
        raw_summary = result_dict.get('summary')
        summary_map = raw_summary if isinstance(raw_summary, Mapping) else None
        raw_reason = result_dict.get('reason')
        reason = raw_reason if isinstance(raw_reason, str) else None
        meta['status'] = status
        meta['duration_seconds'] = round(
            _as_optional_float(result_dict.get('duration_seconds')) or 0.0, 4
        )
        meta['rows_loaded'] = _as_optional_int(result_dict.get('rows_loaded'))
        raw_err = result_dict.get('error')
        meta['error'] = (
            _sanitize_bounded_text(str(raw_err), _MAX_ERROR_LEN)
            if raw_err is not None
            else None
        )
        meta.update(_encode_summary_metadata(status, summary_map, reason))
        meta.update(_encode_result_metadata(result_dict.get('result')))
    elif error_text is not None:
        meta['status'] = 'failed'
        meta['error'] = _sanitize_bounded_text(error_text, _MAX_ERROR_LEN)
    if deferred_method_name is not None:
        meta['deferred_method_name'] = deferred_method_name
    if deferred_gcs_temp_path:
        meta['deferred_gcs_temp_path'] = _sanitize_bounded_text(
            deferred_gcs_temp_path, _MAX_ERROR_LEN
        )
    return JobCheckpoint(
        backend=_CHECKPOINT_BACKEND,
        operation=item.direction,
        phase=phase,
        job_id=f'{item.item_id}_{item.item_fingerprint[:12]}',
        fingerprint=plan_fingerprint,
        phase_key=_item_phase_key(item.item_id),
        generation=generation,
        fingerprint_version=item.item_plan_fingerprint.fingerprint_version,
        component_digests=item.item_plan_fingerprint.short_component_digests,
        metadata=meta,
    )


def _save_plan_checkpoint(
    store: TaskStateCheckpointStore,
    plan_fingerprint: str,
    phase: RecoveryPhase,
    *,
    item_count: int,
    on_item_failure: str,
    dry_run: bool,
    fingerprint_version: int | None = None,
    generation: int = 0,
    deferred_item_index: int | None = None,
    deferred_item_id: str | None = None,
) -> None:
    meta: dict[str, CheckpointPrimitive] = {
        'item_count': item_count,
        'on_item_failure': on_item_failure,
        'dry_run': dry_run,
    }
    if deferred_item_index is not None:
        meta['deferred_item_index'] = deferred_item_index
    if deferred_item_id is not None:
        meta['deferred_item_id'] = deferred_item_id
    store.save(
        JobCheckpoint(
            backend=_CHECKPOINT_BACKEND,
            operation='plan',
            phase=phase,
            job_id=f'plan_{plan_fingerprint[:16]}',
            fingerprint=plan_fingerprint,
            phase_key=_PLAN_PHASE_KEY,
            generation=generation,
            fingerprint_version=fingerprint_version,
            metadata=meta,
        )
    )


def _restore_completed_result(
    item: _PreparedItem,
    checkpoint: JobCheckpoint,
) -> dict[str, Any]:
    meta = checkpoint.metadata
    status = str(meta.get('status') or 'success')
    duration = _as_optional_float(meta.get('duration_seconds')) or 0.0
    rows_loaded = _as_optional_int(meta.get('rows_loaded'))
    summary, reason = _decode_summary_metadata(status, meta)
    res = _base_item_result(
        item.index,
        item.item_id,
        item.direction,
        str(meta.get('item_task_id') or item.op.task_id),
        str(meta.get('destination') or item.destination),
        status,
        duration,
        dry_run=bool(meta.get('dry_run', item.dry_run)),
        rows_loaded=rows_loaded,
    )
    res['summary'] = summary
    res['result'] = _decode_result_metadata(meta)
    raw_err = meta.get('error')
    res['error'] = raw_err if isinstance(raw_err, str) else None
    if status == 'skipped' and reason is not None:
        res['reason'] = reason
    return res


def _compare_item_checkpoint(
    item: _PreparedItem,
    prior: JobCheckpoint,
) -> PlanComparison:
    raw_item_fp = prior.metadata.get('item_fingerprint')
    prior_item_fp = raw_item_fp if isinstance(raw_item_fp, str) else ''
    return compare_plan_fingerprints(
        prior_item_fp,
        item.item_plan_fingerprint,
        expected_version=prior.fingerprint_version,
        expected_component_digests=prior.component_digests,
    )


def _diagnose_plan_mismatch(
    store: TaskStateCheckpointStore,
    prior_plan: JobCheckpoint,
    plan_fp: ExecutionPlanFingerprint,
    prepared: Sequence[_PreparedItem],
) -> PlanComparison:
    """Diagnose changed plan components between stored and runtime state.

    Changing auto-derived ``item_id`` inputs (such as ``postgres_conn_id``
    without an explicit ``item_id``) or crashing before item checkpoints exist
    attributes the mismatch to ``PlanComponent.ARTIFACTS``; changing
    ``item_id`` changes all 7 batch component digests.
    """
    base = compare_checkpoint_plan(prior_plan, plan_fp)
    if base.version_mismatch:
        return base
    changed: set[PlanComponent] = set(base.changed_components)
    diffs_by_comp: dict[PlanComponent, ComponentDiff] = {
        diff.component: diff for diff in base.component_diffs
    }
    if prior_plan.metadata.get('item_count') != len(prepared):
        changed.add(PlanComponent.ARTIFACTS)
    for item in prepared:
        prior_item = store.load(_item_phase_key(item.item_id))
        if prior_item is None:
            changed.add(PlanComponent.ARTIFACTS)
            continue
        if prior_item.metadata.get('index') != item.index:
            changed.add(PlanComponent.ARTIFACTS)
        item_comp = _compare_item_checkpoint(item, prior_item)
        for diff in item_comp.component_diffs:
            changed.add(diff.component)
            diffs_by_comp.setdefault(diff.component, diff)
    sorted_changed = tuple(sorted(changed, key=lambda comp: comp.value))
    sorted_diffs = tuple(
        diffs_by_comp[comp] for comp in sorted_changed if comp in diffs_by_comp
    )
    reason = (
        f'plan_components_changed: {", ".join(comp.value for comp in sorted_changed)}'
        if sorted_changed
        else base.reason
    )
    return PlanComparison(
        matched=False,
        expected_digest=base.expected_digest,
        actual_digest=base.actual_digest,
        expected_version=base.expected_version,
        actual_version=base.actual_version,
        version_mismatch=False,
        changed_components=sorted_changed,
        component_diffs=sorted_diffs,
        reason=reason,
    )


def _verify_item_checkpoint(
    item: _PreparedItem,
    prior: JobCheckpoint,
    plan_fp: ExecutionPlanFingerprint,
) -> None:
    plan_comp = compare_plan_fingerprints(
        prior.fingerprint,
        plan_fp,
        expected_version=prior.fingerprint_version,
    )
    item_comp = _compare_item_checkpoint(item, prior)
    if not plan_comp.matched or not item_comp.matched:
        comparison = item_comp if not item_comp.matched else plan_comp
        raise CheckpointPlanMismatchError(
            f'Checkpoint mismatch for item {item.index} ({item.item_id!r}); '
            f'{comparison.explain()}',
            comparison=comparison,
            changed_components=comparison.changed_components,
        )


def _extract_scalar_identity(context: Mapping[str, Any]) -> dict[str, object]:
    sources: list[object] = [
        context,
        context.get('ti') or context.get('task_instance'),
        context.get('dag'),
        context.get('dag_run'),
    ]
    extracted: dict[str, object] = {}
    for key in _IDENTITY_SCALAR_KEYS:
        for src in sources:
            val = src.get(key) if isinstance(src, Mapping) else getattr(src, key, None)
            if val is None:
                continue
            if isinstance(val, (str, int, bool)) or (
                isinstance(val, float) and math.isfinite(val)
            ):
                extracted[key] = val
                break
    return extracted


def _build_worker_context(context: Context) -> Mapping[str, Any]:
    if not isinstance(context, Mapping):
        return types.MappingProxyType({})
    safe: dict[str, Any] = {
        k: v for k, v in context.items() if k not in _COORDINATOR_ONLY_CONTEXT_KEYS
    }
    for key, val in _extract_scalar_identity(context).items():
        safe.setdefault(key, val)
    return types.MappingProxyType(safe)


def _extract_child_summary(op: BaseOperator) -> dict[str, Any] | None:
    raw_summary = getattr(op, 'last_summary', None)
    to_dict = getattr(raw_summary, 'to_dict', None)
    if callable(to_dict):
        rendered = to_dict()
        return dict(rendered) if isinstance(rendered, Mapping) else None
    return None


def _run_worker_item(
    item: _PreparedItem,
    worker_context: Mapping[str, Any],
    active_ops: dict[int, BaseOperator],
    ops_lock: threading.RLock,
    cancel_event: threading.Event,
) -> _WorkerOutcome:
    t0 = time.monotonic()
    with ops_lock:
        active_ops[item.index] = item.op
    try:
        if cancel_event.is_set():
            return _WorkerOutcome(
                index=item.index,
                status='cancelled',
                duration=0.0,
                summary=None,
                result=None,
                error=None,
                reason=None,
                exc=None,
            )
        exec_result = item.op.execute(cast('Any', worker_context))
    except TaskDeferred as exc:
        return _WorkerOutcome(
            index=item.index,
            status='deferred',
            duration=round(time.monotonic() - t0, 4),
            summary=None,
            result=None,
            error=None,
            reason=None,
            exc=exc,
        )
    except AirflowSkipException as exc:
        reason = str(exc).strip() or 'Transfer item skipped'
        return _WorkerOutcome(
            index=item.index,
            status='skipped',
            duration=round(time.monotonic() - t0, 4),
            summary={'reason': reason},
            result=None,
            error=None,
            reason=reason,
            exc=None,
        )
    except Exception as exc:  # noqa: BLE001
        return _WorkerOutcome(
            index=item.index,
            status='failed',
            duration=round(time.monotonic() - t0, 4),
            summary=None,
            result=None,
            error=str(exc),
            reason=None,
            exc=exc,
        )
    else:
        return _WorkerOutcome(
            index=item.index,
            status='success',
            duration=round(time.monotonic() - t0, 4),
            summary=_extract_child_summary(item.op),
            result=exec_result,
            error=None,
            reason=None,
            exc=None,
            schemas=_extract_child_schemas(item.op),
        )
    finally:
        with ops_lock:
            active_ops.pop(item.index, None)


def _push_failure_results_xcom(
    context: Context,
    results: list[dict[str, Any]],
) -> None:
    if not isinstance(context, Mapping):
        return
    ti = context.get('ti') or context.get('task_instance')
    xcom_push = getattr(ti, 'xcom_push', None)
    if callable(xcom_push):
        xcom_push(key='multi_transfer_results', value=results)


def _validate_resume_payload(
    raw: Mapping[str, Any] | None,
) -> tuple[str, int, str, str, dict[str, Any], str | None]:
    if not isinstance(raw, Mapping):
        raise MultiTransferCheckpointError(
            'execute_complete requires a valid multi_transfer_resume mapping'
        )
    plan_fp = raw.get('plan_fingerprint')
    item_index = raw.get('item_index')
    item_id = raw.get('item_id')
    method_name = raw.get('child_method_name')
    if (
        not isinstance(plan_fp, str)
        or not plan_fp
        or isinstance(item_index, bool)
        or not isinstance(item_index, int)
        or not isinstance(item_id, str)
        or not item_id
        or not isinstance(method_name, str)
        or not method_name
    ):
        raise MultiTransferCheckpointError(
            'Invalid multi_transfer_resume payload; missing required fields'
        )
    child_kwargs_raw = raw.get('child_kwargs')
    child_kwargs = (
        dict(child_kwargs_raw) if isinstance(child_kwargs_raw, Mapping) else {}
    )
    raw_temp = raw.get('gcs_temp_path')
    temp_path = raw_temp if isinstance(raw_temp, str) and raw_temp else None
    return plan_fp, item_index, item_id, method_name, child_kwargs, temp_path


def _call_child_complete(
    op: BaseOperator,
    method_name: str,
    context: Context,
    event: dict[str, Any] | None,
    child_kwargs: dict[str, Any],
) -> object:
    child_method = getattr(op, method_name, None)
    if not callable(child_method):
        raise MultiTransferCheckpointError(
            f'Child operator {op.task_id!r} has no callable method {method_name!r}'
        )
    params = inspect.signature(child_method).parameters
    event_param = params.get('event')
    if (
        event_param is not None
        and event_param.kind == inspect.Parameter.POSITIONAL_ONLY
    ):
        return child_method(context, event, **child_kwargs)
    has_var_kwargs = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
    )
    if event_param is not None or has_var_kwargs:
        return child_method(context, event=event, **child_kwargs)
    return child_method(context, event, **child_kwargs)


def _format_item_log_suffix(rows_loaded: int | None) -> str:
    return f' (rows_loaded={rows_loaded})' if rows_loaded is not None else ''


def _make_deferred_concurrency_error(item: _PreparedItem) -> RuntimeError:
    return RuntimeError(
        f'Deferred transfer encountered at item {item.index} ({item.destination}) '
        'while max_workers > 1; use max_workers=1 or disable deferrable'
    )


def _outcome_to_result(item: _PreparedItem, outcome: _WorkerOutcome) -> dict[str, Any]:
    rows_loaded = _extract_rows_loaded(outcome.summary)
    res = _base_item_result(
        item.index,
        item.item_id,
        item.direction,
        item.op.task_id,
        item.destination,
        outcome.status,
        outcome.duration,
        dry_run=item.dry_run,
        rows_loaded=rows_loaded,
    )
    res['summary'] = outcome.summary
    res['result'] = outcome.result
    res['error'] = outcome.error
    if outcome.status == 'skipped' and outcome.reason is not None:
        res['reason'] = outcome.reason
    return res


class MultiTransferOperator(BaseOperator):
    """Execute a batch of heterogeneous transfers in a single Airflow task."""

    template_fields: Collection[str] = ()
    ui_color = '#2b5b84'

    def __init__(
        self,
        transfers: Sequence[Mapping[str, Any]],
        on_item_failure: Literal['fail_fast', 'continue'] = 'fail_fast',
        dry_run: bool = False,
        emit_asset: bool = True,
        max_workers: int = 1,
        durable: bool = True,
        non_idempotent_retry_policy: Literal['fail', 'replay', 'skip'] = 'fail',
        publish_item_xcom: bool = False,
        fail_on_item_failure: bool = True,
        **shared_defaults: object,
    ) -> None:
        items, explicit_item_ids = _validate_transfers_arg(
            transfers,
            on_item_failure,
            max_workers,
            non_idempotent_retry_policy,
        )
        op_kw, transfer_defaults = split_operator_kwargs(shared_defaults)
        _validate_shared_defaults(transfer_defaults, items)
        if max_workers > 1 and bool(transfer_defaults.get('deferrable')):
            raise ValueError(_DEFERRABLE_CONCURRENCY_MSG)
        user_supplied_outlets = 'outlets' in op_kw
        super().__init__(**op_kw)

        self.transfers = [dict(item) for item in items]
        self.on_item_failure: Literal['fail_fast', 'continue'] = on_item_failure
        self.is_dry_run = dry_run
        self.emit_asset = emit_asset
        self.max_workers = max_workers
        self.durable = durable
        self.non_idempotent_retry_policy: Literal['fail', 'replay', 'skip'] = (
            non_idempotent_retry_policy
        )
        self.publish_item_xcom = publish_item_xcom
        self.fail_on_item_failure = fail_on_item_failure
        self.shared_defaults = dict(transfer_defaults)
        self.last_results: list[dict[str, Any]] = []
        self._explicit_temp_indices: set[int] = set()
        self._explicit_item_ids: dict[int, str] = explicit_item_ids
        self._active_cancel_event: threading.Event | None = None
        self._active_ops_lock: threading.RLock | None = None
        self._active_ops: dict[int, BaseOperator] | None = None
        self._openlineage_schema_map: dict[str, dict[str, str]] = {}
        self._item_outlets: dict[int, tuple[Asset, ...]] = {}

        resolved, inlets, outlets = self._prepare_items(items, transfer_defaults)
        self._resolved_items = resolved
        if emit_asset:
            if not self.inlets:
                self.inlets = _dedup_assets(inlets)
            if not self.outlets:
                self.outlets = _dedup_assets(outlets)
        self.inlets = _strip_transient_assets(self.inlets)
        self.outlets = _strip_transient_assets(self.outlets)
        init_auto_outlets(
            self,
            tuple(a for a in (self.outlets or ()) if isinstance(a, Asset)),
            user_supplied=user_supplied_outlets or not emit_asset,
        )

    def _prepare_items(
        self,
        items: Sequence[Mapping[str, object]],
        transfer_defaults: Mapping[str, object],
    ) -> tuple[list[tuple[str, dict[str, Any], str]], list[Asset], list[Asset]]:
        seen_dests: set[tuple[str, ...]] = set()
        seen_temp_paths: set[str] = set()
        seen_gcs_writes: dict[tuple[str, str], tuple[int, str]] = {}
        resolved: list[tuple[str, dict[str, Any], str]] = []
        inlets: list[Asset] = []
        outlets: list[Asset] = []

        for idx, raw_item in enumerate(items):
            if self.max_workers > 1 and bool(raw_item.get('deferrable')):
                raise ValueError(_DEFERRABLE_CONCURRENCY_MSG)
            direction = str(raw_item['direction'])
            cfg = _build_item_config(idx, direction, raw_item, transfer_defaults)
            is_explicit_temp = _apply_temp_path(
                idx, self.task_id, direction, cfg, seen_temp_paths
            )
            if is_explicit_temp:
                self._explicit_temp_indices.add(idx)
            dest_info = _resolve_destination(direction, cfg)
            dest_label = dest_info[1] if dest_info is not None else ''
            if dest_info is not None:
                dest_key = dest_info[0]
                if dest_key in seen_dests:
                    raise ValueError(
                        f'Duplicate destination {dest_label!r} at item {idx}'
                    )
                seen_dests.add(dest_key)
            _register_gcs_write_paths(
                idx,
                _config_gcs_write_paths(
                    direction, cfg, is_explicit_temp=is_explicit_temp
                ),
                seen_gcs_writes,
            )
            _warn_if_non_idempotent(idx, direction, cfg, dest_label)
            op = _instantiate_item_operator(idx, self.task_id, direction, cfg)
            if self.max_workers > 1 and _is_op_deferrable(op):
                raise ValueError(_DEFERRABLE_CONCURRENCY_MSG)
            inlets.extend(op.inlets or ())
            outlets.extend(op.outlets or ())
            self._item_outlets[idx] = tuple(_dedup_assets(op.outlets or ()))
            if self.emit_asset:
                self._openlineage_schema_map.update(_extract_child_schemas(op))
            resolved.append((direction, cfg, dest_label))

        return resolved, inlets, outlets

    def _publish_item_result_xcom(
        self,
        context: Context,
        item: _PreparedItem,
        res: Mapping[str, Any],
        *,
        from_checkpoint: bool = False,
        state: _RunState | None = None,
    ) -> None:
        if not self.publish_item_xcom:
            return
        payload = _build_item_xcom_payload(res, from_checkpoint=from_checkpoint)
        _push_item_status_xcom(context, item.item_id, payload)
        if state is not None:
            state.published_indices.add(item.index)

    def _publish_resolved_xcoms(
        self,
        context: Context,
        prepared: Sequence[_PreparedItem],
        results_by_index: Mapping[int, dict[str, Any]],
        state: _RunState,
    ) -> None:
        if not self.publish_item_xcom:
            return
        for item in prepared:
            res = results_by_index.get(item.index)
            if res is not None:
                self._publish_item_result_xcom(
                    context,
                    item,
                    res,
                    from_checkpoint=True,
                    state=state,
                )

    def _publish_cancelled_items(
        self,
        context: Context,
        prepared: Sequence[_PreparedItem],
        state: _RunState,
        reason: str,
    ) -> None:
        if not self.publish_item_xcom:
            return
        for item in prepared:
            if (
                item.index in state.results_by_index
                or item.index in state.published_indices
            ):
                continue
            res = _base_item_result(
                item.index,
                item.item_id,
                item.direction,
                item.op.task_id,
                item.destination,
                'cancelled',
                0.0,
                dry_run=item.dry_run,
            )
            res['reason'] = reason
            res['not_started'] = item.index not in state.started_indices
            payload = _build_item_xcom_payload(res)
            with contextlib.suppress(Exception):
                _push_item_status_xcom(context, item.item_id, payload)
            state.published_indices.add(item.index)

    def _publish_cancelled_unfinished(
        self,
        context: Context,
        to_run: Sequence[_PreparedItem],
        state: _RunState,
        exc: BaseException | None = None,
    ) -> None:
        self._publish_cancelled_items(
            context, list(to_run), state, self._cancellation_reason(exc)
        )

    def _finish_concurrent_fatal(
        self,
        context: Context,
        to_run: Sequence[_PreparedItem],
        state: _RunState,
        first_error: BaseException | None,
        cancel_event: threading.Event,
    ) -> BaseException | None:
        fatal = first_error
        if fatal is None and cancel_event.is_set():
            fatal = AirflowException(
                'MultiTransferOperator cancelled before all items completed'
            )
        if fatal is not None:
            self._publish_cancelled_unfinished(context, to_run, state, fatal)
        return fatal

    def _cancellation_reason(self, exc: BaseException | None = None) -> str:
        if exc is not None and not isinstance(exc, Exception):
            return 'producer cancelled before item completed'
        if exc is not None and 'cancelled' in str(exc).lower():
            return 'producer cancelled before item completed'
        if self.on_item_failure == 'fail_fast':
            return 'aborted after fail_fast item failure'
        return 'producer cancelled before item completed'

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

    def _prepare_runtime_items(self, context: Context) -> list[_PreparedItem]:
        ctx_map: Mapping[str, Any] = context if isinstance(context, Mapping) else {}
        seen_dests: set[tuple[str, ...]] = set()
        seen_temp_paths: set[str] = set()
        seen_gcs_writes: dict[tuple[str, str], tuple[int, str]] = {}
        prepared: list[_PreparedItem] = []
        op_dag_id = getattr(self, 'dag_id', None)

        for idx, (direction, cfg, fallback_dest) in enumerate(self._resolved_items):
            run_cfg = dict(cfg)
            effective_dry_run = bool(self.is_dry_run or cfg.get('dry_run', False))
            run_cfg['dry_run'] = effective_dry_run
            isolated_temp = (
                direction in _STAGING_DIRECTIONS
                and idx not in self._explicit_temp_indices
            )
            if isolated_temp:
                fmt = _item_export_format(direction, run_cfg)
                run_cfg['gcs_temp_path'] = cmn.build_attempt_temp_path(
                    'temp/multi_transfer',
                    op_dag_id,
                    self.task_id,
                    ctx_map,
                    fmt,
                    item_index=idx,
                )
            op = _instantiate_item_operator(idx, self.task_id, direction, run_cfg)
            if isolated_temp and isinstance(op, BigQueryToPostgresOperator):
                op._temp_path_isolated = True
            op.render_template_fields(context)
            item_outlets = tuple(_dedup_assets(op.outlets or ()))
            if self.max_workers > 1:
                render_hints = getattr(op, '_render_hints', None)
                if isinstance(render_hints, dict):
                    cast('Any', op)._render_hints = _extract_scalar_identity(ctx_map)
            if self.max_workers > 1 and _is_op_deferrable(op):
                raise ValueError(_DEFERRABLE_CONCURRENCY_MSG)
            dest_key, dest_label = _validate_rendered_item(
                idx,
                direction,
                op,
                fallback_dest,
                seen_dests,
                seen_temp_paths,
                seen_gcs_writes,
            )
            explicit_id = self._explicit_item_ids.get(idx)
            item_id = _resolve_item_id(idx, direction, explicit_id, dest_key)
            item_plan_fp = _compute_item_plan_fingerprint(
                idx,
                direction,
                explicit_id,
                dest_key,
                op,
                effective_dry_run=effective_dry_run,
                isolated_temp=isolated_temp,
            )
            prepared.append(
                _PreparedItem(
                    index=idx,
                    item_id=item_id,
                    item_fingerprint=item_plan_fp.digest,
                    item_plan_fingerprint=item_plan_fp,
                    direction=direction,
                    op=op,
                    destination=dest_label,
                    dry_run=effective_dry_run,
                    idempotent=_is_rendered_item_idempotent(direction, op),
                    isolated_temp=isolated_temp,
                    outlets=item_outlets,
                )
            )
        return prepared

    def _init_checkpoint_store(
        self,
        context: Context,
        plan_fp: ExecutionPlanFingerprint,
        prepared: Sequence[_PreparedItem],
    ) -> tuple[TaskStateCheckpointStore, int]:
        ctx_map: Mapping[str, Any] = context if isinstance(context, Mapping) else {}
        prefix = _build_checkpoint_prefix(self.task_id, ctx_map)
        store = TaskStateCheckpointStore(
            ctx_map,
            durable=self.durable,
            prefix=prefix,
        )
        prior_plan = store.load(_PLAN_PHASE_KEY)
        if (
            prior_plan is not None
            and not compare_checkpoint_plan(prior_plan, plan_fp).matched
        ):
            comparison = _diagnose_plan_mismatch(store, prior_plan, plan_fp, prepared)
            raise CheckpointPlanMismatchError(
                'Stored multi-transfer plan checkpoint does not match current items; '
                f'{comparison.explain()}',
                comparison=comparison,
                changed_components=comparison.changed_components,
            )
        next_gen = prior_plan.generation + 1 if prior_plan is not None else 0
        return store, next_gen

    def _handle_ambiguous_item(
        self,
        item: _PreparedItem,
        prior: JobCheckpoint,
        store: TaskStateCheckpointStore,
        plan_fingerprint: str,
        results_by_index: dict[int, dict[str, Any]],
    ) -> bool:
        """Handle ambiguous non-idempotent retry; return True if item should run."""
        policy = self.non_idempotent_retry_policy
        if policy == 'fail':
            raise AmbiguousNonIdempotentRetryError(
                f'Ambiguous retry for non-idempotent item {item.index} '
                f'(item_id={item.item_id!r}, destination={item.destination!r}, '
                f'prior_phase={prior.phase!r}); set '
                "non_idempotent_retry_policy='replay' to re-run or 'skip' to skip"
            )
        if policy == 'skip':
            reason = (
                f'Skipped ambiguous non-idempotent retry (prior phase: {prior.phase})'
            )
            self.log.warning(
                'Item %d (%s) -> %s skipped: %s',
                item.index,
                item.direction,
                item.destination,
                reason,
            )
            res = _base_item_result(
                item.index,
                item.item_id,
                item.direction,
                item.op.task_id,
                item.destination,
                'skipped',
                0.0,
                dry_run=item.dry_run,
            )
            res['summary'] = {'reason': reason}
            res['reason'] = reason
            store.save(
                _build_item_checkpoint(
                    item,
                    plan_fingerprint,
                    'completed',
                    prior.generation + 1,
                    result_dict=res,
                )
            )
            results_by_index[item.index] = res
            return False
        self.log.warning(
            'REPLAYING non-idempotent item %d (item_id=%r, destination=%r) '
            'after ambiguous prior phase %r; duplicates may occur.',
            item.index,
            item.item_id,
            item.destination,
            prior.phase,
        )
        return True

    def _resolve_items_for_run(
        self,
        prepared: Sequence[_PreparedItem],
        store: TaskStateCheckpointStore,
        plan_fp: ExecutionPlanFingerprint,
    ) -> tuple[list[_PreparedItem], dict[int, dict[str, Any]], dict[int, int], int]:
        to_run: list[_PreparedItem] = []
        results_by_index: dict[int, dict[str, Any]] = {}
        generations: dict[int, int] = {}
        resumed = 0

        for item in prepared:
            prior = store.load(_item_phase_key(item.item_id))
            if prior is None:
                generations[item.index] = 0
                to_run.append(item)
                continue
            _verify_item_checkpoint(item, prior, plan_fp)
            if prior.phase == 'completed':
                results_by_index[item.index] = _restore_completed_result(item, prior)
                generations[item.index] = prior.generation
                resumed += 1
                self.log.info(
                    'Item %d (%s) -> %s restored from checkpoint',
                    item.index,
                    item.direction,
                    item.destination,
                )
                continue
            if prior.phase in _AMBIGUOUS_PHASES and not item.idempotent:
                should_run = self._handle_ambiguous_item(
                    item,
                    prior,
                    store,
                    plan_fp.digest,
                    results_by_index,
                )
                if not should_run:
                    generations[item.index] = prior.generation + 1
                    continue
            generations[item.index] = prior.generation + 1
            to_run.append(item)

        return to_run, results_by_index, generations, resumed

    def _defer_item(
        self,
        item: _PreparedItem,
        deferred_exc: TaskDeferred,
        state: _RunState,
        plan_gen: int,
        item_count: int,
    ) -> None:
        saved_temp: str | None = None
        if item.direction in _STAGING_DIRECTIONS:
            raw_temp = str(getattr(item.op, 'gcs_temp_path', '') or '')
            saved_temp = raw_temp or None
        state.store.save(
            _build_item_checkpoint(
                item,
                state.plan_fingerprint,
                'deferred',
                state.generations.get(item.index, 0),
                deferred_method_name=deferred_exc.method_name,
                deferred_gcs_temp_path=saved_temp,
            )
        )
        _save_plan_checkpoint(
            state.store,
            state.plan_fingerprint,
            'deferred',
            item_count=item_count,
            on_item_failure=self.on_item_failure,
            dry_run=self.is_dry_run,
            fingerprint_version=state.fingerprint_version,
            generation=plan_gen,
            deferred_item_index=item.index,
            deferred_item_id=item.item_id,
        )
        self.last_results = [
            state.results_by_index[idx] for idx in sorted(state.results_by_index)
        ]
        self.defer(
            trigger=deferred_exc.trigger,
            method_name='execute_complete',
            kwargs={
                'multi_transfer_resume': {
                    'plan_fingerprint': state.plan_fingerprint,
                    'item_index': item.index,
                    'item_id': item.item_id,
                    'child_method_name': deferred_exc.method_name,
                    'child_kwargs': dict(deferred_exc.kwargs or {}),
                    'gcs_temp_path': saved_temp,
                }
            },
            timeout=deferred_exc.timeout,
        )

    def _record_item_outcome(
        self,
        item: _PreparedItem,
        outcome: _WorkerOutcome,
        state: _RunState,
        context: Context,
    ) -> dict[str, Any] | None:
        gen = state.generations.get(item.index, 0)
        if outcome.status == 'deferred':
            state.store.save(
                _build_item_checkpoint(
                    item,
                    state.plan_fingerprint,
                    'deferred',
                    gen,
                )
            )
            return None
        if outcome.status == 'failed':
            err_text = outcome.error or ''
            res = _outcome_to_result(item, outcome)
            try:
                state.store.save(
                    _build_item_checkpoint(
                        item,
                        state.plan_fingerprint,
                        'failed',
                        gen,
                        result_dict=res,
                    )
                )
            except ValueError:
                fallback_error = 'Transfer item failed (error message redacted)'
                res = {
                    **res,
                    'error': fallback_error,
                    'summary': None,
                    'result': None,
                }
                state.store.save(
                    _build_item_checkpoint(
                        item,
                        state.plan_fingerprint,
                        'failed',
                        gen,
                        error_text=fallback_error,
                    )
                )
            self.log.error(
                'Item %d (%s) -> %s failed in %.2fs: %s',
                item.index,
                item.direction,
                item.destination,
                outcome.duration,
                err_text,
                exc_info=outcome.exc,
            )
            self._publish_item_result_xcom(context, item, res, state=state)
            if self.on_item_failure == 'fail_fast':
                return None
            state.results_by_index[item.index] = res
            return res
        res = _outcome_to_result(item, outcome)
        xcom_res = res
        try:
            state.store.save(
                _build_item_checkpoint(
                    item,
                    state.plan_fingerprint,
                    'completed',
                    gen,
                    result_dict=res,
                )
            )
        except ValueError:
            safe_res = _base_item_result(
                item.index,
                item.item_id,
                item.direction,
                item.op.task_id,
                item.destination,
                outcome.status,
                outcome.duration,
                dry_run=item.dry_run,
                rows_loaded=_extract_rows_loaded(outcome.summary),
            )
            state.store.save(
                _build_item_checkpoint(
                    item,
                    state.plan_fingerprint,
                    'completed',
                    gen,
                    result_dict=safe_res,
                )
            )
            xcom_res = safe_res
        state.results_by_index[item.index] = res
        if self.emit_asset and outcome.schemas:
            self._openlineage_schema_map.update(outcome.schemas)
        self._publish_item_result_xcom(context, item, xcom_res, state=state)
        if outcome.status == 'skipped':
            self.log.info(
                'Item %d (%s) -> %s skipped in %.2fs: %s',
                item.index,
                item.direction,
                item.destination,
                outcome.duration,
                outcome.reason or '',
            )
        else:
            self.log.info(
                'Item %d (%s) -> %s succeeded in %.2fs%s',
                item.index,
                item.direction,
                item.destination,
                outcome.duration,
                _format_item_log_suffix(res['rows_loaded']),
            )
        return res

    def _run_sequential_item(
        self,
        item: _PreparedItem,
        context: Context,
        state: _RunState,
        plan_gen: int,
        item_count: int,
        active_ops: dict[int, BaseOperator],
        ops_lock: threading.RLock,
        cancel_event: threading.Event,
    ) -> bool:
        state.store.save(
            _build_item_checkpoint(
                item,
                state.plan_fingerprint,
                'preparing',
                state.generations.get(item.index, 0),
            )
        )
        state.started_indices.add(item.index)
        t0 = time.monotonic()
        with ops_lock:
            active_ops[item.index] = item.op
        try:
            if cancel_event.is_set():
                if state.generations.get(item.index, 0) == 0:
                    state.store.delete(_item_phase_key(item.item_id))
                return False
            exec_result = item.op.execute(_strip_outlet_events(context))
        except TaskDeferred as deferred_exc:
            self._defer_item(item, deferred_exc, state, plan_gen, item_count)
            raise
        except AirflowSkipException as exc:
            reason = str(exc).strip() or 'Transfer item skipped'
            outcome = _WorkerOutcome(
                item.index,
                'skipped',
                round(time.monotonic() - t0, 4),
                {'reason': reason},
                None,
                None,
                reason,
                None,
            )
            self._record_item_outcome(item, outcome, state, context)
        except Exception as exc:
            outcome = _WorkerOutcome(
                item.index,
                'failed',
                round(time.monotonic() - t0, 4),
                None,
                None,
                str(exc),
                None,
                exc,
            )
            self._record_item_outcome(item, outcome, state, context)
            if self.on_item_failure == 'fail_fast':
                raise
        else:
            outcome = _WorkerOutcome(
                item.index,
                'success',
                round(time.monotonic() - t0, 4),
                _extract_child_summary(item.op),
                exec_result,
                None,
                None,
                None,
                _extract_child_schemas(item.op),
            )
            self._record_item_outcome(item, outcome, state, context)
        finally:
            with ops_lock:
                active_ops.pop(item.index, None)
        return True

    def _cancel_active_ops(self) -> None:
        lock = getattr(self, '_active_ops_lock', None)
        active_ops = getattr(self, '_active_ops', None)
        if lock is None or active_ops is None:
            return
        with lock:
            ops_snapshot = list(active_ops.values())
        for op in ops_snapshot:
            on_kill = getattr(op, 'on_kill', None)
            if not callable(on_kill):
                continue
            try:
                on_kill()
            except Exception as exc:  # noqa: BLE001
                _logger.warning(
                    'Failed to call on_kill on child operator %r: %s',
                    getattr(op, 'task_id', '<unknown>'),
                    exc,
                )

    def on_kill(self) -> None:
        """Signal cooperative cancellation and propagate on_kill to active children."""
        cancel_event = getattr(self, '_active_cancel_event', None)
        if cancel_event is not None:
            cancel_event.set()
        self._cancel_active_ops()

    def _process_finished_futures(
        self,
        done: set[Future[_WorkerOutcome]],
        in_flight: dict[Future[_WorkerOutcome], _PreparedItem],
        state: _RunState,
        first_error: BaseException | None,
        context: Context,
    ) -> tuple[bool, BaseException | None]:
        stop_scheduling = False
        for fut in sorted(done, key=lambda f: in_flight[f].index):
            item = in_flight.pop(fut)
            outcome = fut.result()
            if outcome.status == 'cancelled':
                stop_scheduling = True
                if state.generations.get(item.index, 0) == 0:
                    state.store.delete(_item_phase_key(item.item_id))
                continue
            self._record_item_outcome(item, outcome, state, context)
            if outcome.status == 'deferred':
                stop_scheduling = True
                if first_error is None:
                    first_error = _make_deferred_concurrency_error(item)
            elif outcome.status == 'failed' and self.on_item_failure == 'fail_fast':
                stop_scheduling = True
                if first_error is None and outcome.exc is not None:
                    first_error = outcome.exc
        return stop_scheduling, first_error

    def _run_concurrent(
        self,
        to_run: Sequence[_PreparedItem],
        context: Context,
        state: _RunState,
    ) -> BaseException | None:
        if not to_run:
            return None
        worker_context = _build_worker_context(context)
        cancel_event = threading.Event()
        ops_lock = threading.RLock()
        active_ops: dict[int, BaseOperator] = {}
        self._active_cancel_event = cancel_event
        self._active_ops_lock = ops_lock
        self._active_ops = active_ops

        pending = collections.deque(to_run)
        in_flight: dict[Future[_WorkerOutcome], _PreparedItem] = {}
        limit = min(self.max_workers, len(pending))
        stop_scheduling = False
        first_error: BaseException | None = None
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=limit)
        try:
            while pending or in_flight:
                while (
                    pending
                    and not stop_scheduling
                    and not cancel_event.is_set()
                    and len(in_flight) < limit
                ):
                    item = pending.popleft()
                    state.store.save(
                        _build_item_checkpoint(
                            item,
                            state.plan_fingerprint,
                            'preparing',
                            state.generations.get(item.index, 0),
                        )
                    )
                    state.started_indices.add(item.index)
                    fut = executor.submit(
                        _run_worker_item,
                        item,
                        worker_context,
                        active_ops,
                        ops_lock,
                        cancel_event,
                    )
                    in_flight[fut] = item
                if not in_flight:
                    break
                done, _ = concurrent.futures.wait(
                    list(in_flight),
                    timeout=_DRAIN_TIMEOUT_SECONDS,
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )
                if done:
                    stop_now, first_error = self._process_finished_futures(
                        done, in_flight, state, first_error, context
                    )
                    stop_scheduling = stop_scheduling or stop_now
                if cancel_event.is_set():
                    stop_scheduling = True
        except BaseException as exc:
            stop_scheduling = True
            cancel_event.set()
            self._cancel_active_ops()
            if in_flight:
                done, _ = concurrent.futures.wait(list(in_flight))
                self._process_finished_futures(
                    done, in_flight, state, first_error, context
                )
            self._publish_cancelled_unfinished(context, to_run, state, exc)
            raise
        finally:
            executor.shutdown(wait=True)
            self._active_cancel_event = None
            self._active_ops_lock = None
            self._active_ops = None

        return self._finish_concurrent_fatal(
            context, to_run, state, first_error, cancel_event
        )

    def _resolve_batch_item_partition_key(
        self,
        raw_idx: int,
        prepared_by_idx: Mapping[int, _PreparedItem],
        context: Context,
    ) -> AssetPartitionKeyInput:
        if raw_idx in prepared_by_idx:
            return cast(
                'AssetPartitionKeyInput',
                getattr(prepared_by_idx[raw_idx].op, 'asset_partition_key', None),
            )
        if not (0 <= raw_idx < len(self._resolved_items)):
            return None
        _direction, cfg, _fallback_dest = self._resolved_items[raw_idx]
        raw_pk = cast('AssetPartitionKeyInput', cfg.get('asset_partition_key'))
        return _resolve_operator_partition_key(self, raw_pk, context)

    def _publish_batch_asset_events(
        self,
        context: Context,
        results: Sequence[Mapping[str, Any]],
        prepared: Sequence[_PreparedItem] | None = None,
    ) -> None:
        if not self.emit_asset:
            return
        prepared_by_idx = {item.index: item for item in (prepared or ())}
        succeeded_uris: set[str] = set()
        for r in results:
            summary = (
                r.get('summary') if isinstance(r.get('summary'), Mapping) else None
            )
            is_dry = bool(r.get('dry_run')) or bool(
                summary is not None and summary.get('dry_run')
            )
            if r.get('status') != 'success' or is_dry:
                continue
            raw_idx = r.get('index')
            if not isinstance(raw_idx, int) or isinstance(raw_idx, bool):
                continue
            item_outlets = _dedup_assets([
                *self._item_outlets.get(raw_idx, ()),
                *(
                    prepared_by_idx[raw_idx].outlets
                    if raw_idx in prepared_by_idx
                    else ()
                ),
            ])
            succeeded_uris.update(asset.uri for asset in item_outlets)
            item_partition_key = self._resolve_batch_item_partition_key(
                raw_idx, prepared_by_idx, context
            )
            prefer_extracted = str(r.get('direction') or '') == 'postgres_to_gcs'
            if summary is not None:
                publish_write_metrics(
                    self,
                    context,
                    summary=summary,
                    target_assets=item_outlets,
                    dry_run=False,
                    metrics=WriteMetrics(
                        operation=(
                            None
                            if summary.get('operation_type')
                            else (str(r.get('direction') or '') or None)
                        ),
                        duration=(
                            None
                            if summary.get('duration_seconds') is not None
                            else _as_optional_float(r.get('duration_seconds'))
                        ),
                        prefer_extracted_rows=prefer_extracted,
                    ),
                    partition_key=item_partition_key,
                )
            else:
                publish_write_metrics(
                    self,
                    context,
                    summary=r,
                    target_assets=item_outlets,
                    dry_run=False,
                    metrics=WriteMetrics(
                        operation=str(r.get('direction') or '') or None,
                        prefer_extracted_rows=prefer_extracted,
                    ),
                    partition_key=item_partition_key,
                )
        if not succeeded_uris:
            suppress_auto_outlets(self)
            return
        candidates: list[Asset] = []
        for assets in self._item_outlets.values():
            candidates.extend(assets)
        for item in prepared or ():
            candidates.extend(item.outlets)
        unsucceeded_assets = _dedup_assets([
            asset for asset in candidates if asset.uri not in succeeded_uris
        ])
        if unsucceeded_assets:
            suppress_auto_outlets(self, unsucceeded_assets)

    def _finalize_run(
        self,
        context: Context,
        state: _RunState,
        plan_gen: int,
        item_count: int,
        started_at: float,
        prepared: Sequence[_PreparedItem] | None = None,
    ) -> list[dict[str, Any]]:
        results = [
            state.results_by_index[idx] for idx in sorted(state.results_by_index)
        ]
        self.last_results = results
        succeeded = sum(1 for r in results if r['status'] == 'success')
        skipped = sum(1 for r in results if r['status'] == 'skipped')
        failures = [r for r in results if r['status'] == 'failed']
        elapsed = time.monotonic() - started_at
        _save_plan_checkpoint(
            state.store,
            state.plan_fingerprint,
            'failed' if failures else 'completed',
            item_count=item_count,
            on_item_failure=self.on_item_failure,
            dry_run=self.is_dry_run,
            fingerprint_version=state.fingerprint_version,
            generation=plan_gen + 1,
        )
        self.log.info(
            'MultiTransferOperator summary: succeeded=%d skipped=%d failed=%d '
            'resumed=%d elapsed=%.2fs',
            succeeded,
            skipped,
            len(failures),
            state.resumed_count,
            elapsed,
        )
        if failures:
            if self.on_item_failure == 'continue':
                _push_failure_results_xcom(context, results)
            if self.on_item_failure == 'fail_fast' or self.fail_on_item_failure:
                details = '; '.join(
                    f'item {r["index"]} ({r["destination"]}): {r["error"]}'
                    for r in failures
                )
                raise RuntimeError(
                    f'{len(failures)}/{len(results)} transfer(s) failed: {details}'
                )
        self._publish_batch_asset_events(context, results, prepared)
        return results

    def _finalize_failure(
        self,
        state: _RunState,
        plan_gen: int,
        item_count: int,
        started_at: float,
    ) -> None:
        results = [
            state.results_by_index[idx] for idx in sorted(state.results_by_index)
        ]
        self.last_results = results
        _save_plan_checkpoint(
            state.store,
            state.plan_fingerprint,
            'failed',
            item_count=item_count,
            on_item_failure=self.on_item_failure,
            dry_run=self.is_dry_run,
            fingerprint_version=state.fingerprint_version,
            generation=plan_gen + 1,
        )
        succeeded = sum(1 for r in results if r['status'] == 'success')
        skipped = sum(1 for r in results if r['status'] == 'skipped')
        failed_count = max(1, sum(1 for r in results if r['status'] == 'failed'))
        self.log.info(
            'MultiTransferOperator summary: succeeded=%d skipped=%d failed=%d '
            'resumed=%d elapsed=%.2fs',
            succeeded,
            skipped,
            failed_count,
            state.resumed_count,
            time.monotonic() - started_at,
        )

    def _run_sequential_batch(
        self,
        to_run: Sequence[_PreparedItem],
        context: Context,
        state: _RunState,
        plan_gen: int,
        item_count: int,
    ) -> BaseException | None:
        cancel_event = threading.Event()
        ops_lock = threading.RLock()
        active_ops: dict[int, BaseOperator] = {}
        self._active_cancel_event = cancel_event
        self._active_ops_lock = ops_lock
        self._active_ops = active_ops
        fatal: BaseException | None = None
        try:
            for item in to_run:
                if cancel_event.is_set():
                    fatal = AirflowException(
                        'MultiTransferOperator cancelled before all items completed'
                    )
                    break
                executed = self._run_sequential_item(
                    item,
                    context,
                    state,
                    plan_gen,
                    item_count,
                    active_ops,
                    ops_lock,
                    cancel_event,
                )
                if not executed:
                    fatal = AirflowException(
                        'MultiTransferOperator cancelled before all items completed'
                    )
                    break
        except TaskDeferred:
            raise
        except BaseException as exc:
            self._publish_cancelled_unfinished(context, to_run, state, exc)
            raise
        finally:
            self._active_cancel_event = None
            self._active_ops_lock = None
            self._active_ops = None
        if fatal is not None:
            self._publish_cancelled_unfinished(context, to_run, state, fatal)
        return fatal

    def _execute_item_batch(
        self,
        to_run: Sequence[_PreparedItem],
        context: Context,
        state: _RunState,
        plan_gen: int,
        item_count: int,
        started_at: float,
        prepared: Sequence[_PreparedItem] | None = None,
    ) -> list[dict[str, Any]]:
        all_items = list(prepared) if prepared is not None else list(to_run)
        fatal: BaseException | None = None
        try:
            if self.max_workers > 1:
                fatal = self._run_concurrent(to_run, context, state)
            else:
                fatal = self._run_sequential_batch(
                    to_run, context, state, plan_gen, item_count
                )
        except TaskDeferred:
            raise
        except BaseException as exc:
            reason = self._cancellation_reason(exc)
            self._publish_cancelled_items(context, all_items, state, reason)
            self._finalize_failure(state, plan_gen, item_count, started_at)
            raise
        if fatal is not None:
            reason = self._cancellation_reason(fatal)
            self._publish_cancelled_items(context, all_items, state, reason)
            self._finalize_failure(state, plan_gen, item_count, started_at)
            raise fatal
        return self._finalize_run(
            context, state, plan_gen, item_count, started_at, prepared=prepared
        )

    def execute(self, context: Context) -> list[dict[str, Any]]:
        """Execute all configured transfers and return per-item result summaries."""
        started_at = time.monotonic()
        self.last_results = []
        prepared = self._prepare_runtime_items(context)
        plan_fp = _compute_plan_fingerprint_obj(prepared)
        store, plan_gen = self._init_checkpoint_store(context, plan_fp, prepared)
        to_run, results_by_index, generations, resumed = self._resolve_items_for_run(
            prepared, store, plan_fp
        )
        _save_plan_checkpoint(
            store,
            plan_fp.digest,
            'preparing',
            item_count=len(prepared),
            on_item_failure=self.on_item_failure,
            dry_run=self.is_dry_run,
            fingerprint_version=plan_fp.fingerprint_version,
            generation=plan_gen,
        )
        state = _RunState(
            store=store,
            plan_fingerprint=plan_fp.digest,
            fingerprint_version=plan_fp.fingerprint_version,
            generations=generations,
            results_by_index=results_by_index,
            resumed_count=resumed,
        )
        self._publish_resolved_xcoms(context, prepared, results_by_index, state)
        return self._execute_item_batch(
            to_run,
            context,
            state,
            plan_gen,
            len(prepared),
            started_at,
            prepared=prepared,
        )

    def _restore_other_item(
        self,
        item: _PreparedItem,
        item_index: int,
        store: TaskStateCheckpointStore,
        plan_fp: ExecutionPlanFingerprint,
        results_by_index: dict[int, dict[str, Any]],
        generations: dict[int, int],
    ) -> tuple[bool, bool]:
        """Restore or schedule a non-target item; return (should_run, resumed)."""
        prior = store.load(_item_phase_key(item.item_id))
        if prior is None:
            if item.index < item_index:
                raise MultiTransferCheckpointError(
                    f'Missing checkpoint for prior item {item.index} '
                    f'({item.item_id!r}) during execute_complete'
                )
            generations[item.index] = 0
            return True, False
        _verify_item_checkpoint(item, prior, plan_fp)
        if prior.phase == 'completed':
            results_by_index[item.index] = _restore_completed_result(item, prior)
            generations[item.index] = prior.generation
            return False, True
        if item.index < item_index:
            if prior.phase == 'failed' and self.on_item_failure == 'continue':
                results_by_index[item.index] = _restore_completed_result(item, prior)
                generations[item.index] = prior.generation
                return False, True
            raise MultiTransferCheckpointError(
                f'Prior item {item.index} ({item.item_id!r}) is in phase '
                f'{prior.phase!r}, expected completed'
            )
        if prior.phase in _AMBIGUOUS_PHASES and not item.idempotent:
            should_run = self._handle_ambiguous_item(
                item,
                prior,
                store,
                plan_fp.digest,
                results_by_index,
            )
            if not should_run:
                generations[item.index] = prior.generation + 1
                return False, False
        generations[item.index] = prior.generation + 1
        return True, False

    def _restore_for_resume(
        self,
        prepared: Sequence[_PreparedItem],
        item_index: int,
        store: TaskStateCheckpointStore,
        plan_fp: ExecutionPlanFingerprint,
    ) -> tuple[list[_PreparedItem], dict[int, dict[str, Any]], dict[int, int], int]:
        if item_index > 0 and not store.is_active:
            raise MultiTransferCheckpointError(
                'Cannot resume deferred multi-transfer past completed items '
                'without an active task state store'
            )
        results_by_index: dict[int, dict[str, Any]] = {}
        generations: dict[int, int] = {}
        remaining: list[_PreparedItem] = []
        resumed = 0

        for item in prepared:
            if item.index == item_index:
                prior = store.load(_item_phase_key(item.item_id))
                if prior is not None:
                    _verify_item_checkpoint(item, prior, plan_fp)
                    generations[item.index] = prior.generation + 1
                else:
                    generations[item.index] = 0
                continue
            should_run, was_resumed = self._restore_other_item(
                item, item_index, store, plan_fp, results_by_index, generations
            )
            if was_resumed:
                resumed += 1
            elif should_run:
                remaining.append(item)

        return remaining, results_by_index, generations, resumed

    def _run_resumed_target_item(
        self,
        target_item: _PreparedItem,
        child_method_name: str,
        child_kwargs: dict[str, Any],
        saved_temp_path: str | None,
        context: Context,
        event: dict[str, Any] | None,
        state: _RunState,
        plan_gen: int,
        item_count: int,
        started_at: float,
    ) -> None:
        if saved_temp_path is not None and target_item.direction in _STAGING_DIRECTIONS:
            target_item.op.gcs_temp_path = saved_temp_path  # type: ignore[attr-defined]
            if isinstance(target_item.op, BigQueryToPostgresOperator):
                target_item.op._temp_path_isolated = True
        cancel_event = threading.Event()
        ops_lock = threading.RLock()
        active_ops: dict[int, BaseOperator] = {target_item.index: target_item.op}
        self._active_cancel_event = cancel_event
        self._active_ops_lock = ops_lock
        self._active_ops = active_ops
        state.started_indices.add(target_item.index)
        t0 = time.monotonic()
        try:
            try:
                exec_result = _call_child_complete(
                    target_item.op,
                    child_method_name,
                    _strip_outlet_events(context),
                    event,
                    child_kwargs,
                )
            except TaskDeferred as deferred_exc:
                self._defer_item(target_item, deferred_exc, state, plan_gen, item_count)
                raise
            except AirflowSkipException as exc:
                reason = str(exc).strip() or 'Transfer item skipped'
                outcome = _WorkerOutcome(
                    target_item.index,
                    'skipped',
                    round(time.monotonic() - t0, 4),
                    {'reason': reason},
                    None,
                    None,
                    reason,
                    None,
                )
                self._record_item_outcome(target_item, outcome, state, context)
            except MultiTransferCheckpointError:
                self._finalize_failure(state, plan_gen, item_count, started_at)
                raise
            except Exception as exc:
                outcome = _WorkerOutcome(
                    target_item.index,
                    'failed',
                    round(time.monotonic() - t0, 4),
                    None,
                    None,
                    str(exc),
                    None,
                    exc,
                )
                self._record_item_outcome(target_item, outcome, state, context)
                if self.on_item_failure == 'fail_fast':
                    self._finalize_failure(state, plan_gen, item_count, started_at)
                    raise
            except BaseException:
                self._finalize_failure(state, plan_gen, item_count, started_at)
                raise
            else:
                outcome = _WorkerOutcome(
                    target_item.index,
                    'success',
                    round(time.monotonic() - t0, 4),
                    _extract_child_summary(target_item.op),
                    exec_result,
                    None,
                    None,
                    None,
                    _extract_child_schemas(target_item.op),
                )
                self._record_item_outcome(target_item, outcome, state, context)
        finally:
            self._active_cancel_event = None
            self._active_ops_lock = None
            self._active_ops = None

    def execute_complete(
        self,
        context: Context,
        event: dict[str, Any] | None = None,
        *,
        multi_transfer_resume: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Resume a deferred child transfer and execute remaining batch items."""
        if self.max_workers > 1:
            raise ValueError('execute_complete is not supported with max_workers > 1')
        (
            resume_plan_fp,
            item_index,
            resume_item_id,
            child_method_name,
            child_kwargs,
            saved_temp_path,
        ) = _validate_resume_payload(multi_transfer_resume)

        started_at = time.monotonic()
        prepared = self._prepare_runtime_items(context)
        plan_fp = _compute_plan_fingerprint_obj(prepared)
        resume_comp = compare_plan_fingerprints(resume_plan_fp, plan_fp)
        if not resume_comp.matched:
            raise CheckpointPlanMismatchError(
                'Deferred multi-transfer resume payload does not match current plan; '
                f'{resume_comp.explain()}',
                comparison=resume_comp,
                changed_components=resume_comp.changed_components,
            )
        if (
            not (0 <= item_index < len(prepared))
            or prepared[item_index].item_id != resume_item_id
        ):
            raise CheckpointPlanMismatchError(
                'Deferred multi-transfer resume payload does not match current plan',
                comparison=None,
                changed_components=(PlanComponent.ARTIFACTS,),
            )

        store, plan_gen = self._init_checkpoint_store(context, plan_fp, prepared)
        remaining, results_by_index, generations, resumed = self._restore_for_resume(
            prepared, item_index, store, plan_fp
        )
        state = _RunState(
            store=store,
            plan_fingerprint=plan_fp.digest,
            fingerprint_version=plan_fp.fingerprint_version,
            generations=generations,
            results_by_index=results_by_index,
            resumed_count=resumed,
        )
        self._publish_resolved_xcoms(context, prepared, results_by_index, state)
        try:
            self._run_resumed_target_item(
                prepared[item_index],
                child_method_name,
                child_kwargs,
                saved_temp_path,
                context,
                event,
                state,
                plan_gen,
                len(prepared),
                started_at,
            )
        except TaskDeferred:
            raise
        except BaseException as exc:
            self._publish_cancelled_items(
                context,
                prepared,
                state,
                self._cancellation_reason(exc),
            )
            raise
        return self._execute_item_batch(
            remaining,
            context,
            state,
            plan_gen,
            len(prepared),
            started_at,
            prepared=prepared,
        )


__all__ = [
    'WATCHER_ITEM_XCOM_PREFIX',
    'AmbiguousNonIdempotentRetryError',
    'CheckpointPlanMismatchError',
    'MultiTransferCheckpointError',
    'MultiTransferOperator',
    'watcher_item_xcom_key',
]
