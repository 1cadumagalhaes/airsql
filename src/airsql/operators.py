"""Airflow operators for the AirSQL framework."""

import inspect
import logging
import math
import re
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NoReturn, Protocol, cast
from uuid import uuid4

from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator as BaseSQLCheckOperator,
)
from airflow.sdk import Asset, BaseOperator, ObjectStoragePath
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.definitions._internal.types import SET_DURING_EXECUTION

from airsql import _file_io, modes
from airsql._assets import (
    AssetPartitionKeyInput,
    WriteMetrics,
    init_auto_outlets,
    publish_write_metrics,
    render_asset_partition_key,
    render_with_partition_key_guard,
    resolve_target_assets,
    suppress_auto_outlets,
    validate_asset_partition_key_spec,
)
from airsql._dataframe import (
    DataFrameType,
    guard_polars_xcom_handoff,
    read_backend_dataframe,
    validate_df_type,
)
from airsql._extras import require_module
from airsql._file_checks import (
    FileCheckExecutionStats,
    FileCheckPolicy,
    FileCheckSource,
    execute_file_check,
    is_truthy_check_value,
    resolve_file_check_policy,
    validate_file_sources,
)
from airsql._lineage import (
    build_openlineage_facets,
    extract_table_schemas,
    is_transient_staging_uri,
)
from airsql._recovery import (
    TaskStateCheckpointStore,
    build_bigquery_job_trigger,
    build_deterministic_job_id,
    compute_operation_fingerprint,
    extract_task_identity,
    remaining_timeout,
    resolve_deadline_utc,
    resolve_timeout_seconds,
)
from airsql.backends import Backend, resolve_backend, validate_matched_columns
from airsql.bundles import (
    BundleResolutionError,
    load_bundle_manifest,
    resolve_active_bundle,
)
from airsql.checks import QualityRule, resolve_check_dialect
from airsql.cursors import (
    CursorCommitContext,
    CursorManager,
    CursorSession,
    IncrementalCursor,
    WatermarkObservation,
)
from airsql.definition import (
    CallableSQL,
    ExecutionPolicy,
    OperationKind,
    SQLFileSource,
    SQLProvider,
    SQLTransformationDefinition,
    StaticSQL,
    StaticSQLInspection,
    _engine_name,
    _is_xcom_like,
    collect_table_inputs,
    extract_parameter_names,
    resolve_file_artifact,
)
from airsql.file import File, render_sql_template
from airsql.planner.capabilities import (
    CapabilityState,
    ConnectorCapabilities,
    EngineKind,
    StagingRoute,
    describe_connection,
    describe_table_capabilities,
    redact_secrets,
)
from airsql.planner.routing import (
    ExecutionStrategyKind,
    TransferRoutingDecision,
    TransferRoutingRequest,
    default_operator_routing_policy,
    plan_transfer_execution,
)
from airsql.staging import (
    StagedValidationError,
    execute_staged_replace,
    resolve_staged_validation_config,
)
from airsql.storage import parse_storage_path, resolve_storage_path, to_asset_uri
from airsql.table import Table

if TYPE_CHECKING:
    from datetime import datetime

    import pandas as pd
    from airflow.sdk import Context

    from airsql.analysis.types import SchemaCatalogInput
    from airsql.backends.bigquery import BigQueryJobHandle, BigQuerySubmitOptions
    from airsql.bundles import ActiveBundle, PairedBundleArtifact
    from airsql.cursors import (
        BackfillRange,
        CursorRunResult,
        CursorSpec,
        CursorStore,
        CursorWindow,
    )
    from airsql.planner.capabilities import FederationMapping
    from airsql.planner.cross_engine import SQLExecutionPlan
    from airsql.planner.cross_engine_exec import (
        ActiveStagingRegistry,
        CrossEngineExecutionResult,
    )
    from airsql.planner.policies import PlannerPolicy
    from airsql.planner.pushdown import TableStatistics
    from airsql.schema import SchemaContract
    from airsql.staging import (
        ApprovalTokenInput,
        CheckInput,
        StagedPublishResult,
        StagedValidationConfig,
    )
    from airsql.storage import StoragePathLike

try:
    from airflow.sdk.exceptions import (
        AirflowException as _AirflowException,
    )
    from airflow.sdk.exceptions import (
        AirflowTaskTimeout as _AirflowTaskTimeout,
    )
    from airflow.sdk.exceptions import (
        TaskDeferred as _TaskDeferred,
    )
except ImportError:
    _ERR_CLS: type[Exception] = RuntimeError
    _TIMEOUT_CLS: type[Exception] = TimeoutError

    class _FallbackTaskDeferredError(BaseException):
        """Placeholder when Airflow TaskDeferred is unavailable."""

    _DEFERRED_CLS: type[BaseException] = _FallbackTaskDeferredError
    _CONN_ERRORS: tuple[type[Exception], ...] = (RuntimeError, OSError, LookupError)
else:
    _ERR_CLS = _AirflowException
    _TIMEOUT_CLS = _AirflowTaskTimeout
    _DEFERRED_CLS = _TaskDeferred
    _CONN_ERRORS = (_ERR_CLS, RuntimeError, OSError, LookupError)

_BQ_CONN_TYPES = frozenset({'google_cloud_platform', 'gcpbigquery', 'bigquery'})
_PG_CONN_TYPES = frozenset({'postgres', 'postgresql'})
_PG_TIMEOUT_UNITS_MS: dict[str | None, int] = {
    None: 1,
    'ms': 1,
    's': 1000,
    'min': 60_000,
    'h': 3_600_000,
    'd': 86_400_000,
}
_PG_TIMEOUT_STR_RE = re.compile(
    r'^\s*(\d+(?:\.\d+)?)\s*(ms|s|min|h|d)?\s*$', re.IGNORECASE
)
_logger = logging.getLogger(__name__)


def _validate_timeout_seconds(value: float | None) -> float | None:
    if value is None:
        return None
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(
            f'timeout_seconds must be a positive finite number, got {value!r}'
        )
    return value


def _parse_timeout_ms(value: int | str | None) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if not isinstance(value, str):
        return None
    match = _PG_TIMEOUT_STR_RE.match(value)
    if match is None:
        return None
    unit = match.group(2).lower() if match.group(2) else None
    ms = int(float(match.group(1)) * _PG_TIMEOUT_UNITS_MS[unit])
    return ms if ms > 0 else None


def _derive_check_timeouts(
    conn_id: str | None,
    timeout_seconds: float | None,
    statement_timeout: int | str | None,
    job_timeout_ms: int | None,
) -> tuple[int | str | None, int | None]:
    if timeout_seconds is None:
        return statement_timeout, job_timeout_ms
    tmo_ms = max(1, int(timeout_seconds * 1000))
    dialect = _check_conn_dialect(conn_id)
    eff_stmt = statement_timeout
    eff_job_ms = job_timeout_ms
    if dialect in {'postgres', None}:
        parsed_stmt = _parse_timeout_ms(eff_stmt)
        if eff_stmt is None or (parsed_stmt is not None and tmo_ms < parsed_stmt):
            eff_stmt = f'{tmo_ms}ms'
    if dialect in {'bigquery', None} and (eff_job_ms is None or tmo_ms < eff_job_ms):
        eff_job_ms = tmo_ms
    return eff_stmt, eff_job_ms


AIRFLOW_OPERATOR_KWARGS: frozenset[str] = frozenset(
    inspect.signature(BaseOperator.__init__).parameters
) - {'self', 'args', 'kwargs'}
_IF_EXISTS_MODES: dict[str, modes.WriteMode] = {
    'append': modes.Append(),
    'replace': modes.Replace(truncate=False),
    'truncate': modes.Replace(truncate=True),
    'fail': modes.FailIfExists(),
}


class _RenderedTemplate(Protocol):
    def render(self, context: dict[str, Any], /) -> str: ...


class _WarnLogger(Protocol):
    def warning(self, msg: str, /, *args: object, exc_info: bool = False) -> None: ...


def split_operator_kwargs(
    extra: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Split Airflow BaseOperator kwargs from AirSQL dynamic_params."""
    op_kw, dyn = {}, {}
    for k, v in extra.items():
        (op_kw if k in AIRFLOW_OPERATOR_KWARGS else dyn)[k] = v
    return op_kw, dyn


def _sanitize_template_values(value: object) -> object:
    if isinstance(value, dict):
        return {k: _sanitize_template_values(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sanitize_template_values(i) for i in value]
    return None if isinstance(value, str) and value in {'None', 'null', ''} else value


def _make_renderer(
    op: object,
    ctx: Mapping[str, Any],
    jenv: object,
) -> Callable[[str], str]:
    target_env = jenv
    if target_env is None:
        has_dag = getattr(op, 'has_dag', None)
        get_env = getattr(op, 'get_template_env', None)
        if callable(has_dag) and has_dag() and callable(get_env):
            target_env = get_env()
    if target_env is not None:
        from_string = getattr(target_env, 'from_string', None)
        if callable(from_string):
            raw_ctx = dict(ctx)
            return lambda val: cast('_RenderedTemplate', from_string(val)).render(
                raw_ctx
            )
    return lambda val: render_sql_template(val, ctx)


def _rv(val: object, render_fn: Callable[[str], str]) -> object:
    if isinstance(val, str):
        return render_fn(val)
    if isinstance(val, dict):
        return {k: _rv(v, render_fn) for k, v in val.items()}
    if isinstance(val, list):
        return [_rv(i, render_fn) for i in val]
    return tuple(_rv(i, render_fn) for i in val) if isinstance(val, tuple) else val


def _sync_delete_where(
    op: 'SQLDeleteInsertOperator', render_fn: Callable[[str], str]
) -> None:
    op.delete_where = cast('str', _rv(op.delete_where, render_fn))
    if isinstance(op.mode, modes.DeleteInsert):
        op.mode = replace(op.mode, where=op.delete_where)


def _sync_merge_where(
    op: 'SQLMergeOperator | DataFrameMergeOperator', render_fn: Callable[[str], str]
) -> None:
    if op.update_where is not None:
        op.update_where = cast('str', _rv(op.update_where, render_fn))
    if isinstance(op.mode, modes.Merge) and op.mode.update_where is not None:
        uw = (
            op.update_where
            if op.update_where is not None
            else cast('str', _rv(op.mode.update_where, render_fn))
        )
        op.mode = replace(op.mode, update_where=uw)


def _render_where_and_mode(op: object, render_fn: Callable[[str], str]) -> None:
    if isinstance(op, SQLDeleteInsertOperator):
        _sync_delete_where(op, render_fn)
    elif isinstance(op, (SQLMergeOperator, DataFrameMergeOperator)):
        _sync_merge_where(op, render_fn)
    elif isinstance(op, SQLToTableOperator):
        if isinstance(op.mode, modes.DeleteInsert):
            op.mode = replace(op.mode, where=cast('str', _rv(op.mode.where, render_fn)))
        elif isinstance(op.mode, modes.Merge) and op.mode.update_where is not None:
            op.mode = replace(
                op.mode,
                update_where=cast('str', _rv(op.mode.update_where, render_fn)),
            )


def _render_check_fields(
    op: 'SQLCheckOperator', render_fn: Callable[[str], str]
) -> None:
    if op.conn_id is not None:
        op.conn_id = cast('str', _rv(op.conn_id, render_fn))
    if op.database is not None:
        op.database = cast('str', _rv(op.database, render_fn))
    if op.hook_params is not None:
        op.hook_params = cast('dict[str, Any]', _rv(op.hook_params, render_fn))
    if op.query_params is not None:
        op.parameters = op.query_params
    elif op.parameters is not None:
        op.parameters = cast(
            'Iterable[Any] | Mapping[str, Any] | None', _rv(op.parameters, render_fn)
        )
    if op.file_sources:
        op.file_sources = MappingProxyType({
            name: replace(src, path=_render_storage_path(src.path, render_fn))
            for name, src in op.file_sources.items()
        })
    if op.storage_conn_id is not None:
        op.storage_conn_id = cast('str', _rv(op.storage_conn_id, render_fn))


def _resolve_exec_sql(
    op: 'BaseSQLOperator | SQLCheckOperator', context: 'Context'
) -> None:
    if op.sql is SET_DURING_EXECUTION:
        op.render_template_fields(cast('Mapping[str, Any]', context))
    if op.sql is SET_DURING_EXECUTION:
        raise ValueError(
            f'SQL definition could not be resolved for {type(op).__name__}.'
        )


def _merge_manifest_opt(
    file_manifest: Path | None,
    bundle_manifest: str | Path | None,
) -> str | None:
    if (
        file_manifest is not None
        and bundle_manifest is not None
        and Path(file_manifest) != Path(bundle_manifest)
    ):
        raise ValueError(
            f'Conflicting manifest paths: File.manifest_path={file_manifest!s} '
            f'vs bundle_manifest={bundle_manifest!s}.'
        )
    if file_manifest is not None:
        return str(Path(file_manifest))
    return str(Path(bundle_manifest)) if bundle_manifest is not None else None


def _init_bundle_attrs(
    op: 'BaseSQLOperator | SQLCheckOperator',
    provider: SQLProvider,
    bundle_manifest: str | Path | None,
    require_manifest_version: bool,
    prefer_compiled_sql: bool,
) -> None:
    is_file = isinstance(provider, SQLFileSource)
    op.bundle_manifest = (
        str(bundle_manifest)
        if bundle_manifest is not None
        else (provider.manifest_path if is_file else None)
    )
    op.require_manifest_version = require_manifest_version or (
        provider.require_manifest_version if is_file else False
    )
    op.prefer_compiled_sql = prefer_compiled_sql or (
        provider.prefer_compiled if is_file else False
    )
    op.last_active_bundle = None
    op.last_bundle_artifact = None


def _validate_inline_bundle_manifest(
    op: object,
    ctx: Mapping[str, Any],
    render_fn: Callable[[str], str] | None,
) -> None:
    manifest_raw = getattr(op, 'bundle_manifest', None)
    if manifest_raw is None:
        return
    manifest_path = render_fn(manifest_raw) if render_fn is not None else manifest_raw
    active = resolve_active_bundle(ctx)
    if active is None:
        raise BundleResolutionError(
            'No active DAG bundle found to validate bundle_manifest.'
        )
    load_bundle_manifest(
        manifest_path,
        active,
        require_version=bool(getattr(op, 'require_manifest_version', False)),
    )
    cast('Any', op).last_active_bundle = active
    cast('Any', op).last_bundle_artifact = None


def _render_sql(
    op: 'BaseSQLOperator | SQLCheckOperator',
    ctx: Mapping[str, Any],
    jenv: object = None,
    *,
    extra_vars: Mapping[str, Any] | None = None,
    skip_sql: bool = False,
) -> None:
    base_render_fn = _make_renderer(op, ctx, jenv)
    rv = _rv(getattr(op, 'template_vars', {}) or {}, base_render_fn)
    svars = cast('dict[str, Any]', _sanitize_template_values(rv))
    op.template_vars = svars
    rctx = dict(ctx)
    if 'params' in rctx:
        rctx['params'] = _sanitize_template_values(rctx['params'])
    rctx.update(svars)
    if extra_vars:
        rctx.update(extra_vars)
    render_fn = _make_renderer(op, rctx, jenv)
    if not skip_sql:
        provider = op.definition.provider
        if op.sql is SET_DURING_EXECUTION and isinstance(provider, SQLFileSource):
            raw_sql, active_bundle, paired_artifact = resolve_file_artifact(
                provider,
                render_fn=render_fn,
                context=ctx,
            )
            op.last_active_bundle = active_bundle
            op.last_bundle_artifact = paired_artifact
            op.sql = cast('str', _rv(raw_sql, render_fn))
        elif op.sql is not SET_DURING_EXECUTION:
            op.last_active_bundle = None
            op.last_bundle_artifact = None
            _validate_inline_bundle_manifest(op, ctx, render_fn)
            op.sql = cast('str', _rv(op.sql, render_fn))
    if op.query_params is not None:
        op.query_params = cast('dict[str, Any]', _rv(op.query_params, render_fn))
    _render_where_and_mode(op, render_fn)
    if isinstance(op, SQLCheckOperator):
        _render_check_fields(op, render_fn)


def _is_bigquery_backend(backend: object) -> bool:
    return getattr(backend, 'dialect', None) == 'bigquery'


def _bq_types() -> tuple[type[Any], type[Any]]:
    from airsql.backends.bigquery import (  # noqa: PLC0415
        BigQueryJobHandle,
        BigQuerySubmitOptions,
    )

    return BigQueryJobHandle, BigQuerySubmitOptions


def _compute_deadline_iso(
    op: object,
    context: Mapping[str, Any],
    *,
    conn_id: str,
    job_timeout_ms: int | None,
    durable: bool,
    phase_key: str = 'main',
    prior_cp: object | None = None,
) -> tuple['datetime | None', str | None]:
    timeout_s = resolve_timeout_seconds(
        execution_timeout=getattr(op, 'execution_timeout', None),
        job_timeout_ms=job_timeout_ms,
    )
    cp: Any = prior_cp
    if cp is None:
        loaded = TaskStateCheckpointStore(context, durable=durable).load(phase_key)
        if loaded is not None and (loaded.conn_id is None or loaded.conn_id == conn_id):
            cp = loaded
    deadline_dt = resolve_deadline_utc(timeout_seconds=timeout_s, checkpoint=cp)
    return deadline_dt, deadline_dt.isoformat() if deadline_dt is not None else None


def _check_deadline_or_cancel(
    backend: Any,  # noqa: ANN401
    handle: 'BigQueryJobHandle',
    deadline_dt: 'datetime | None',
    *,
    context: Mapping[str, Any],
    durable: bool,
    cancel_on_kill: bool,
    label: str,
) -> 'timedelta | None':
    remaining = remaining_timeout(deadline_dt)
    if remaining is not None and remaining.total_seconds() <= 0:
        if cancel_on_kill:
            try:
                backend.cancel_job(
                    handle.job_id,
                    project_id=handle.project_id,
                    location=handle.location,
                )
            except Exception as exc:  # noqa: BLE001
                _logger.warning(
                    'Failed to cancel timed-out BigQuery job %s: %s',
                    handle.job_id,
                    exc,
                )
        backend.mark_checkpoint_phase(
            handle, context=context, durable=durable, phase='failed'
        )
        raise _TIMEOUT_CLS(f'BigQuery {label} job {handle.job_id} timed out.')
    return remaining


def _defer_bq_job(
    op: BaseOperator,
    backend: Any,  # noqa: ANN401
    handle: 'BigQueryJobHandle',
    *,
    context: Mapping[str, Any],
    durable: bool,
    poll_interval: float,
    cancel_on_kill: bool,
    extra_state: Mapping[str, Any] | None = None,
) -> NoReturn:
    deadline_dt = resolve_deadline_utc(deadline_iso=handle.deadline_iso)
    remaining = _check_deadline_or_cancel(
        backend,
        handle,
        deadline_dt,
        context=context,
        durable=durable,
        cancel_on_kill=cancel_on_kill,
        label=handle.operation,
    )
    deferred_state = {**handle.to_deferred_dict(), **dict(extra_state or {})}
    backend.mark_checkpoint_phase(
        handle, context=context, durable=durable, phase='deferred'
    )
    op.defer(
        trigger=build_bigquery_job_trigger(
            conn_id=handle.conn_id,
            job_id=handle.job_id,
            project_id=handle.project_id,
            location=handle.location,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
        ),
        method_name='execute_complete',
        kwargs={'deferred_state': deferred_state},
        timeout=remaining,
    )


def _handle_from_checkpoint(
    cp: Any,  # noqa: ANN401
    fallback_conn_id: str | None,
) -> 'BigQueryJobHandle':
    handle_cls, _ = _bq_types()
    meta = dict(cp.metadata or {})
    return handle_cls(
        job_id=cp.job_id,
        project_id=cp.project_id or '',
        location=cp.location or '',
        conn_id=cp.conn_id or fallback_conn_id or '',
        operation=cp.operation,
        state='active',
        destination_table_id=meta.get('destination_table_id'),
        claimed_table_created=meta.get('claimed_table_created'),
        has_dml_metrics=bool(meta.get('has_dml_metrics', True)),
        rows_input=int(meta.get('rows_input', 0) or 0),
        format_used=str(meta.get('format_used') or 'sql'),
        reattached=True,
        checkpoint_phase_key=cp.phase_key,
        checkpoint_generation=cp.generation,
        checkpoint_fingerprint=cp.fingerprint,
        deadline_iso=cp.deadline_iso,
    )


def _mark_handle_failed_safe(
    handle: 'BigQueryJobHandle | None',
    state: Mapping[str, Any],
    context: Mapping[str, Any],
    *,
    conn_id: str | None,
    durable: bool,
) -> None:
    if handle is None:
        return
    fail_conn = state.get('conn_id') or handle.conn_id or conn_id
    if not isinstance(fail_conn, str) or not fail_conn:
        return
    try:
        bk = resolve_backend(fail_conn, location=handle.location or None)
        if _is_bigquery_backend(bk):
            cast('Any', bk).mark_checkpoint_phase(
                handle, context=context, durable=durable, phase='failed'
            )
    except Exception as exc:  # noqa: BLE001
        _logger.warning(
            'Failed to mark BigQuery checkpoint failed for %s: %s',
            handle.job_id,
            exc,
        )


def _recover_bq_handle(
    context: Mapping[str, Any],
    event: Mapping[str, Any] | None,
    *,
    deferred_state: Mapping[str, Any] | None,
    conn_id: str | None,
    durable: bool,
    phase_key: str = 'main',
) -> tuple['BigQueryJobHandle', dict[str, Any]]:
    handle_cls, _ = _bq_types()
    state: dict[str, Any] = dict(deferred_state) if deferred_state is not None else {}
    handle: BigQueryJobHandle | None = None
    if state:
        handle = handle_cls.from_deferred_dict(state)
    elif (
        cp := TaskStateCheckpointStore(context, durable=durable).load(phase_key)
    ) is not None:
        handle = _handle_from_checkpoint(cp, conn_id)
        state = dict(handle.to_deferred_dict())
    if not event:
        _mark_handle_failed_safe(
            handle, state, context, conn_id=conn_id, durable=durable
        )
        raise _ERR_CLS('BigQuery trigger returned no event.')
    if event.get('status') == 'error':
        _mark_handle_failed_safe(
            handle, state, context, conn_id=conn_id, durable=durable
        )
        raise _ERR_CLS(str(event.get('message', 'BigQuery trigger failed')))
    if handle is None:
        raise _ERR_CLS('BigQuery trigger event is missing deferred handle state.')
    ev_job_id = event.get('job_id')
    job_id = (
        str(ev_job_id) if isinstance(ev_job_id, str) and ev_job_id else handle.job_id
    )
    if not job_id:
        _mark_handle_failed_safe(
            handle, state, context, conn_id=conn_id, durable=durable
        )
        raise _ERR_CLS('BigQuery trigger event is missing job_id.')
    ev_proj = event.get('project_id')
    ev_loc = event.get('location')
    proj = handle.project_id or (ev_proj if isinstance(ev_proj, str) else '')
    loc = handle.location or (ev_loc if isinstance(ev_loc, str) else '')
    if job_id != handle.job_id or proj != handle.project_id or loc != handle.location:
        handle = replace(handle, job_id=job_id, project_id=proj, location=loc)
    return handle, state


def _make_job_tracker(op: Any) -> Callable[[str, str, str], None]:  # noqa: ANN401
    def _track(job_id: str, project_id: str, location: str) -> None:
        op._active_bq_job = (job_id, project_id, location)

    return _track


def _cancel_active_bq_job(
    op: object,
    conn_id: str | None,
    *,
    cancel_on_kill: bool,
    location: str | None = None,
) -> None:
    active = getattr(op, '_active_bq_job', None)
    if not cancel_on_kill or active is None or not conn_id:
        return
    job_id, project_id, job_loc = active
    try:
        bk = resolve_backend(conn_id, location=job_loc or location)
        if _is_bigquery_backend(bk):
            cast('Any', bk).cancel_job(
                job_id,
                project_id=project_id,
                location=job_loc,
            )
    except Exception as exc:  # noqa: BLE001
        _logger.warning('Failed to cancel BigQuery job %s on kill: %s', job_id, exc)


def _make_submit_opts(
    op: Any,  # noqa: ANN401
    *,
    context: Mapping[str, Any],
    durable: bool,
    deferrable: bool,
    deadline_iso: str | None,
    params: Mapping[str, Any] | None = None,
    phase_key: str = 'main',
    on_table_created: Callable[[], None] | None = None,
    location: str | None = None,
    project: str | None = None,
) -> 'BigQuerySubmitOptions':
    _, opts_cls = _bq_types()
    return opts_cls(
        params=params,
        context=context,
        durable=durable,
        deadline_iso=deadline_iso,
        target_phase='deferred' if deferrable else 'submitted',
        phase_key=phase_key,
        on_table_created=on_table_created,
        location=location,
        project=project,
        on_job_submitted=_make_job_tracker(op),
    )


def _temp_extra_state(
    exec_dst: Table,
    *,
    is_temp: bool,
    existed_before: bool,
    created_by_us: bool,
) -> dict[str, Any]:
    return {
        'exec_table_name': exec_dst.table_name,
        'exec_project': exec_dst.project,
        'exec_location': exec_dst.location,
        'is_temp': is_temp,
        'existed_before': existed_before,
        'created_by_us': created_by_us,
        'temporary_mode': exec_dst.temporary_mode,
    }


def _resolve_backend_for_cleanup(
    backend: Any,  # noqa: ANN401
    fallback_conn_id: str | None,
    state: Mapping[str, Any],
    location: str | None,
) -> tuple[Any, str | None]:
    raw_conn = state.get('conn_id') or fallback_conn_id
    conn_id = raw_conn if isinstance(raw_conn, str) and raw_conn else None
    if backend is not None:
        return backend, conn_id
    if not conn_id:
        return None, None
    try:
        resolved = resolve_backend(conn_id, location=location)
    except Exception:  # noqa: BLE001
        return None, conn_id
    return resolved if _is_bigquery_backend(resolved) else None, conn_id


def _coerce_temporary_mode(raw: object) -> Literal['schema', 'session']:
    return 'session' if raw == 'session' else 'schema'


def _cleanup_deferred_temp(
    log: _WarnLogger,
    backend: Any,  # noqa: ANN401
    fallback_conn_id: str | None,
    handle: 'BigQueryJobHandle | None',
    state: Mapping[str, Any],
) -> None:
    if not (
        state.get('is_temp')
        and state.get('created_by_us')
        and not state.get('existed_before')
        and state.get('exec_table_name')
    ):
        return
    loc_val = state.get('exec_location') or (
        handle.location if handle is not None else state.get('location')
    )
    loc = loc_val if isinstance(loc_val, str) and loc_val else None
    bk, conn_id = _resolve_backend_for_cleanup(backend, fallback_conn_id, state, loc)
    if bk is None or not conn_id:
        return
    proj_val = state.get('exec_project')
    temp_mode = _coerce_temporary_mode(state.get('temporary_mode'))
    temp_tbl = Table(
        conn_id=conn_id,
        table_name=str(state['exec_table_name']),
        project=proj_val if isinstance(proj_val, str) else None,
        location=loc,
        temporary=True,
        temporary_mode=temp_mode,
        db_type='bigquery',
    )
    _safe_drop_temp(
        log,
        bk,
        temp_tbl,
        dry_run=False,
        created_by_us=True,
        existed_before=False,
    )


def _cleanup_claimed_shell_best_effort(
    backend: Any,  # noqa: ANN401
    fallback_conn_id: str | None,
    handle: 'BigQueryJobHandle | None',
    state: Mapping[str, Any],
) -> None:
    dest_tid = (
        handle.destination_table_id
        if handle is not None and handle.destination_table_id
        else state.get('destination_table_id')
    )
    created_iso = (
        handle.claimed_table_created
        if handle is not None and handle.claimed_table_created
        else state.get('claimed_table_created')
    )
    if not isinstance(dest_tid, str) or not isinstance(created_iso, str):
        return
    loc_val = handle.location if handle is not None else state.get('location')
    proj_val = handle.project_id if handle is not None else state.get('project_id')
    loc = loc_val if isinstance(loc_val, str) and loc_val else None
    proj = proj_val if isinstance(proj_val, str) and proj_val else None
    bk, _ = _resolve_backend_for_cleanup(backend, fallback_conn_id, state, loc)
    if bk is None:
        return
    try:
        bk.cleanup_claimed_shell_by_created(
            dest_tid, created_iso, location=loc, project=proj
        )
    except Exception as exc:  # noqa: BLE001
        _logger.warning(
            'Failed to clean up claimed BigQuery shell %s: %s', dest_tid, exc
        )


def _safe_drop_stage_table(
    log: _WarnLogger,
    backend: Any,  # noqa: ANN401
    stage_table_id: str | None,
    *,
    location: str | None = None,
    project: str | None = None,
) -> None:
    if not stage_table_id or backend is None:
        return
    try:
        cl, _ = backend._read_ctx(location=location, project=project)
        cl.delete_table(stage_table_id, not_found_ok=True)
    except Exception as exc:
        log.warning(
            'Failed to drop BigQuery staging table %s: %s',
            stage_table_id,
            exc,
            exc_info=True,
        )


def _extract_stage_columns(
    backend: Any,  # noqa: ANN401
    handle: 'BigQueryJobHandle',
    state: Mapping[str, Any],
    job: object = None,
) -> list[str]:
    resolved = job
    if resolved is None:
        try:
            resolved = backend.get_job(
                handle.job_id,
                project_id=handle.project_id,
                location=handle.location,
            )
        except Exception:  # noqa: BLE001
            resolved = None
    schema = getattr(resolved, 'schema', None) if resolved is not None else None
    if schema:
        names = [str(f.name) for f in schema if getattr(f, 'name', None)]
        if names:
            return names
    raw_cols = state.get('stage_columns')
    if isinstance(raw_cols, list):
        return [str(c) for c in raw_cols]
    return []


def _use_staged_df_mode(
    backend: Any,  # noqa: ANN401
    mode: modes.WriteMode,
    target: Table,
    *,
    context: Mapping[str, Any],
    durable: bool,
) -> bool:
    if isinstance(mode, modes.Merge):
        return True
    if isinstance(mode, modes.DeleteInsert):
        store = TaskStateCheckpointStore(context, durable=durable)
        has_main = store.load('main') is not None
        has_stage = (
            store.load('stage_load') is not None or store.load('stage_dml') is not None
        )
        if has_stage:
            return True
        if not has_main and backend.table_exists(target):
            return True
    return False


def _build_stage_table_id(
    backend: Any,  # noqa: ANN401
    target: Table,
    *,
    context: Mapping[str, Any],
    durable: bool,
    df: 'pd.DataFrame',
) -> str:
    _, tid, _ = backend._ctx(target)
    store = TaskStateCheckpointStore(context, durable=durable)
    identity = extract_task_identity(context) if store.is_active else None
    if identity is not None:
        fp = compute_operation_fingerprint(
            'stage',
            tid,
            [(str(c), str(dt)) for c, dt in zip(df.columns, df.dtypes, strict=False)],
            len(df),
            df.to_json(
                orient='split',
                date_format='iso',
                double_precision=15,
                default_handler=str,
            ),
        )
        raw_id = build_deterministic_job_id(
            identity, operation='stage', fingerprint=fp, phase_key='stage_load'
        )
        return f'{tid}_tmp_{raw_id.rsplit("_", 1)[0][-12:]}'
    return f'{tid}_tmp_{uuid4().hex[:12]}'


def _raise_if_handle_failed_state(handle: 'BigQueryJobHandle') -> None:
    if handle.state == 'failed':
        raise _ERR_CLS(f'BigQuery {handle.operation} job {handle.job_id} failed')


def _require_conn_id(conn_id: str | None, op: object) -> str:
    if not conn_id:
        raise ValueError(f'source_conn is required for {type(op).__name__}.')
    return conn_id


def _finalize_sql_outcome(
    backend: Any,  # noqa: ANN401
    handle: 'BigQueryJobHandle',
    *,
    context: Mapping[str, Any],
    durable: bool,
    job: object = None,
    timeout: float | None = None,
) -> modes.OperationSummary:
    try:
        summary = backend.finalize_sql_job(handle, job=job, timeout=timeout)
        _raise_if_handle_failed_state(handle)
    except Exception:
        backend.mark_checkpoint_phase(
            handle, context=context, durable=durable, phase='failed'
        )
        raise
    backend.mark_checkpoint_phase(
        handle, context=context, durable=durable, phase='completed'
    )
    return summary


def _finalize_load_outcome(
    backend: Any,  # noqa: ANN401
    handle: 'BigQueryJobHandle',
    *,
    context: Mapping[str, Any],
    durable: bool,
    job: object = None,
    timeout: float | None = None,
) -> modes.OperationSummary:
    try:
        summary = backend.finalize_load_dataframe(handle, job=job, timeout=timeout)
        _raise_if_handle_failed_state(handle)
    except Exception:
        backend.mark_checkpoint_phase(
            handle, context=context, durable=durable, phase='failed'
        )
        raise
    backend.mark_checkpoint_phase(
        handle, context=context, durable=durable, phase='completed'
    )
    return summary


def _raise_if_failed_read(
    backend: Any,  # noqa: ANN401
    handle: 'BigQueryJobHandle',
    job: object = None,
) -> None:
    if handle.state != 'failed':
        return
    resolved = job
    if resolved is None:
        resolved = backend.get_job(
            handle.job_id,
            project_id=handle.project_id,
            location=handle.location,
        )
    err = getattr(resolved, 'error_result', None)
    raise _ERR_CLS(
        f'BigQuery {handle.operation} job {handle.job_id} failed: {err}'
        if err
        else f'BigQuery {handle.operation} job {handle.job_id} failed'
    )


def _submit_or_defer_bq_read(
    op: 'BaseSQLOperator',
    bk: Any,  # noqa: ANN401
    *,
    operation: Literal['dataframe', 'records', 'scalar'],
    context: Mapping[str, Any],
    finalize_fn: Callable[[Any, 'BigQueryJobHandle', Any], Any],
    df_type: DataFrameType = 'pandas',
) -> Any:  # noqa: ANN401
    if not op.source_conn:
        raise ValueError(f'source_conn is required for {type(op).__name__}.')
    _, deadline_iso = _compute_deadline_iso(
        op,
        context,
        conn_id=op.source_conn,
        job_timeout_ms=op.job_timeout_ms,
        durable=op.durable,
    )
    opts = _make_submit_opts(
        op,
        context=context,
        durable=op.durable,
        deferrable=True,
        deadline_iso=deadline_iso,
        params=op.query_params,
        location=op._effective_location(),
    )
    if df_type == 'polars':
        handle, job = bk.submit_read_query(
            op.sql, operation=operation, options=opts, df_type=df_type
        )
    else:
        handle, job = bk.submit_read_query(op.sql, operation=operation, options=opts)
    if handle.state == 'active':
        _defer_bq_job(
            op,
            bk,
            handle,
            context=context,
            durable=op.durable,
            poll_interval=op.poll_interval,
            cancel_on_kill=op.cancel_on_kill,
            extra_state={'conn_id': op.source_conn},
        )
    try:
        _raise_if_failed_read(bk, handle, job=job)
        result = finalize_fn(bk, handle, job)
    except Exception:
        bk.mark_checkpoint_phase(
            handle, context=context, durable=op.durable, phase='failed'
        )
        raise
    bk.mark_checkpoint_phase(
        handle, context=context, durable=op.durable, phase='completed'
    )
    return result


def _resolve_read_complete(
    op: 'BaseSQLOperator',
    context: Mapping[str, Any],
    event: Mapping[str, Any] | None,
    *,
    deferred_state: Mapping[str, Any] | None,
    finalize_fn: Callable[[Any, 'BigQueryJobHandle', float | None], Any],
) -> Any:  # noqa: ANN401
    handle, state = _recover_bq_handle(
        context,
        event,
        deferred_state=deferred_state,
        conn_id=op.source_conn,
        durable=op.durable,
    )
    conn_id = state.get('conn_id') or handle.conn_id or op.source_conn
    if not conn_id:
        raise ValueError(f'source_conn is required for {type(op).__name__}.')
    bk = resolve_backend(
        conn_id,
        location=handle.location,
        job_timeout_ms=op.job_timeout_ms,
    )
    deadline_dt = resolve_deadline_utc(deadline_iso=handle.deadline_iso)
    remaining = _check_deadline_or_cancel(
        bk,
        handle,
        deadline_dt,
        context=context,
        durable=op.durable,
        cancel_on_kill=op.cancel_on_kill,
        label=handle.operation,
    )
    timeout_s = remaining.total_seconds() if remaining is not None else None
    try:
        _raise_if_failed_read(bk, handle)
        result = finalize_fn(bk, handle, timeout_s)
    except Exception:
        cast('Any', bk).mark_checkpoint_phase(
            handle, context=context, durable=op.durable, phase='failed'
        )
        raise
    cast('Any', bk).mark_checkpoint_phase(
        handle, context=context, durable=op.durable, phase='completed'
    )
    return result


def _resolve_exec_temp(
    backend: Backend, target: Table, *, dry_run: bool
) -> tuple[Table, bool, bool]:
    is_temp = target.temporary and not dry_run and target.temporary_mode != 'session'
    if not is_temp:
        return target, False, False
    is_bq = (
        getattr(backend, 'dialect', None) == 'bigquery'
        or target.resolve_dialect() == 'bigquery'
    )
    exec_target = (
        target.model_copy(
            update={'table_name': f'{target.table_name}__airsql_tmp_{uuid4().hex[:12]}'}
        )
        if is_bq
        else target
    )
    return exec_target, True, backend.table_exists(exec_target)


def _validate_postgres_cross_conn_candidate(
    dst_bk: Backend,
    candidate: Table,
    dst: Table,
    *,
    eff_contract: 'SchemaContract | None',
    publication_strategy: modes.PublicationStrategy,
    warnings: tuple[str, ...],
) -> tuple[list[str], tuple[str, ...]]:
    cand_cols = list(dst_bk.get_table_schema(candidate).keys())
    if getattr(dst_bk, 'dialect', None) != 'postgres' or not dst_bk.table_exists(dst):
        return cand_cols, warnings
    if eff_contract is not None and callable(
        getattr(dst_bk, 'get_table_schema_spec', None)
    ):
        from airsql.schema import (  # noqa: PLC0415
            SchemaContractError,
            evaluate_schema_contract,
        )

        diff = evaluate_schema_contract(
            cast('Any', dst_bk).get_table_schema_spec(candidate),
            cast('Any', dst_bk).get_table_schema_spec(dst),
            eff_contract,
            allow_target_ddl=False,
        )
        if not diff.is_compatible or diff.columns_to_add:
            raise SchemaContractError(diff, str(dst))
        return list(diff.matched_columns), (*warnings, *diff.warnings)
    if publication_strategy != 'swap':
        matched_cols = validate_matched_columns(
            cand_cols,
            list(dst_bk.get_table_schema(dst).keys()),
            target_label=dst,
        )
        return matched_cols, warnings
    return cand_cols, warnings


def _safe_drop_temp(
    log: _WarnLogger,
    backend: Backend,
    target: Table,
    *,
    dry_run: bool,
    created_by_us: bool,
    existed_before: bool = False,
) -> None:
    if not (
        created_by_us
        and not existed_before
        and target.temporary
        and not dry_run
        and target.temporary_mode != 'session'
    ):
        return
    try:
        backend.drop_table(target)
    except Exception as exc:
        log.warning('Failed to drop temporary table %s: %s', target, exc, exc_info=True)


def _resolve_xcom(val: object, context: 'Context') -> Any:  # noqa: ANN401
    if _is_xcom_like(val):
        return cast('Any', val).resolve(context)
    if isinstance(val, tuple):
        return tuple(_resolve_xcom(v, context) for v in val)
    if isinstance(val, list):
        return [_resolve_xcom(v, context) for v in val]
    if isinstance(val, dict):
        return {k: _resolve_xcom(v, context) for k, v in val.items()}
    return val


def _attach_dyn(
    inst: object, extra: Mapping[str, Any], dyn: Mapping[str, Any] | None
) -> dict[str, Any]:
    merged = {**extra, **(dyn or {})}
    for k, v in merged.items():
        if not hasattr(inst, k):
            setattr(inst, k, v)
    return merged


def _walk_tables(val: object, out: list[Table]) -> None:
    if isinstance(val, Table):
        out.append(val)
    elif isinstance(val, Mapping):
        for k, v in val.items():
            if k != 'output_table':
                _walk_tables(v, out)
    elif isinstance(val, (list, tuple, set)):
        for item in val:
            _walk_tables(item, out)


def _detect_sql_caller_dir() -> str | None:
    frame = inspect.currentframe()
    caller = frame
    try:
        while caller is not None:
            caller = caller.f_back
            if caller is not None:
                path = Path(caller.f_code.co_filename)
                if path.name not in {'operators.py', 'definition.py'}:
                    return str(path.resolve().parent)
    finally:
        del frame, caller
    return None


def _init_sql_source(
    sql: 'str | File | Any | None',  # noqa: ANN401
    sql_file: str | Path | None,
    sql_search_dirs: Sequence[str | Path],
    sql_caller_dir: str | Path | None,
    provider: SQLProvider | None,
    template_vars: Mapping[str, Any] | None,
    *,
    bundle_manifest: str | Path | None = None,
    require_manifest_version: bool = False,
    prefer_compiled_sql: bool = False,
) -> tuple[Any, SQLProvider, dict[str, Any]]:
    tv_copy = dict(template_vars) if template_vars else {}
    if provider is not None:
        if isinstance(provider, SQLFileSource):
            manifest_path = _merge_manifest_opt(
                Path(provider.manifest_path)
                if provider.manifest_path is not None
                else None,
                bundle_manifest,
            )
            provider = replace(
                provider,
                manifest_path=manifest_path,
                require_manifest_version=(
                    provider.require_manifest_version or require_manifest_version
                ),
                prefer_compiled=provider.prefer_compiled or prefer_compiled_sql,
            )
        return SET_DURING_EXECUTION, provider, tv_copy
    if sql is not None and sql_file is not None:
        raise ValueError('Provide either sql or sql_file, not both.')
    if sql is None and sql_file is None:
        raise ValueError('Either sql or sql_file must be provided.')
    if isinstance(sql, File):
        merged_tv = {**sql.variables, **tv_copy}
        base_path = str(sql.base_path) if sql.base_path is not None else None
        caller_dir = str(sql._caller_dir) if sql._caller_dir is not None else None
        manifest_path = _merge_manifest_opt(sql.manifest_path, bundle_manifest)
        source = SQLFileSource(
            file_path=str(sql.file_path),
            base_path=base_path,
            caller_dir=caller_dir,
            append_sql_suffix=False,
            manifest_path=manifest_path,
            require_manifest_version=(
                sql.require_manifest_version or require_manifest_version
            ),
            prefer_compiled=sql.prefer_compiled or prefer_compiled_sql,
        )
        return SET_DURING_EXECUTION, source, merged_tv
    if sql_file is not None:
        cdir = (
            str(sql_caller_dir)
            if sql_caller_dir is not None
            else _detect_sql_caller_dir()
        )
        source = SQLFileSource(
            file_path=str(sql_file),
            caller_dir=cdir,
            search_dirs=tuple(str(entry) for entry in sql_search_dirs),
            append_sql_suffix=True,
            manifest_path=str(bundle_manifest) if bundle_manifest is not None else None,
            require_manifest_version=require_manifest_version,
            prefer_compiled=prefer_compiled_sql,
        )
        return SET_DURING_EXECUTION, source, tv_copy
    if sql is SET_DURING_EXECUTION:
        return SET_DURING_EXECUTION, CallableSQL(callable_name='unknown'), tv_copy
    return sql, StaticSQL(sql=cast('str', sql)), tv_copy


def _resolve_inputs(
    value: object,
    context: Mapping[str, Any],
    render_fn: Callable[[str], str] | None,
) -> Any:  # noqa: ANN401
    if _is_xcom_like(value):
        return cast('Any', value).resolve(context)
    if isinstance(value, str):
        return render_fn(value) if render_fn is not None else value
    if isinstance(value, dict):
        return {
            key: _resolve_inputs(item, context, render_fn)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_resolve_inputs(item, context, render_fn) for item in value]
    if isinstance(value, tuple):
        return tuple(_resolve_inputs(item, context, render_fn) for item in value)
    return value


def _build_transformation_definition(
    *,
    operation: OperationKind,
    provider: SQLProvider,
    source_conn: str | None,
    source_table: Table | Sequence[Table] | None,
    template_vars: Mapping[str, Any],
    dynamic_params: Mapping[str, Any],
    extra_input_containers: tuple[object, ...],
    query_params: Mapping[str, Any] | None,
    parameters: object = None,
    output: Table | None = None,
    write_mode: modes.WriteMode | None = None,
    policy: ExecutionPolicy,
    timestamp_column: str | None = None,
    as_dict: bool = True,
    named_sources: Sequence[tuple[str, Table]] = (),
    execution_engine: str | None = None,
    authored_dialect: str | None = None,
    execution_dialect: str | None = None,
) -> SQLTransformationDefinition:
    inputs = collect_table_inputs(
        source_table,
        dict(named_sources),
        template_vars,
        dynamic_params,
        *extra_input_containers,
    )
    return SQLTransformationDefinition(
        operation=operation,
        provider=provider,
        source_conn=source_conn,
        inputs=inputs,
        output=output,
        write_mode=write_mode,
        policy=policy,
        timestamp_column=timestamp_column,
        as_dict=as_dict,
        parameter_names=extract_parameter_names(query_params, parameters),
        named_sources=tuple(named_sources),
        execution_engine=execution_engine,
        authored_dialect=authored_dialect,
        execution_dialect=execution_dialect,
    )


def collect_inlet_assets(
    source_table: Table | Sequence[Table] | None = None,
    *containers: object,
) -> list[Asset]:
    """Collect unique Asset inlets from source_table and template/dynamic args."""
    tables: list[Table] = []
    _walk_tables(source_table, tables)
    for container in containers:
        _walk_tables(container, tables)
    seen: set[str] = set()
    assets: list[Asset] = []
    for tbl in tables:
        asset = tbl.as_asset()
        if is_transient_staging_uri(asset.uri):
            continue
        if asset.uri not in seen:
            seen.add(asset.uri)
            assets.append(asset)
    return assets


def _build_operator_openlineage(
    inlets: Sequence[Asset] | None,
    outlets: Sequence[Asset] | None,
    *tables: object,
    extra_schemas: Mapping[str, Mapping[str, str]] | None = None,
) -> object:
    """Build OpenLineage facets with extracted table and optional extra schemas."""
    schemas = extract_table_schemas(*tables)
    if extra_schemas:
        for uri, col_map in extra_schemas.items():
            if col_map and uri not in schemas:
                schemas[uri] = dict(col_map)
    resolved_inlets = inlets or []
    resolved_outlets = outlets or []
    if schemas:
        return build_openlineage_facets(
            resolved_inlets, resolved_outlets, schemas=schemas
        )
    return build_openlineage_facets(resolved_inlets, resolved_outlets)


def validate_named_sources(
    sources: Mapping[str, Table] | None,
) -> tuple[tuple[str, Table], ...]:
    """Validate a named-source declaration and return ordered ``(name, table)``."""
    if sources is None:
        return ()
    if not isinstance(sources, Mapping):
        raise TypeError(
            f'sources must be a mapping of name to Table, got {type(sources).__name__}'
        )
    pairs: list[tuple[str, Table]] = []
    for key, value in sources.items():
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f'source names must be non-empty strings, got {key!r}')
        if not isinstance(value, Table):
            raise TypeError(
                f'source {key!r} must be an airsql.Table, got {type(value).__name__}'
            )
        pairs.append((key, value))
    return tuple(pairs)


def _source_table_location(
    source_table: Table | Sequence[Table] | None,
) -> str | None:
    if source_table is None:
        return None
    if isinstance(source_table, Table):
        return source_table.location
    locs = {t.location for t in source_table if t.location is not None}
    if len(locs) > 1:
        _logger.warning(
            'Conflicting source_table locations %s; falling back to connection/default location',
            sorted(locs),
        )
        return None
    return next(iter(locs)) if len(locs) == 1 else None


def _check_conn_dialect(
    conn_id: str | None,
) -> Literal['bigquery', 'postgres'] | None:
    if not conn_id:
        return None
    try:
        ct = (BaseHook.get_connection(conn_id).conn_type or '').lower()
    except _CONN_ERRORS:
        return None
    if ct in _BQ_CONN_TYPES:
        return 'bigquery'
    if ct in _PG_CONN_TYPES:
        return 'postgres'
    return None


def _resolve_table_auto_outlets(
    op_kw: dict[str, Any],
    output_table: Table | None,
    airsql_auto_outlets: Sequence[Asset] | None,
) -> tuple[list[Asset], bool]:
    user_supplied = (
        ('outlets' in op_kw)
        if airsql_auto_outlets is None
        else (len(airsql_auto_outlets) == 0)
    )
    if output_table is not None and 'outlets' not in op_kw:
        auto_list = [output_table.as_asset()]
        op_kw['outlets'] = list(auto_list)
    elif airsql_auto_outlets is not None:
        auto_list = list(airsql_auto_outlets)
    else:
        auto_list = []
    return auto_list, user_supplied


def _merge_attrs(
    inst: 'SQLMergeOperator | DataFrameMergeOperator',
    cols: Sequence[str],
    upd: Sequence[str] | None,
    pre: bool,
    where: str | None,
) -> modes.Merge:
    inst.conflict_columns = list(cols)
    inst.update_columns = list(upd) if upd is not None else None
    inst.pre_truncate = pre
    inst.update_where = where
    return modes.Merge(tuple(cols), tuple(upd) if upd is not None else None, pre, where)


class BaseSQLOperator(BaseOperator):
    """Base Airflow operator for SQL execution and Jinja template rendering."""

    template_fields: Collection[str] = ('sql', 'template_vars', 'query_params')
    template_ext: Sequence[str] = ('.sql',)
    template_fields_renderers: ClassVar[dict[str, str]] = {'sql': 'sql'}
    _operation_kind: ClassVar[OperationKind] = 'write'
    bundle_manifest: str | None
    require_manifest_version: bool
    prefer_compiled_sql: bool
    last_active_bundle: 'ActiveBundle | None'
    last_bundle_artifact: 'PairedBundleArtifact | None'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        query_params: Mapping[str, Any] | None = None,
        location: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        job_timeout_ms: int | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None,
        maximum_bytes_billed: int | None = None,
        *,
        sql_file: str | Path | None = None,
        sql_search_dirs: Sequence[str | Path] = (),
        sql_caller_dir: str | Path | None = None,
        bundle_manifest: str | Path | None = None,
        require_manifest_version: bool = False,
        prefer_compiled_sql: bool = False,
        _sql_provider: SQLProvider | None = None,
        _extra_input_containers: tuple[object, ...] = (),
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: Mapping[str, Table] | None = None,
        execution_engine: str | ConnectorCapabilities | Table | None = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        source_schemas: 'SchemaCatalogInput | None' = None,
        source_stats: 'Mapping[str, TableStatistics] | None' = None,
        endpoint_capabilities: Mapping[str, ConnectorCapabilities] | None = None,
        federation_mappings: 'Sequence[FederationMapping]' = (),
        planner_policy: 'PlannerPolicy | None' = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        resolved_sql, provider, tv_copy = _init_sql_source(
            sql,
            sql_file,
            tuple(sql_search_dirs),
            sql_caller_dir,
            _sql_provider,
            template_vars,
            bundle_manifest=bundle_manifest,
            require_manifest_version=require_manifest_version,
            prefer_compiled_sql=prefer_compiled_sql,
        )
        named_sources = validate_named_sources(sources)
        dry_leg = bool(kwargs.pop('dry_run', False))
        op_kw, extra = split_operator_kwargs(kwargs)
        extra_containers = tuple(_extra_input_containers)
        inlets = collect_inlet_assets(
            source_table,
            tv_copy,
            extra,
            dynamic_params,
            *extra_containers,
            tuple(table for _, table in named_sources),
        )
        if inlets:
            op_kw.setdefault('inlets', inlets)
        super().__init__(**op_kw)
        self.sql, self.source_conn, self.is_dry_run = (
            resolved_sql,
            source_conn,
            dry_leg,
        )
        self.source_table = source_table
        self.template_vars: dict[str, Any] = tv_copy
        self.query_params: dict[str, Any] | None = (
            dict(query_params) if query_params is not None else None
        )
        self.location = location
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self.job_timeout_ms = job_timeout_ms
        self.priority = priority
        self.maximum_bytes_billed = maximum_bytes_billed
        self.deferrable = deferrable
        self.durable = durable
        self.poll_interval = poll_interval
        self.cancel_on_kill = cancel_on_kill
        self._active_bq_job: tuple[str, str | None, str | None] | None = None
        self._active_staging_registry: ActiveStagingRegistry | None = None
        self.last_execution_plan: SQLExecutionPlan | None = None
        self.last_execution_result: CrossEngineExecutionResult | None = None
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)
        self._sql_provider: SQLProvider = provider
        self._extra_input_containers: tuple[object, ...] = extra_containers
        self.sources: Mapping[str, Table] = MappingProxyType(dict(named_sources))
        self.execution_engine = execution_engine
        self.authored_dialect = authored_dialect
        self.execution_dialect = execution_dialect
        self.source_schemas = source_schemas
        self.source_stats: Mapping[str, TableStatistics] = MappingProxyType(
            dict(source_stats or {})
        )
        self.endpoint_capabilities: Mapping[str, ConnectorCapabilities] = (
            MappingProxyType(dict(endpoint_capabilities or {}))
        )
        self.federation_mappings: tuple[FederationMapping, ...] = tuple(
            federation_mappings
        )
        self.planner_policy: PlannerPolicy | None = planner_policy
        _init_bundle_attrs(
            self,
            provider,
            bundle_manifest,
            require_manifest_version,
            prefer_compiled_sql,
        )
        self.definition = self._build_definition()

    def _build_definition(
        self,
        *,
        operation: OperationKind | None = None,
        output: Table | None = None,
        write_mode: modes.WriteMode | None = None,
        timestamp_column: str | None = None,
        as_dict: bool = True,
    ) -> SQLTransformationDefinition:
        policy = ExecutionPolicy(
            dry_run=self.is_dry_run,
            location=self.location,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=self.priority,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )
        return _build_transformation_definition(
            operation=operation if operation is not None else self._operation_kind,
            provider=self._sql_provider,
            source_conn=self.source_conn,
            source_table=self.source_table,
            template_vars=self.template_vars,
            dynamic_params=self.dynamic_params,
            extra_input_containers=self._extra_input_containers,
            query_params=self.query_params,
            output=output,
            write_mode=write_mode,
            policy=policy,
            timestamp_column=timestamp_column,
            as_dict=as_dict,
            named_sources=tuple(self.sources.items()),
            execution_engine=_engine_name(self.execution_engine),
            authored_dialect=self.authored_dialect,
            execution_dialect=self.execution_dialect,
        )

    def inspect_static(self) -> StaticSQLInspection:
        """Return static inspection metadata for this operator's SQL source."""
        return self.definition.inspect_static()

    def explain(
        self,
        *,
        sql: str | None = None,
        planner_policy: 'PlannerPolicy | None' = None,
        schemas: 'SchemaCatalogInput | None' = None,
        source_stats: 'Mapping[str, TableStatistics] | None' = None,
        allow_callable: bool = False,
    ) -> 'SQLExecutionPlan':
        """Return the offline cross-engine execution plan for this operator.

        Offline planning never executes user callables by default; pass
        ``sql=...`` for pure offline planning, or opt in explicitly with
        ``allow_callable=True`` (note that opting in executes the callable and
        may perform side effects / I/O).
        """
        from airsql.planner.cross_engine import (  # noqa: PLC0415
            plan_execution as _plan_execution,
        )

        return _plan_execution(
            self,
            sql=sql,
            planner_policy=planner_policy,
            schemas=schemas,
            source_stats=source_stats,
            allow_callable=allow_callable,
        )

    def _effective_location(self) -> str | None:
        return self.definition.effective_location()

    def _resolve_conn_backend(self, conn_id: str) -> Backend:
        eff_loc = self._effective_location()
        if (
            eff_loc is None
            and self.lock_timeout is None
            and self.statement_timeout is None
            and self.job_timeout_ms is None
            and self.priority is None
            and self.maximum_bytes_billed is None
        ):
            return resolve_backend(conn_id)
        prio = (
            cast("Literal['INTERACTIVE', 'BATCH']", self.priority)
            if self.priority is not None
            else None
        )
        return resolve_backend(
            conn_id,
            location=eff_loc,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=prio,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        _render_sql(self, context, jinja_env)

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            getattr(self, 'output_table', None),
            getattr(self, 'ddl_output_table', None),
            self.source_table,
            tuple(self.sources.values()),
        )

    def _cleanup_active_cross_engine_staging(self) -> tuple[str, ...]:
        registry = self._active_staging_registry
        if registry is None:
            return ()
        return registry.cleanup_all(self.log)

    def on_kill(self) -> None:
        """Cancel any active BigQuery job and clean up cross-engine staging."""
        try:
            self._cleanup_active_cross_engine_staging()
        except Exception as exc:  # noqa: BLE001
            self.log.warning(
                'Failed to clean up active cross-engine staging on kill: %s',
                redact_secrets(str(exc)),
            )
        out = getattr(self, 'output_table', None)
        conn_id = self.source_conn or (out.conn_id if isinstance(out, Table) else None)
        _cancel_active_bq_job(
            self,
            conn_id,
            cancel_on_kill=self.cancel_on_kill,
            location=self._effective_location(),
        )

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            getattr(self, 'output_table', None),
            getattr(self, 'ddl_output_table', None),
            self.source_table,
            tuple(self.sources.values()),
        )


_KNOWN_DIALECT_ENGINES: dict[str, EngineKind] = {
    'postgres': EngineKind.POSTGRES,
    'postgresql': EngineKind.POSTGRES,
    'bigquery': EngineKind.BIGQUERY,
    'gcpbigquery': EngineKind.BIGQUERY,
    'google_cloud_platform': EngineKind.BIGQUERY,
    'alloydb': EngineKind.ALLOYDB,
}


def _engine_kind_from_dialect(dialect: str | None) -> EngineKind:
    if not dialect:
        return EngineKind.UNKNOWN
    return _KNOWN_DIALECT_ENGINES.get(dialect.strip().lower(), EngineKind.UNKNOWN)


def _validate_batch_size(batch_size: int) -> None:
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size < 1
    ):
        raise ValueError(
            f'batch_size must be a positive integer >= 1, got {batch_size!r}'
        )


def _pg_dest_name(table: Table) -> str:
    schema_name, table_name = table.effective_postgres_name()
    return f'{schema_name}.{table_name}' if schema_name else table_name


def _write_mode_to_if_exists(mode: modes.WriteMode) -> str:
    if isinstance(mode, modes.Append):
        return 'append'
    if isinstance(mode, modes.Replace):
        return 'truncate' if mode.truncate else 'replace'
    if isinstance(mode, modes.FailIfExists):
        return 'fail'
    raise ValueError(f'Unsupported write mode for staged Parquet load: {mode!r}')


def _write_mode_to_bq_disposition(mode: modes.WriteMode) -> str:
    if isinstance(mode, modes.Append):
        return 'WRITE_APPEND'
    if isinstance(mode, modes.Replace):
        return 'WRITE_TRUNCATE'
    if isinstance(mode, modes.FailIfExists):
        return 'WRITE_EMPTY'
    raise ValueError(f'Unsupported write mode for BigQuery transfer: {mode!r}')


def _bq_to_pg_mode_kwargs(mode: modes.WriteMode) -> dict[str, Any]:
    if isinstance(mode, modes.Append):
        return {'replace': False, 'create_if_missing': True, 'create_if_empty': True}
    if isinstance(mode, modes.Replace) and mode.reader_safe:
        return {
            'replace': True,
            'replace_mode': 'reader_safe',
            'replace_writer_lock': mode.writer_lock,
            'allow_empty_snapshot': mode.allow_empty_snapshot,
            'create_if_missing': False,
            'create_if_empty': False,
        }
    if isinstance(mode, modes.Replace) and mode.truncate:
        return {
            'replace': True,
            'replace_mode': 'truncate',
            'create_if_missing': True,
            'create_if_empty': True,
        }
    if isinstance(mode, modes.Merge):
        return {
            'replace': False,
            'conflict_columns': mode.conflict_columns,
            'update_where': mode.update_where,
            'create_if_missing': False,
            'create_if_empty': False,
        }
    if isinstance(mode, modes.DeleteInsert):
        return {
            'replace': False,
            'delete_where': mode.where,
            'create_if_missing': True,
            'create_if_empty': True,
        }
    raise ValueError(f'Unsupported write mode for BigQuery-to-Postgres: {mode!r}')


def _normalize_staging_scheme(scheme: str) -> str:
    normalized = scheme.strip().lower()
    return 'gs' if normalized == 'gcs' else normalized


def _prefix_for_staging(
    staging: StagingRoute | None,
    derived_key: tuple[str, str] | None,
    prefix: str | None,
) -> str | None:
    if staging is None or derived_key is None:
        return None
    key = (_normalize_staging_scheme(staging.scheme), staging.bucket)
    return prefix if key == derived_key else None


def _build_attempt_staging_uri(
    staging: StagingRoute,
    prefix: str | None,
    *,
    tag: str,
) -> str:
    parts = [
        p
        for p in (prefix.strip('/') if prefix else '', f'_airsql_xstg_{tag}.parquet')
        if p
    ]
    suffix = '/'.join(parts)
    if staging.scheme.lower() == 'file':
        base = staging.bucket.rstrip('/')
        return f'file://{base}/{suffix}' if base else f'file:///{suffix}'
    base = staging.bucket.strip('/')
    return f'{staging.scheme}://{base}/{suffix}'


def _merge_endpoint_capabilities(
    conn_id: str,
    passed: ConnectorCapabilities | None,
    dialect: str | None,
) -> ConnectorCapabilities | None:
    if passed is not None and passed.conn_id != conn_id:
        raise ValueError(
            f'Capabilities conn_id {passed.conn_id!r} does not match {conn_id!r}'
        )
    engine = _engine_kind_from_dialect(dialect)
    if passed is not None:
        merged = passed
        if (
            merged.engine is not EngineKind.UNKNOWN
            and engine is not EngineKind.UNKNOWN
            and merged.engine is not engine
            and not (
                merged.engine is EngineKind.ALLOYDB and engine is EngineKind.POSTGRES
            )
        ):
            raise ValueError(
                f'Capabilities engine {merged.engine.value!r} disagrees with '
                f'connection {conn_id!r} dialect {dialect!r}'
            )
        if merged.engine is EngineKind.UNKNOWN and engine is not EngineKind.UNKNOWN:
            merged = replace(merged, engine=engine)
        if dialect is not None and merged.provider_available is CapabilityState.UNKNOWN:
            merged = replace(merged, provider_available=CapabilityState.SUPPORTED)
        return merged
    if dialect is not None:
        return ConnectorCapabilities(
            conn_id=conn_id,
            engine=engine,
            provider_available=CapabilityState.SUPPORTED,
        )
    return None


_SAFE_PG_PART_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
_SAFE_BQ_PART_RE = re.compile(r'^[A-Za-z0-9_-]+$')
_VALID_CURSOR_DIALECTS = frozenset({'postgres', 'bigquery'})


def _build_cursor_render_context(
    op: object,
    context: Mapping[str, Any],
    extra_vars: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    rctx = dict(context)
    if 'params' in rctx:
        rctx['params'] = _sanitize_template_values(rctx['params'])
    rctx.update(getattr(op, 'template_vars', {}) or {})
    if extra_vars:
        rctx.update(extra_vars)
    return rctx


def _render_cursor_deferred_fields(
    op: 'SQLToTableOperator',
    context: Mapping[str, Any],
    jinja_env: object = None,
    *,
    extra_vars: Mapping[str, Any] | None = None,
) -> None:
    """Render non-SQL declarative fields without touching CursorStore."""
    base_render_fn = _make_renderer(op, context, jinja_env)
    rv = _rv(getattr(op, 'template_vars', {}) or {}, base_render_fn)
    op.template_vars = cast('dict[str, Any]', _sanitize_template_values(rv))
    raw_pk = getattr(op, '_asset_partition_key_template', op.asset_partition_key)
    if op.staging_path is None and raw_pk is None:
        return
    rctx = _build_cursor_render_context(op, context, extra_vars)
    render_fn = _make_renderer(op, rctx, jinja_env)
    if op.staging_path is not None:
        op.staging_path = cast(
            'StoragePathLike', _render_storage_path(op.staging_path, render_fn)
        )
    if raw_pk is not None:
        op.asset_partition_key = render_asset_partition_key(raw_pk, render_fn)


def _render_optional_cursor_bound(
    value: object, render_fn: Callable[[str], str]
) -> Any:  # noqa: ANN401
    if isinstance(value, str) and '{{' in value:
        return render_fn(value)
    return value


def _render_cursor_backfill(
    backfill: 'BackfillRange | None',
    render_fn: Callable[[str], str],
) -> 'BackfillRange | None':
    if backfill is None:
        return None
    start = _render_optional_cursor_bound(backfill.start, render_fn)
    end = _render_optional_cursor_bound(backfill.end, render_fn)
    if start == backfill.start and end == backfill.end:
        return backfill
    return replace(backfill, start=start, end=end)


def _is_nonzero_cursor_lookback(lookback: timedelta | int | None) -> bool:
    if lookback is None or isinstance(lookback, bool):
        return False
    if isinstance(lookback, timedelta):
        return lookback > timedelta(0)
    return lookback > 0


def _safe_cursor_table_ref(dst: Table, dialect: Literal['postgres', 'bigquery']) -> str:
    if dialect == 'bigquery':
        tid = dst.bigquery_table_id()
        parts = tid.split('.')
        if not parts or any(not _SAFE_BQ_PART_RE.fullmatch(p) for p in parts):
            raise ValueError(
                f'Invalid BigQuery table identifier for cursor watermark query: {tid!r}'
            )
        return f'`{tid}`'
    pg_name = _pg_dest_name(dst)
    parts = pg_name.split('.')
    if not parts or any(not _SAFE_PG_PART_RE.fullmatch(p) for p in parts):
        raise ValueError(
            f'Invalid PostgreSQL table identifier for cursor watermark query: {pg_name!r}'
        )
    return '.'.join(f'"{p}"' for p in parts)


def _parse_watermark_sql_row(
    first: Sequence[Any],
    spec: 'CursorSpec',
    row_count: int | None,
) -> WatermarkObservation:
    if len(first) == 1:
        return WatermarkObservation(max_value=first[0], row_count=row_count)
    if len(first) == 2:  # noqa: PLR2004
        if spec.tie_policy == 'composite':
            return WatermarkObservation(
                max_value=first[0], max_tie_value=first[1], row_count=row_count
            )
        return WatermarkObservation(
            min_value=first[0], max_value=first[1], row_count=row_count
        )
    if len(first) >= 3:  # noqa: PLR2004
        return WatermarkObservation(
            min_value=first[0],
            max_value=first[1],
            max_tie_value=first[2],
            row_count=row_count,
        )
    return WatermarkObservation(row_count=0)


def _query_target_max_observation(
    dst_bk: Backend,
    dst: Table,
    spec: 'CursorSpec',
    *,
    dialect: Literal['postgres', 'bigquery'],
    row_count: int | None,
) -> WatermarkObservation:
    if row_count == 0:
        return WatermarkObservation(row_count=0)
    from airsql.transfers._predicates import _quote_col  # noqa: PLC0415

    col = _quote_col(spec.column, dialect)
    tbl_ref = _safe_cursor_table_ref(dst, dialect)
    if spec.tie_policy == 'composite' and spec.tie_column is not None:
        tie_col = _quote_col(spec.tie_column, dialect)
        query = (
            f'SELECT {col}, {tie_col} FROM {tbl_ref} '  # noqa: S608
            f'WHERE {col} IS NOT NULL '
            f'ORDER BY {col} DESC, {tie_col} DESC LIMIT 1'
        )
        rows = dst_bk.read_records(query, as_dict=False)
        first = cast('Sequence[Any]', rows[0]) if rows else ()
        if not first or first[0] is None:
            return WatermarkObservation(row_count=0)
        return WatermarkObservation(
            max_value=first[0], max_tie_value=first[1], row_count=row_count
        )
    query = f'SELECT MIN({col}), MAX({col}) FROM {tbl_ref} WHERE {col} IS NOT NULL'  # noqa: S608
    rows = dst_bk.read_records(query, as_dict=False)
    first = cast('Sequence[Any]', rows[0]) if rows else ()
    if not first or first[1] is None:
        return WatermarkObservation(row_count=0)
    return WatermarkObservation(
        min_value=first[0], max_value=first[1], row_count=row_count
    )


def _init_cursor_state(
    op: 'SQLToTableOperator',
    cursor: 'CursorSpec | IncrementalCursor | None',
    cursor_store: 'CursorStore | None',
) -> None:
    op.cursor = (
        IncrementalCursor.from_input(cursor, store=cursor_store)
        if cursor is not None
        else None
    )
    op.last_cursor_window = None
    op.last_cursor_result = None
    op._active_cursor_session = None
    op._active_cursor_vars = {}
    op._cursor_rendered_watermark_sql = None
    op._cursor_sql_rendered = False
    op._jinja_env = None


def _run_cursor_extractor(
    cursor: IncrementalCursor,
    *,
    op: 'SQLToTableOperator',
    src: Backend | None,
    dst_bk: Backend | None,
    dst: Table | None,
    context: Mapping[str, Any],
    session: CursorSession,
    summary: modes.OperationSummary | None,
    row_count: int | None,
) -> WatermarkObservation | None:
    if cursor.watermark_extractor is None:
        raise ValueError(
            'watermark_extractor is required for watermark_strategy="extractor"'
        )
    commit_ctx = CursorCommitContext(
        summary=summary,
        window=session.window,
        context=context,
        source_backend=src,
        target_backend=dst_bk,
        output_table=dst,
        sql=cast('str', op.sql),
    )
    raw = cursor.watermark_extractor(commit_ctx)
    if raw is None or isinstance(raw, WatermarkObservation):
        return raw
    return WatermarkObservation(max_value=raw, row_count=row_count)


def _run_cursor_watermark_sql(
    cursor: IncrementalCursor,
    *,
    op: 'SQLToTableOperator',
    src: Backend | None,
    dst_bk: Backend | None,
    watermark_sql: str | None,
    row_count: int | None,
) -> WatermarkObservation:
    if watermark_sql is None:
        raise ValueError('watermark_sql is required for watermark_strategy="sql"')
    bk = dst_bk if cursor.watermark_conn == 'target' else src
    if bk is None:
        raise ValueError(
            f'Backend unavailable for watermark_conn={cursor.watermark_conn!r}'
        )
    rows = bk.read_records(watermark_sql, params=op.query_params, as_dict=False)
    if not rows or not rows[0]:
        return WatermarkObservation(row_count=0)
    return _parse_watermark_sql_row(
        cast('Sequence[Any]', rows[0]), cursor.spec, row_count
    )


def _cursor_needs_target_backend(
    cursor: IncrementalCursor,
    session: CursorSession,
    *,
    is_dry_run: bool,
) -> bool:
    if is_dry_run or session.is_backfill or session.already_committed_for_run:
        return False
    strategy = cursor.watermark_strategy
    if cursor.watermark_extractor is not None or strategy == 'extractor':
        return True
    if cursor.watermark_sql is not None or strategy == 'sql':
        return cursor.watermark_conn == 'target'
    if strategy == 'upper_bound' or (
        strategy == 'auto' and session.window.upper_bound is not None
    ):
        return False
    return strategy in {'auto', 'target_max'}


class SQLToTableOperator(BaseSQLOperator):
    """Unified operator executing SQL server-side or across databases into a table."""

    _operation_kind: ClassVar[OperationKind] = 'write'
    template_fields: Collection[str] = (
        *BaseSQLOperator.template_fields,
        'staging_path',
        'asset_partition_key',
    )
    cursor: IncrementalCursor | None
    last_cursor_window: 'CursorWindow | None'
    last_cursor_result: 'CursorRunResult | None'
    _active_cursor_session: CursorSession | None
    _active_cursor_vars: dict[str, Any]
    _cursor_rendered_watermark_sql: str | None
    _cursor_sql_rendered: bool
    _jinja_env: object

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        mode: modes.WriteMode | None = None,
        dry_run_flag: bool = False,
        timestamp_column: str | None = None,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        ddl_output_table: 'Table | None' = None,
        *,
        batch_size: int = 50_000,
        staging_routes: Sequence[StagingRoute] = (),
        staging_path: 'StoragePathLike | None' = None,
        planner_policy: 'PlannerPolicy | None' = None,
        source_capabilities: ConnectorCapabilities | None = None,
        target_capabilities: ConnectorCapabilities | None = None,
        schema_contract: 'SchemaContract | None' = None,
        estimated_rows: int | None = None,
        estimated_bytes: int | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        checks: 'CheckInput | Sequence[CheckInput] | None' = None,
        post_publish_checks: 'CheckInput | Sequence[CheckInput] | None' = None,
        publication_strategy: modes.PublicationStrategy = 'auto',
        staging_schema: str | None = None,
        staging_dataset: str | None = None,
        validation_timeout: float | None = None,
        approval_token: 'ApprovalTokenInput' = None,
        approval_secret_key: bytes | None = None,
        staged_validation: 'StagedValidationConfig | None' = None,
        cursor: 'CursorSpec | IncrementalCursor | None' = None,
        cursor_store: 'CursorStore | None' = None,
        _airsql_auto_outlets: Sequence[Asset] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        _validate_batch_size(batch_size)
        validate_asset_partition_key_spec(asset_partition_key)
        if staging_path is not None and not _has_jinja_template(staging_path):
            parse_storage_path(staging_path)
        if cursor is None and cursor_store is not None:
            raise ValueError('cursor_store requires cursor to be configured')
        mode_value: modes.WriteMode = mode if mode is not None else modes.Append()
        is_ddl = isinstance(mode_value, modes.ExecuteDDL)
        if cursor is not None and is_ddl:
            raise ValueError(
                'Incremental cursors are not supported with ExecuteDDL mode'
            )
        operation: OperationKind
        def_output: Table | None
        if is_ddl:
            operation, def_output = 'ddl', ddl_output_table or output_table
        else:
            operation, def_output = 'write', output_table
        auto_list, user_supplied = _resolve_table_auto_outlets(
            kwargs, def_output, _airsql_auto_outlets
        )
        if (
            is_ddl
            and ddl_output_table is not None
            and ddl_output_table.location is not None
            and kwargs.get('location') is None
        ):
            kwargs['location'] = ddl_output_table.location
        super().__init__(
            sql=sql,
            source_conn=source_conn,
            source_table=source_table,
            template_vars=template_vars,
            dynamic_params=dynamic_params,
            planner_policy=planner_policy,
            **kwargs,
        )
        init_auto_outlets(self, auto_list, user_supplied=user_supplied)
        stored_output = (
            None if is_ddl and ddl_output_table is not None else output_table
        )
        self.output_table, self.timestamp_column = stored_output, timestamp_column
        self.mode: modes.WriteMode = mode_value
        self.is_dry_run = dry_run_flag or self.is_dry_run
        self.ddl_output_table = ddl_output_table
        self.batch_size = batch_size
        self.staging_routes: tuple[StagingRoute, ...] = tuple(staging_routes)
        self.staging_path: StoragePathLike | None = staging_path
        self.source_capabilities = source_capabilities
        self.target_capabilities = target_capabilities
        self.schema_contract: SchemaContract | None = schema_contract
        self.estimated_rows = estimated_rows
        self.estimated_bytes = estimated_bytes
        self.asset_partition_key: AssetPartitionKeyInput = asset_partition_key
        self._asset_partition_key_template: AssetPartitionKeyInput = asset_partition_key
        self.last_summary: modes.OperationSummary | None = None
        self.last_routing_decision: TransferRoutingDecision | None = None
        self.staged_validation: StagedValidationConfig | None = (
            resolve_staged_validation_config(
                checks=checks,
                post_publish_checks=post_publish_checks,
                publication_strategy=publication_strategy,
                staging_schema=staging_schema,
                staging_dataset=staging_dataset,
                validation_timeout=validation_timeout,
                approval_token=approval_token,
                approval_secret_key=approval_secret_key,
                staged_validation=staged_validation,
                mode=mode_value,
            )
        )
        self.last_staged_result: StagedPublishResult | None = None
        _init_cursor_state(self, cursor, cursor_store)
        self.definition = self._build_definition(
            operation=operation,
            output=def_output,
            write_mode=self.mode,
            timestamp_column=timestamp_column,
        )

    def _target_assets(self) -> list[Asset]:
        target = self.output_table or self.ddl_output_table
        runtime = [target.as_asset()] if target is not None else []
        return list(resolve_target_assets(self, runtime))

    def _publish_outcome(
        self,
        context: Mapping[str, Any] | None,
        summary: modes.OperationSummary,
        *,
        dry: bool = False,
    ) -> None:
        self.last_summary = summary
        if dry or summary.dry_run:
            suppress_auto_outlets(self, self._target_assets() or None)
            return
        rows_measured = not (
            isinstance(self.mode, modes.ExecuteDDL) and summary.rows_loaded == 0
        )
        publish_write_metrics(
            self,
            context,
            summary=summary,
            target_assets=self._target_assets(),
            metrics=WriteMetrics(rows_measured=rows_measured),
            partition_key=self.asset_partition_key,
        )

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Render SQL template fields, staging path, and asset partition key."""
        if self.cursor is not None:
            self._jinja_env = jinja_env
            _render_cursor_deferred_fields(self, context, jinja_env)
            return
        super().render_template_fields(context, jinja_env)
        raw_pk = getattr(
            self, '_asset_partition_key_template', self.asset_partition_key
        )
        if self.staging_path is None and raw_pk is None:
            return
        rctx = dict(context)
        if 'params' in rctx:
            rctx['params'] = _sanitize_template_values(rctx['params'])
        rctx.update(self.template_vars)
        render_fn = _make_renderer(self, rctx, jinja_env)
        if self.staging_path is not None:
            self.staging_path = cast(
                'StoragePathLike', _render_storage_path(self.staging_path, render_fn)
            )
        if raw_pk is not None:
            self.asset_partition_key = render_asset_partition_key(raw_pk, render_fn)

    def _resolve_cursor_dialect(
        self, src_dialect: str | None = None
    ) -> Literal['postgres', 'bigquery']:
        raw: str | None = None
        if self.cursor is not None and self.cursor.spec.dialect is not None:
            raw = self.cursor.spec.dialect
        elif src_dialect is not None:
            raw = src_dialect
        elif self.source_conn is not None:
            raw = _check_conn_dialect(self.source_conn)
        if raw is None and self.output_table is not None:
            raw = self.output_table.resolve_dialect()
        if raw is None:
            return 'postgres'
        if raw not in _VALID_CURSOR_DIALECTS:
            raise ValueError(
                f'Unsupported cursor SQL dialect {raw!r}; '
                "expected 'postgres' or 'bigquery'"
            )
        return cast("Literal['postgres', 'bigquery']", raw)

    def _clear_active_cursor_state(self) -> None:
        self._active_cursor_session = None
        self._active_cursor_vars = {}
        self._cursor_rendered_watermark_sql = None

    def _render_cursor_watermark_sql(
        self,
        rctx: Mapping[str, Any],
        cursor_vars: Mapping[str, Any],
    ) -> str | None:
        if self.cursor is None or self.cursor.watermark_sql is None:
            return None
        wm_ctx = {**rctx, **cursor_vars, 'output_table': self.output_table}
        wm_render_fn = _make_renderer(self, wm_ctx, self._jinja_env)
        return wm_render_fn(self.cursor.watermark_sql)

    def _prepare_cursor_for_execution(
        self, context: Mapping[str, Any]
    ) -> dict[str, Any]:
        if self.cursor is None:
            return {}
        if self._active_cursor_session is not None:
            return dict(self._active_cursor_vars)
        spec = self.cursor.spec
        rctx = _build_cursor_render_context(self, context)
        render_fn = _make_renderer(self, rctx, self._jinja_env)
        eff_upper = _render_optional_cursor_bound(self.cursor.upper_bound, render_fn)
        eff_backfill = _render_cursor_backfill(self.cursor.backfill, render_fn)
        if isinstance(self.mode, modes.Append) and (
            _is_nonzero_cursor_lookback(spec.lookback) or spec.tie_policy == 'inclusive'
        ):
            self.log.warning(
                'Cursor %r uses Append mode with lookback=%r and tie_policy=%r; '
                'overlapping windows or inclusive ties may insert duplicate rows. '
                'Prefer Merge/DeleteInsert mode or downstream deduplication.',
                spec.name,
                spec.lookback,
                spec.tie_policy,
            )
        session = CursorManager(store=self.cursor.store).begin_run(
            spec,
            context=context,
            upper_bound=eff_upper,
            backfill=eff_backfill,
            detect_airflow_backfill=self.cursor.detect_airflow_backfill,
            dry_run=self.is_dry_run,
        )
        self._active_cursor_session = session
        self.last_cursor_window = session.window
        cursor_vars = session.window.to_template_vars(
            dialect=self._resolve_cursor_dialect()
        )
        self._active_cursor_vars = dict(cursor_vars)
        self._cursor_rendered_watermark_sql = self._render_cursor_watermark_sql(
            rctx, cursor_vars
        )
        return dict(cursor_vars)

    def _is_duplicate_noop_cursor(self) -> bool:
        session = self._active_cursor_session
        return (
            session is not None
            and session.already_committed_for_run
            and session.fencing_token == 0
        )

    def _finish_duplicate_noop_retry(self) -> str:
        session = self._active_cursor_session
        cursor = self.cursor
        if session is None or cursor is None:
            raise RuntimeError('No active duplicate no-op cursor session to finish')
        self.last_cursor_result = CursorManager(store=cursor.store).commit_run(session)
        suppress_auto_outlets(self, self._target_assets() or None)
        self._clear_active_cursor_state()
        return str(self.output_table)

    def _abort_active_cursor(self, reason: str) -> None:
        session = self._active_cursor_session
        cursor = self.cursor
        if session is None or cursor is None:
            self._clear_active_cursor_state()
            return
        try:
            CursorManager(store=cursor.store).abort_run(session, reason=reason)
        finally:
            self._clear_active_cursor_state()

    def _render_with_cursor_vars(
        self,
        context: Mapping[str, Any],
        cursor_vars: Mapping[str, Any],
    ) -> None:
        _render_sql(
            self,
            context,
            self._jinja_env,
            extra_vars=cursor_vars,
            skip_sql=self._cursor_sql_rendered,
        )
        if (
            self.cursor is not None
            and self.cursor.watermark_sql is not None
            and self._cursor_rendered_watermark_sql is None
        ):
            rctx = _build_cursor_render_context(self, context)
            self._cursor_rendered_watermark_sql = self._render_cursor_watermark_sql(
                rctx, cursor_vars
            )

    def _resolve_cursor_observation(
        self,
        *,
        src: Backend | None,
        dst_bk: Backend | None,
        dst: Table | None,
        context: Mapping[str, Any],
        session: CursorSession,
        summary: modes.OperationSummary | None,
        watermark_sql: str | None,
    ) -> WatermarkObservation | None:
        cursor = self.cursor
        if cursor is None:
            return None
        strategy = cursor.watermark_strategy
        row_count = summary.rows_loaded if summary is not None else None
        if cursor.watermark_extractor is not None or strategy == 'extractor':
            return _run_cursor_extractor(
                cursor,
                op=self,
                src=src,
                dst_bk=dst_bk,
                dst=dst,
                context=context,
                session=session,
                summary=summary,
                row_count=row_count,
            )
        if watermark_sql is not None or strategy == 'sql':
            return _run_cursor_watermark_sql(
                cursor,
                op=self,
                src=src,
                dst_bk=dst_bk,
                watermark_sql=watermark_sql,
                row_count=row_count,
            )
        if strategy == 'upper_bound' or (
            strategy == 'auto' and session.window.upper_bound is not None
        ):
            return WatermarkObservation(
                max_value=session.window.upper_bound, row_count=row_count
            )
        if (
            strategy in {'auto', 'target_max'}
            and dst is not None
            and dst_bk is not None
        ):
            bk_dialect = getattr(dst_bk, 'dialect', None)
            eff_dialect = self._resolve_cursor_dialect(
                bk_dialect if isinstance(bk_dialect, str) else None
            )
            return _query_target_max_observation(
                dst_bk, dst, cursor.spec, dialect=eff_dialect, row_count=row_count
            )
        return None

    def _commit_active_cursor(
        self,
        context: Mapping[str, Any],
        *,
        src: Backend | None,
        dst_bk: Backend | None,
        dst: Table | None,
        summary: modes.OperationSummary | None,
    ) -> None:
        session = self._active_cursor_session
        cursor = self.cursor
        if session is None or cursor is None:
            return
        if self.is_dry_run or session.is_backfill or session.already_committed_for_run:
            self.last_cursor_result = CursorManager(store=cursor.store).commit_run(
                session
            )
        else:
            obs = self._resolve_cursor_observation(
                src=src,
                dst_bk=dst_bk,
                dst=dst,
                context=context,
                session=session,
                summary=summary,
                watermark_sql=self._cursor_rendered_watermark_sql,
            )
            self.last_cursor_result = CursorManager(store=cursor.store).commit_run(
                session, observation=obs
            )
        self._clear_active_cursor_state()

    def _commit_deferred_cursor(
        self,
        context: Mapping[str, Any],
        *,
        bk: Backend,
        summary: modes.OperationSummary,
        session: CursorSession | None,
        state: Mapping[str, Any],
    ) -> None:
        cursor = self.cursor
        if session is None or cursor is None:
            return
        if session.dry_run or session.is_backfill or session.already_committed_for_run:
            self.last_cursor_result = CursorManager(store=cursor.store).commit_run(
                session
            )
            return
        raw_wm_sql = state.get('cursor_watermark_sql')
        wm_sql = raw_wm_sql if isinstance(raw_wm_sql, str) else None
        obs = self._resolve_cursor_observation(
            src=bk,
            dst_bk=bk,
            dst=self.output_table,
            context=context,
            session=session,
            summary=summary,
            watermark_sql=wm_sql,
        )
        self.last_cursor_result = CursorManager(store=cursor.store).commit_run(
            session, observation=obs
        )

    def _staging_routes_and_prefix(
        self,
    ) -> tuple[tuple[StagingRoute, ...], tuple[str, str] | None, str | None]:
        if self.staging_path is not None and _has_jinja_template(self.staging_path):
            raise ValueError(
                'staging_path contains unrendered Jinja template; '
                'render template fields before planning/execution'
            )
        routes = list(self.staging_routes)
        if self.staging_path is None:
            return tuple(routes), None, None
        parsed, conn_id = parse_storage_path(self.staging_path)
        scheme = _normalize_staging_scheme(parsed.protocol or 'file')
        if parsed.bucket:
            bucket = parsed.bucket
            prefix = parsed.key.strip('/') or None
        else:
            clean_p = (parsed.path or '').rstrip('/') or '/'
            bucket = clean_p
            prefix = None
        derived = StagingRoute(
            bucket=bucket,
            scheme=scheme,
            formats=('parquet',),
            conn_id=conn_id,
        )
        existing_keys = {
            (_normalize_staging_scheme(r.scheme), r.bucket) for r in routes
        }
        if (scheme, bucket) not in existing_keys:
            routes.append(derived)
        return tuple(routes), (scheme, bucket), prefix

    def plan_execution(
        self,
        *,
        src_dialect: str | None = None,
        dst_dialect: str | None = None,
        dry_run: bool | None = None,
        module_checker: Callable[[str], bool] | None = None,
    ) -> TransferRoutingDecision:
        """Compute the capability-aware routing decision without side effects."""
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        if self.output_table is None:
            raise ValueError(f'output_table is required for {self.__class__.__name__}.')
        dst = self.output_table
        src_conn = _merge_endpoint_capabilities(
            self.source_conn, self.source_capabilities, src_dialect
        )
        if src_conn is None:
            src_conn = ConnectorCapabilities(conn_id=self.source_conn)
        src_caps = describe_connection(
            src_conn,
            check_provider=(src_dialect is None),
            resolve_remote=False,
            module_checker=module_checker,
        )
        dst_conn = _merge_endpoint_capabilities(
            dst.conn_id, self.target_capabilities, dst_dialect
        )
        dst_caps = describe_table_capabilities(
            dst,
            connector=dst_conn,
            check_provider=(dst_dialect is None),
            resolve_remote=False,
            module_checker=module_checker,
        )
        routes, _, _ = self._staging_routes_and_prefix()
        eff_contract = (
            self.schema_contract
            if self.schema_contract is not None
            else dst.schema_contract
        )
        req = TransferRoutingRequest(
            source=src_caps,
            destination=dst_caps,
            write_mode=self.mode,
            schema_contract=eff_contract,
            staging_routes=routes,
            has_query_params=bool(self.query_params),
            has_timestamp_column=self.timestamp_column is not None,
            is_session_temp_target=(dst.temporary and dst.temporary_mode == 'session'),
            deferrable=self.deferrable,
            dry_run=self.is_dry_run if dry_run is None else dry_run,
            estimated_rows=self.estimated_rows,
            estimated_bytes=self.estimated_bytes,
        )
        policy = (
            self.planner_policy
            if self.planner_policy is not None
            else default_operator_routing_policy()
        )
        return plan_transfer_execution(req, policy, module_checker=module_checker)

    def _execute_deferrable_ddl(
        self,
        src: Backend,
        context: 'Context',
    ) -> str:
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        _, deadline_iso = _compute_deadline_iso(
            self,
            context,
            conn_id=self.source_conn,
            job_timeout_ms=self.job_timeout_ms,
            durable=self.durable,
        )
        opts = _make_submit_opts(
            self,
            context=context,
            durable=self.durable,
            deferrable=True,
            deadline_iso=deadline_iso,
            params=self.query_params,
            location=self._effective_location(),
        )
        handle, job = cast('Any', src).submit_ddl(self.sql, options=opts)
        if handle.state == 'active':
            _defer_bq_job(
                self,
                src,
                handle,
                context=context,
                durable=self.durable,
                poll_interval=self.poll_interval,
                cancel_on_kill=self.cancel_on_kill,
                extra_state={'return_value': 'ddl', 'conn_id': self.source_conn},
            )
        summary = _finalize_sql_outcome(
            src, handle, context=context, durable=self.durable, job=job
        )
        self._publish_outcome(context, summary)
        self.log.info(summary.to_log_summary())
        return 'ddl'

    def _execute_deferrable_write(
        self,
        src: Backend,
        dst_bk: Backend,
        dst: Table,
        m: modes.WriteMode,
        context: 'Context',
    ) -> str:
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        exec_dst, is_temp, existed_before = _resolve_exec_temp(
            dst_bk, dst, dry_run=False
        )
        created_by_us = False
        deferred = False

        def _mark_created() -> None:
            nonlocal created_by_us
            created_by_us = True

        on_created = _mark_created if is_temp else None
        try:
            _, deadline_iso = _compute_deadline_iso(
                self,
                context,
                conn_id=self.source_conn,
                job_timeout_ms=self.job_timeout_ms,
                durable=self.durable,
            )
            opts = _make_submit_opts(
                self,
                context=context,
                durable=self.durable,
                deferrable=True,
                deadline_iso=deadline_iso,
                params=self.query_params,
                on_table_created=on_created,
                location=self._effective_location(),
            )
            handle, job = cast('Any', src).submit_sql_to_table(
                self.sql, exec_dst, m, options=opts
            )
            created_by_us = created_by_us or (
                is_temp
                and not existed_before
                and handle.claimed_table_created is not None
            )
            if handle.state == 'active':
                extra_state: dict[str, Any] = {
                    'return_value': str(dst),
                    'conn_id': self.source_conn,
                    **_temp_extra_state(
                        exec_dst,
                        is_temp=is_temp,
                        existed_before=existed_before,
                        created_by_us=created_by_us,
                    ),
                }
                if self._active_cursor_session is not None:
                    extra_state['cursor_session'] = (
                        self._active_cursor_session.to_deferred_dict()
                    )
                    extra_state['cursor_watermark_sql'] = (
                        self._cursor_rendered_watermark_sql
                    )
                _defer_bq_job(
                    self,
                    src,
                    handle,
                    context=context,
                    durable=self.durable,
                    poll_interval=self.poll_interval,
                    cancel_on_kill=self.cancel_on_kill,
                    extra_state=extra_state,
                )
            summary = _finalize_sql_outcome(
                src, handle, context=context, durable=self.durable, job=job
            )
            self._publish_outcome(context, summary)
            self.log.info(summary.to_log_summary())
            return str(dst)
        except _DEFERRED_CLS:
            deferred = True
            raise
        finally:
            if not deferred:
                _safe_drop_temp(
                    self.log,
                    dst_bk,
                    exec_dst,
                    dry_run=False,
                    created_by_us=created_by_us,
                    existed_before=existed_before,
                )

    def _run_sync_ddl(self, src: Backend, context: 'Context', *, dry: bool) -> str:
        if not dry and _is_bigquery_backend(src):
            summary = cast('Any', src).execute_ddl(
                self.sql,
                dry_run=False,
                params=self.query_params,
                context=context,
                durable=self.durable,
            )
        else:
            summary = src.execute_ddl(self.sql, dry_run=dry, params=self.query_params)
        self._publish_outcome(context, summary, dry=dry)
        self.log.info(summary.to_log_summary())
        return 'ddl'

    def _dispatch_bq_to_pg(
        self,
        dst_bk: Backend,
        dst: Table,
        exec_dst: Table,
        m: modes.WriteMode,
        context: 'Context',
        *,
        transfer_mode: Literal['direct_arrow', 'gcs_staging'],
        staging: StagingRoute | None,
        prefix: str | None,
        is_temp: bool,
        existed_before: bool,
        on_created: Callable[[], None] | None,
        eff_contract: 'SchemaContract | None',
        t0: float,
    ) -> modes.OperationSummary:
        from airsql.transfers.bigquery_postgres import (  # noqa: PLC0415
            BigQueryToPostgresOperator,
        )

        mode_kw = _bq_to_pg_mode_kwargs(m)
        extra_kw: dict[str, Any] = {}
        if transfer_mode == 'gcs_staging':
            assert staging is not None  # noqa: S101
            extra_kw['gcs_bucket'] = staging.bucket
            extra_kw['gcs_temp_path'] = (
                f'{prefix}/{uuid4().hex[:12]}' if prefix else None
            )
            extra_kw['cleanup_temp_files'] = True
        op = BigQueryToPostgresOperator(
            task_id=f'{self.task_id}__transfer',
            transfer_mode=transfer_mode,
            sql=self.sql,
            postgres_conn_id=dst.conn_id,
            gcp_conn_id=cast('str', self.source_conn),
            destination_table=_pg_dest_name(exec_dst),
            check_source_exists=False,
            emit_asset=False,
            schema_contract=eff_contract,
            batch_size=self.batch_size,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            location=self._effective_location(),
            maximum_bytes_billed=self.maximum_bytes_billed,
            job_timeout_ms=self.job_timeout_ms,
            **mode_kw,
            **extra_kw,
        )
        try:
            op.execute(context)
        finally:
            if is_temp and not existed_before and on_created is not None:
                try:
                    if dst_bk.table_exists(exec_dst):
                        on_created()
                except Exception as exc:  # noqa: BLE001
                    self.log.warning(
                        'Failed to check temp table existence for %s: %s',
                        exec_dst,
                        redact_secrets(str(exc)),
                    )
        return op.last_summary or modes.OperationSummary(
            f'bq_to_pg_{transfer_mode}',
            0,
            0,
            0,
            time.monotonic() - t0,
            None,
            transfer_mode,
        )

    def _dispatch_pg_to_bq(
        self,
        dst_bk: Backend,
        dst: Table,
        exec_dst: Table,
        m: modes.WriteMode,
        context: 'Context',
        *,
        staging: StagingRoute,
        prefix: str | None,
        is_temp: bool,
        existed_before: bool,
        on_created: Callable[[], None] | None,
        t0: float,
    ) -> modes.OperationSummary:
        from airsql.transfers.postgres_bigquery import (  # noqa: PLC0415
            PostgresToBigQueryOperator,
        )

        if isinstance(m, modes.FailIfExists) and dst_bk.table_exists(exec_dst):
            raise ValueError(f'Table {dst} already exists')
        op = PostgresToBigQueryOperator(
            task_id=f'{self.task_id}__transfer',
            postgres_conn_id=cast('str', self.source_conn),
            gcp_conn_id=dst.conn_id,
            sql=self.sql,
            destination_project_dataset_table=exec_dst.bigquery_table_id(),
            gcs_bucket=staging.bucket,
            gcs_temp_path=f'{prefix}/{uuid4().hex[:12]}' if prefix else None,
            write_disposition=_write_mode_to_bq_disposition(m),
            use_temp_file=False,
            cleanup_temp_files=True,
            check_source_exists=False,
            create_if_empty=True,
            emit_asset=False,
            batch_size=self.batch_size,
            partition_by=exec_dst.partition_by,
            partition_type=(
                exec_dst.partition_type.value if exec_dst.partition_type else 'DAY'
            ),
            cluster_fields=exec_dst.cluster_by,
            dataset_location=self._effective_location(),
        )
        try:
            op.execute(context)
        finally:
            if is_temp and not existed_before and on_created is not None:
                try:
                    if dst_bk.table_exists(exec_dst):
                        on_created()
                except Exception as exc:  # noqa: BLE001
                    self.log.warning(
                        'Failed to check temp table existence for %s: %s',
                        exec_dst,
                        redact_secrets(str(exc)),
                    )
        return getattr(op, 'last_summary', None) or modes.OperationSummary(
            'pg_to_bq_gcs_staging',
            0,
            0,
            0,
            time.monotonic() - t0,
            None,
            'gcs_staging',
        )

    def _dispatch_object_storage_staged(
        self,
        src: Backend,
        dst_bk: Backend,
        exec_dst: Table,
        m: modes.WriteMode,
        *,
        staging: StagingRoute,
        prefix: str | None,
        ts: str | None,
        is_temp: bool,
        existed_before: bool,
        on_created: Callable[[], None] | None,
        t0: float,
    ) -> modes.OperationSummary:
        stage_uri = _build_attempt_staging_uri(staging, prefix, tag=uuid4().hex[:12])
        export_res = _file_io.export_sql_to_parquet(
            src,
            self.sql,
            stage_uri,
            options=_file_io.ExportOptions(
                storage_conn_id=staging.conn_id,
                batch_size=self.batch_size,
                dry_run=False,
            ),
            params=self.query_params,
            log=self.log,
        )
        try:
            load_res = _file_io.load_parquet_to_table(
                dst_bk,
                exec_dst,
                export_res.ref,
                options=_file_io.LoadOptions(
                    if_exists=_write_mode_to_if_exists(m),
                    storage_conn_id=staging.conn_id,
                    batch_size=self.batch_size,
                    create_if_missing=True,
                    create_if_empty=True,
                    timestamp_column=ts,
                    dry_run=False,
                ),
                log=self.log,
            )
            return modes.OperationSummary(
                operation_type=f'staged_write_{type(m).__name__.lower()}',
                rows_extracted=export_res.summary.rows_extracted,
                rows_loaded=load_res.summary.rows_loaded,
                rows_skipped=load_res.summary.rows_skipped,
                duration_seconds=time.monotonic() - t0,
                file_size_mb=export_res.summary.file_size_mb,
                format_used='parquet',
                bytes_processed=export_res.summary.bytes_processed,
            )
        finally:
            if is_temp and not existed_before and on_created is not None:
                try:
                    if dst_bk.table_exists(exec_dst):
                        on_created()
                except Exception as exc:  # noqa: BLE001
                    self.log.warning(
                        'Failed to check temp table existence for %s: %s',
                        exec_dst,
                        redact_secrets(str(exc)),
                    )
            for uri in export_res.written_uris:
                try:
                    resolve_storage_path(uri, conn_id=staging.conn_id).unlink(
                        missing_ok=True
                    )
                except Exception as exc:  # noqa: BLE001
                    self.log.warning(
                        'Failed to clean up staging object %s: %s',
                        uri,
                        redact_secrets(str(exc)),
                    )

    def _run_cross_conn_write(
        self,
        src: Backend,
        dst_bk: Backend,
        dst: Table,
        exec_dst: Table,
        m: modes.WriteMode,
        context: 'Context',
        *,
        dry: bool,
        ts: str | None,
        eff_contract: 'SchemaContract | None',
        is_temp: bool,
        existed_before: bool,
        on_created: Callable[[], None] | None,
    ) -> modes.OperationSummary:
        decision = self.plan_execution(
            src_dialect=getattr(src, 'dialect', None),
            dst_dialect=getattr(dst_bk, 'dialect', None),
            dry_run=dry,
        )
        self.last_routing_decision = decision
        self.log.info('%s', decision.format_log_message())
        selected = decision.require_selected()
        if dry:
            return modes.OperationSummary(
                type(m).__name__.lower(),
                0,
                0,
                0,
                0.0,
                None,
                selected.route.value,
                dry_run=True,
            )
        t0 = time.monotonic()
        _, derived_key, prefix = self._staging_routes_and_prefix()
        if selected.strategy is ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW:
            return self._dispatch_bq_to_pg(
                dst_bk,
                dst,
                exec_dst,
                m,
                context,
                transfer_mode='direct_arrow',
                staging=None,
                prefix=None,
                is_temp=is_temp,
                existed_before=existed_before,
                on_created=on_created,
                eff_contract=eff_contract,
                t0=t0,
            )
        if selected.strategy is ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING:
            staging = selected.staging_route
            assert staging is not None  # noqa: S101
            return self._dispatch_bq_to_pg(
                dst_bk,
                dst,
                exec_dst,
                m,
                context,
                transfer_mode='gcs_staging',
                staging=staging,
                prefix=_prefix_for_staging(staging, derived_key, prefix),
                is_temp=is_temp,
                existed_before=existed_before,
                on_created=on_created,
                eff_contract=eff_contract,
                t0=t0,
            )
        if selected.strategy is ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING:
            staging = selected.staging_route
            assert staging is not None  # noqa: S101
            return self._dispatch_pg_to_bq(
                dst_bk,
                dst,
                exec_dst,
                m,
                context,
                staging=staging,
                prefix=_prefix_for_staging(staging, derived_key, prefix),
                is_temp=is_temp,
                existed_before=existed_before,
                on_created=on_created,
                t0=t0,
            )
        if selected.strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED:
            staging = selected.staging_route
            assert staging is not None  # noqa: S101
            return self._dispatch_object_storage_staged(
                src,
                dst_bk,
                exec_dst,
                m,
                staging=staging,
                prefix=_prefix_for_staging(staging, derived_key, prefix),
                ts=ts,
                is_temp=is_temp,
                existed_before=existed_before,
                on_created=on_created,
                t0=t0,
            )
        from airsql._cross_conn import (  # noqa: PLC0415
            CrossConnWriteOptions,
            execute_cross_connection_write,
        )

        return execute_cross_connection_write(
            src,
            dst_bk,
            self.sql,
            exec_dst,
            m,
            options=CrossConnWriteOptions(
                batch_size=self.batch_size,
                timestamp_column=ts,
                schema_contract=eff_contract,
                dry_run=False,
            ),
            params=self.query_params,
            on_table_created=on_created,
            log=self.log,
        )

    def _materialize_staged_cross_conn_summary(
        self,
        src: Backend,
        dst_bk: Backend,
        dst: Table,
        candidate: Table,
        context: 'Context',
        *,
        eff_contract: 'SchemaContract | None',
    ) -> modes.OperationSummary:
        if candidate.temporary and candidate.temporary_mode == 'session':
            from airsql._cross_conn import (  # noqa: PLC0415
                CrossConnWriteOptions,
                execute_cross_connection_write,
            )

            return execute_cross_connection_write(
                src,
                dst_bk,
                cast('str', self.sql),
                candidate,
                modes.Replace(truncate=False),
                options=CrossConnWriteOptions(
                    batch_size=self.batch_size,
                    timestamp_column=self.timestamp_column,
                    schema_contract=None,
                    dry_run=False,
                ),
                params=self.query_params,
                log=self.log,
            )
        return self._run_cross_conn_write(
            src,
            dst_bk,
            dst,
            candidate,
            modes.Replace(truncate=False),
            context,
            dry=False,
            ts=self.timestamp_column,
            eff_contract=eff_contract,
            is_temp=False,
            existed_before=False,
            on_created=None,
        )

    def _execute_staged_write(
        self,
        src: Backend,
        dst_bk: Backend,
        dst: Table,
        m: modes.WriteMode,
        context: 'Context',
    ) -> str:
        if not isinstance(m, modes.Replace):
            raise ValueError(  # noqa: TRY004
                'Staged validation is only supported with Replace write mode, '
                f'got {type(m).__name__}'
            )
        cfg = self.staged_validation
        if cfg is None:
            raise ValueError('staged_validation configuration is required')
        suppress_auto_outlets(self, self._target_assets() or None)
        eff_contract = (
            self.schema_contract
            if self.schema_contract is not None
            else dst.schema_contract
        )
        materialize_fn: (
            Callable[[Table], tuple[int, list[str], int | None, tuple[str, ...]]] | None
        ) = None
        if self.source_conn != dst.conn_id:

            def _materialize_cross_conn(
                candidate: Table,
            ) -> tuple[int, list[str], int | None, tuple[str, ...]]:
                summary = self._materialize_staged_cross_conn_summary(
                    src,
                    dst_bk,
                    dst,
                    candidate,
                    context,
                    eff_contract=eff_contract,
                )
                matched_cols, warnings = _validate_postgres_cross_conn_candidate(
                    dst_bk,
                    candidate,
                    dst,
                    eff_contract=eff_contract,
                    publication_strategy=cfg.publication_strategy,
                    warnings=summary.validation_warnings,
                )
                return (
                    summary.rows_loaded,
                    matched_cols,
                    summary.bytes_processed,
                    warnings,
                )

            materialize_fn = _materialize_cross_conn
        try:
            result = execute_staged_replace(
                src_backend=src,
                dst_backend=dst_bk,
                sql=cast('str', self.sql),
                target=dst,
                mode=m,
                config=cfg,
                context=context,
                task_id=self.task_id,
                definition=self.definition,
                params=self.query_params,
                schema_contract=eff_contract,
                operator_template_vars=self.template_vars,
                jinja_env=getattr(self, '_jinja_env', None),
                materialize_fn=materialize_fn,
                log=self.log,
                routing_decision=self.last_routing_decision,
            )
        except StagedValidationError as exc:
            if exc.publish_result is not None:
                self.last_staged_result = exc.publish_result
            suppress_auto_outlets(self, self._target_assets() or None)
            raise
        except Exception:
            suppress_auto_outlets(self, self._target_assets() or None)
            raise
        self.last_staged_result = result
        self._publish_outcome(context, result.summary, dry=False)
        self.log.info(result.summary.to_log_summary())
        return str(dst)

    def _run_sync_write(
        self,
        src: Backend,
        dst_bk: Backend,
        dst: Table,
        m: modes.WriteMode,
        context: 'Context',
        *,
        dry: bool,
    ) -> str:
        if self.staged_validation is not None and not dry:
            return self._execute_staged_write(src, dst_bk, dst, m, context)
        ts = self.timestamp_column
        eff_contract = (
            self.schema_contract
            if self.schema_contract is not None
            else dst.schema_contract
        )
        exec_dst, is_temp, existed_before = _resolve_exec_temp(dst_bk, dst, dry_run=dry)
        created_by_us = False

        def _mark_created() -> None:
            nonlocal created_by_us
            created_by_us = True

        on_created = _mark_created if is_temp else None
        try:
            if isinstance(m, modes.ExecuteDDL) or self.source_conn == dst.conn_id:
                src_dialect = getattr(src, 'dialect', None)
                dst_dialect = getattr(dst_bk, 'dialect', None)
                if not isinstance(m, modes.ExecuteDDL) and src_dialect and dst_dialect:
                    try:
                        decision = self.plan_execution(
                            src_dialect=src_dialect,
                            dst_dialect=dst_dialect,
                            dry_run=dry,
                        )
                        self.last_routing_decision = decision
                        self.log.info('%s', decision.format_log_message())
                    except Exception as exc:  # noqa: BLE001
                        self.log.debug(
                            'Same-connection routing decision unavailable: %s',
                            redact_secrets(str(exc)),
                        )
                exec_kw: dict[str, Any] = {}
                if self.schema_contract is not None:
                    exec_kw['schema_contract'] = eff_contract
                if not dry and _is_bigquery_backend(src):
                    s = cast('Any', src).execute_sql_to_table(
                        self.sql,
                        exec_dst,
                        m,
                        dry_run=False,
                        timestamp_column=ts,
                        params=self.query_params,
                        on_table_created=on_created,
                        context=context,
                        durable=self.durable,
                        **exec_kw,
                    )
                else:
                    s = src.execute_sql_to_table(
                        self.sql,
                        exec_dst,
                        m,
                        dry_run=dry,
                        timestamp_column=ts,
                        params=self.query_params,
                        on_table_created=on_created,
                        **exec_kw,
                    )
                self._publish_outcome(context, s, dry=dry)
            else:
                s = self._run_cross_conn_write(
                    src,
                    dst_bk,
                    dst,
                    exec_dst,
                    m,
                    context,
                    dry=dry,
                    ts=ts,
                    eff_contract=eff_contract,
                    is_temp=is_temp,
                    existed_before=existed_before,
                    on_created=on_created,
                )
                self._publish_outcome(context, s, dry=dry)
                if dry:
                    return str(dst)
            self.log.info(s.to_log_summary())
            return str(dst)
        finally:
            _safe_drop_temp(
                self.log,
                dst_bk,
                exec_dst,
                dry_run=dry,
                created_by_us=created_by_us,
                existed_before=existed_before,
            )

    def _execute_cross_engine_sources(self, context: 'Context') -> str:
        if self.output_table is None:
            raise ValueError(f'output_table is required for {self.__class__.__name__}.')
        dst = self.output_table
        execution_engine: str | ConnectorCapabilities | Table = (
            self.execution_engine or dst
        )
        if (
            self.deferrable
            and not self.is_dry_run
            and (
                any(src.conn_id != dst.conn_id for src in self.sources.values())
                or dst.db_type == 'postgres'
            )
        ):
            raise ValueError(
                'deferrable=True is only supported for same-connection '
                'BigQuery operations.'
            )
        routes, _, prefix = self._staging_routes_and_prefix()
        endpoint_capabilities = dict(self.endpoint_capabilities)
        for caps in (self.source_capabilities, self.target_capabilities):
            if caps is not None and caps.conn_id:
                endpoint_capabilities.setdefault(caps.conn_id, caps)
        eff_contract = (
            self.schema_contract
            if self.schema_contract is not None
            else dst.schema_contract
        )
        from airsql.planner.cross_engine_exec import (  # noqa: PLC0415
            ActiveStagingRegistry as _ActiveStagingRegistry,
        )
        from airsql.planner.cross_engine_exec import (  # noqa: PLC0415
            execute_cross_engine_materialization,
        )

        registry = _ActiveStagingRegistry()
        self._active_staging_registry = registry
        try:
            result = execute_cross_engine_materialization(
                sql=self.sql,
                sources=self.sources,
                destination=dst,
                execution_engine=execution_engine,
                mode=self.mode,
                context=context,
                authored_dialect=self.authored_dialect,
                execution_dialect=self.execution_dialect,
                planner_policy=self.planner_policy,
                source_schemas=self.source_schemas,
                source_stats=self.source_stats,
                endpoint_capabilities=endpoint_capabilities,
                staging_routes=routes,
                staging_prefix=prefix,
                federation_mappings=self.federation_mappings,
                batch_size=self.batch_size,
                timestamp_column=self.timestamp_column,
                schema_contract=eff_contract,
                params=self.query_params,
                dry_run=self.is_dry_run,
                durable=self.durable,
                staging_registry=registry,
                backend_resolver=self._resolve_conn_backend,
                log=self.log,
                task_id=self.task_id,
            )
        finally:
            self._active_staging_registry = None
        self.last_execution_plan = result.plan
        self.last_execution_result = result
        self._publish_outcome(context, result.summary, dry=self.is_dry_run)
        self.log.info(result.summary.to_log_summary())
        return str(dst)

    def _validate_deferrable_write(self, src: Backend, dst: Table) -> None:
        if self.staged_validation is not None:
            raise ValueError('deferrable=True is not supported with staged validation')
        if self.cursor is not None and self.cursor.watermark_extractor is not None:
            raise ValueError(
                'deferrable=True is not supported with callable watermark_extractor'
            )
        if not _is_bigquery_backend(src) or self.source_conn != dst.conn_id:
            raise ValueError(
                'deferrable=True is only supported for same-connection '
                'BigQuery operations.'
            )

    def _dispatch_table_operation(
        self, context: 'Context'
    ) -> tuple[str, Backend | None, Backend | None, Table | None]:
        if self.sources and not isinstance(self.mode, modes.ExecuteDDL):
            if self.staged_validation is not None:
                raise ValueError(
                    'Staged validation is not supported with cross-engine '
                    'sources=... execution'
                )
            ret = self._execute_cross_engine_sources(context)
            dst = self.output_table
            dst_bk: Backend | None = None
            if (
                dst is not None
                and self.cursor is not None
                and self._active_cursor_session is not None
                and _cursor_needs_target_backend(
                    self.cursor,
                    self._active_cursor_session,
                    is_dry_run=self.is_dry_run,
                )
            ):
                dst_bk = self._resolve_conn_backend(dst.conn_id)
            return ret, None, dst_bk, dst
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        src, m, dry = (
            self._resolve_conn_backend(self.source_conn),
            self.mode,
            self.is_dry_run,
        )
        if isinstance(m, modes.ExecuteDDL) and self.output_table is None:
            if self.deferrable and not dry:
                if not _is_bigquery_backend(src):
                    raise ValueError(
                        'deferrable=True is only supported for BigQuery connections '
                        f'(got {src.dialect}).'
                    )
                return self._execute_deferrable_ddl(src, context), src, None, None
            return self._run_sync_ddl(src, context, dry=dry), src, None, None
        if self.output_table is None:
            raise ValueError(f'output_table is required for {self.__class__.__name__}.')
        dst = self.output_table
        dst_bk = (
            src
            if self.source_conn == dst.conn_id
            else self._resolve_conn_backend(dst.conn_id)
        )
        if self.deferrable and not dry:
            self._validate_deferrable_write(src, dst)
            return (
                self._execute_deferrable_write(src, dst_bk, dst, m, context),
                src,
                dst_bk,
                dst,
            )
        return (
            self._run_sync_write(src, dst_bk, dst, m, context, dry=dry),
            src,
            dst_bk,
            dst,
        )

    def _execute_with_cursor(self, context: 'Context') -> str:
        ctx = cast('Mapping[str, Any]', context)
        try:
            cursor_vars = self._prepare_cursor_for_execution(ctx)
            if self._is_duplicate_noop_cursor():
                return self._finish_duplicate_noop_retry()
            if not self._cursor_sql_rendered:
                self._render_with_cursor_vars(ctx, cursor_vars)
            self._cursor_sql_rendered = False
            _resolve_exec_sql(self, context)
            self.last_summary = None
            result, src, dst_bk, dst = self._dispatch_table_operation(context)
            self._commit_active_cursor(
                ctx, src=src, dst_bk=dst_bk, dst=dst, summary=self.last_summary
            )
        except _DEFERRED_CLS:
            self._clear_active_cursor_state()
            raise
        except BaseException as exc:
            self._abort_active_cursor(type(exc).__name__)
            raise
        else:
            return result

    def execute(self, context: 'Context') -> str:
        if self.cursor is not None:
            return self._execute_with_cursor(context)
        _resolve_exec_sql(self, context)
        result, _, _, _ = self._dispatch_table_operation(context)
        return result

    def execute_complete(
        self,
        context: 'Context',
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> str:
        """Finalize a deferred BigQuery SQL or DDL job on a fresh worker."""
        state: dict[str, Any] = (
            dict(deferred_state) if deferred_state is not None else {}
        )
        handle: BigQueryJobHandle | None = None
        bk: Any = None
        deferred_cursor_session: CursorSession | None = None
        try:
            raw_cs = state.get('cursor_session')
            if self.cursor is not None and isinstance(raw_cs, Mapping):
                deferred_cursor_session = CursorSession.from_deferred_dict(
                    raw_cs, self.cursor.spec
                )
            handle, state = _recover_bq_handle(
                context,
                event,
                deferred_state=deferred_state,
                conn_id=self.source_conn,
                durable=self.durable,
            )
            if (
                deferred_cursor_session is None
                and self.cursor is not None
                and isinstance((post_cs := state.get('cursor_session')), Mapping)
            ):
                deferred_cursor_session = CursorSession.from_deferred_dict(
                    post_cs, self.cursor.spec
                )
            conn_id = _require_conn_id(
                state.get('conn_id') or handle.conn_id or self.source_conn, self
            )
            bk = resolve_backend(
                conn_id,
                location=handle.location,
                job_timeout_ms=self.job_timeout_ms,
            )
            deadline_dt = resolve_deadline_utc(deadline_iso=handle.deadline_iso)
            remaining = _check_deadline_or_cancel(
                bk,
                handle,
                deadline_dt,
                context=context,
                durable=self.durable,
                cancel_on_kill=self.cancel_on_kill,
                label=handle.operation,
            )
            timeout_s = remaining.total_seconds() if remaining is not None else None
            summary = _finalize_sql_outcome(
                bk,
                handle,
                context=context,
                durable=self.durable,
                timeout=timeout_s,
            )
            self._publish_outcome(context, summary)
            self._commit_deferred_cursor(
                cast('Mapping[str, Any]', context),
                bk=bk,
                summary=summary,
                session=deferred_cursor_session,
                state=state,
            )
            self.log.info(summary.to_log_summary())
            default_ret = 'ddl' if self.output_table is None else str(self.output_table)
            return str(state.get('return_value') or default_ret)
        except BaseException as exc:
            if (
                deferred_cursor_session is not None
                and self.cursor is not None
                and not deferred_cursor_session.committed
            ):
                CursorManager(store=self.cursor.store).abort_run(
                    deferred_cursor_session, reason=type(exc).__name__
                )
            if isinstance(exc, Exception):
                _cleanup_claimed_shell_best_effort(bk, self.source_conn, handle, state)
            raise
        finally:
            _cleanup_deferred_temp(self.log, bk, self.source_conn, handle, state)


class SQLDataFrameOperator(BaseSQLOperator):
    """Operator executing SQL and returning a pandas or Polars DataFrame.

    Args:
        df_type: Target DataFrame engine (``'pandas'`` or ``'polars'``).
            Selecting ``'polars'`` lazily requires the optional
            ``airsql[polars]`` extra and is supported on ``postgres``,
            ``bigquery``, ``trino``, and ``duckdb`` backends. When
            ``do_xcom_push=True`` inside an Airflow task context, a fast
            XCom/serde probe guards against unserializable Polars payloads.
    """

    _operation_kind: ClassVar[OperationKind] = 'dataframe'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        *,
        df_type: DataFrameType = 'pandas',
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        self.df_type: DataFrameType = validate_df_type(df_type)
        super().__init__(
            sql=sql,
            source_conn=source_conn,
            source_table=source_table,
            template_vars=template_vars,
            dynamic_params=dynamic_params,
            **kwargs,
        )

    def execute(self, context: 'Context') -> Any:  # noqa: ANN401
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        bk = self._resolve_conn_backend(self.source_conn)
        t0 = time.monotonic()
        if self.deferrable:
            if not _is_bigquery_backend(bk):
                raise ValueError(
                    'deferrable=True is only supported for BigQuery connections '
                    f'(got {bk.dialect}).'
                )
            if self.df_type == 'polars':
                df = _submit_or_defer_bq_read(
                    self,
                    bk,
                    operation='dataframe',
                    context=context,
                    df_type='polars',
                    finalize_fn=lambda b, h, j: b.finalize_read_dataframe(
                        h, job=j, df_type='polars'
                    ),
                )
            else:
                df = _submit_or_defer_bq_read(
                    self,
                    bk,
                    operation='dataframe',
                    context=context,
                    finalize_fn=lambda b, h, j: b.finalize_read_dataframe(h, job=j),
                )
        elif self.df_type == 'polars':
            df = read_backend_dataframe(
                bk,
                self.sql,
                params=self.query_params,
                df_type='polars',
                context=context,
                durable=self.durable,
                is_bigquery=_is_bigquery_backend(bk),
            )
        elif _is_bigquery_backend(bk):
            df = cast('Any', bk).read_dataframe(
                self.sql,
                params=self.query_params,
                context=context,
                durable=self.durable,
            )
        else:
            df = bk.read_dataframe(self.sql, params=self.query_params)
        if self.df_type == 'polars':
            guard_polars_xcom_handoff(
                df, do_xcom_push=self.do_xcom_push, context=context
            )
        dur = time.monotonic() - t0
        fmt = 'polars' if self.df_type == 'polars' else 'dataframe'
        s = modes.OperationSummary(
            'dataframe', len(df), duration_seconds=dur, format_used=fmt
        )
        self.log.info(s.to_log_summary())
        return df

    def execute_complete(
        self,
        context: 'Context',
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> Any:  # noqa: ANN401
        """Finalize a deferred BigQuery DataFrame read on a fresh worker."""
        t0 = time.monotonic()
        if self.df_type == 'polars':
            df = _resolve_read_complete(
                self,
                context,
                event,
                deferred_state=deferred_state,
                finalize_fn=lambda b, h, t: b.finalize_read_dataframe(
                    h, timeout=t, df_type='polars'
                ),
            )
            guard_polars_xcom_handoff(
                df, do_xcom_push=self.do_xcom_push, context=context
            )
        else:
            df = _resolve_read_complete(
                self,
                context,
                event,
                deferred_state=deferred_state,
                finalize_fn=lambda b, h, t: b.finalize_read_dataframe(h, timeout=t),
            )
        dur = time.monotonic() - t0
        fmt = 'polars' if self.df_type == 'polars' else 'dataframe'
        s = modes.OperationSummary(
            'dataframe', len(df), duration_seconds=dur, format_used=fmt
        )
        self.log.info(s.to_log_summary())
        return df


class SQLRecordsOperator(BaseSQLOperator):
    """Operator executing SQL and returning list records without pandas."""

    _operation_kind: ClassVar[OperationKind] = 'records'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        *,
        as_dict: bool = True,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            sql=sql,
            source_conn=source_conn,
            source_table=source_table,
            template_vars=template_vars,
            dynamic_params=dynamic_params,
            **kwargs,
        )
        self.as_dict = as_dict
        self.definition = self._build_definition(as_dict=as_dict)

    def execute(
        self, context: 'Context'
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        bk = self._resolve_conn_backend(self.source_conn)
        t0 = time.monotonic()
        if self.deferrable:
            if not _is_bigquery_backend(bk):
                raise ValueError(
                    'deferrable=True is only supported for BigQuery connections '
                    f'(got {bk.dialect}).'
                )
            recs = _submit_or_defer_bq_read(
                self,
                bk,
                operation='records',
                context=context,
                finalize_fn=lambda b, h, j: b.finalize_read_records(
                    h, as_dict=self.as_dict, job=j
                ),
            )
        elif _is_bigquery_backend(bk):
            recs = cast('Any', bk).read_records(
                self.sql,
                params=self.query_params,
                as_dict=self.as_dict,
                context=context,
                durable=self.durable,
            )
        else:
            recs = bk.read_records(
                self.sql, params=self.query_params, as_dict=self.as_dict
            )
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'records', len(recs), duration_seconds=dur, format_used='records'
        )
        self.log.info(s.to_log_summary())
        return recs

    def execute_complete(
        self,
        context: 'Context',
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        """Finalize a deferred BigQuery records read on a fresh worker."""
        t0 = time.monotonic()
        recs = _resolve_read_complete(
            self,
            context,
            event,
            deferred_state=deferred_state,
            finalize_fn=lambda b, h, t: b.finalize_read_records(
                h, as_dict=self.as_dict, timeout=t
            ),
        )
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'records', len(recs), duration_seconds=dur, format_used='records'
        )
        self.log.info(s.to_log_summary())
        return recs


class SQLScalarOperator(BaseSQLOperator):
    """Operator executing SQL and returning a single scalar value without pandas."""

    _operation_kind: ClassVar[OperationKind] = 'scalar'

    def execute(self, context: 'Context') -> object:
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        bk = self._resolve_conn_backend(self.source_conn)
        t0 = time.monotonic()
        if self.deferrable:
            if not _is_bigquery_backend(bk):
                raise ValueError(
                    'deferrable=True is only supported for BigQuery connections '
                    f'(got {bk.dialect}).'
                )
            val = _submit_or_defer_bq_read(
                self,
                bk,
                operation='scalar',
                context=context,
                finalize_fn=lambda b, h, j: b.finalize_read_scalar(h, job=j),
            )
        elif _is_bigquery_backend(bk):
            val = cast('Any', bk).read_scalar(
                self.sql,
                params=self.query_params,
                context=context,
                durable=self.durable,
            )
        else:
            val = bk.read_scalar(self.sql, params=self.query_params)
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'scalar',
            1 if val is not None else 0,
            duration_seconds=dur,
            format_used='scalar',
        )
        self.log.info(s.to_log_summary())
        return val

    def execute_complete(
        self,
        context: 'Context',
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> object:
        """Finalize a deferred BigQuery scalar read on a fresh worker."""
        t0 = time.monotonic()
        val = _resolve_read_complete(
            self,
            context,
            event,
            deferred_state=deferred_state,
            finalize_fn=lambda b, h, t: b.finalize_read_scalar(h, timeout=t),
        )
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'scalar',
            1 if val is not None else 0,
            duration_seconds=dur,
            format_used='scalar',
        )
        self.log.info(s.to_log_summary())
        return val


class DataFrameToTableOperator(BaseOperator):
    """Unified operator writing a pandas DataFrame to a destination table."""

    template_fields: Collection[str] = (
        'dataframe',
        'op_args',
        'op_kwargs',
        'asset_partition_key',
    )

    def __init__(
        self,
        dataframe: Any,  # noqa: ANN401
        output_table: 'Table',
        mode: modes.WriteMode | None = None,
        timestamp_column: str | None = None,
        dry_run_flag: bool = False,
        dynamic_params: dict[str, Any] | None = None,
        dataframe_callable: Callable[..., Any] | None = None,
        op_args: Sequence[Any] | None = None,
        op_kwargs: Mapping[str, Any] | None = None,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        job_timeout_ms: int | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        _airsql_auto_outlets: Sequence[Asset] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if dataframe is None and dataframe_callable is None:
            raise ValueError('Either dataframe or dataframe_callable must be provided.')
        validate_asset_partition_key_spec(asset_partition_key)
        op_kw, extra = split_operator_kwargs(kwargs)
        auto_list, user_supplied = _resolve_table_auto_outlets(
            op_kw, output_table, _airsql_auto_outlets
        )
        super().__init__(**op_kw)
        init_auto_outlets(self, auto_list, user_supplied=user_supplied)
        self.dataframe, self.output_table = dataframe, output_table
        self.dataframe_callable = dataframe_callable
        self.op_args: tuple[Any, ...] = tuple(op_args) if op_args is not None else ()
        self.op_kwargs: dict[str, Any] = (
            dict(op_kwargs) if op_kwargs is not None else {}
        )
        self.mode: modes.WriteMode = mode if mode is not None else modes.Append()
        self.timestamp_column, self.is_dry_run = timestamp_column, dry_run_flag
        self.deferrable = deferrable
        self.durable = durable
        self.poll_interval = poll_interval
        self.cancel_on_kill = cancel_on_kill
        self.job_timeout_ms = job_timeout_ms
        self.asset_partition_key: AssetPartitionKeyInput = asset_partition_key
        self._asset_partition_key_template: AssetPartitionKeyInput = asset_partition_key
        self._active_bq_job: tuple[str, str | None, str | None] | None = None
        self._last_df_schema: dict[str, str] = {}
        self.last_summary: modes.OperationSummary | None = None
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Render template fields while preserving 1-arg partition key callables."""
        raw_pk = getattr(self, '_asset_partition_key_template', None)
        if raw_pk is not None and not callable(raw_pk):
            self.asset_partition_key = raw_pk
        render_with_partition_key_guard(
            self, super().render_template_fields, context, jinja_env
        )

    def _publish_outcome(
        self,
        context: Mapping[str, Any] | None,
        summary: modes.OperationSummary,
        *,
        dry: bool = False,
    ) -> None:
        self.last_summary = summary
        target_assets = resolve_target_assets(self, [self.output_table.as_asset()])
        publish_write_metrics(
            self,
            context,
            summary=summary,
            target_assets=target_assets,
            dry_run=dry or summary.dry_run,
            partition_key=self.asset_partition_key,
        )

    def _resolve_df_backend(self) -> Backend:
        if self.job_timeout_ms is not None:
            return resolve_backend(
                self.output_table.conn_id, job_timeout_ms=self.job_timeout_ms
            )
        return resolve_backend(self.output_table.conn_id)

    def _resolve_exec_out_from_state(self, state: Mapping[str, Any]) -> Table:
        if not state.get('is_temp') or not state.get('exec_table_name'):
            return self.output_table
        temp_mode = _coerce_temporary_mode(state.get('temporary_mode'))
        proj = state.get('exec_project')
        loc = state.get('exec_location')
        return Table(
            conn_id=self.output_table.conn_id,
            table_name=str(state['exec_table_name']),
            project=proj if isinstance(proj, str) else None,
            location=loc if isinstance(loc, str) else None,
            temporary=True,
            temporary_mode=temp_mode,
            db_type='bigquery',
        )

    def on_kill(self) -> None:
        """Cancel any active BigQuery job when the task is killed."""
        _cancel_active_bq_job(
            self,
            self.output_table.conn_id,
            cancel_on_kill=self.cancel_on_kill,
            location=self.output_table.location,
        )

    def _resolve_dataframe(self, context: 'Context') -> 'pd.DataFrame':
        pd = require_module('pandas', extra='dataframe', feature=type(self).__name__)

        if self.dataframe is not None:
            df = _resolve_xcom(self.dataframe, context)
            label = type(self).__name__
        else:
            fn = self.dataframe_callable
            if fn is None:
                raise ValueError(
                    'Either dataframe or dataframe_callable must be provided.'
                )
            args = _resolve_xcom(self.op_args, context)
            kwargs = _resolve_xcom(self.op_kwargs, context)
            df = fn(*args, **kwargs)
            label = getattr(fn, '__name__', type(self).__name__)
        if not isinstance(df, pd.DataFrame):
            raise TypeError(
                f'{label} must return a pandas DataFrame or provide dataframe='
            )
        self._last_df_schema = {
            str(col): str(dtype)
            for col, dtype in zip(df.columns, df.dtypes, strict=False)
        }
        return df

    def _run_df_stage_dml(
        self,
        bk: Any,  # noqa: ANN401
        exec_out: Table,
        *,
        stage_table_id: str,
        stage_columns: Sequence[str],
        rows_input: int,
        return_value: str,
        deadline_iso: str | None,
        context: 'Context',
        temp_state: Mapping[str, Any],
    ) -> str:
        if not isinstance(self.mode, (modes.Merge, modes.DeleteInsert)):
            raise TypeError(
                f'Unsupported staged mode {type(self.mode).__name__} for '
                f'{type(self).__name__}'
            )
        opts_phase2 = _make_submit_opts(
            self,
            context=context,
            durable=self.durable,
            deferrable=True,
            deadline_iso=deadline_iso,
            phase_key='stage_dml',
            location=exec_out.location,
            project=exec_out.project,
        )
        dml_handle, dml_job = bk.submit_staged_dataframe_dml(
            stage_table_id=stage_table_id,
            stage_columns=stage_columns,
            target=exec_out,
            mode=self.mode,
            rows_input=rows_input,
            options=opts_phase2,
        )
        if dml_handle.state == 'active':
            extra_state = {
                **dict(temp_state),
                'df_phase': 'stage_dml',
                'return_value': return_value,
                'stage_table_id': stage_table_id,
                'conn_id': self.output_table.conn_id,
                'deadline_iso': dml_handle.deadline_iso or deadline_iso,
            }
            _defer_bq_job(
                self,
                bk,
                dml_handle,
                context=context,
                durable=self.durable,
                poll_interval=self.poll_interval,
                cancel_on_kill=self.cancel_on_kill,
                extra_state=extra_state,
            )
        summary = _finalize_sql_outcome(
            bk,
            dml_handle,
            context=context,
            durable=self.durable,
            job=dml_job,
        )
        self._publish_outcome(context, summary)
        self.log.info(summary.to_log_summary())
        return return_value

    def _execute_deferrable_direct(
        self,
        bk: Any,  # noqa: ANN401
        df: 'pd.DataFrame',
        exec_out: Table,
        out: Table,
        context: 'Context',
        *,
        is_temp: bool,
        existed_before: bool,
        on_created: Callable[[], None] | None,
        created_flag: list[bool],
    ) -> str:
        _, deadline_iso = _compute_deadline_iso(
            self,
            context,
            conn_id=out.conn_id,
            job_timeout_ms=self.job_timeout_ms,
            durable=self.durable,
            phase_key='main',
        )
        opts = _make_submit_opts(
            self,
            context=context,
            durable=self.durable,
            deferrable=True,
            deadline_iso=deadline_iso,
            phase_key='main',
            on_table_created=on_created,
            location=exec_out.location,
            project=exec_out.project,
        )
        handle, job = bk.submit_load_dataframe(
            df,
            exec_out,
            self.mode,
            timestamp_column=self.timestamp_column,
            options=opts,
        )
        created_flag[0] = created_flag[0] or (
            is_temp and not existed_before and handle.claimed_table_created is not None
        )
        if handle.state == 'active':
            extra_state = {
                'df_phase': 'direct',
                'return_value': str(out),
                'conn_id': out.conn_id,
                **_temp_extra_state(
                    exec_out,
                    is_temp=is_temp,
                    existed_before=existed_before,
                    created_by_us=created_flag[0],
                ),
            }
            _defer_bq_job(
                self,
                bk,
                handle,
                context=context,
                durable=self.durable,
                poll_interval=self.poll_interval,
                cancel_on_kill=self.cancel_on_kill,
                extra_state=extra_state,
            )
        summary = _finalize_load_outcome(
            bk, handle, context=context, durable=self.durable, job=job
        )
        self._publish_outcome(context, summary)
        self.log.info(summary.to_log_summary())
        return str(out)

    def _execute_deferrable_staged(
        self,
        bk: Any,  # noqa: ANN401
        df: 'pd.DataFrame',
        exec_out: Table,
        out: Table,
        context: 'Context',
        *,
        temp_state: Mapping[str, Any],
    ) -> str:
        if (
            isinstance(self.mode, modes.Merge)
            and self.mode.pre_truncate
            and len(df) == 0
        ):
            raise ValueError(
                'Refusing to pre_truncate target with 0 rows in source DataFrame'
            )
        _, deadline_iso = _compute_deadline_iso(
            self,
            context,
            conn_id=out.conn_id,
            job_timeout_ms=self.job_timeout_ms,
            durable=self.durable,
            phase_key='stage_load',
        )
        stage_tid = _build_stage_table_id(
            bk, exec_out, context=context, durable=self.durable, df=df
        )
        opts_phase1 = _make_submit_opts(
            self,
            context=context,
            durable=self.durable,
            deferrable=True,
            deadline_iso=deadline_iso,
            phase_key='stage_load',
            location=exec_out.location,
            project=exec_out.project,
        )
        stage_cols = [str(c) for c in df.columns]
        deferred = False
        try:
            handle, job = bk.submit_load_dataframe(
                df,
                exec_out,
                self.mode,
                timestamp_column=self.timestamp_column,
                stage_table_id=stage_tid,
                options=opts_phase1,
            )
            eff_deadline = handle.deadline_iso or deadline_iso
            if handle.state == 'active':
                extra_state = {
                    **dict(temp_state),
                    'df_phase': 'stage_load',
                    'return_value': str(out),
                    'conn_id': out.conn_id,
                    'stage_table_id': stage_tid,
                    'stage_columns': stage_cols,
                    'deadline_iso': eff_deadline,
                    'rows_input': len(df),
                }
                _defer_bq_job(
                    self,
                    bk,
                    handle,
                    context=context,
                    durable=self.durable,
                    poll_interval=self.poll_interval,
                    cancel_on_kill=self.cancel_on_kill,
                    extra_state=extra_state,
                )
            _finalize_load_outcome(
                bk, handle, context=context, durable=self.durable, job=job
            )
            resolved_cols = _extract_stage_columns(
                bk, handle, {'stage_columns': stage_cols}, job=job
            )
            return self._run_df_stage_dml(
                bk,
                exec_out,
                stage_table_id=stage_tid,
                stage_columns=resolved_cols,
                rows_input=len(df),
                return_value=str(out),
                deadline_iso=eff_deadline,
                context=context,
                temp_state=temp_state,
            )
        except _DEFERRED_CLS:
            deferred = True
            raise
        finally:
            if not deferred:
                _safe_drop_stage_table(
                    self.log,
                    bk,
                    stage_tid,
                    location=exec_out.location,
                    project=exec_out.project,
                )

    def _execute_deferrable(
        self,
        bk: Backend,
        df: 'pd.DataFrame',
        out: Table,
        context: 'Context',
    ) -> str:
        exec_out, is_temp, existed_before = _resolve_exec_temp(bk, out, dry_run=False)
        created_flag = [False]
        deferred = False

        def _mark_created() -> None:
            created_flag[0] = True

        on_created = _mark_created if is_temp else None
        try:
            temp_state = _temp_extra_state(
                exec_out,
                is_temp=is_temp,
                existed_before=existed_before,
                created_by_us=created_flag[0],
            )
            if _use_staged_df_mode(
                bk, self.mode, exec_out, context=context, durable=self.durable
            ):
                return self._execute_deferrable_staged(
                    bk, df, exec_out, out, context, temp_state=temp_state
                )
            return self._execute_deferrable_direct(
                bk,
                df,
                exec_out,
                out,
                context,
                is_temp=is_temp,
                existed_before=existed_before,
                on_created=on_created,
                created_flag=created_flag,
            )
        except _DEFERRED_CLS:
            deferred = True
            raise
        finally:
            if not deferred:
                _safe_drop_temp(
                    self.log,
                    bk,
                    exec_out,
                    dry_run=False,
                    created_by_us=created_flag[0],
                    existed_before=existed_before,
                )

    def execute(self, context: 'Context') -> str:
        df = self._resolve_dataframe(context)
        out, bk = self.output_table, self._resolve_df_backend()
        ts, dry = self.timestamp_column, self.is_dry_run
        if self.deferrable and not dry:
            if not _is_bigquery_backend(bk):
                raise ValueError(
                    'deferrable=True is only supported for BigQuery connections '
                    f'(got {bk.dialect}).'
                )
            return self._execute_deferrable(bk, df, out, context)
        exec_out, is_temp, existed_before = _resolve_exec_temp(bk, out, dry_run=dry)
        created_by_us = False

        def _mark_created() -> None:
            nonlocal created_by_us
            created_by_us = True

        on_created = _mark_created if is_temp else None
        try:
            if not dry and _is_bigquery_backend(bk):
                s = cast('Any', bk).write_dataframe(
                    df,
                    exec_out,
                    self.mode,
                    dry_run=False,
                    timestamp_column=ts,
                    on_table_created=on_created,
                    context=context,
                    durable=self.durable,
                )
            else:
                s = bk.write_dataframe(
                    df,
                    exec_out,
                    self.mode,
                    dry_run=dry,
                    timestamp_column=ts,
                    on_table_created=on_created,
                )
            self._publish_outcome(context, s, dry=dry)
            self.log.info(s.to_log_summary())
            return str(out)
        finally:
            _safe_drop_temp(
                self.log,
                bk,
                exec_out,
                dry_run=dry,
                created_by_us=created_by_us,
                existed_before=existed_before,
            )

    def _complete_df_stage_load(
        self,
        bk: Any,  # noqa: ANN401
        handle: 'BigQueryJobHandle',
        state: Mapping[str, Any],
        timeout_s: float | None,
        context: 'Context',
    ) -> str:
        _finalize_load_outcome(
            bk,
            handle,
            context=context,
            durable=self.durable,
            timeout=timeout_s,
        )
        stage_tid = state.get('stage_table_id')
        if not isinstance(stage_tid, str) or not stage_tid:
            raise _ERR_CLS('Deferred stage_load state is missing stage_table_id.')
        stage_cols = _extract_stage_columns(bk, handle, state)
        raw_rows = state.get('rows_input', 0)
        rows_input = (
            raw_rows
            if isinstance(raw_rows, int) and not isinstance(raw_rows, bool)
            else 0
        )
        exec_out = self._resolve_exec_out_from_state(state)
        temp_state = _temp_extra_state(
            exec_out,
            is_temp=bool(state.get('is_temp')),
            existed_before=bool(state.get('existed_before')),
            created_by_us=bool(state.get('created_by_us')),
        )
        deadline_iso = (
            state.get('deadline_iso')
            if isinstance(state.get('deadline_iso'), str)
            else handle.deadline_iso
        )
        return_value = str(state.get('return_value') or self.output_table)
        return self._run_df_stage_dml(
            bk,
            exec_out,
            stage_table_id=stage_tid,
            stage_columns=stage_cols,
            rows_input=rows_input,
            return_value=return_value,
            deadline_iso=deadline_iso,
            context=context,
            temp_state=temp_state,
        )

    def execute_complete(
        self,
        context: 'Context',
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> str:
        """Finalize a deferred BigQuery DataFrame load or staged DML job."""
        state: dict[str, Any] = (
            dict(deferred_state) if deferred_state is not None else {}
        )
        df_phase = str(state.get('df_phase') or 'direct')
        phase_key = df_phase if df_phase in {'stage_load', 'stage_dml'} else 'main'
        handle: BigQueryJobHandle | None = None
        bk: Any = None
        deferred = False
        try:
            handle, state = _recover_bq_handle(
                context,
                event,
                deferred_state=deferred_state,
                conn_id=self.output_table.conn_id,
                durable=self.durable,
                phase_key=phase_key,
            )
            df_phase = str(state.get('df_phase') or df_phase)
            conn_id = (
                state.get('conn_id') or handle.conn_id or self.output_table.conn_id
            )
            bk = resolve_backend(
                conn_id,
                location=handle.location,
                job_timeout_ms=self.job_timeout_ms,
            )
            deadline_dt = resolve_deadline_utc(deadline_iso=handle.deadline_iso)
            remaining = _check_deadline_or_cancel(
                bk,
                handle,
                deadline_dt,
                context=context,
                durable=self.durable,
                cancel_on_kill=self.cancel_on_kill,
                label=handle.operation,
            )
            timeout_s = remaining.total_seconds() if remaining is not None else None
            if df_phase == 'stage_load':
                return self._complete_df_stage_load(
                    bk, handle, state, timeout_s, context
                )
            summary = (
                _finalize_sql_outcome(
                    bk, handle, context=context, durable=self.durable, timeout=timeout_s
                )
                if df_phase == 'stage_dml'
                else _finalize_load_outcome(
                    bk, handle, context=context, durable=self.durable, timeout=timeout_s
                )
            )
            self._publish_outcome(context, summary)
            self.log.info(summary.to_log_summary())
            return str(state.get('return_value') or self.output_table)
        except _DEFERRED_CLS:
            deferred = True
            raise
        except Exception:
            _cleanup_claimed_shell_best_effort(
                bk, self.output_table.conn_id, handle, state
            )
            raise
        finally:
            if not deferred:
                stage_tid = state.get('stage_table_id')
                if isinstance(stage_tid, str) and stage_tid:
                    loc_val = (
                        handle.location if handle is not None else state.get('location')
                    )
                    proj_val = (
                        handle.project_id
                        if handle is not None
                        else state.get('project_id')
                    )
                    loc = loc_val if isinstance(loc_val, str) and loc_val else None
                    proj = proj_val if isinstance(proj_val, str) and proj_val else None
                    clean_bk, _ = _resolve_backend_for_cleanup(
                        bk, self.output_table.conn_id, state, loc
                    )
                    _safe_drop_stage_table(
                        self.log, clean_bk, stage_tid, location=loc, project=proj
                    )
                _cleanup_deferred_temp(
                    self.log, bk, self.output_table.conn_id, handle, state
                )

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            self.output_table,
            extra_schemas=(
                {self.output_table.get_asset_uri(): self._last_df_schema}
                if self._last_df_schema
                else None
            ),
        )

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            self.output_table,
            extra_schemas=(
                {self.output_table.get_asset_uri(): self._last_df_schema}
                if self._last_df_schema
                else None
            ),
        )


def _unpack_quality_rule_arg(
    sql: 'str | File | Any | None',  # noqa: ANN401
    source_table: Table | Sequence[Table] | None,
    source_conn: str | None,
    kwargs: Mapping[str, Any],
    sql_provider: SQLProvider | None,
    file_sources: Mapping[str, Any] | None,
) -> tuple[
    Any,
    QualityRule | None,
    Table | Sequence[Table] | None,
    str | None,
    SQLProvider | None,
]:
    if not isinstance(sql, QualityRule):
        return sql, None, source_table, source_conn, sql_provider
    provider = (
        CallableSQL(callable_name=type(sql).__name__)
        if sql_provider is None
        else sql_provider
    )
    eff_table = (
        sql.table
        if source_table is None and isinstance(sql.table, Table)
        else source_table
    )
    eff_conn = (
        sql.table.conn_id
        if (
            source_conn is None
            and 'conn_id' not in kwargs
            and file_sources is None
            and isinstance(sql.table, Table)
        )
        else source_conn
    )
    return SET_DURING_EXECUTION, sql, eff_table, eff_conn, provider


def _resolve_check_file_sources(
    file_sources: Mapping[str, Any] | None,
    *,
    source_conn: str | None,
    conn_id: str | None,
    deferrable: bool,
    file_check_policy: FileCheckPolicy | None,
    allowed_directories: Sequence[str | Path] | None,
    storage_conn_id: str | None,
) -> tuple[tuple[tuple[str, FileCheckSource], ...], FileCheckPolicy | None]:
    if file_sources is None:
        if (
            file_check_policy is not None
            or allowed_directories is not None
            or storage_conn_id is not None
        ):
            raise ValueError(
                'file_check_policy, allowed_directories, and storage_conn_id '
                'require file_sources.'
            )
        return (), None
    if source_conn or conn_id:
        raise ValueError(
            'Cannot combine file_sources with database conn_id or source_conn.'
        )
    if deferrable:
        raise ValueError('deferrable=True is not supported for file checks.')
    return (
        validate_file_sources(file_sources),
        resolve_file_check_policy(file_check_policy, allowed_directories),
    )


def _prepare_check_sources(
    sql: 'str | File | Any | None',  # noqa: ANN401
    source_table: Table | Sequence[Table] | None,
    source_conn: str | None,
    kwargs: Mapping[str, Any],
    sql_provider: SQLProvider | None,
    *,
    file_sources: Mapping[str, Any] | None,
    deferrable: bool,
    file_check_policy: FileCheckPolicy | None,
    allowed_directories: Sequence[str | Path] | None,
    storage_conn_id: str | None,
) -> tuple[
    Any,
    QualityRule | None,
    Table | Sequence[Table] | None,
    str | None,
    SQLProvider | None,
    tuple[tuple[str, FileCheckSource], ...],
    FileCheckPolicy | None,
]:
    sql, quality_rule, eff_table, eff_conn, provider = _unpack_quality_rule_arg(
        sql, source_table, source_conn, kwargs, sql_provider, file_sources
    )
    normalized_file_sources, resolved_file_policy = _resolve_check_file_sources(
        file_sources,
        source_conn=eff_conn,
        conn_id=kwargs.get('conn_id'),
        deferrable=deferrable,
        file_check_policy=file_check_policy,
        allowed_directories=allowed_directories,
        storage_conn_id=storage_conn_id,
    )
    return (
        sql,
        quality_rule,
        eff_table,
        eff_conn,
        provider,
        normalized_file_sources,
        resolved_file_policy,
    )


def _merge_file_inlet_assets(
    inlets: list[Asset],
    normalized_file_sources: tuple[tuple[str, FileCheckSource], ...],
    op_kw: dict[str, Any],
) -> None:
    if normalized_file_sources:
        file_inlets = _storage_asset_list([
            src.path for _, src in normalized_file_sources
        ])
        seen_uris = {asset.uri for asset in inlets}
        for asset in file_inlets:
            if asset.uri not in seen_uris:
                seen_uris.add(asset.uri)
                inlets.append(asset)
    if inlets:
        op_kw.setdefault('inlets', inlets)


def _attach_file_check_attrs(
    op: 'SQLCheckOperator',
    *,
    quality_rule: QualityRule | None,
    file_sources: tuple[tuple[str, FileCheckSource], ...],
    file_check_policy: FileCheckPolicy | None,
    storage_conn_id: str | None,
) -> None:
    op._quality_rule = quality_rule
    op.file_sources = MappingProxyType(dict(file_sources))
    op.file_check_policy = file_check_policy
    op.storage_conn_id = storage_conn_id
    op.last_file_check_stats = None


class SQLCheckOperator(BaseSQLCheckOperator):
    """Wrapper around Airflow SQLCheckOperator with AirSQL Jinja rendering."""

    template_fields: Sequence[str] = (
        'sql',
        'conn_id',
        'database',
        'hook_params',
        'parameters',
        'template_vars',
        'query_params',
    )
    _operation_kind: ClassVar[OperationKind] = 'check'
    bundle_manifest: str | None
    require_manifest_version: bool
    prefer_compiled_sql: bool
    _quality_rule: QualityRule | None
    file_sources: Mapping[str, FileCheckSource]
    file_check_policy: FileCheckPolicy | None
    storage_conn_id: str | None
    last_file_check_stats: FileCheckExecutionStats | None
    last_active_bundle: 'ActiveBundle | None'
    last_bundle_artifact: 'PairedBundleArtifact | None'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        query_params: Mapping[str, Any] | None = None,
        retries: int = 1,
        location: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        job_timeout_ms: int | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None,
        maximum_bytes_billed: int | None = None,
        *,
        sql_file: str | Path | None = None,
        sql_search_dirs: Sequence[str | Path] = (),
        sql_caller_dir: str | Path | None = None,
        bundle_manifest: str | Path | None = None,
        require_manifest_version: bool = False,
        prefer_compiled_sql: bool = False,
        _sql_provider: SQLProvider | None = None,
        _extra_input_containers: tuple[object, ...] = (),
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: Mapping[str, Table] | None = None,
        execution_engine: str | ConnectorCapabilities | Table | None = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        source_schemas: 'SchemaCatalogInput | None' = None,
        source_stats: 'Mapping[str, TableStatistics] | None' = None,
        endpoint_capabilities: Mapping[str, ConnectorCapabilities] | None = None,
        federation_mappings: 'Sequence[FederationMapping]' = (),
        planner_policy: 'PlannerPolicy | None' = None,
        timeout_seconds: float | None = None,
        file_sources: Mapping[str, Any] | None = None,
        file_check_policy: FileCheckPolicy | None = None,
        allowed_directories: Sequence[str | Path] | None = None,
        storage_conn_id: str | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        (
            sql,
            quality_rule,
            source_table,
            source_conn,
            _sql_provider,
            normalized_file_sources,
            resolved_file_policy,
        ) = _prepare_check_sources(
            sql,
            source_table,
            source_conn,
            kwargs,
            _sql_provider,
            file_sources=file_sources,
            deferrable=deferrable,
            file_check_policy=file_check_policy,
            allowed_directories=allowed_directories,
            storage_conn_id=storage_conn_id,
        )
        resolved_sql, provider, tv_copy = _init_sql_source(
            sql,
            sql_file,
            tuple(sql_search_dirs),
            sql_caller_dir,
            _sql_provider,
            template_vars,
            bundle_manifest=bundle_manifest,
            require_manifest_version=require_manifest_version,
            prefer_compiled_sql=prefer_compiled_sql,
        )
        named_sources = validate_named_sources(sources)
        if source_conn and 'conn_id' not in kwargs:
            kwargs['conn_id'] = source_conn
        if query_params is not None and 'parameters' not in kwargs:
            kwargs['parameters'] = dict(query_params)
        kwargs.setdefault('retries', retries)
        pkw = {
            k: kwargs.pop(k)
            for k in ('conn_id', 'database', 'hook_params', 'parameters')
            if k in kwargs
        }
        op_kw, extra = split_operator_kwargs(kwargs)
        extra_containers = tuple(_extra_input_containers)
        _merge_file_inlet_assets(
            collect_inlet_assets(
                source_table,
                tv_copy,
                extra,
                dynamic_params,
                *extra_containers,
                tuple(table for _, table in named_sources),
            ),
            normalized_file_sources,
            op_kw,
        )
        super().__init__(sql=resolved_sql, **op_kw, **pkw)
        self.source_conn = source_conn or cast('str | None', pkw.get('conn_id'))
        self.source_table = source_table
        self.template_vars: dict[str, Any] = tv_copy
        self.query_params: dict[str, Any] | None = (
            dict(query_params) if query_params is not None else None
        )
        self.location = location
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self.job_timeout_ms = job_timeout_ms
        self.priority = priority
        self.maximum_bytes_billed = maximum_bytes_billed
        self.deferrable = deferrable
        self.durable = durable
        self.poll_interval = poll_interval
        self.cancel_on_kill = cancel_on_kill
        self._active_bq_job: tuple[str, str | None, str | None] | None = None
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)
        self._sql_provider: SQLProvider = provider
        self._extra_input_containers: tuple[object, ...] = extra_containers
        self.sources: Mapping[str, Table] = MappingProxyType(dict(named_sources))
        self.execution_engine = execution_engine
        self.authored_dialect = authored_dialect
        self.execution_dialect = execution_dialect
        self.source_schemas = source_schemas
        self.source_stats: Mapping[str, TableStatistics] = MappingProxyType(
            dict(source_stats or {})
        )
        self.endpoint_capabilities: Mapping[str, ConnectorCapabilities] = (
            MappingProxyType(dict(endpoint_capabilities or {}))
        )
        self.federation_mappings: tuple[FederationMapping, ...] = tuple(
            federation_mappings
        )
        self.planner_policy: PlannerPolicy | None = planner_policy
        self.timeout_seconds = _validate_timeout_seconds(timeout_seconds)
        _attach_file_check_attrs(
            self,
            quality_rule=quality_rule,
            file_sources=normalized_file_sources,
            file_check_policy=resolved_file_policy,
            storage_conn_id=storage_conn_id,
        )
        _init_bundle_attrs(
            self,
            provider,
            bundle_manifest,
            require_manifest_version,
            prefer_compiled_sql,
        )
        self.definition = self._build_definition()

    def _build_definition(self) -> SQLTransformationDefinition:
        policy = ExecutionPolicy(
            dry_run=False,
            location=self.location,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=self.priority,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )
        return _build_transformation_definition(
            operation=self._operation_kind,
            provider=self._sql_provider,
            source_conn=self.source_conn,
            source_table=self.source_table,
            template_vars=self.template_vars,
            dynamic_params=self.dynamic_params,
            extra_input_containers=self._extra_input_containers,
            query_params=self.query_params,
            parameters=self.parameters,
            policy=policy,
            named_sources=tuple(self.sources.items()),
            execution_engine=_engine_name(self.execution_engine),
            authored_dialect=self.authored_dialect,
            execution_dialect=self.execution_dialect,
        )

    def inspect_static(self) -> StaticSQLInspection:
        """Return static inspection metadata for this operator's SQL source."""
        return self.definition.inspect_static()

    def explain(
        self,
        *,
        sql: str | None = None,
        planner_policy: 'PlannerPolicy | None' = None,
        schemas: 'SchemaCatalogInput | None' = None,
        source_stats: 'Mapping[str, TableStatistics] | None' = None,
        allow_callable: bool = False,
    ) -> 'SQLExecutionPlan':
        """Return the offline cross-engine execution plan for this operator.

        Offline planning never executes user callables by default; pass
        ``sql=...`` for pure offline planning, or opt in explicitly with
        ``allow_callable=True`` (note that opting in executes the callable and
        may perform side effects / I/O).
        """
        from airsql.planner.cross_engine import (  # noqa: PLC0415
            plan_execution as _plan_execution,
        )

        return _plan_execution(
            self,
            sql=sql,
            planner_policy=planner_policy,
            schemas=schemas,
            source_stats=source_stats,
            allow_callable=allow_callable,
        )

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        _render_sql(self, context, jinja_env)

    def _build_check_backend(self) -> tuple[Backend, dict[str, Any] | None, str | None]:
        if not self.conn_id:
            raise ValueError(f'conn_id is required for {self.__class__.__name__}.')
        hook_loc = (
            self.hook_params.get('location')
            if isinstance(self.hook_params, Mapping)
            else None
        )
        eff_loc = (
            self.location
            or (hook_loc if isinstance(hook_loc, str) else None)
            or self.definition.effective_location()
        )
        prio = (
            cast("Literal['INTERACTIVE', 'BATCH']", self.priority)
            if self.priority is not None
            else None
        )
        eff_stmt, eff_job_ms = _derive_check_timeouts(
            self.conn_id,
            self.timeout_seconds,
            self.statement_timeout,
            self.job_timeout_ms,
        )
        backend = resolve_backend(
            self.conn_id,
            location=eff_loc,
            lock_timeout=self.lock_timeout,
            statement_timeout=eff_stmt,
            job_timeout_ms=eff_job_ms,
            priority=prio,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )
        if (
            self.query_params is None
            and self.parameters is not None
            and not isinstance(self.parameters, Mapping)
        ):
            raise TypeError(
                f'{self.__class__.__name__} backend execution requires mapping '
                'parameters (dict); positional parameters are not supported.'
            )
        params = (
            self.query_params
            if self.query_params is not None
            else (
                cast('dict[str, Any]', self.parameters)
                if isinstance(self.parameters, Mapping)
                else None
            )
        )
        return backend, params, eff_loc

    def _record_check_results(self, records: tuple[Any, ...] | None) -> None:
        builder = getattr(self, '_build_check_results', None)
        if callable(builder):
            self.check_results = builder(records)

    def _fail_check(
        self,
        message: str,
        *,
        backend: Any = None,  # noqa: ANN401
        handle: 'BigQueryJobHandle | None' = None,
        context: Mapping[str, Any] | None = None,
        clear_results: bool = False,
    ) -> NoReturn:
        if clear_results:
            self._record_check_results(None)
        if backend is not None and handle is not None:
            backend.mark_checkpoint_phase(
                handle, context=context, durable=self.durable, phase='failed'
            )
        self._raise_exception(message)

    def _evaluate_check_rows(
        self,
        rows: list[tuple[Any, ...]],
        *,
        sql_label: str,
        backend: Any = None,  # noqa: ANN401
        handle: 'BigQueryJobHandle | None' = None,
        context: Mapping[str, Any] | None = None,
        reject_multiple_rows: bool = False,
        strict_single_column: bool = False,
    ) -> None:
        if reject_multiple_rows and len(rows) > 1:
            self._fail_check(
                'Ambiguous check result: query returned multiple rows '
                f'(expected a single summary row).\nQuery:\n{sql_label}',
                backend=backend,
                handle=handle,
                context=context,
                clear_results=True,
            )
        records = rows[0] if rows else None
        self._record_check_results(records)
        if not records:
            self._fail_check(
                f'The following query returned zero rows: {sql_label}',
                backend=backend,
                handle=handle,
                context=context,
            )
        if strict_single_column and len(records) != 1:
            self._fail_check(
                f'Ambiguous check result: query returned {len(records)} columns '
                f'(expected 1).\nQuery:\n{sql_label}\nResults:\n{records!s}',
                backend=backend,
                handle=handle,
                context=context,
                clear_results=True,
            )
        if not all(is_truthy_check_value(v) for v in records):
            results = getattr(self, 'check_results', None)
            clear = bool(results and all(r.success for r in results))
            self._fail_check(
                f'Test failed.\nQuery:\n{sql_label}\nResults:\n{records!s}',
                backend=backend,
                handle=handle,
                context=context,
                clear_results=clear,
            )
        if backend is not None and handle is not None:
            backend.mark_checkpoint_phase(
                handle, context=context, durable=self.durable, phase='completed'
            )
        self.log.info('Success.')

    def _execute_via_backend(self, context: Mapping[str, Any] | None = None) -> None:
        backend, params, _ = self._build_check_backend()
        if context is not None and _is_bigquery_backend(backend):
            rows = cast(
                'list[tuple[Any, ...]]',
                cast('Any', backend).read_records(
                    self.sql,
                    params=params,
                    as_dict=False,
                    context=context,
                    durable=self.durable,
                ),
            )
        else:
            rows = cast(
                'list[tuple[Any, ...]]',
                backend.read_records(self.sql, params=params, as_dict=False),
            )
        self._evaluate_check_rows(rows, sql_label=self.sql)

    def _execute_deferrable_check(self, context: 'Context') -> None:
        backend, params, eff_loc = self._build_check_backend()
        if not _is_bigquery_backend(backend):
            raise ValueError(
                'deferrable=True is only supported for BigQuery connections '
                f'(got {backend.dialect}).'
            )
        conn_id = self.conn_id or self.source_conn or ''
        _, deadline_iso = _compute_deadline_iso(
            self,
            context,
            conn_id=conn_id,
            job_timeout_ms=self.job_timeout_ms,
            durable=self.durable,
        )
        opts = _make_submit_opts(
            self,
            context=context,
            durable=self.durable,
            deferrable=True,
            deadline_iso=deadline_iso,
            params=params,
            location=eff_loc,
        )
        handle, job = cast('Any', backend).submit_read_query(
            self.sql, operation='check', options=opts
        )
        if handle.state == 'active':
            _defer_bq_job(
                self,
                backend,
                handle,
                context=context,
                durable=self.durable,
                poll_interval=self.poll_interval,
                cancel_on_kill=self.cancel_on_kill,
                extra_state={'conn_id': conn_id},
            )
        try:
            _raise_if_failed_read(backend, handle, job=job)
            rows = cast(
                'list[tuple[Any, ...]]',
                cast('Any', backend).finalize_read_records(
                    handle, as_dict=False, job=job
                ),
            )
        except Exception:
            cast('Any', backend).mark_checkpoint_phase(
                handle, context=context, durable=self.durable, phase='failed'
            )
            raise
        self._evaluate_check_rows(
            rows,
            sql_label=self.sql,
            backend=backend,
            handle=handle,
            context=context,
        )

    def execute(self, context: 'Context') -> None:
        if self._quality_rule is not None and self.sql is SET_DURING_EXECUTION:
            eff_dialect = resolve_check_dialect(
                self._quality_rule.dialect,
                self._quality_rule.table,
                fallback_dialect=_check_conn_dialect(self.conn_id),
            )
            self.sql = self._quality_rule.to_sql(dialect=eff_dialect)
            _render_sql(self, cast('Mapping[str, Any]', context))
        _resolve_exec_sql(self, context)
        if self.file_sources:
            self.log.info('Executing file SQL data quality check via DataFusion')
            params = (
                self.query_params
                if self.query_params is not None
                else (
                    cast('dict[str, Any]', self.parameters)
                    if isinstance(self.parameters, Mapping)
                    else None
                )
            )
            policy = self.file_check_policy or FileCheckPolicy()
            rows, stats = execute_file_check(
                sql=self.sql,
                file_sources=self.file_sources,
                policy=policy,
                storage_conn_id=self.storage_conn_id,
                query_params=params,
            )
            self.last_file_check_stats = stats
            self._evaluate_check_rows(
                rows,
                sql_label=self.sql,
                reject_multiple_rows=True,
                strict_single_column=policy.strict_single_column,
            )
            return
        self.log.info('Executing SQL data quality check')
        dialect = _check_conn_dialect(self.conn_id)
        if dialect == 'bigquery':
            if self.deferrable:
                self._execute_deferrable_check(context)
                return
            self._execute_via_backend(context=context)
            return
        if self.deferrable:
            raise ValueError(
                'deferrable=True is only supported for BigQuery connections '
                f'(got {dialect or "unknown"}).'
            )
        if dialect == 'postgres' and (
            self.lock_timeout is not None
            or self.statement_timeout is not None
            or self.timeout_seconds is not None
        ):
            self._execute_via_backend(context=context)
            return
        super().execute(context)

    def execute_complete(
        self,
        context: 'Context',
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> None:
        """Finalize a deferred BigQuery check query on a fresh worker."""
        handle, state = _recover_bq_handle(
            context,
            event,
            deferred_state=deferred_state,
            conn_id=self.conn_id or self.source_conn,
            durable=self.durable,
        )
        conn_id = (
            state.get('conn_id') or handle.conn_id or self.conn_id or self.source_conn
        )
        if not conn_id:
            raise ValueError(f'conn_id is required for {self.__class__.__name__}.')
        backend = resolve_backend(
            conn_id,
            location=handle.location,
            job_timeout_ms=self.job_timeout_ms,
        )
        deadline_dt = resolve_deadline_utc(deadline_iso=handle.deadline_iso)
        remaining = _check_deadline_or_cancel(
            backend,
            handle,
            deadline_dt,
            context=context,
            durable=self.durable,
            cancel_on_kill=self.cancel_on_kill,
            label=handle.operation,
        )
        timeout_s = remaining.total_seconds() if remaining is not None else None
        try:
            _raise_if_failed_read(backend, handle)
            rows = cast(
                'list[tuple[Any, ...]]',
                cast('Any', backend).finalize_read_records(
                    handle, as_dict=False, timeout=timeout_s
                ),
            )
        except Exception:
            cast('Any', backend).mark_checkpoint_phase(
                handle, context=context, durable=self.durable, phase='failed'
            )
            raise
        sql_label = (
            str(self.sql)
            if self.sql is not SET_DURING_EXECUTION
            else '<deferred SQL check>'
        )
        self._evaluate_check_rows(
            rows,
            sql_label=sql_label,
            backend=backend,
            handle=handle,
            context=context,
        )

    def on_kill(self) -> None:
        """Cancel any active BigQuery job when the task is killed."""
        _cancel_active_bq_job(
            self,
            self.conn_id or self.source_conn,
            cancel_on_kill=self.cancel_on_kill,
            location=self.location or self.definition.effective_location(),
        )

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            self.source_table,
            tuple(self.sources.values()),
        )

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            self.source_table,
            tuple(self.sources.values()),
        )


class _FixedSQLModeOperator(SQLToTableOperator):
    _default_mode: ClassVar[modes.WriteMode]

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        dry_run_flag: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=self._default_mode,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )


_WRITE_MODE_TYPES = (
    modes.Append,
    modes.Replace,
    modes.FailIfExists,
    modes.Merge,
    modes.DeleteInsert,
    modes.ExecuteDDL,
    modes.SCD2,
)


def _resolve_query_mode(
    mode: modes.WriteMode | None,
    *,
    pre_truncate: bool,
) -> modes.WriteMode:
    if mode is not None:
        if pre_truncate:
            raise ValueError(
                "Cannot combine 'mode' with 'pre_truncate=True'; configure "
                'truncation on the WriteMode directly '
                '(e.g., modes.Replace(truncate=True)).'
            )
        if not isinstance(mode, _WRITE_MODE_TYPES):
            raise TypeError(
                f'mode must be a WriteMode instance, got {type(mode).__name__}'
            )
        return mode
    return modes.Replace(truncate=True) if pre_truncate else modes.Append()


class SQLQueryOperator(SQLToTableOperator):
    """Compatibility SQL query operator with optional explicit ``mode``."""

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        dry_run_flag: bool = False,
        pre_truncate: bool = False,
        *,
        mode: modes.WriteMode | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        m = _resolve_query_mode(mode, pre_truncate=pre_truncate)
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=m,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )
        self.pre_truncate = pre_truncate


class SQLAppendOperator(_FixedSQLModeOperator):
    _default_mode = modes.Append()


class SQLReplaceOperator(SQLToTableOperator):
    """Compatibility SQL replace operator with optional replace_mode."""

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        dry_run_flag: bool = False,
        *,
        replace_mode: modes.ReplaceMode | None = None,
        replace_writer_lock: modes.WriterLockMode = 'serialize',
        allow_empty_snapshot: bool = True,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if replace_mode == 'reader_safe':
            mode = modes.Replace(
                reader_safe=True,
                writer_lock=replace_writer_lock,
                allow_empty_snapshot=allow_empty_snapshot,
            )
        elif replace_mode == 'truncate':
            mode = modes.Replace(truncate=True)
        elif replace_mode is None:
            mode = modes.Replace(truncate=False)
        else:
            raise ValueError(
                f'Invalid replace_mode {replace_mode!r}; '
                "expected None, 'truncate', or 'reader_safe'"
            )
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=mode,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )
        self.replace_mode = replace_mode
        self.replace_writer_lock = replace_writer_lock
        self.allow_empty_snapshot = allow_empty_snapshot


class SQLTruncateOperator(_FixedSQLModeOperator):
    _default_mode = modes.Replace(truncate=True)


class SQLMergeOperator(SQLToTableOperator):
    """Compatibility SQL merge operator."""

    template_fields: Collection[str] = (
        *SQLToTableOperator.template_fields,
        'update_where',
    )
    conflict_columns: list[str]
    update_columns: list[str] | None
    pre_truncate: bool
    update_where: str | None

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        conflict_columns: Sequence[str] = (),
        update_columns: Sequence[str] | None = None,
        source_conn: str | None = None,
        pre_truncate: bool = False,
        dry_run_flag: bool = False,
        update_where: str | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        c, u, p, w = conflict_columns, update_columns, pre_truncate, update_where
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=_merge_attrs(self, c, u, p, w),
            dry_run_flag=dry_run_flag,
            **kwargs,
        )


class SQLDeleteInsertOperator(SQLToTableOperator):
    """SQL operator deleting matching rows before inserting query results."""

    template_fields: Collection[str] = (
        *SQLToTableOperator.template_fields,
        'delete_where',
    )

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        delete_where: str = '',
        source_conn: str | None = None,
        dry_run_flag: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        self.delete_where = delete_where
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=modes.DeleteInsert(where=delete_where),
            dry_run_flag=dry_run_flag,
            **kwargs,
        )


class DataFrameLoadOperator(DataFrameToTableOperator):
    """Compatibility DataFrame load operator."""

    def __init__(
        self,
        dataframe: Any,  # noqa: ANN401
        output_table: 'Table',
        timestamp_column: str | None = None,
        if_exists: str = 'append',
        dry_run_flag: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if (m := _IF_EXISTS_MODES.get(if_exists)) is None:
            raise ValueError(
                f"Invalid if_exists '{if_exists}': expected one of {list(_IF_EXISTS_MODES)}"
            )
        super().__init__(
            dataframe=dataframe,
            output_table=output_table,
            mode=m,
            timestamp_column=timestamp_column,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )
        self.if_exists = if_exists


class DataFrameMergeOperator(DataFrameToTableOperator):
    """Compatibility DataFrame merge operator."""

    template_fields: Collection[str] = (
        *DataFrameToTableOperator.template_fields,
        'update_where',
    )
    conflict_columns: list[str]
    update_columns: list[str] | None
    pre_truncate: bool
    update_where: str | None

    def __init__(
        self,
        dataframe: Any,  # noqa: ANN401
        output_table: 'Table',
        conflict_columns: Sequence[str],
        update_columns: Sequence[str] | None = None,
        timestamp_column: str | None = None,
        pre_truncate: bool = False,
        dry_run_flag: bool = False,
        update_where: str | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        c, u, p, w = conflict_columns, update_columns, pre_truncate, update_where
        super().__init__(
            dataframe=dataframe,
            output_table=output_table,
            mode=_merge_attrs(self, c, u, p, w),
            timestamp_column=timestamp_column,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        super().render_template_fields(cast('Context', context), cast('Any', jinja_env))
        _render_where_and_mode(self, _make_renderer(self, context, jinja_env))


def _has_jinja_template(value: object) -> bool:
    if isinstance(value, ObjectStoragePath):
        text = value.as_uri()
    elif isinstance(value, str):
        text = value
    elif isinstance(value, Path):
        text = str(value)
    else:
        return False
    return '{{' in text or '{%' in text


def _contains_jinja_template(value: object) -> bool:
    if isinstance(value, (list, tuple)):
        return any(_contains_jinja_template(item) for item in value)
    return _has_jinja_template(value)


def _contains_dynamic_load_source(value: object) -> bool:
    if _is_xcom_like(value) or _has_jinja_template(value):
        return True
    if _file_io.is_export_ref(value):
        return _has_jinja_template(cast('Mapping[str, Any]', value).get('path'))
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, Mapping)):
        return any(_contains_dynamic_load_source(item) for item in value)
    return False


def _render_storage_path(value: object, render_fn: Callable[[str], str]) -> Any:  # noqa: ANN401
    if isinstance(value, ObjectStoragePath):
        raw_uri = value.as_uri()
        rendered_uri = render_fn(raw_uri)
        if rendered_uri == raw_uri:
            return value
        opts = {
            k: v for k, v in (value.storage_options or {}).items() if k != 'conn_id'
        }
        if value.conn_id:
            opts['conn_id'] = value.conn_id
        return ObjectStoragePath(rendered_uri, **opts)
    if isinstance(value, (str, Path)):
        return render_fn(str(value))
    if isinstance(value, list):
        return [_render_storage_path(v, render_fn) for v in value]
    if isinstance(value, tuple):
        return tuple(_render_storage_path(v, render_fn) for v in value)
    return value


def _storage_asset_list(value: object) -> list[Asset]:
    if _is_xcom_like(value):
        return []
    if isinstance(value, (ObjectStoragePath, str, Path)):
        items: Sequence[object] = (value,)
    elif isinstance(value, Sequence) and not isinstance(value, (bytes, Mapping)):
        items = value
    else:
        return []
    seen: set[str] = set()
    assets: list[Asset] = []
    for item in items:
        if _is_xcom_like(item):
            continue
        if not (
            isinstance(item, ObjectStoragePath)
            or (isinstance(item, str) and '://' in item)
        ):
            continue
        if _has_jinja_template(item):
            continue
        parsed, _ = parse_storage_path(item)
        uri = to_asset_uri(parsed)
        if uri not in seen:
            seen.add(uri)
            assets.append(Asset(uri=uri))
    return assets


class _SQLExportOperator(BaseSQLOperator):
    """Private operator backing ``@sql.export``."""

    _operation_kind: ClassVar[OperationKind] = 'export'
    template_fields: Collection[str] = (
        *BaseSQLOperator.template_fields,
        'path',
        'asset_partition_key',
    )

    def __init__(
        self,
        *,
        path: 'StoragePathLike',
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        source_table: Table | Sequence[Table] | None = None,
        storage_conn_id: str | None = None,
        batch_size: int = 50_000,
        max_rows_per_file: int | None = None,
        shard_size_mb: float | None = None,
        compression: str | None = 'snappy',
        dry_run_flag: bool = False,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        eff_source_conn = source_conn or (
            source_table.conn_id if isinstance(source_table, Table) else None
        )
        stored_path: ObjectStoragePath | str = (
            str(path) if isinstance(path, Path) else path
        )
        if isinstance(stored_path, str) and not stored_path.strip():
            raise ValueError('path must not be empty')
        if not _has_jinja_template(stored_path):
            parse_storage_path(stored_path)
        _file_io.validate_export_options(
            _file_io.ExportOptions(
                storage_conn_id=storage_conn_id,
                batch_size=batch_size,
                max_rows_per_file=max_rows_per_file,
                shard_size_mb=shard_size_mb,
                compression=compression,
                dry_run=dry_run_flag,
            )
        )
        validate_asset_partition_key_spec(asset_partition_key)
        user_supplied = 'outlets' in kwargs
        auto_outlets: list[Asset] = []
        if not user_supplied:
            auto_outlets = _storage_asset_list(stored_path)
            if auto_outlets:
                kwargs['outlets'] = list(auto_outlets)
        super().__init__(
            sql=sql,
            source_conn=eff_source_conn,
            source_table=source_table,
            template_vars=template_vars,
            dynamic_params=dynamic_params,
            **kwargs,
        )
        init_auto_outlets(self, auto_outlets, user_supplied=user_supplied)
        self.path: ObjectStoragePath | str = stored_path
        self.storage_conn_id = storage_conn_id
        self.batch_size = batch_size
        self.max_rows_per_file = max_rows_per_file
        self.shard_size_mb = shard_size_mb
        self.compression = compression
        self.asset_partition_key: AssetPartitionKeyInput = asset_partition_key
        self._asset_partition_key_template: AssetPartitionKeyInput = asset_partition_key
        self.is_dry_run = dry_run_flag or self.is_dry_run
        self.last_summary: modes.OperationSummary | None = None
        self.definition = self._build_definition(operation='export')

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Render SQL template fields, storage path, and asset partition key."""
        super().render_template_fields(context, jinja_env)
        rctx = dict(context)
        if 'params' in rctx:
            rctx['params'] = _sanitize_template_values(rctx['params'])
        rctx.update(self.template_vars)
        render_fn = _make_renderer(self, rctx, jinja_env)
        self.path = _render_storage_path(self.path, render_fn)
        raw_pk = getattr(
            self, '_asset_partition_key_template', self.asset_partition_key
        )
        if raw_pk is not None:
            self.asset_partition_key = render_asset_partition_key(raw_pk, render_fn)

    def execute(self, context: 'Context') -> dict[str, Any]:
        """Run the SQL query and stream results to Parquet destination(s)."""
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(
                'source_conn is required for @sql.export (or pass a Table as source_table).'
            )
        bk = self._resolve_conn_backend(self.source_conn)
        opts = _file_io.ExportOptions(
            storage_conn_id=self.storage_conn_id,
            batch_size=self.batch_size,
            max_rows_per_file=self.max_rows_per_file,
            shard_size_mb=self.shard_size_mb,
            compression=self.compression,
            dry_run=self.is_dry_run,
        )
        result = _file_io.export_sql_to_parquet(
            bk,
            self.sql,
            self.path,
            options=opts,
            params=self.query_params,
            log=self.log,
        )
        self.last_summary = result.summary
        publish_write_metrics(
            self,
            context,
            summary=result.summary,
            target_assets=resolve_target_assets(self, _storage_asset_list(self.path)),
            dry_run=self.is_dry_run,
            metrics=WriteMetrics(prefer_extracted_rows=True),
            partition_key=self.asset_partition_key,
        )
        self.log.info(result.summary.to_log_summary())
        return result.ref


class _SQLLoadOperator(BaseOperator):
    """Private operator backing ``@sql.load``."""

    _operation_kind: ClassVar[OperationKind] = 'load'
    template_fields: Collection[str] = (
        'path',
        'template_vars',
        'op_args',
        'op_kwargs',
        'asset_partition_key',
    )

    def __init__(
        self,
        *,
        output_table: Table,
        path: Any = None,  # noqa: ANN401
        if_exists: str = 'append',
        storage_conn_id: str | None = None,
        batch_size: int = 50_000,
        create_if_missing: bool = True,
        create_if_empty: bool = True,
        evolve_schema: bool = False,
        timestamp_column: str | None = None,
        dry_run_flag: bool = False,
        location: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        job_timeout_ms: int | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None,
        maximum_bytes_billed: int | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        op_args: Sequence[Any] | None = None,
        op_kwargs: Mapping[str, Any] | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        _sql_provider: SQLProvider | None = None,
        _airsql_auto_outlets: Sequence[Asset] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if not isinstance(output_table, Table):
            raise TypeError(
                f'output_table must be a Table instance, got {type(output_table).__name__}'
            )
        _file_io.validate_load_options(
            _file_io.LoadOptions(
                if_exists=if_exists,
                storage_conn_id=storage_conn_id,
                batch_size=batch_size,
                create_if_missing=create_if_missing,
                create_if_empty=create_if_empty,
                evolve_schema=evolve_schema,
                timestamp_column=timestamp_column,
                dry_run=dry_run_flag,
            )
        )
        validate_asset_partition_key_spec(asset_partition_key)
        mode = _IF_EXISTS_MODES[if_exists]
        stored_path: Any = path
        if isinstance(path, Path):
            stored_path = str(path)
        elif (
            isinstance(path, Sequence)
            and not isinstance(path, (str, bytes, Mapping))
            and not _is_xcom_like(path)
        ):
            stored_path = [
                str(item) if isinstance(item, Path) else item for item in path
            ]
        if stored_path is not None and not _contains_dynamic_load_source(stored_path):
            _file_io.resolve_load_source(
                stored_path,
                storage_conn_id=storage_conn_id,
                dry_run=True,
            )
        dry_leg = bool(kwargs.pop('dry_run', False))
        op_kw, extra = split_operator_kwargs(kwargs)
        auto_list, user_supplied = _resolve_table_auto_outlets(
            op_kw, output_table, _airsql_auto_outlets
        )
        if 'inlets' not in op_kw and stored_path is not None:
            inlet_source = (
                cast('Mapping[str, Any]', stored_path).get('path')
                if _file_io.is_export_ref(stored_path)
                else stored_path
            )
            inlets = _storage_asset_list(inlet_source)
            if inlets:
                op_kw['inlets'] = inlets
        super().__init__(**op_kw)
        init_auto_outlets(self, auto_list, user_supplied=user_supplied)
        self.output_table, self.path = output_table, stored_path
        self.if_exists = if_exists
        self.mode = mode
        self.storage_conn_id = storage_conn_id
        self.batch_size = batch_size
        self.create_if_missing = create_if_missing
        self.create_if_empty = create_if_empty
        self.evolve_schema = evolve_schema
        self.timestamp_column = timestamp_column
        self.asset_partition_key = self._asset_partition_key_template = (
            asset_partition_key
        )
        self.is_dry_run = dry_run_flag or dry_leg
        self.location = location
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self.job_timeout_ms = job_timeout_ms
        self.priority = priority
        self.maximum_bytes_billed = maximum_bytes_billed
        self.template_vars: dict[str, Any] = dict(template_vars or {})
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)
        self.op_args: tuple[Any, ...] = (
            tuple(op_args)
            if op_args is not None
            else tuple(getattr(self, 'op_args', ()))
        )
        self.op_kwargs: dict[str, Any] = (
            dict(op_kwargs)
            if op_kwargs is not None
            else dict(getattr(self, 'op_kwargs', {}))
        )
        self.last_summary: modes.OperationSummary | None = None
        self.definition = SQLTransformationDefinition(
            operation='load',
            provider=_sql_provider or CallableSQL(callable_name='sql_load'),
            source_conn=output_table.conn_id,
            inputs=(),
            output=output_table,
            write_mode=self.mode,
            policy=ExecutionPolicy(
                dry_run=self.is_dry_run,
                location=location or output_table.location,
                lock_timeout=lock_timeout,
                statement_timeout=statement_timeout,
                job_timeout_ms=job_timeout_ms,
                priority=priority,
                maximum_bytes_billed=maximum_bytes_billed,
            ),
            timestamp_column=timestamp_column,
        )

    def inspect_static(self) -> StaticSQLInspection:
        """Return static inspection metadata for this load operator."""
        return self.definition.inspect_static()

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            self.output_table,
        )

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return _build_operator_openlineage(
            self.inlets,
            self.outlets,
            self.output_table,
        )

    def _resolve_target_backend(self) -> Backend:
        eff_loc = self.location or self.output_table.location
        if (
            eff_loc is None
            and self.lock_timeout is None
            and self.statement_timeout is None
            and self.job_timeout_ms is None
            and self.priority is None
            and self.maximum_bytes_billed is None
        ):
            return resolve_backend(self.output_table.conn_id)
        prio = (
            cast("Literal['INTERACTIVE', 'BATCH']", self.priority)
            if self.priority is not None
            else None
        )
        return resolve_backend(
            self.output_table.conn_id,
            location=eff_loc,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=prio,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )

    def _render_load_fields(
        self,
        context: Mapping[str, Any],
        jinja_env: object = None,
        *,
        extra_vars: Mapping[str, Any] | None = None,
    ) -> None:
        base_render_fn = _make_renderer(self, context, jinja_env)
        rv = _rv(getattr(self, 'template_vars', {}) or {}, base_render_fn)
        svars = cast('dict[str, Any]', _sanitize_template_values(rv))
        self.template_vars = svars
        rctx = dict(context)
        if 'params' in rctx:
            rctx['params'] = _sanitize_template_values(rctx['params'])
        rctx.update(svars)
        if extra_vars:
            rctx.update(extra_vars)
        render_fn = _make_renderer(self, rctx, jinja_env)
        if self.path is not None:
            resolved = _resolve_xcom(self.path, cast('Context', context))
            if _file_io.is_export_ref(resolved):
                self.path = resolved
            else:
                self.path = _render_storage_path(resolved, render_fn)
        raw_pk = getattr(
            self, '_asset_partition_key_template', self.asset_partition_key
        )
        if raw_pk is not None:
            self.asset_partition_key = render_asset_partition_key(raw_pk, render_fn)

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Resolve inputs and render template fields including ``path``."""
        input_render_fn = _make_renderer(self, context, jinja_env) if context else None
        self.op_args = tuple(_resolve_inputs(self.op_args, context, input_render_fn))
        self.op_kwargs = dict(_resolve_inputs(self.op_kwargs, context, input_render_fn))
        self._render_load_fields(context, jinja_env)

    def _execute_resolved_load(
        self, resolved_source: object, context: 'Context | None' = None
    ) -> str:
        if resolved_source is None:
            raise ValueError(
                'Provide path=... on @sql.load or return a path reference from '
                'the decorated function.'
            )
        bk = self._resolve_target_backend()
        opts = _file_io.LoadOptions(
            if_exists=self.if_exists,
            storage_conn_id=self.storage_conn_id,
            batch_size=self.batch_size,
            create_if_missing=self.create_if_missing,
            create_if_empty=self.create_if_empty,
            evolve_schema=self.evolve_schema,
            timestamp_column=self.timestamp_column,
            dry_run=self.is_dry_run,
        )
        result = _file_io.load_parquet_to_table(
            bk,
            self.output_table,
            resolved_source,
            options=opts,
            log=self.log,
        )
        self.last_summary = result.summary
        publish_write_metrics(
            self,
            context,
            summary=result.summary,
            target_assets=resolve_target_assets(self, [self.output_table.as_asset()]),
            dry_run=self.is_dry_run,
            partition_key=self.asset_partition_key,
        )
        self.log.info(result.summary.to_log_summary())
        return str(self.output_table)

    def execute(self, context: 'Context') -> str:
        """Resolve ``path`` and load Parquet data into ``output_table``."""
        resolved_source = (
            _resolve_xcom(self.path, context) if self.path is not None else None
        )
        return self._execute_resolved_load(resolved_source, context)
