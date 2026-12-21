"""Direct BigQuery table copy and record/URI load operators."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn

from airflow.sdk import Asset, BaseOperator, ObjectStoragePath, XComArg
from airflow.sdk.exceptions import AirflowException, AirflowTaskTimeout

from airsql import enums
from airsql._assets import (
    WriteMetrics,
    init_auto_outlets,
    publish_write_metrics,
    render_asset_partition_key,
    resolve_target_assets,
    suppress_auto_outlets,
    validate_asset_partition_key_spec,
)
from airsql._extras import require_attr, require_module
from airsql._lineage import (
    build_openlineage_facets,
    is_transient_staging_uri,
    schema_map_from_fields,
)
from airsql._recovery import (
    JobCheckpoint,
    ReconciliationRequest,
    TaskStateCheckpointStore,
    build_bigquery_job_trigger,
    compute_operation_fingerprint,
    extract_task_identity,
    reconcile_external_job,
    remaining_timeout,
    resolve_deadline_utc,
    resolve_timeout_seconds,
)
from airsql.modes import OperationSummary
from airsql.storage import (
    expand_storage_paths,
    has_custom_attached_fs,
    is_gcs_path,
    open_read,
    parse_storage_path,
    to_asset_uri,
    to_gcs_uri,
)
from airsql.table import Table, build_asset_uri

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Sequence
    from datetime import datetime
    from types import ModuleType

    import jinja2
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.sdk import Context
    from google.cloud import bigquery

    from airsql._assets import AssetPartitionKeyInput
    from airsql._recovery import ExternalJobState, ReconciledJob, RecoveryPhase
    from airsql.storage import StoragePathLike
else:
    BigQueryHook: Any = None

_BQ_TWO_PART = 2
_BQ_THREE_PART = 3
_BQ_RESULT_TIMEOUT_SECONDS = 600.0
_logger = logging.getLogger(__name__)


def _get_bigquery_hook_cls() -> Callable[..., Any]:
    """Return the BigQuery hook class, honoring module-level overrides."""
    if BigQueryHook is not None:
        return BigQueryHook
    return require_attr(
        'airflow.providers.google.cloud.hooks.bigquery',
        'BigQueryHook',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQuery operators',
    )


def _bq() -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature='BigQuery operators',
    )


def _bq_exceptions() -> tuple[type[Exception], type[Exception]]:
    mod = require_module(
        'google.api_core.exceptions',
        extra='bigquery',
        package='google-api-core',
        feature='BigQuery operators',
    )
    return mod.Conflict, mod.NotFound


def _optional_job_id_kw(job_id: str | None) -> dict[str, str]:
    return {'job_id': job_id} if job_id is not None else {}


def _classify_bq_job_state(job: Any) -> ExternalJobState:  # noqa: ANN401
    state = getattr(job, 'state', None)
    if isinstance(state, str):
        upper = state.upper()
        if upper in {'PENDING', 'RUNNING'}:
            return 'active'
        if upper == 'DONE':
            return 'failed' if getattr(job, 'error_result', None) else 'succeeded'
    running = getattr(job, 'running', None)
    if callable(running) and running():
        return 'active'
    if getattr(job, 'error_result', None):
        return 'failed'
    return 'succeeded'


def _extract_job_id(job: Any, fallback: str | None) -> str:  # noqa: ANN401
    raw = getattr(job, 'job_id', None)
    if isinstance(raw, str) and raw:
        return raw
    return fallback or ''


def _job_error_message(job: Any, default: str) -> str:  # noqa: ANN401
    err = getattr(job, 'error_result', None)
    if isinstance(err, Mapping):
        msg = err.get('message')
        if msg:
            return str(msg)
    return f'{default}: {err}' if err else default


def _raise_if_job_error(job: Any, operation: str, job_id: str) -> None:  # noqa: ANN401
    if getattr(job, 'error_result', None):
        raise AirflowException(
            _job_error_message(job, f'BigQuery {operation} job {job_id} failed')
        )


def _aggregate_file_metrics(
    items: Sequence[tuple[int, bool, int | None] | None],
) -> tuple[int, bool, int | None]:
    total_rows = 0
    all_rows_measured = bool(items)
    total_bytes = 0
    all_bytes_measured = bool(items)
    for item in items:
        if item is None:
            return (0, False, None)
        rows, rows_measured, file_bytes = item
        if rows_measured:
            total_rows += rows
        else:
            all_rows_measured = False
        if file_bytes is not None:
            total_bytes += file_bytes
        else:
            all_bytes_measured = False
    return (
        total_rows if all_rows_measured else 0,
        all_rows_measured,
        total_bytes if all_bytes_measured else None,
    )


def _extract_str(source: Mapping[str, Any] | None, key: str) -> str | None:
    if source is None:
        return None
    val = source.get(key)
    return val if isinstance(val, str) and val else None


def _extract_int(source: Mapping[str, Any] | None, key: str, default: int = 0) -> int:
    if source is None:
        return default
    val = source.get(key)
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    return default


def _fingerprint_source_uri(uri: str | ObjectStoragePath) -> str:
    if (
        isinstance(uri, str)
        and uri.startswith('gs://')
        and '@' not in uri.split('/', 3)[2]
    ):
        return uri
    if isinstance(uri, ObjectStoragePath) or '://' in uri:
        return to_asset_uri(parse_storage_path(uri)[0])
    return uri


def _has_jinja_template(item: str | ObjectStoragePath) -> bool:
    text = item if isinstance(item, str) else item.as_uri()
    return '{{' in text or '{%' in text


def _fingerprint_load_input(
    records: list[dict[str, Any]] | None,
    source_uris: Sequence[str | ObjectStoragePath] | None,
) -> tuple[str, Any]:
    if records is None:
        return ('uris', tuple(_fingerprint_source_uri(u) for u in (source_uris or ())))
    payload = json.dumps(
        records, sort_keys=True, separators=(',', ':'), default=str
    ).encode('utf-8')
    return ('records_sha256', hashlib.sha256(payload).hexdigest())


def _normalize_bq_source_paths(
    source_paths: StoragePathLike | Sequence[StoragePathLike],
) -> list[str | ObjectStoragePath]:
    raw_items: list[StoragePathLike] = (
        [source_paths]
        if isinstance(source_paths, (str, Path, ObjectStoragePath))
        else list(source_paths)
    )
    normalized: list[str | ObjectStoragePath] = []
    for item in raw_items:
        if isinstance(item, str) and not item.strip():
            raise ValueError('source_paths must not contain empty values')
        parse_storage_path(item)
        normalized.append(str(item) if isinstance(item, Path) else item)
    return normalized


def _resolve_bq_load_sources(
    records: object,
    source_uris: ObjectStoragePath | Sequence[str | ObjectStoragePath] | None,
    source_paths: StoragePathLike | Sequence[StoragePathLike] | None,
) -> tuple[list[str | ObjectStoragePath] | None, bool]:
    if isinstance(source_uris, str):
        raise TypeError('source_uris must be a sequence of URIs, not a string')
    if source_uris is not None and source_paths is not None:
        raise ValueError('Provide exactly one of records, source_uris, or source_paths')
    if source_paths is not None:
        norm_paths = _normalize_bq_source_paths(source_paths)
        if sum((records is not None, bool(norm_paths))) != 1:
            raise ValueError(
                'Provide exactly one of records, source_uris, or source_paths'
            )
        return (norm_paths, True)
    if source_uris is not None:
        uris = (
            [source_uris]
            if isinstance(source_uris, ObjectStoragePath)
            else list(source_uris)
        )
        for item in uris:
            if isinstance(item, ObjectStoragePath):
                parse_storage_path(item)
        if sum((records is not None, bool(uris))) != 1:
            raise ValueError(
                'Provide exactly one of records, source_uris, or source_paths'
            )
        return (uris, False)
    if records is None:
        raise ValueError('Provide exactly one of records, source_uris, or source_paths')
    return (None, False)


def _is_native_gcs_source(
    item: str | ObjectStoragePath,
    *,
    from_source_paths: bool,
    storage_conn_id: str | None,
    gcp_conn_id: str,
) -> tuple[bool, str | None]:
    if isinstance(item, ObjectStoragePath):
        eff_conn = item.conn_id or storage_conn_id or gcp_conn_id
        if (
            is_gcs_path(item)
            and item.bucket
            and item.key
            and not has_custom_attached_fs(item, conn_id=eff_conn)
        ):
            return (True, to_gcs_uri(item))
        return (False, None)
    if '://' not in item:
        return (not from_source_paths, item if not from_source_paths else None)
    parsed, embedded_conn = parse_storage_path(item)
    eff_conn = embedded_conn or storage_conn_id or gcp_conn_id
    if (
        is_gcs_path(parsed)
        and parsed.bucket
        and parsed.key
        and not has_custom_attached_fs(parsed, conn_id=eff_conn)
    ):
        if item.startswith('gs://') and embedded_conn is None:
            return (True, item)
        return (True, to_gcs_uri(parsed))
    return (False, None)


def _classify_bq_sources(
    items: Sequence[str | ObjectStoragePath],
    *,
    from_source_paths: bool,
    storage_conn_id: str | None,
    gcp_conn_id: str,
) -> tuple[bool, list[str]]:
    native_uris: list[str] = []
    has_native = False
    has_streamed = False
    for item in items:
        is_native, norm_uri = _is_native_gcs_source(
            item,
            from_source_paths=from_source_paths,
            storage_conn_id=storage_conn_id,
            gcp_conn_id=gcp_conn_id,
        )
        if is_native and norm_uri is not None:
            has_native = True
            native_uris.append(norm_uri)
        else:
            has_streamed = True
    if has_native and has_streamed:
        raise ValueError(
            'Cannot mix native GCS URIs with non-GCS ObjectStoragePath sources '
            'in one BigQuery load'
        )
    return (has_native, native_uris)


def _extract_table_id(table: Table | str) -> str:
    if isinstance(table, Table):
        return table.bigquery_table_id()
    if not table.strip():
        raise ValueError('BigQuery table reference cannot be empty')
    return table


def _qualify_table_id(table_id: str, default_project: str | None) -> str:
    parts = table_id.split('.')
    if len(parts) == _BQ_THREE_PART and all(parts):
        return table_id
    if len(parts) == _BQ_TWO_PART and all(parts):
        if not default_project:
            raise ValueError(
                f"Cannot qualify BigQuery table '{table_id}' without a project"
            )
        return f'{default_project}.{table_id}'
    raise ValueError(
        f"Invalid BigQuery table '{table_id}': "
        "expected 'dataset.table' or 'project.dataset.table'"
    )


def _table_asset(table: Table | str, gcp_conn_id: str) -> Asset:
    if isinstance(table, Table):
        return table.as_asset()
    return Asset(uri=build_asset_uri('bigquery', gcp_conn_id, table))


def _is_transient_asset(asset: object) -> bool:
    uri = getattr(asset, 'uri', None)
    return isinstance(uri, str) and is_transient_staging_uri(uri)


def _strip_transient_assets(assets: Iterable[Any] | None) -> list[Any]:
    return [asset for asset in (assets or ()) if not _is_transient_asset(asset)]


def _set_default_assets(
    kwargs: dict[str, Any],
    *,
    inlets: Sequence[Asset] = (),
    outlets: Sequence[Asset] = (),
) -> None:
    clean_inlets = _dedup_assets(inlets)
    if clean_inlets:
        kwargs.setdefault('inlets', clean_inlets)
    clean_outlets = _dedup_assets(outlets)
    if clean_outlets:
        kwargs.setdefault('outlets', clean_outlets)


def _dedup_assets(assets: Sequence[Asset]) -> list[Asset]:
    seen: set[str] = set()
    unique: list[Asset] = []
    for asset in assets:
        if is_transient_staging_uri(asset.uri) or asset.uri in seen:
            continue
        seen.add(asset.uri)
        unique.append(asset)
    return unique


def _validate_dispositions(
    write_disposition: str, create_disposition: str
) -> tuple[str, str]:
    wd = write_disposition.upper()
    cd = create_disposition.upper()
    if wd not in enums.WriteDisposition.values():
        raise ValueError(f'Invalid write_disposition {write_disposition!r}')
    if cd not in enums.CreateDisposition.values():
        raise ValueError(f'Invalid create_disposition {create_disposition!r}')
    return wd, cd


def _to_schema_field(spec: Mapping[str, Any]) -> bigquery.SchemaField:
    bq = _bq()
    if 'type' in spec:
        return bq.SchemaField.from_api_repr(dict(spec))
    return bq.SchemaField(
        name=str(spec['name']),
        field_type=str(spec['field_type']),
        mode=str(spec.get('mode', 'NULLABLE')),
    )


def _build_load_job_config(
    *,
    source_format: str,
    write_disposition: str,
    create_disposition: str,
    schema_fields: Sequence[Mapping[str, Any]] | None,
    partition_by: str | None,
    partition_type: str,
    cluster_fields: Sequence[str] | None,
) -> bigquery.LoadJobConfig:
    bq = _bq()
    config_kwargs: dict[str, Any] = {
        'source_format': source_format,
        'write_disposition': write_disposition,
        'create_disposition': create_disposition,
    }
    if schema_fields is not None:
        config_kwargs['schema'] = [_to_schema_field(f) for f in schema_fields]
    if partition_by:
        config_kwargs['time_partitioning'] = bq.TimePartitioning(
            type_=partition_type, field=partition_by
        )
    if cluster_fields:
        config_kwargs['clustering_fields'] = list(cluster_fields)
    return bq.LoadJobConfig(**config_kwargs)


def _materialize_records(records: object) -> list[dict[str, Any]] | None:
    if records is None:
        return None
    if isinstance(records, (str, bytes, Mapping, XComArg)) or not isinstance(
        records, Iterable
    ):
        raise TypeError('records must be a sequence of mappings')
    materialized: list[dict[str, Any]] = []
    for row in records:
        if not isinstance(row, Mapping):
            raise TypeError('Each record must be a mapping')
        materialized.append(dict(row))
    return materialized


@dataclass(frozen=True, slots=True, kw_only=True)
class _JobExecutionSpec:
    operation: str
    destination_table_id: str
    fingerprint: str
    rows_input: int
    format_used: str
    started_at: float
    phase_key: str = 'main'
    publish_metrics: bool = True

    def metadata(self) -> dict[str, str | int]:
        return {
            'destination_table_id': self.destination_table_id,
            'rows_input': self.rows_input,
            'format_used': self.format_used,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class _ResolvedDeferredState:
    job_id: str | None
    project_id: str | None
    location: str | None
    destination_table_id: str
    operation: str
    format_used: str
    rows_input: int
    deadline_iso: str | None
    fingerprint: str
    generation: int
    phase_key: str

    def metadata(self) -> dict[str, str | int]:
        return {
            'destination_table_id': self.destination_table_id,
            'rows_input': self.rows_input,
            'format_used': self.format_used,
        }


class _BigQueryJobAdapter:
    """ExternalJobAdapter implementation for BigQuery copy and load jobs."""

    __slots__ = ('_client', '_location', '_on_submit', '_project_id', '_submit_fn')

    def __init__(
        self,
        *,
        client: Any,  # noqa: ANN401
        project_id: str | None,
        location: str | None,
        submit_fn: Callable[[str | None], Any],
        on_submit: Callable[[tuple[str, str | None, str | None]], None],
    ) -> None:
        self._client = client
        self._project_id = project_id
        self._location = location
        self._submit_fn = submit_fn
        self._on_submit = on_submit

    def lookup(
        self,
        job_id: str,
        project_id: str | None,
        location: str | None,
    ) -> tuple[ExternalJobState, Any | None]:
        get_job = getattr(self._client, 'get_job', None)
        if not callable(get_job):
            return ('not_found', None)
        _, not_found_cls = _bq_exceptions()
        try:
            job = get_job(job_id, project=project_id, location=location)
        except not_found_cls:
            return ('not_found', None)
        if job is None:
            return ('not_found', None)
        return (_classify_bq_job_state(job), job)

    def submit(
        self,
        job_id: str | None,
    ) -> tuple[str, Any, str | None, str | None]:
        job = self._submit_fn(job_id)
        returned_job_id = _extract_job_id(job, job_id)
        job_project = getattr(job, 'project', None)
        resolved_project = (
            job_project
            if isinstance(job_project, str) and job_project
            else self._project_id
        )
        job_location = getattr(job, 'location', None)
        resolved_location = (
            job_location
            if isinstance(job_location, str) and job_location
            else self._location
        )
        self._on_submit((returned_job_id, resolved_project, resolved_location))
        return (returned_job_id, job, resolved_project, resolved_location)

    def extract_state(self, job: Any) -> ExternalJobState:  # noqa: ANN401
        return _classify_bq_job_state(job)

    def is_conflict(self, exc: Exception) -> bool:
        conflict_cls, _ = _bq_exceptions()
        return isinstance(exc, conflict_cls)


class _BigQueryAssetOperator(BaseOperator):
    """Shared OpenLineage, deferral, and durable recovery helpers for BigQuery ops."""

    destination_table_id: str
    gcp_conn_id: str
    location: str | None
    deferrable: bool
    poll_interval: float
    cancel_on_kill: bool
    durable: bool
    job_timeout_ms: int | None
    asset_partition_key: AssetPartitionKeyInput = None
    _asset_partition_key_template: AssetPartitionKeyInput = None
    last_summary: OperationSummary | None
    _active_bq_job: tuple[str, str | None, str | None] | None
    _last_file_metrics: tuple[int, bool, int | None] | None
    _default_operation: str = 'bigquery_job'

    def _default_format_used(self) -> str:
        return 'bigquery'

    def _init_recovery_options(
        self,
        *,
        deferrable: bool,
        poll_interval: float,
        cancel_on_kill: bool,
        durable: bool,
        job_timeout_ms: int | None,
    ) -> None:
        self.deferrable = deferrable
        self.poll_interval = poll_interval
        self.cancel_on_kill = cancel_on_kill
        self.durable = durable
        self.job_timeout_ms = job_timeout_ms
        self._active_bq_job = None
        self._last_file_metrics = None

    def _openlineage_schemas(self) -> dict[str, dict[str, str]]:
        return {}

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        """Render template fields and templated asset partition keys."""
        super().render_template_fields(context, jinja_env)
        raw_pk = (
            self._asset_partition_key_template
            if self._asset_partition_key_template is not None
            else self.asset_partition_key
        )
        if raw_pk is not None:
            self.asset_partition_key = render_asset_partition_key(
                raw_pk,
                lambda val: self.render_template(val, context, jinja_env),
            )

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        schemas = self._openlineage_schemas()
        if schemas:
            return build_openlineage_facets(
                self.inlets or [], self.outlets or [], schemas=schemas
            )
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        schemas = self._openlineage_schemas()
        if schemas:
            return build_openlineage_facets(
                self.inlets or [], self.outlets or [], schemas=schemas
            )
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def on_kill(self) -> None:
        """Cancel the active BigQuery job when the task is killed."""
        if not getattr(self, 'cancel_on_kill', True):
            return
        active = getattr(self, '_active_bq_job', None)
        if active is None:
            return
        job_id, project_id, location = active
        if not job_id:
            return
        client = self._make_bq_hook(location).get_client(location=location)
        self._cancel_bq_job(client, job_id, project_id, location)

    def _make_bq_hook(self, location: str | None) -> Any:  # noqa: ANN401
        loc_kw = {'location': location} if location is not None else {}
        return _get_bigquery_hook_cls()(
            gcp_conn_id=self.gcp_conn_id,
            use_legacy_sql=False,
            **loc_kw,
        )

    def _cancel_bq_job(
        self,
        client: Any,  # noqa: ANN401
        job_id: str,
        project_id: str | None,
        location: str | None,
    ) -> None:
        cancel_job = getattr(client, 'cancel_job', None)
        if not callable(cancel_job):
            return
        _, not_found_cls = _bq_exceptions()
        try:
            cancel_job(job_id, project=project_id, location=location)
        except not_found_cls:
            self.log.info(
                'BigQuery job %s was already gone during cancel '
                '(project=%s, location=%s)',
                job_id,
                project_id,
                location,
            )
            return
        self.log.info(
            'Cancelled BigQuery job %s (project=%s, location=%s)',
            job_id,
            project_id,
            location,
        )

    def _save_phase_checkpoint(
        self,
        store: TaskStateCheckpointStore,
        *,
        operation: str,
        phase: RecoveryPhase,
        job_id: str | None,
        fingerprint: str,
        phase_key: str,
        project_id: str | None,
        location: str | None,
        generation: int,
        deadline_iso: str | None,
        metadata: Mapping[str, Any],
    ) -> None:
        if not store.is_active or not job_id or not fingerprint:
            return
        store.save(
            JobCheckpoint(
                backend='bigquery',
                operation=operation,
                phase=phase,
                job_id=job_id,
                fingerprint=fingerprint,
                phase_key=phase_key,
                project_id=project_id,
                location=location,
                conn_id=self.gcp_conn_id,
                generation=generation,
                deadline_iso=deadline_iso,
                metadata=dict(metadata),
            )
        )

    @staticmethod
    def _extract_job_bytes(job: Any) -> int | None:  # noqa: ANN401
        for attr in ('total_bytes_processed', 'input_file_bytes', 'output_bytes'):
            val = getattr(job, attr, None)
            if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
                return val
        return None

    @staticmethod
    def _extract_job_rows(
        operation: str,
        job: Any,  # noqa: ANN401
        rows_input: int,
    ) -> tuple[int, bool]:
        out_rows = getattr(job, 'output_rows', None)
        if (
            isinstance(out_rows, int)
            and not isinstance(out_rows, bool)
            and out_rows >= 0
        ):
            return (out_rows, True)
        if operation == 'bigquery_load' and rows_input > 0:
            return (rows_input, True)
        return (0, False)

    def _target_assets(self) -> list[Asset]:
        return list(
            resolve_target_assets(
                self,
                [
                    Asset(
                        uri=build_asset_uri(
                            'bigquery', self.gcp_conn_id, self.destination_table_id
                        )
                    )
                ],
            )
        )

    def _record_and_publish_summary(
        self,
        context: Mapping[str, Any] | None,
        *,
        operation: str,
        rows_loaded: int,
        rows_measured: bool,
        started_at: float,
        format_used: str,
        bytes_processed: int | None = None,
    ) -> OperationSummary:
        summary = OperationSummary(
            operation_type=operation,
            rows_loaded=rows_loaded,
            duration_seconds=time.monotonic() - started_at,
            format_used=format_used,
            bytes_processed=bytes_processed,
        )
        self.last_summary = summary
        self.log.info(summary.to_log_summary())
        publish_write_metrics(
            self,
            context,
            summary=summary,
            target_assets=self._target_assets(),
            metrics=WriteMetrics(rows_measured=rows_measured),
            partition_key=self.asset_partition_key,
        )
        return summary

    def _complete_job_metrics(
        self,
        context: Mapping[str, Any] | None,
        spec: _JobExecutionSpec,
        job: Any,  # noqa: ANN401
    ) -> None:
        rows_loaded, rows_measured = self._extract_job_rows(
            spec.operation, job, spec.rows_input
        )
        bytes_processed = self._extract_job_bytes(job)
        self._last_file_metrics = (rows_loaded, rows_measured, bytes_processed)
        if spec.publish_metrics:
            self._record_and_publish_summary(
                context,
                operation=spec.operation,
                rows_loaded=rows_loaded,
                rows_measured=rows_measured,
                started_at=spec.started_at,
                format_used=spec.format_used,
                bytes_processed=bytes_processed,
            )

    def _execute_legacy_sync(
        self,
        *,
        spec: _JobExecutionSpec,
        default_project: str | None,
        location: str | None,
        submit_fn: Callable[[str | None], Any],
        context: Mapping[str, Any] | None = None,
    ) -> str:
        timeout_s = resolve_timeout_seconds(
            execution_timeout=getattr(self, 'execution_timeout', None),
            job_timeout_ms=self.job_timeout_ms,
        )
        wait_timeout = (
            min(_BQ_RESULT_TIMEOUT_SECONDS, timeout_s)
            if timeout_s is not None
            else _BQ_RESULT_TIMEOUT_SECONDS
        )
        job = submit_fn(None)
        job_id = _extract_job_id(job, None)
        if job_id:
            self._active_bq_job = (job_id, default_project, location)
        try:
            _raise_if_job_error(job, spec.operation, job_id)
            job.result(timeout=wait_timeout)
            _raise_if_job_error(job, spec.operation, job_id)
        finally:
            self._active_bq_job = None
        self._complete_job_metrics(context, spec, job)
        return spec.destination_table_id

    def _finalize_job(
        self,
        *,
        store: TaskStateCheckpointStore,
        client: Any,  # noqa: ANN401
        job: Any,  # noqa: ANN401
        spec: _JobExecutionSpec,
        job_id: str,
        project_id: str | None,
        location: str | None,
        generation: int,
        deadline_dt: datetime | None,
        deadline_iso: str | None,
        context: Mapping[str, Any] | None = None,
    ) -> str:
        metadata = spec.metadata()
        remaining = remaining_timeout(deadline_dt)
        if remaining is not None and remaining.total_seconds() <= 0:
            if self.cancel_on_kill:
                self._cancel_bq_job(client, job_id, project_id, location)
            self._save_phase_checkpoint(
                store,
                operation=spec.operation,
                phase='failed',
                job_id=job_id,
                fingerprint=spec.fingerprint,
                phase_key=spec.phase_key,
                project_id=project_id,
                location=location,
                generation=generation,
                deadline_iso=deadline_iso,
                metadata=metadata,
            )
            raise AirflowTaskTimeout(
                f'BigQuery {spec.operation} job {job_id} timed out.'
            )
        result_timeout = (
            min(_BQ_RESULT_TIMEOUT_SECONDS, remaining.total_seconds())
            if remaining is not None
            else _BQ_RESULT_TIMEOUT_SECONDS
        )
        self._active_bq_job = (job_id, project_id, location)
        try:
            _raise_if_job_error(job, spec.operation, job_id)
            job.result(timeout=result_timeout)
            _raise_if_job_error(job, spec.operation, job_id)
        except Exception:
            self._save_phase_checkpoint(
                store,
                operation=spec.operation,
                phase='failed',
                job_id=job_id,
                fingerprint=spec.fingerprint,
                phase_key=spec.phase_key,
                project_id=project_id,
                location=location,
                generation=generation,
                deadline_iso=deadline_iso,
                metadata=metadata,
            )
            raise
        finally:
            self._active_bq_job = None
        self._save_phase_checkpoint(
            store,
            operation=spec.operation,
            phase='completed',
            job_id=job_id,
            fingerprint=spec.fingerprint,
            phase_key=spec.phase_key,
            project_id=project_id,
            location=location,
            generation=generation,
            deadline_iso=deadline_iso,
            metadata=metadata,
        )
        self._complete_job_metrics(context, spec, job)
        return spec.destination_table_id

    def _fail_reconciled_job(
        self,
        *,
        store: TaskStateCheckpointStore,
        reconciled: ReconciledJob[Any],
        spec: _JobExecutionSpec,
    ) -> NoReturn:
        cp = reconciled.checkpoint
        self._save_phase_checkpoint(
            store,
            operation=spec.operation,
            phase='failed',
            job_id=cp.job_id,
            fingerprint=cp.fingerprint,
            phase_key=cp.phase_key,
            project_id=cp.project_id,
            location=cp.location,
            generation=cp.generation,
            deadline_iso=cp.deadline_iso,
            metadata=spec.metadata(),
        )
        raise AirflowException(
            _job_error_message(
                reconciled.job,
                f'BigQuery {spec.operation} job {cp.job_id} failed',
            )
        )

    def _defer_reconciled_job(
        self,
        *,
        store: TaskStateCheckpointStore,
        client: Any,  # noqa: ANN401
        reconciled: ReconciledJob[Any],
        spec: _JobExecutionSpec,
        default_project: str | None,
        deadline_dt: datetime | None,
        context: Mapping[str, Any] | None = None,
    ) -> str:
        cp = reconciled.checkpoint
        if reconciled.state == 'failed':
            self._fail_reconciled_job(store=store, reconciled=reconciled, spec=spec)
        if reconciled.state == 'succeeded':
            return self._finalize_job(
                store=store,
                client=client,
                job=reconciled.job,
                spec=spec,
                job_id=cp.job_id,
                project_id=cp.project_id,
                location=cp.location,
                generation=cp.generation,
                deadline_dt=deadline_dt,
                deadline_iso=cp.deadline_iso,
                context=context,
            )
        remaining = remaining_timeout(deadline_dt)
        if remaining is not None and remaining.total_seconds() <= 0:
            if self.cancel_on_kill:
                self._cancel_bq_job(client, cp.job_id, cp.project_id, cp.location)
            self._save_phase_checkpoint(
                store,
                operation=spec.operation,
                phase='failed',
                job_id=cp.job_id,
                fingerprint=cp.fingerprint,
                phase_key=cp.phase_key,
                project_id=cp.project_id,
                location=cp.location,
                generation=cp.generation,
                deadline_iso=cp.deadline_iso,
                metadata=spec.metadata(),
            )
            raise AirflowTaskTimeout(
                f'BigQuery {spec.operation} job {cp.job_id} timed out before deferral.'
            )
        trigger_project = cp.project_id or default_project or ''
        if not trigger_project:
            raise ValueError('BigQuery project_id is required for deferrable execution')
        if not cp.job_id:
            raise AirflowException(
                f'BigQuery {spec.operation} job did not return a job_id.'
            )
        deferred_state: dict[str, Any] = {
            'job_id': cp.job_id,
            'project_id': trigger_project,
            'location': cp.location,
            'destination_table_id': spec.destination_table_id,
            'operation': spec.operation,
            'rows_input': spec.rows_input,
            'format_used': spec.format_used,
            'deadline_iso': cp.deadline_iso,
            'fingerprint': cp.fingerprint,
            'generation': cp.generation,
            'phase_key': cp.phase_key,
        }
        return self.defer(
            trigger=build_bigquery_job_trigger(
                conn_id=self.gcp_conn_id,
                job_id=cp.job_id,
                project_id=trigger_project,
                location=cp.location,
                poll_interval=self.poll_interval,
                cancel_on_kill=self.cancel_on_kill,
            ),
            method_name='execute_complete',
            kwargs={'deferred_state': deferred_state},
            timeout=remaining,
        )

    def _execute_with_recovery(
        self,
        *,
        context: Context,
        client: Any,  # noqa: ANN401
        default_project: str | None,
        location: str | None,
        spec: _JobExecutionSpec,
        submit_fn: Callable[[str | None], Any],
    ) -> str:
        store = TaskStateCheckpointStore(context, durable=self.durable)
        if not store.is_active and not self.deferrable:
            return self._execute_legacy_sync(
                spec=spec,
                default_project=default_project,
                location=location,
                submit_fn=submit_fn,
                context=context,
            )
        identity = (
            extract_task_identity(context, fallback_task_id=self.task_id)
            if store.is_active
            else None
        )
        timeout_s = resolve_timeout_seconds(
            execution_timeout=getattr(self, 'execution_timeout', None),
            job_timeout_ms=self.job_timeout_ms,
        )
        raw_prior = store.load(spec.phase_key)
        prior_cp = (
            raw_prior
            if raw_prior is not None and raw_prior.fingerprint == spec.fingerprint
            else None
        )
        deadline_dt = resolve_deadline_utc(
            timeout_seconds=timeout_s, checkpoint=prior_cp
        )
        deadline_iso = deadline_dt.isoformat() if deadline_dt is not None else None
        adapter = _BigQueryJobAdapter(
            client=client,
            project_id=default_project,
            location=location,
            submit_fn=submit_fn,
            on_submit=lambda info: setattr(self, '_active_bq_job', info),
        )
        request = ReconciliationRequest(
            store=store,
            identity=identity,
            backend='bigquery',
            operation=spec.operation,
            fingerprint=spec.fingerprint,
            phase_key=spec.phase_key,
            conn_id=self.gcp_conn_id,
            project_id=default_project,
            location=location,
            deadline_iso=deadline_iso,
            metadata=spec.metadata(),
            target_phase='deferred' if self.deferrable else 'submitted',
        )
        reconciled = reconcile_external_job(request, adapter)
        cp = reconciled.checkpoint
        self._active_bq_job = (cp.job_id, cp.project_id, cp.location)
        if self.deferrable:
            return self._defer_reconciled_job(
                store=store,
                client=client,
                reconciled=reconciled,
                spec=spec,
                default_project=default_project,
                deadline_dt=deadline_dt,
                context=context,
            )
        if reconciled.state == 'failed':
            self._fail_reconciled_job(store=store, reconciled=reconciled, spec=spec)
        return self._finalize_job(
            store=store,
            client=client,
            job=reconciled.job,
            spec=spec,
            job_id=cp.job_id,
            project_id=cp.project_id,
            location=cp.location,
            generation=cp.generation,
            deadline_dt=deadline_dt,
            deadline_iso=cp.deadline_iso,
            context=context,
        )

    def _resolve_deferred_state(
        self,
        *,
        store: TaskStateCheckpointStore,
        event: dict[str, Any] | None,
        deferred_state: dict[str, Any] | None,
    ) -> _ResolvedDeferredState:
        phase_key = _extract_str(deferred_state, 'phase_key') or 'main'
        prior_cp = store.load(phase_key)
        cp_meta = prior_cp.metadata if prior_cp is not None else None
        event_map = event if isinstance(event, Mapping) else None
        return _ResolvedDeferredState(
            job_id=(
                _extract_str(event_map, 'job_id')
                or _extract_str(deferred_state, 'job_id')
                or (prior_cp.job_id if prior_cp is not None else None)
            ),
            project_id=(
                _extract_str(event_map, 'project_id')
                or _extract_str(deferred_state, 'project_id')
                or (prior_cp.project_id if prior_cp is not None else None)
            ),
            location=(
                _extract_str(event_map, 'location')
                or _extract_str(deferred_state, 'location')
                or (prior_cp.location if prior_cp is not None else None)
                or self.location
            ),
            destination_table_id=(
                _extract_str(deferred_state, 'destination_table_id')
                or _extract_str(cp_meta, 'destination_table_id')
                or self.destination_table_id
            ),
            operation=(
                _extract_str(deferred_state, 'operation')
                or (prior_cp.operation if prior_cp is not None else None)
                or self._default_operation
            ),
            format_used=(
                _extract_str(deferred_state, 'format_used')
                or _extract_str(cp_meta, 'format_used')
                or self._default_format_used()
            ),
            rows_input=_extract_int(
                deferred_state,
                'rows_input',
                default=_extract_int(cp_meta, 'rows_input', default=0),
            ),
            deadline_iso=(
                _extract_str(deferred_state, 'deadline_iso')
                or (prior_cp.deadline_iso if prior_cp is not None else None)
            ),
            fingerprint=(
                _extract_str(deferred_state, 'fingerprint')
                or (prior_cp.fingerprint if prior_cp is not None else None)
                or ''
            ),
            generation=_extract_int(
                deferred_state,
                'generation',
                default=prior_cp.generation if prior_cp is not None else 0,
            ),
            phase_key=phase_key,
        )

    def execute_complete(
        self,
        context: Context,
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> str:
        """Finalize a deferred BigQuery copy or load job on a fresh worker."""
        t0 = time.monotonic()
        store = TaskStateCheckpointStore(context, durable=self.durable)
        state = self._resolve_deferred_state(
            store=store, event=event, deferred_state=deferred_state
        )

        def _mark_failed() -> None:
            self._save_phase_checkpoint(
                store,
                operation=state.operation,
                phase='failed',
                job_id=state.job_id,
                fingerprint=state.fingerprint,
                phase_key=state.phase_key,
                project_id=state.project_id,
                location=state.location,
                generation=state.generation,
                deadline_iso=state.deadline_iso,
                metadata=state.metadata(),
            )

        if not event:
            _mark_failed()
            raise AirflowException('BigQuery trigger returned no event.')
        if event.get('status') == 'error':
            _mark_failed()
            raise AirflowException(str(event.get('message', 'BigQuery trigger failed')))
        if not state.job_id:
            _mark_failed()
            raise AirflowException('BigQuery trigger event is missing job_id.')

        deadline_dt = resolve_deadline_utc(deadline_iso=state.deadline_iso)
        remaining = remaining_timeout(deadline_dt)
        hook = self._make_bq_hook(state.location)
        eff_loc = state.location if state.location is not None else hook.location
        client = hook.get_client(location=eff_loc)
        if remaining is not None and remaining.total_seconds() <= 0:
            if self.cancel_on_kill:
                self._cancel_bq_job(client, state.job_id, state.project_id, eff_loc)
            _mark_failed()
            raise AirflowTaskTimeout(
                f'BigQuery {state.operation} job {state.job_id} timed out.'
            )
        job = client.get_job(state.job_id, project=state.project_id, location=eff_loc)
        spec = _JobExecutionSpec(
            operation=state.operation,
            destination_table_id=state.destination_table_id,
            fingerprint=state.fingerprint,
            rows_input=state.rows_input,
            format_used=state.format_used,
            started_at=t0,
            phase_key=state.phase_key,
        )
        return self._finalize_job(
            store=store,
            client=client,
            job=job,
            spec=spec,
            job_id=state.job_id,
            project_id=state.project_id,
            location=eff_loc,
            generation=state.generation,
            deadline_dt=deadline_dt,
            deadline_iso=state.deadline_iso,
            context=context,
        )


def _resolve_copy_conn_id(
    gcp_conn_id: str | None,
    destination_table: Table | str,
    raw_sources: Sequence[Table | str],
) -> str:
    if gcp_conn_id is not None:
        return gcp_conn_id
    if isinstance(destination_table, Table):
        return destination_table.conn_id
    return next(
        (s.conn_id for s in raw_sources if isinstance(s, Table)),
        'google_cloud_default',
    )


def _resolve_copy_location(
    location: str | None,
    destination_table: Table | str,
    raw_sources: Sequence[Table | str],
) -> str | None:
    if location is not None:
        return location
    if isinstance(destination_table, Table) and destination_table.location is not None:
        return destination_table.location
    src_locs = {
        s.location
        for s in raw_sources
        if isinstance(s, Table) and s.location is not None
    }
    if len(src_locs) > 1:
        _logger.warning(
            'Conflicting source_tables locations %s; falling back to connection/default location',
            sorted(src_locs),
        )
        return None
    return next(iter(src_locs)) if len(src_locs) == 1 else None


class BigQueryCopyTableOperator(_BigQueryAssetOperator):
    """Copy one or more BigQuery source tables into a destination table."""

    template_fields: Collection[str] = (
        'source_table_ids',
        'destination_table_id',
    )
    ui_color = '#4285f4'
    _default_operation = 'bigquery_copy'

    def __init__(
        self,
        *,
        source_tables: Table | str | Sequence[Table | str],
        destination_table: Table | str,
        gcp_conn_id: str | None = None,
        write_disposition: str = 'WRITE_TRUNCATE',
        create_disposition: str = 'CREATE_IF_NEEDED',
        location: str | None = None,
        emit_asset: bool = True,
        dry_run: bool = False,
        deferrable: bool = False,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        durable: bool = True,
        job_timeout_ms: int | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        validate_asset_partition_key_spec(asset_partition_key)
        raw_sources = (
            [source_tables]
            if isinstance(source_tables, Table | str)
            else list(source_tables)
        )
        if not raw_sources:
            raise ValueError('source_tables cannot be empty')
        conn_id = _resolve_copy_conn_id(gcp_conn_id, destination_table, raw_sources)
        eff_loc = _resolve_copy_location(location, destination_table, raw_sources)
        wd, cd = _validate_dispositions(write_disposition, create_disposition)
        source_table_ids = [_extract_table_id(src) for src in raw_sources]
        destination_table_id = _extract_table_id(destination_table)
        user_supplied_outlets = 'outlets' in kwargs
        if emit_asset:
            _set_default_assets(
                kwargs,
                inlets=[_table_asset(src, conn_id) for src in raw_sources],
                outlets=[_table_asset(destination_table, conn_id)],
            )
        super().__init__(**kwargs)
        self.inlets = _strip_transient_assets(self.inlets)
        self.outlets = _strip_transient_assets(self.outlets)
        init_auto_outlets(
            self,
            [o for o in (self.outlets or ()) if isinstance(o, Asset)],
            user_supplied=user_supplied_outlets or not emit_asset,
        )
        self.last_summary: OperationSummary | None = None
        self.source_table_ids = source_table_ids
        self.destination_table_id = destination_table_id
        self.gcp_conn_id = conn_id
        self.write_disposition = wd
        self.create_disposition = cd
        self.location = eff_loc
        self.emit_asset = emit_asset
        self.is_dry_run = dry_run
        self.asset_partition_key = self._asset_partition_key_template = (
            asset_partition_key
        )
        self._init_recovery_options(
            deferrable=deferrable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
            durable=durable,
            job_timeout_ms=job_timeout_ms,
        )

    def execute(self, context: Context) -> str:
        """Execute the BigQuery table copy job."""
        if self.is_dry_run:
            summary = OperationSummary(
                operation_type='bigquery_copy',
                format_used='bigquery',
                dry_run=True,
            )
            self.last_summary = summary
            suppress_auto_outlets(self)
            self.log.info(summary.to_log_summary())
            return self.destination_table_id

        t0 = time.monotonic()
        hook = self._make_bq_hook(self.location)
        loc = self.location if self.location is not None else hook.location
        client = hook.get_client(location=loc)
        default_project = getattr(client, 'project', None) or hook.project_id
        sources = [_qualify_table_id(t, default_project) for t in self.source_table_ids]
        dst = _qualify_table_id(self.destination_table_id, default_project)
        cfg = _bq().CopyJobConfig(
            write_disposition=self.write_disposition,
            create_disposition=self.create_disposition,
        )
        fingerprint = compute_operation_fingerprint(
            'bigquery',
            'bigquery_copy',
            self.gcp_conn_id,
            tuple(sources),
            dst,
            self.write_disposition,
            self.create_disposition,
            loc,
        )
        spec = _JobExecutionSpec(
            operation='bigquery_copy',
            destination_table_id=dst,
            fingerprint=fingerprint,
            rows_input=0,
            format_used='bigquery',
            started_at=t0,
        )

        def _submit(job_id: str | None) -> Any:  # noqa: ANN401
            return client.copy_table(
                sources,
                dst,
                job_config=cfg,
                location=loc,
                **_optional_job_id_kw(job_id),
            )

        return self._execute_with_recovery(
            context=context,
            client=client,
            default_project=default_project,
            location=loc,
            spec=spec,
            submit_fn=_submit,
        )


def _resolve_load_table_options(
    destination_table: Table | str,
    *,
    location: str | None,
    schema_fields: Sequence[Mapping[str, Any]] | None,
    partition_by: str | None,
    partition_type: str | None,
    cluster_fields: Sequence[str] | None,
) -> tuple[
    str | None,
    list[dict[str, Any]] | None,
    str | None,
    str,
    list[str] | None,
]:
    if isinstance(destination_table, Table):
        location = location if location is not None else destination_table.location
        if schema_fields is None:
            schema_fields = destination_table.schema_fields
        if partition_by is None:
            partition_by = destination_table.partition_by
        if cluster_fields is None:
            cluster_fields = destination_table.cluster_by or None
        if partition_type is None and destination_table.partition_type is not None:
            partition_type = destination_table.partition_type.value
    eff_pt = partition_type if partition_type is not None else 'DAY'
    part_type = eff_pt.upper()
    if part_type not in enums.PartitionType.values():
        raise ValueError(f'Invalid partition_type {eff_pt!r}')
    clusters = list(cluster_fields or ())
    if '' in clusters:
        raise ValueError('cluster_fields cannot contain empty values')
    resolved_schema = [dict(f) for f in schema_fields] if schema_fields else None
    return location, resolved_schema, partition_by, part_type, clusters or None


class BigQueryLoadRecordsOperator(_BigQueryAssetOperator):
    """Load in-memory records or GCS URIs directly into a BigQuery table."""

    template_fields: Collection[str] = (
        'destination_table_id',
        'records',
        'source_uris',
    )
    ui_color = '#4285f4'
    _default_operation = 'bigquery_load'

    def __init__(
        self,
        *,
        destination_table: Table | str,
        records: Sequence[Mapping[str, Any]] | XComArg | str | None = None,
        source_uris: ObjectStoragePath
        | Sequence[str | ObjectStoragePath]
        | None = None,
        source_paths: StoragePathLike | Sequence[StoragePathLike] | None = None,
        storage_conn_id: str | None = None,
        source_format: str = 'NEWLINE_DELIMITED_JSON',
        gcp_conn_id: str | None = None,
        write_disposition: str = 'WRITE_TRUNCATE',
        create_disposition: str = 'CREATE_IF_NEEDED',
        schema_fields: Sequence[Mapping[str, Any]] | None = None,
        partition_by: str | None = None,
        partition_type: str | None = None,
        cluster_fields: Sequence[str] | None = None,
        location: str | None = None,
        emit_asset: bool = True,
        dry_run: bool = False,
        deferrable: bool = False,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        durable: bool = True,
        job_timeout_ms: int | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        validate_asset_partition_key_spec(asset_partition_key)
        uris, from_source_paths = _resolve_bq_load_sources(
            records, source_uris, source_paths
        )
        is_tbl = isinstance(destination_table, Table)
        conn_id = (
            gcp_conn_id
            if gcp_conn_id is not None
            else (destination_table.conn_id if is_tbl else 'google_cloud_default')
        )
        if uris and not any(_has_jinja_template(u) for u in uris):
            _classify_bq_sources(
                uris,
                from_source_paths=from_source_paths,
                storage_conn_id=storage_conn_id,
                gcp_conn_id=conn_id,
            )
        wd, cd = _validate_dispositions(write_disposition, create_disposition)
        (
            location,
            resolved_schema,
            partition_by,
            part_type,
            resolved_clusters,
        ) = _resolve_load_table_options(
            destination_table,
            location=location,
            schema_fields=schema_fields,
            partition_by=partition_by,
            partition_type=partition_type,
            cluster_fields=cluster_fields,
        )
        destination_table_id = _extract_table_id(destination_table)
        user_supplied_outlets = 'outlets' in kwargs
        if emit_asset:
            inferred_inlets = (
                [
                    Asset(uri=_fingerprint_source_uri(u))
                    for u in uris
                    if not from_source_paths
                    or isinstance(u, ObjectStoragePath)
                    or '://' in u
                ]
                if uris
                else ()
            )
            _set_default_assets(
                kwargs,
                inlets=inferred_inlets,
                outlets=[_table_asset(destination_table, conn_id)],
            )
        super().__init__(**kwargs)
        self.inlets = _strip_transient_assets(self.inlets)
        self.outlets = _strip_transient_assets(self.outlets)
        init_auto_outlets(
            self,
            [o for o in (self.outlets or ()) if isinstance(o, Asset)],
            user_supplied=user_supplied_outlets or not emit_asset,
        )
        self.last_summary: OperationSummary | None = None
        self.destination_table_id = destination_table_id
        self.records = records
        self.source_uris = uris
        self.storage_conn_id = storage_conn_id
        self._from_source_paths = from_source_paths
        self.source_format = source_format
        self.gcp_conn_id = conn_id
        self.write_disposition = wd
        self.create_disposition = cd
        self.schema_fields = resolved_schema
        self.partition_by = partition_by
        self.partition_type = part_type
        self.cluster_fields = resolved_clusters
        self.location = location
        self.emit_asset = emit_asset
        self.is_dry_run = dry_run
        self.asset_partition_key = self._asset_partition_key_template = (
            asset_partition_key
        )
        self._init_recovery_options(
            deferrable=deferrable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
            durable=durable,
            job_timeout_ms=job_timeout_ms,
        )

    def _default_format_used(self) -> str:
        return self.source_format.lower()

    def _openlineage_schemas(self) -> dict[str, dict[str, str]]:
        col_map = schema_map_from_fields(self.schema_fields)
        if not col_map:
            return {}
        return {
            asset.uri: dict(col_map)
            for asset in self.outlets or []
            if not is_transient_staging_uri(asset.uri)
        }

    def _compute_load_fingerprint(
        self,
        *,
        dst: str,
        loc: str | None,
        load_input: tuple[Any, ...],
        write_disposition: str | None = None,
        create_disposition: str | None = None,
    ) -> str:
        return compute_operation_fingerprint(
            'bigquery',
            'bigquery_load',
            self.gcp_conn_id,
            dst,
            self.source_format,
            self.write_disposition if write_disposition is None else write_disposition,
            self.create_disposition
            if create_disposition is None
            else create_disposition,
            loc,
            self.schema_fields,
            self.partition_by,
            self.partition_type,
            self.cluster_fields,
            load_input,
        )

    def _execute_streamed_paths(
        self,
        *,
        context: Context,
        uris: Sequence[str | ObjectStoragePath],
        t0: float,
    ) -> str:
        expanded = [
            match
            for raw_item in uris
            for match in expand_storage_paths(raw_item, conn_id=self.storage_conn_id)
        ]
        if self.deferrable and len(expanded) > 1:
            raise ValueError(
                'deferrable=True with multiple non-GCS ObjectStoragePath sources '
                'is not supported; use a single source or GCS URIs'
            )
        hook = self._make_bq_hook(self.location)
        loc = self.location if self.location is not None else hook.location
        client = hook.get_client(location=loc)
        default_project = getattr(client, 'project', None) or hook.project_id
        dst = _qualify_table_id(self.destination_table_id, default_project)
        if len(expanded) == 1:
            path = expanded[0]
            cfg = _build_load_job_config(
                source_format=self.source_format,
                write_disposition=self.write_disposition,
                create_disposition=self.create_disposition,
                schema_fields=self.schema_fields,
                partition_by=self.partition_by,
                partition_type=self.partition_type,
                cluster_fields=self.cluster_fields,
            )
            fingerprint = self._compute_load_fingerprint(
                dst=dst,
                loc=loc,
                load_input=('uris', (to_asset_uri(path),)),
            )
            spec = _JobExecutionSpec(
                operation='bigquery_load',
                destination_table_id=dst,
                fingerprint=fingerprint,
                rows_input=0,
                format_used=self.source_format.lower(),
                started_at=t0,
            )

            def _submit_single(job_id: str | None) -> Any:  # noqa: ANN401
                with open_read(path, conn_id=self.storage_conn_id) as stream:
                    return client.load_table_from_file(
                        stream,
                        dst,
                        job_config=cfg,
                        location=loc,
                        **_optional_job_id_kw(job_id),
                    )

            return self._execute_with_recovery(
                context=context,
                client=client,
                default_project=default_project,
                location=loc,
                spec=spec,
                submit_fn=_submit_single,
            )

        collected_metrics: list[tuple[int, bool, int | None] | None] = []
        for idx, path in enumerate(expanded):
            wd = self.write_disposition if idx == 0 else 'WRITE_APPEND'
            cd = self.create_disposition if idx == 0 else 'CREATE_IF_NEEDED'
            file_cfg = _build_load_job_config(
                source_format=self.source_format,
                write_disposition=wd,
                create_disposition=cd,
                schema_fields=self.schema_fields,
                partition_by=self.partition_by,
                partition_type=self.partition_type,
                cluster_fields=self.cluster_fields,
            )
            fingerprint = self._compute_load_fingerprint(
                dst=dst,
                loc=loc,
                load_input=('streamed_file', idx, to_asset_uri(path)),
                write_disposition=wd,
                create_disposition=cd,
            )
            spec = _JobExecutionSpec(
                operation='bigquery_load',
                destination_table_id=dst,
                fingerprint=fingerprint,
                rows_input=0,
                format_used=self.source_format.lower(),
                started_at=t0,
                phase_key=f'file_{idx}',
                publish_metrics=False,
            )

            def _submit_file(
                job_id: str | None,
                _p: ObjectStoragePath = path,
                _c: bigquery.LoadJobConfig = file_cfg,
            ) -> Any:  # noqa: ANN401
                with open_read(_p, conn_id=self.storage_conn_id) as stream:
                    return client.load_table_from_file(
                        stream,
                        dst,
                        job_config=_c,
                        location=loc,
                        **_optional_job_id_kw(job_id),
                    )

            self._last_file_metrics = None
            self._execute_with_recovery(
                context=context,
                client=client,
                default_project=default_project,
                location=loc,
                spec=spec,
                submit_fn=_submit_file,
            )
            collected_metrics.append(self._last_file_metrics)
        total_rows, rows_measured, total_bytes = _aggregate_file_metrics(
            collected_metrics
        )
        self._record_and_publish_summary(
            context,
            operation='bigquery_load',
            rows_loaded=total_rows,
            rows_measured=rows_measured,
            started_at=t0,
            format_used=self.source_format.lower(),
            bytes_processed=total_bytes,
        )
        return dst

    def execute(self, context: Context) -> str:
        """Load JSON records or GCS URIs into BigQuery."""
        records = _materialize_records(self.records)
        if self.is_dry_run:
            summary = OperationSummary(
                operation_type='bigquery_load',
                rows_loaded=len(records) if records is not None else 0,
                format_used=self.source_format.lower(),
                dry_run=True,
            )
            self.last_summary = summary
            suppress_auto_outlets(self)
            self.log.info(summary.to_log_summary())
            return self.destination_table_id
        if records is not None and len(records) == 0:
            summary = OperationSummary(
                operation_type='bigquery_load',
                rows_loaded=0,
                format_used=self.source_format.lower(),
            )
            self.last_summary = summary
            suppress_auto_outlets(self)
            self.log.info(summary.to_log_summary())
            return self.destination_table_id

        t0 = time.monotonic()
        raw_uris = list(self.source_uris or ())
        native_uris: list[str] = []
        if records is None and raw_uris:
            is_native_gcs, native_uris = _classify_bq_sources(
                raw_uris,
                from_source_paths=self._from_source_paths,
                storage_conn_id=self.storage_conn_id,
                gcp_conn_id=self.gcp_conn_id,
            )
            if not is_native_gcs:
                return self._execute_streamed_paths(
                    context=context, uris=raw_uris, t0=t0
                )

        hook = self._make_bq_hook(self.location)
        loc = self.location if self.location is not None else hook.location
        client = hook.get_client(location=loc)
        default_project = getattr(client, 'project', None) or hook.project_id
        dst = _qualify_table_id(self.destination_table_id, default_project)
        cfg = _build_load_job_config(
            source_format=self.source_format,
            write_disposition=self.write_disposition,
            create_disposition=self.create_disposition,
            schema_fields=self.schema_fields,
            partition_by=self.partition_by,
            partition_type=self.partition_type,
            cluster_fields=self.cluster_fields,
        )
        fingerprint = self._compute_load_fingerprint(
            dst=dst,
            loc=loc,
            load_input=_fingerprint_load_input(records, native_uris),
        )
        spec = _JobExecutionSpec(
            operation='bigquery_load',
            destination_table_id=dst,
            fingerprint=fingerprint,
            rows_input=len(records) if records is not None else 0,
            format_used=self.source_format.lower(),
            started_at=t0,
        )

        def _submit(job_id: str | None) -> Any:  # noqa: ANN401
            if records is not None:
                return client.load_table_from_json(
                    records,
                    dst,
                    job_config=cfg,
                    location=loc,
                    **_optional_job_id_kw(job_id),
                )
            return client.load_table_from_uri(
                native_uris,
                dst,
                job_config=cfg,
                location=loc,
                **_optional_job_id_kw(job_id),
            )

        return self._execute_with_recovery(
            context=context,
            client=client,
            default_project=default_project,
            location=loc,
            spec=spec,
            submit_fn=_submit,
        )


__all__ = ['BigQueryCopyTableOperator', 'BigQueryLoadRecordsOperator']
