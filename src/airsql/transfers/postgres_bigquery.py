"""Operator to transfer data from PostgreSQL to BigQuery via GCS staging."""

from __future__ import annotations

import json
import math
import tempfile
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, NoReturn

from airflow.sdk import Asset, BaseOperator
from airflow.sdk.exceptions import AirflowException, AirflowTaskTimeout, TaskDeferred

from airsql import enums, modes
from airsql._assets import (
    WriteMetrics,
    init_auto_outlets,
    publish_write_metrics,
    render_with_partition_key_guard,
    resolve_target_assets,
    suppress_auto_outlets,
    validate_asset_partition_key_spec,
)
from airsql._extras import optional_exception_types, require_module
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
    build_deterministic_job_id,
    compute_operation_fingerprint,
    extract_task_identity,
    reconcile_external_job,
    remaining_timeout,
    resolve_deadline_utc,
    resolve_timeout_seconds,
)
from airsql.transfers import _common as cmn
from airsql.transfers.postgres_gcs import PostgresToGCSOperator

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Sequence
    from types import ModuleType

    import jinja2
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.sdk import Context

    from airsql._assets import AssetPartitionKeyInput
    from airsql._recovery import ExternalJobState, ReconciledJob, RecoveryPhase
else:
    BigQueryHook: Any = None

_BQ_FMT = {'csv': 'CSV', 'jsonl': 'NEWLINE_DELIMITED_JSON', 'parquet': 'PARQUET'}
_TF = [
    'sql',
    'where',
    'source_project_dataset_table',
    'destination_table',
    'gcs_temp_path',
    'schema_filename',
    'source_table_check_sql',
    'write_disposition',
    'asset_partition_key',
]
_HINT_KEYS = (
    'dag_id',
    'task_id',
    'run_id',
    'ts_nodash',
    'map_index',
    'try_number',
    'ti',
    'task_instance',
    'dag',
    'dag_run',
)
_TRANSFER_PHASE_KEY = 'transfer'
_BQ_LOAD_PHASE_KEY = 'bq_load'
_TRANSFER_OPERATION = 'postgres_to_bigquery'
_BQ_LOAD_OPERATION = 'bq_load'
_BQ_TABLE_PARTS = 3
_MAX_BQ_SOURCE_URIS = 10_000


@dataclass(slots=True)
class _ManagedState:
    destination_table: str
    bucket: str
    conn_id: str
    eff_loc: str | None
    deadline_dt: datetime | None
    deadline_iso: str | None
    staging_object: str = ''
    schema_object: str | None = None
    source_uris: list[str] = field(default_factory=list)
    staged_objects: list[str] = field(default_factory=list)
    actual_export_format: str = 'csv'
    receipts: dict[str, int | str] = field(default_factory=dict)
    bq_job_id: str | None = None
    bq_project_id: str | None = None
    bq_generation: int = 0
    bq_fingerprint: str | None = None
    op_fingerprint: str = ''
    checkpoint_job_id: str = 'pending'
    stage: str = 'pg_staged'
    started_at_iso: str | None = None
    rows_extracted: int | None = None
    bytes_processed: int | None = None
    file_size_mb: float | None = None
    summary_rows_loaded: int | None = None
    summary_duration: float | None = None
    summary_rows_measured: bool | None = None


def _non_bool_non_negative_int(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


def _non_bool_non_negative_float(value: object) -> float | None:
    if (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    ):
        return float(value)
    return None


def _extract_job_bytes(job: Any) -> int | None:  # noqa: ANN401
    if job is None:
        return None
    for attr in ('input_file_bytes', 'output_bytes', 'total_bytes_processed'):
        candidate = _non_bool_non_negative_int(getattr(job, attr, None))
        if candidate is not None:
            return candidate
    return None


def _resolve_duration(started_at: float | None, started_at_iso: str | None) -> float:
    if started_at is not None:
        return max(0.0, time.monotonic() - started_at)
    if started_at_iso:
        try:
            started_dt = datetime.fromisoformat(started_at_iso)
            if started_dt.tzinfo is None:
                started_dt = started_dt.replace(tzinfo=UTC)
            return max(0.0, (datetime.now(UTC) - started_dt).total_seconds())
        except ValueError:
            pass
    return 0.0


def _restore_summary_from_meta(
    meta: Mapping[str, Any], default_format: str
) -> tuple[modes.OperationSummary, bool] | None:
    rows_loaded = _non_bool_non_negative_int(meta.get('summary_rows_loaded'))
    rows_ext = _non_bool_non_negative_int(meta.get('rows_extracted'))
    duration = _non_bool_non_negative_float(meta.get('summary_duration'))
    bytes_val = _non_bool_non_negative_int(meta.get('bytes_processed'))
    file_mb = _non_bool_non_negative_float(meta.get('file_size_mb'))
    raw_measured = meta.get('summary_rows_measured')
    if (
        rows_loaded is None
        and rows_ext is None
        and duration is None
        and bytes_val is None
        and file_mb is None
    ):
        return None
    rows_measured = (
        raw_measured
        if isinstance(raw_measured, bool)
        else (rows_loaded is not None or rows_ext is not None)
    )
    resolved_loaded = rows_loaded if rows_loaded is not None else (rows_ext or 0)
    resolved_ext = rows_ext if rows_ext is not None else resolved_loaded
    fmt = _extract_str(meta, 'actual_export_format') or default_format
    summary = modes.OperationSummary(
        operation_type=_TRANSFER_OPERATION,
        rows_extracted=resolved_ext,
        rows_loaded=resolved_loaded,
        duration_seconds=duration if duration is not None else 0.0,
        file_size_mb=file_mb,
        format_used=fmt,
        bytes_processed=bytes_val,
    )
    return summary, rows_measured


@dataclass(slots=True)
class _LoadProbe:
    state: ExternalJobState
    prior_bq: JobCheckpoint | None = None
    job_id: str | None = None
    project_id: str | None = None
    location: str | None = None
    job: Any = None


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


def _first_str(*values: object) -> str | None:
    for value in values:
        if isinstance(value, str) and value:
            return value
    return None


def _is_transient_asset(asset: object) -> bool:
    uri = getattr(asset, 'uri', None)
    return isinstance(uri, str) and is_transient_staging_uri(uri)


def _strip_transient_assets(assets: Iterable[Any] | None) -> list[Any]:
    return [asset for asset in (assets or ()) if not _is_transient_asset(asset)]


def _as_receipts(raw: Mapping[str, object]) -> dict[str, int | str]:
    return {
        key: value
        for key, value in raw.items()
        if isinstance(key, str)
        and key
        and not isinstance(value, bool)
        and isinstance(value, (int, str))
    }


def _gcs_missing_errors() -> tuple[type[BaseException], ...]:
    return (
        OSError,
        LookupError,
        *optional_exception_types(
            ('google.api_core.exceptions', 'NotFound'),
            ('google.cloud.exceptions', 'NotFound'),
        ),
    )


def _qualify_destination_table(table: str, default_project: str) -> str:
    parts = table.split('.')
    if len(parts) == _BQ_TABLE_PARTS and all(parts):
        return table
    project, dataset, name = cmn.split_bq_table(table, default_project)
    if not project:
        raise ValueError(f"Cannot qualify BigQuery table '{table}' without a project")
    return f'{project}.{dataset}.{name}'


def _get_bigquery_hook_cls() -> Callable[..., Any]:
    """Return the BigQuery hook class, honoring module-level overrides."""
    if BigQueryHook is not None:
        return BigQueryHook
    return cmn.get_bigquery_hook_cls()


def _bq() -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature='PostgresToBigQueryOperator',
    )


def _gcs_to_bigquery_module() -> Any:  # noqa: ANN401
    return globals().get('gcs_to_bigquery') or require_module(
        'airflow.providers.google.cloud.transfers.gcs_to_bigquery',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='PostgresToBigQueryOperator',
    )


def __getattr__(name: str) -> Any:  # noqa: ANN401
    if name == 'gcs_to_bigquery':
        return _gcs_to_bigquery_module()
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


def _validate_init_params(
    *,
    source_project_dataset_table: str | None,
    sql_query: str | None,
    where: str | None,
    shard_size_mb: float | None,
    batch_size: int,
    export_format: str,
    partition_type: str,
    cluster_fields: Sequence[str],
) -> None:
    cmn.validate_source(
        source_project_dataset_table,
        sql_query,
        where,
        (shard_size_mb, batch_size, export_format),
    )
    if partition_type not in enums.PartitionType.values():
        raise ValueError(f'Invalid partition_type {partition_type!r}')
    if '' in cluster_fields:
        raise ValueError('cluster_fields cannot contain empty values')


def _resolve_dataset_location(
    dataset_location: str | None, location: str | None
) -> str | None:
    if (
        dataset_location is not None
        and location is not None
        and dataset_location != location
    ):
        raise ValueError(
            'dataset_location and location must match when both are provided'
        )
    return dataset_location if dataset_location is not None else location


class PostgresToBigQueryOperator(BaseOperator):
    """Transfer data from PostgreSQL to BigQuery via GCS staging."""

    template_fields: Collection[str] = _TF
    ui_color = '#4285f4'

    def __init__(
        self,
        *,
        postgres_conn_id: str,
        sql: str | None = None,
        where: str | None = None,
        source_project_dataset_table: str | None = None,
        destination_project_dataset_table: str,
        gcp_conn_id: str = 'google_cloud_default',
        gcs_bucket: str,
        gcs_temp_path: str | None = None,
        export_format: str = enums.PostgresExportFormat.CSV,
        schema_filename: str | None = None,
        schema_overrides: Mapping[str, str] | None = None,
        batch_size: int = 50_000,
        pandas_chunksize: int | None = None,
        shard_size_mb: float | None = None,
        use_copy: bool = True,
        use_temp_file: bool = False,
        check_source_exists: bool = True,
        source_table_check_sql: str | None = None,
        write_disposition: str = enums.WriteDisposition.WRITE_TRUNCATE,
        create_disposition: str = enums.CreateDisposition.CREATE_IF_NEEDED,
        emit_asset: bool = True,
        cleanup_temp_files: bool = True,
        partition_by: str | None = None,
        partition_type: str = enums.PartitionType.DAY,
        cluster_fields: Sequence[str] | None = None,
        dataset_location: str | None = None,
        location: str | None = None,
        create_if_empty: bool = False,
        dry_run: bool = False,
        normalize_types: bool = False,
        deferrable: bool = False,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        durable: bool = True,
        job_timeout_ms: int | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        user_supplied_outlets = 'outlets' in kwargs
        super().__init__(**kwargs)
        validate_asset_partition_key_spec(asset_partition_key)
        self._init_deferral(
            deferrable=deferrable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
            durable=durable,
            job_timeout_ms=job_timeout_ms,
        )
        fmt = export_format.lower()
        pt = partition_type.upper()
        bsz = batch_size if pandas_chunksize is None else pandas_chunksize
        cf = list(cluster_fields or ())
        _validate_init_params(
            source_project_dataset_table=source_project_dataset_table,
            sql_query=sql,
            where=where,
            shard_size_mb=shard_size_mb,
            batch_size=bsz,
            export_format=fmt,
            partition_type=pt,
            cluster_fields=cf,
        )
        self._init_extract_options(
            sql=sql,
            where=where,
            source_project_dataset_table=source_project_dataset_table,
            export_format=fmt,
            schema_filename=schema_filename,
            schema_overrides=schema_overrides,
            batch_size=bsz,
            pandas_chunksize=pandas_chunksize,
            shard_size_mb=shard_size_mb,
            use_copy=use_copy,
            use_temp_file=use_temp_file,
            check_source_exists=check_source_exists,
            source_table_check_sql=source_table_check_sql,
            normalize_types=normalize_types,
        )
        self.postgres_conn_id = postgres_conn_id
        self.destination_project_dataset_table = destination_project_dataset_table
        self.destination_table = destination_project_dataset_table
        self.gcp_conn_id = gcp_conn_id
        self.gcs_bucket = gcs_bucket
        self.gcs_temp_path = gcs_temp_path
        self._explicit_gcs_temp_path = gcs_temp_path is not None
        self.write_disposition = write_disposition
        self.create_disposition = create_disposition
        self.emit_asset = emit_asset
        self.asset_partition_key: AssetPartitionKeyInput = asset_partition_key
        self.cleanup_temp_files = cleanup_temp_files
        self.partition_by = partition_by
        self.partition_type = pt
        self.cluster_fields = cf
        resolved_loc = _resolve_dataset_location(dataset_location, location)
        self.dataset_location: str | None = resolved_loc
        self.location: str | None = resolved_loc
        self.create_if_empty = create_if_empty
        self._dry_run = dry_run
        self._render_hints: dict[str, Any] = {}
        self._last_schema: dict[str, str] = {}
        self.last_summary: modes.OperationSummary | None = None
        self._init_assets(emit_asset, user_supplied_outlets=user_supplied_outlets)

    def _init_extract_options(
        self,
        *,
        sql: str | None,
        where: str | None,
        source_project_dataset_table: str | None,
        export_format: str,
        schema_filename: str | None,
        schema_overrides: Mapping[str, str] | None,
        batch_size: int,
        pandas_chunksize: int | None,
        shard_size_mb: float | None,
        use_copy: bool,
        use_temp_file: bool,
        check_source_exists: bool,
        source_table_check_sql: str | None,
        normalize_types: bool,
    ) -> None:
        self.sql = sql
        self.where = where
        self.source_project_dataset_table = source_project_dataset_table
        self.export_format = export_format
        self.schema_filename = schema_filename
        self.schema_overrides: dict[str, str] = dict(schema_overrides or {})
        self.batch_size = batch_size
        self.pandas_chunksize = pandas_chunksize
        self.shard_size_mb = shard_size_mb
        self.use_copy = use_copy
        self.use_temp_file = use_temp_file
        self.check_source_exists = check_source_exists
        self.source_table_check_sql = source_table_check_sql
        self.normalize_types = normalize_types

    def _init_deferral(
        self,
        *,
        deferrable: bool,
        poll_interval: float,
        cancel_on_kill: bool,
        durable: bool,
        job_timeout_ms: int | None,
    ) -> None:
        cmn.validate_deferral_options(
            poll_interval=poll_interval, job_timeout_ms=job_timeout_ms
        )
        self.deferrable = deferrable
        self.poll_interval = poll_interval
        self.cancel_on_kill = cancel_on_kill
        self.durable = durable
        self.job_timeout_ms = job_timeout_ms
        self._active_bq_job: tuple[str, str | None, str | None] | None = None

    def _init_assets(
        self, emit_asset: bool, *, user_supplied_outlets: bool = False
    ) -> None:
        if emit_asset:
            if not self.inlets:
                src = self.source_project_dataset_table
                self.inlets = (
                    [cmn.table_asset('postgres', self.postgres_conn_id, src)]
                    if src
                    else []
                )
            if not self.outlets:
                self.outlets = [
                    cmn.table_asset(
                        'bigquery', self.gcp_conn_id, self.destination_table
                    )
                ]
        self.inlets = _strip_transient_assets(self.inlets)
        self.outlets = _strip_transient_assets(self.outlets)
        init_auto_outlets(
            self,
            [o for o in (self.outlets or ()) if isinstance(o, Asset)],
            user_supplied=user_supplied_outlets or not emit_asset,
        )

    def _target_assets(self) -> list[Asset]:
        return list(
            resolve_target_assets(
                self,
                [cmn.table_asset('bigquery', self.gcp_conn_id, self.destination_table)],
            )
        )

    def _publish_write_outcome(
        self,
        context: Mapping[str, Any] | None,
        summary: modes.OperationSummary | None,
        *,
        dry: bool = False,
        rows_measured: bool = True,
    ) -> None:
        target_assets = self._target_assets()
        if dry:
            suppress_auto_outlets(self, target_assets)
            return
        if summary is not None:
            publish_write_metrics(
                self,
                context,
                summary=summary,
                target_assets=target_assets,
                metrics=WriteMetrics(rows_measured=rows_measured),
                partition_key=self.asset_partition_key,
            )

    def _publish_cached_outcome(
        self,
        context: Mapping[str, Any] | None,
        prior: JobCheckpoint | None,
    ) -> None:
        meta = prior.metadata if prior is not None else {}
        restored = _restore_summary_from_meta(meta, self.export_format)
        if restored is not None:
            summary, rows_measured = restored
            self.last_summary = summary
            self._publish_write_outcome(context, summary, rows_measured=rows_measured)
            return
        publish_write_metrics(
            self,
            context,
            target_assets=self._target_assets(),
            metrics=WriteMetrics(
                operation=_TRANSFER_OPERATION,
                rows_measured=False,
                duration_measured=False,
            ),
            partition_key=self.asset_partition_key,
        )

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        """Capture template context hints before rendering template fields."""
        if isinstance(context, Mapping):
            self._render_hints = {k: v for k, v in context.items() if k in _HINT_KEYS}
        render_with_partition_key_guard(
            self, super().render_template_fields, context, jinja_env
        )

    def _openlineage_schemas(self) -> dict[str, dict[str, str]]:
        col_map = dict(self._last_schema)
        if self.schema_overrides:
            for col, dtype in self.schema_overrides.items():
                if isinstance(dtype, str) and dtype:
                    col_map[col] = dtype.upper()
        if not col_map:
            return {}
        dst_uri = (
            self.outlets[0].uri
            if self.outlets
            else cmn.table_asset(
                'bigquery', self.gcp_conn_id, self.destination_table
            ).uri
        )
        if is_transient_staging_uri(dst_uri):
            return {}
        return {dst_uri: col_map}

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

    def _resolve_temp_path(self, context: Mapping[str, Any]) -> str:
        if self._explicit_gcs_temp_path and self.gcs_temp_path is not None:
            return self.gcs_temp_path
        merged: dict[str, Any] = {**self._render_hints, **context}
        return cmn.build_attempt_temp_path(
            'temp/postgres_to_bq',
            getattr(self, 'dag_id', None),
            self.task_id,
            merged,
            self.export_format,
        )

    def _extract_kwargs(self, object_name: str, schema_filename: str) -> dict[str, Any]:
        return {
            'task_id': f'{self.task_id}_extract',
            'postgres_conn_id': self.postgres_conn_id,
            'source_table': self.source_project_dataset_table,
            'sql': self.sql,
            'where': self.where,
            'gcp_conn_id': self.gcp_conn_id,
            'bucket_name': self.gcs_bucket,
            'object_name': object_name,
            'export_format': self.export_format,
            'schema_filename': schema_filename,
            'schema_overrides': self.schema_overrides,
            'normalize_types': self.normalize_types,
            'batch_size': self.batch_size,
            'shard_size_mb': self.shard_size_mb,
            'use_copy': self.use_copy,
            'use_temp_file': self.use_temp_file,
            'create_only': True,
            'emit_asset': False,
        }

    def _load_kwargs(
        self,
        obj: str,
        fmt: str,
        sch: str | None,
        *,
        location: str | None = None,
    ) -> dict[str, Any]:
        ad = False if sch else (fmt == 'jsonl')
        eff_loc = location if location is not None else self.dataset_location
        kw: dict[str, Any] = {
            'task_id': f'{self.task_id}_load',
            'bucket': self.gcs_bucket,
            'source_objects': [obj],
            'gcp_conn_id': self.gcp_conn_id,
            'autodetect': ad,
            'destination_project_dataset_table': self.destination_table,
            'source_format': _BQ_FMT[fmt],
            'write_disposition': self.write_disposition,
            'create_disposition': self.create_disposition,
            'deferrable': False,
        }
        if eff_loc is not None:
            kw['location'] = eff_loc
        if fmt == 'csv':
            kw |= {
                'skip_leading_rows': 1,
                'quote_character': '"',
                'allow_quoted_newlines': True,
            }
        if sch:
            kw |= {'schema_object': sch, 'schema_object_bucket': self.gcs_bucket}
        if self.partition_by:
            kw['time_partitioning'] = {
                'type': self.partition_type,
                'field': self.partition_by,
            }
        if self.cluster_fields:
            kw['cluster_fields'] = self.cluster_fields
        return kw

    def _empty_table_config(self) -> dict[str, Any]:
        return {
            'postgres_conn_id': self.postgres_conn_id,
            'schema_overrides': self.schema_overrides,
            'export_format': self.export_format,
            'normalize_types': self.normalize_types,
            'partition_by': self.partition_by,
            'partition_type': self.partition_type,
            'cluster_fields': self.cluster_fields,
        }

    def _load_bq(
        self,
        ctx: Context,
        obj: str,
        fmt: str,
        sch: str | None,
        *,
        location: str | None = None,
    ) -> None:
        _gcs_to_bigquery_module().GCSToBigQueryOperator(
            **self._load_kwargs(obj, fmt, sch, location=location)
        ).execute(ctx)

    def _shard_pattern(self, gp: str) -> str:
        px = PurePosixPath(gp)
        return f'{px.with_suffix("")}-*{px.suffix or f".{self.export_format}"}'

    def _snapshot_staging(
        self, gcs_hook: cmn.GCSHook, bkt: str, gp: str, sch: str
    ) -> dict[str, object]:
        data_pre = cmn.snapshot_gcs_objects(gcs_hook, bkt, gp)
        if self.shard_size_mb is not None:
            data_pre |= cmn.snapshot_gcs_objects(gcs_hook, bkt, self._shard_pattern(gp))
        sch_pre = cmn.snapshot_gcs_objects(gcs_hook, bkt, sch)
        if self.schema_filename and sch_pre:
            raise ValueError(f'GCS schema path gs://{bkt}/{sch} already exists')
        pre_existing = {**data_pre, **sch_pre}
        if pre_existing:
            raise ValueError(
                f'GCS staging path gs://{bkt}/{gp} already contains existing objects: '
                f'{sorted(pre_existing)[:5]}'
            )
        return pre_existing

    @staticmethod
    def _owned_receipts(ext: object) -> dict[str, object]:
        recorded = getattr(ext, 'last_uploaded_objects', None)
        if not isinstance(recorded, Mapping):
            return {}
        return {name: gen for name, gen in recorded.items() if gen is not None}

    def _cancel_errors(self) -> tuple[type[BaseException], ...]:
        return (
            AirflowException,
            OSError,
            RuntimeError,
            LookupError,
            ValueError,
            *optional_exception_types(
                ('google.api_core.exceptions', 'GoogleAPICallError'),
                ('google.cloud.exceptions', 'GoogleCloudError'),
                ('google.auth.exceptions', 'GoogleAuthError'),
            ),
        )

    def _safe_cancel_bq_job(
        self,
        client: Any,  # noqa: ANN401
        job_id: str,
        project_id: str | None,
        location: str | None,
    ) -> None:
        if not job_id:
            return
        try:
            cmn.cancel_bq_job(client, job_id, project_id, location, log=self.log)
        except self._cancel_errors() as exc:
            self.log.warning(
                'Failed to cancel BigQuery load job %s: %s',
                job_id,
                exc,
            )

    def on_kill(self) -> None:
        """Cancel the active BigQuery load job when the task is killed."""
        if not self.cancel_on_kill:
            return
        active = self._active_bq_job
        if active is None:
            return
        job_id, project_id, location = active
        if not job_id:
            return
        try:
            hook = self._make_bq_hook(location)
            client = hook.get_client(location=location)
        except self._cancel_errors() as exc:
            self.log.warning(
                'Failed to cancel BigQuery load job %s: %s',
                job_id,
                exc,
            )
            return
        self._safe_cancel_bq_job(client, job_id, project_id, location)

    def _make_bq_hook(self, location: str | None) -> Any:  # noqa: ANN401
        kwargs: dict[str, Any] = {
            'gcp_conn_id': self.gcp_conn_id,
            'use_legacy_sql': False,
        }
        if location is not None:
            kwargs['location'] = location
        return _get_bigquery_hook_cls()(**kwargs)

    def _operation_fingerprint(self, eff_loc: str | None) -> str:
        src = cmn.build_pg_source_sql(
            self.sql, self.source_project_dataset_table, self.where
        )
        return compute_operation_fingerprint(
            'postgres_to_bigquery',
            self.postgres_conn_id,
            self.gcp_conn_id,
            src,
            self.destination_table,
            self.gcs_bucket,
            self.gcs_temp_path,
            self.export_format,
            self.schema_filename,
            self.schema_overrides,
            self.write_disposition,
            self.create_disposition,
            self.partition_by,
            self.partition_type,
            tuple(self.cluster_fields),
            eff_loc,
            self.create_if_empty,
            self.normalize_types,
            self.shard_size_mb,
        )

    def _bq_load_fingerprint(self, state: _ManagedState) -> str:
        return compute_operation_fingerprint(
            'postgres_to_bigquery',
            _BQ_LOAD_OPERATION,
            state.conn_id,
            state.bucket,
            state.destination_table,
            tuple(state.source_uris),
            state.schema_object,
            state.actual_export_format.lower(),
            state.eff_loc,
            self.write_disposition,
            self.create_disposition,
            self.partition_by,
            self.partition_type,
            tuple(self.cluster_fields),
            self.job_timeout_ms,
        )

    def _state_metadata(self, state: _ManagedState) -> dict[str, Any]:
        meta: dict[str, Any] = {
            'stage': state.stage,
            'staging_object': state.staging_object,
            'schema_object': state.schema_object,
            'source_uris_json': cmn.encode_json_str(state.source_uris),
            'staged_objects_json': cmn.encode_json_str(state.staged_objects),
            'actual_export_format': state.actual_export_format,
            'eff_location': state.eff_loc,
            'deadline_iso': state.deadline_iso,
            'receipts_json': cmn.encode_gcs_receipts(state.receipts),
            'bq_job_id': state.bq_job_id,
            'bq_project_id': state.bq_project_id,
            'bq_generation': state.bq_generation,
            'bq_fingerprint': state.bq_fingerprint,
        }
        optional_summary: dict[str, Any] = {
            'started_at_iso': state.started_at_iso,
            'rows_extracted': state.rows_extracted,
            'bytes_processed': state.bytes_processed,
            'file_size_mb': state.file_size_mb,
            'summary_rows_loaded': state.summary_rows_loaded,
            'summary_duration': state.summary_duration,
            'summary_rows_measured': state.summary_rows_measured,
        }
        return {
            **meta,
            **{k: v for k, v in optional_summary.items() if v is not None},
        }

    def _save_transfer(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        *,
        phase: RecoveryPhase,
        stage: str | None = None,
    ) -> None:
        if stage is not None:
            state.stage = stage
        cmn.save_transfer_checkpoint(
            store,
            operation=_TRANSFER_OPERATION,
            phase=phase,
            job_id=state.checkpoint_job_id or state.bq_job_id or 'pending',
            fingerprint=state.op_fingerprint,
            phase_key=_TRANSFER_PHASE_KEY,
            conn_id=self.gcp_conn_id,
            project_id=state.bq_project_id,
            location=state.eff_loc,
            generation=state.bq_generation,
            deadline_iso=state.deadline_iso,
            metadata=self._state_metadata(state),
        )

    def _save_bq_checkpoint(
        self,
        store: TaskStateCheckpointStore,
        *,
        phase: RecoveryPhase,
        job_id: str,
        fingerprint: str,
        project_id: str | None,
        location: str | None,
        generation: int,
        deadline_iso: str | None,
        metadata: Mapping[str, Any] | None = None,
    ) -> None:
        cmn.save_transfer_checkpoint(
            store,
            operation=_BQ_LOAD_OPERATION,
            phase=phase,
            job_id=job_id,
            fingerprint=fingerprint,
            phase_key=_BQ_LOAD_PHASE_KEY,
            conn_id=self.gcp_conn_id,
            project_id=project_id,
            location=location,
            generation=generation,
            deadline_iso=deadline_iso,
            metadata=metadata,
        )

    def _mark_transfer_failed(
        self, store: TaskStateCheckpointStore, state: _ManagedState
    ) -> None:
        self._save_transfer(store, state, phase='failed', stage='failed')

    def _mark_bq_failed_if_active(
        self,
        store: TaskStateCheckpointStore,
        *,
        job_id: str | None,
        fingerprint: str | None,
        project_id: str | None,
        location: str | None,
        generation: int,
        deadline_iso: str | None,
        metadata: Mapping[str, Any] | None = None,
    ) -> None:
        current = store.load(_BQ_LOAD_PHASE_KEY)
        if current is not None and current.phase in {'completed', 'failed'}:
            return
        eff_job = job_id or (current.job_id if current is not None else '')
        eff_fp = fingerprint or (current.fingerprint if current is not None else '')
        if not eff_job or not eff_fp:
            return
        if current is not None:
            project_id = project_id if project_id is not None else current.project_id
            location = location if location is not None else current.location
            generation = generation or current.generation
            deadline_iso = (
                deadline_iso if deadline_iso is not None else current.deadline_iso
            )
            metadata = metadata if metadata is not None else dict(current.metadata)
        self._save_bq_checkpoint(
            store,
            phase='failed',
            job_id=eff_job,
            fingerprint=eff_fp,
            project_id=project_id,
            location=location,
            generation=generation,
            deadline_iso=deadline_iso,
            metadata=metadata,
        )

    def _current_transfer_stage(
        self, store: TaskStateCheckpointStore, state: _ManagedState
    ) -> str:
        cp = store.load(_TRANSFER_PHASE_KEY)
        if cp is not None and (
            not state.op_fingerprint or cp.fingerprint == state.op_fingerprint
        ):
            stage = cp.metadata.get('stage')
            if isinstance(stage, str):
                return stage
        return state.stage

    def _cleanup_staged(
        self,
        gcs_hook: Any,  # noqa: ANN401
        state: _ManagedState,
    ) -> None:
        if self.cleanup_temp_files and state.receipts:
            cmn.cleanup_gcs_owned(gcs_hook, state.bucket, state.receipts, log=self.log)

    def _complete_transfer_from_prior(
        self, store: TaskStateCheckpointStore, prior: JobCheckpoint | None
    ) -> None:
        if prior is None:
            return
        completed_meta = {**dict(prior.metadata), 'stage': 'completed'}
        cmn.save_transfer_checkpoint(
            store,
            operation=_TRANSFER_OPERATION,
            phase='completed',
            job_id=prior.job_id,
            fingerprint=prior.fingerprint,
            phase_key=_TRANSFER_PHASE_KEY,
            conn_id=self.gcp_conn_id,
            project_id=prior.project_id,
            location=prior.location,
            generation=prior.generation,
            deadline_iso=prior.deadline_iso,
            metadata=completed_meta,
        )

    def _deadline_from_meta(
        self, meta: Mapping[str, Any], prior: JobCheckpoint | None
    ) -> tuple[datetime | None, str | None]:
        deadline_iso = _first_str(
            _extract_str(meta, 'deadline_iso'),
            prior.deadline_iso if prior is not None else None,
        )
        if deadline_iso is not None:
            return resolve_deadline_utc(deadline_iso=deadline_iso), deadline_iso
        timeout_s = resolve_timeout_seconds(
            execution_timeout=getattr(self, 'execution_timeout', None),
            job_timeout_ms=self.job_timeout_ms,
        )
        deadline_dt = resolve_deadline_utc(timeout_seconds=timeout_s)
        iso = deadline_dt.isoformat() if deadline_dt is not None else None
        return deadline_dt, iso

    def _refresh_expired_deadline(self, state: _ManagedState) -> None:
        remaining = remaining_timeout(state.deadline_dt)
        if remaining is None or remaining.total_seconds() > 0:
            return
        timeout_s = resolve_timeout_seconds(
            execution_timeout=getattr(self, 'execution_timeout', None),
            job_timeout_ms=self.job_timeout_ms,
        )
        state.deadline_dt = resolve_deadline_utc(timeout_seconds=timeout_s)
        state.deadline_iso = (
            state.deadline_dt.isoformat() if state.deadline_dt is not None else None
        )

    def _state_from_metadata(
        self,
        prior: JobCheckpoint,
        meta: Mapping[str, Any],
        *,
        stage: str,
        eff_loc: str | None,
    ) -> _ManagedState:
        staging_object = _extract_str(meta, 'staging_object') or ''
        schema_object = _extract_str(meta, 'schema_object')
        source_uris = cmn.decode_json_list(meta.get('source_uris_json'))
        if not source_uris and staging_object:
            source_uris = [f'gs://{self.gcs_bucket}/{staging_object}']
        receipts = cmn.decode_gcs_receipts(meta.get('receipts_json'))
        staged = cmn.decode_json_list(meta.get('staged_objects_json')) or sorted(
            receipts
        )
        deadline_dt, deadline_iso = self._deadline_from_meta(meta, prior)
        job_id = _extract_str(meta, 'bq_job_id')
        gen_value = meta.get('bq_generation')
        generation = (
            gen_value
            if isinstance(gen_value, int) and not isinstance(gen_value, bool)
            else prior.generation
        )
        return _ManagedState(
            destination_table=self.destination_table,
            bucket=self.gcs_bucket,
            conn_id=self.gcp_conn_id,
            eff_loc=_extract_str(meta, 'eff_location') or eff_loc,
            deadline_dt=deadline_dt,
            deadline_iso=deadline_iso,
            staging_object=staging_object,
            schema_object=schema_object,
            source_uris=source_uris,
            staged_objects=staged,
            actual_export_format=(
                _extract_str(meta, 'actual_export_format') or self.export_format
            ),
            receipts=receipts,
            bq_job_id=job_id,
            bq_project_id=_extract_str(meta, 'bq_project_id'),
            bq_generation=generation,
            bq_fingerprint=_extract_str(meta, 'bq_fingerprint'),
            op_fingerprint=prior.fingerprint,
            checkpoint_job_id=job_id or prior.job_id or 'pending',
            stage=stage,
            started_at_iso=_extract_str(meta, 'started_at_iso'),
            rows_extracted=_non_bool_non_negative_int(meta.get('rows_extracted')),
            bytes_processed=_non_bool_non_negative_int(meta.get('bytes_processed')),
            file_size_mb=_non_bool_non_negative_float(meta.get('file_size_mb')),
            summary_rows_loaded=_non_bool_non_negative_int(
                meta.get('summary_rows_loaded')
            ),
            summary_duration=_non_bool_non_negative_float(meta.get('summary_duration')),
            summary_rows_measured=(
                meta.get('summary_rows_measured')
                if isinstance(meta.get('summary_rows_measured'), bool)
                else None
            ),
        )

    def _resume_bq_load_committed(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        gcs_hook: Any,  # noqa: ANN401
        prior: JobCheckpoint,
    ) -> str:
        receipts = cmn.decode_gcs_receipts(prior.metadata.get('receipts_json'))
        if self.cleanup_temp_files and receipts:
            cmn.cleanup_gcs_owned(gcs_hook, self.gcs_bucket, receipts, log=self.log)
        self._complete_transfer_from_prior(store, prior)
        self._publish_cached_outcome(context, prior)
        return self.destination_table

    def _apply_reconciled_checkpoint(
        self, state: _ManagedState, cp: JobCheckpoint, bq_fp: str
    ) -> None:
        state.bq_job_id = cp.job_id
        state.bq_project_id = cp.project_id
        state.bq_generation = cp.generation
        state.bq_fingerprint = bq_fp
        state.checkpoint_job_id = cp.job_id or state.checkpoint_job_id
        self._active_bq_job = (cp.job_id, cp.project_id, cp.location)

    def _apply_load_failure(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
        cp: JobCheckpoint,
    ) -> None:
        self._active_bq_job = None
        self._cleanup_staged(gcs_hook, state)
        self._mark_bq_failed_if_active(
            store,
            job_id=cp.job_id,
            fingerprint=state.bq_fingerprint or cp.fingerprint,
            project_id=cp.project_id,
            location=cp.location,
            generation=cp.generation,
            deadline_iso=cp.deadline_iso,
            metadata=dict(cp.metadata),
        )
        self._mark_transfer_failed(store, state)

    def _fail_reconciled_load(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        reconciled: ReconciledJob[Any],
        gcs_hook: Any,  # noqa: ANN401
    ) -> NoReturn:
        cp = reconciled.checkpoint
        self._apply_load_failure(store, state, gcs_hook, cp)
        raise AirflowException(
            cmn.bq_job_error_message(
                reconciled.job, f'BigQuery {_BQ_LOAD_OPERATION} job {cp.job_id} failed'
            )
        )

    def _defer_load(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        reconciled: ReconciledJob[Any],
        client: Any,  # noqa: ANN401
        default_project: str | None,
        gcs_hook: Any,  # noqa: ANN401
    ) -> str:
        cp = reconciled.checkpoint
        remaining = remaining_timeout(state.deadline_dt)
        if remaining is not None and remaining.total_seconds() <= 0:
            if self._can_cleanup_active_job(
                store,
                state,
                job_id=cp.job_id,
                project_id=cp.project_id,
                location=cp.location,
                client=client,
            ):
                self._apply_load_failure(store, state, gcs_hook, cp)
            else:
                self._active_bq_job = None
                self.log.warning(
                    'Preserving staging for BigQuery load job %s after timeout',
                    cp.job_id,
                )
            raise AirflowTaskTimeout(
                f'BigQuery {_BQ_LOAD_OPERATION} job {cp.job_id} timed out.'
            )
        trigger_project = cp.project_id or default_project or ''
        if not trigger_project:
            raise ValueError('BigQuery project_id is required for deferrable execution')
        if not cp.job_id:
            raise AirflowException(
                f'BigQuery {_BQ_LOAD_OPERATION} job did not return a job_id.'
            )
        deferred_state = {
            'job_id': cp.job_id,
            'project_id': trigger_project,
            'location': cp.location or state.eff_loc,
            'destination_table': state.destination_table,
            'staging_object': state.staging_object,
            'schema_object': state.schema_object,
            'source_uris': list(state.source_uris),
            'staged_objects': list(state.staged_objects),
            'receipts': dict(state.receipts),
            'actual_export_format': state.actual_export_format,
            'deadline_iso': cp.deadline_iso or state.deadline_iso,
            'op_fingerprint': state.op_fingerprint,
            'bq_fingerprint': state.bq_fingerprint or cp.fingerprint,
            'generation': cp.generation,
            'started_at_iso': state.started_at_iso,
            'rows_extracted': state.rows_extracted,
            'bytes_processed': state.bytes_processed,
            'file_size_mb': state.file_size_mb,
        }
        return self.defer(
            trigger=build_bigquery_job_trigger(
                conn_id=state.conn_id,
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

    def _cancel_if_active(
        self,
        store: TaskStateCheckpointStore,
        *,
        job_id: str | None,
        project_id: str | None,
        location: str | None,
    ) -> None:
        if not self.cancel_on_kill or not job_id:
            return
        current = store.load(_BQ_LOAD_PHASE_KEY)
        if current is not None and current.phase in {'completed', 'failed'}:
            return
        try:
            hook = self._make_bq_hook(location)
            client = hook.get_client(location=location)
        except self._cancel_errors() as exc:
            self.log.warning(
                'Failed to cancel BigQuery load job %s during failure cleanup: %s',
                job_id,
                exc,
            )
            return
        self._safe_cancel_bq_job(client, job_id, project_id, location)

    def _probe_failure_job_state(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        *,
        job_id: str | None,
        project_id: str | None,
        location: str | None,
    ) -> Literal['succeeded', 'failed', 'active', 'not_found', 'unknown']:
        current_bq = store.load(_BQ_LOAD_PHASE_KEY)
        if (
            current_bq is not None
            and current_bq.phase == 'completed'
            and (
                not state.bq_fingerprint
                or current_bq.fingerprint == state.bq_fingerprint
            )
        ):
            return 'succeeded'
        if not job_id:
            return 'not_found'
        try:
            hook = self._make_bq_hook(location)
            client = hook.get_client(location=location)
            adapter = cmn.BigQueryTransferJobAdapter(
                client=client,
                project_id=project_id,
                location=location,
                submit_fn=lambda _jid: None,
                on_submit=lambda _info: None,
            )
            outcome, _ = adapter.lookup(job_id, project_id, location)
        except self._cancel_errors() as exc:
            self.log.warning(
                'Unable to probe BigQuery load job %s during failure handling: %s',
                job_id,
                exc,
            )
            return 'unknown'
        return outcome

    def _can_cleanup_active_job(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        *,
        job_id: str | None,
        project_id: str | None,
        location: str | None,
        client: Any = None,  # noqa: ANN401
    ) -> bool:
        if not self.cancel_on_kill:
            return False
        if client is not None and job_id:
            self._safe_cancel_bq_job(client, job_id, project_id, location)
        else:
            self._cancel_if_active(
                store, job_id=job_id, project_id=project_id, location=location
            )
        post_cancel = self._probe_failure_job_state(
            store,
            state,
            job_id=job_id,
            project_id=project_id,
            location=location,
        )
        return post_cancel in {'failed', 'not_found'}

    def _failure_job_coords(
        self, state: _ManagedState
    ) -> tuple[str | None, str | None, str | None]:
        active = self._active_bq_job
        job_id = state.bq_job_id or (active[0] if active is not None else None)
        project_id = (
            state.bq_project_id
            if state.bq_project_id is not None
            else (active[1] if active is not None else None)
        )
        location = (
            active[2] if active is not None and active[2] is not None else state.eff_loc
        )
        return job_id, project_id, location

    def _handle_managed_failure(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
    ) -> None:
        job_id, project_id, location = self._failure_job_coords(state)
        self._active_bq_job = None
        if state.stage in {'completed', 'bq_load_committed', 'failed'}:
            return
        if self._current_transfer_stage(store, state) in {
            'completed',
            'bq_load_committed',
            'failed',
        }:
            return
        probe_state = self._probe_failure_job_state(
            store,
            state,
            job_id=job_id,
            project_id=project_id,
            location=location,
        )
        if probe_state in {'succeeded', 'unknown'}:
            self.log.warning(
                'Preserving staging for BigQuery load job %s (probed state=%s)',
                job_id,
                probe_state,
            )
            return
        if probe_state == 'active' and not self._can_cleanup_active_job(
            store,
            state,
            job_id=job_id,
            project_id=project_id,
            location=location,
        ):
            self.log.warning(
                'Preserving staging for BigQuery load job %s (still active)',
                job_id,
            )
            return
        self._cleanup_staged(gcs_hook, state)
        self._mark_bq_failed_if_active(
            store,
            job_id=job_id,
            fingerprint=state.bq_fingerprint or '',
            project_id=project_id,
            location=location,
            generation=state.bq_generation,
            deadline_iso=state.deadline_iso,
        )
        self._mark_transfer_failed(store, state)

    def _apply_probe_job(
        self, state: _ManagedState, probe: _LoadProbe, bq_fp: str
    ) -> None:
        state.bq_job_id = probe.job_id or state.bq_job_id
        state.bq_project_id = probe.project_id or state.bq_project_id
        state.bq_fingerprint = bq_fp
        if probe.prior_bq is not None:
            state.bq_generation = probe.prior_bq.generation
        if state.bq_job_id:
            state.checkpoint_job_id = state.bq_job_id

    def _lookup_probe_candidates(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        bq_fp: str,
        prior_bq: JobCheckpoint | None,
    ) -> list[tuple[str, str | None, str | None]]:
        candidates: list[tuple[str, str | None, str | None]] = []
        seen: set[str] = set()

        def _add(job_id: str | None, project: str | None, location: str | None) -> None:
            if job_id and job_id not in seen:
                seen.add(job_id)
                candidates.append((job_id, project, location))

        if prior_bq is not None:
            _add(
                prior_bq.job_id,
                prior_bq.project_id or state.bq_project_id,
                prior_bq.location or state.eff_loc,
            )
        _add(
            state.bq_job_id,
            state.bq_project_id or (prior_bq.project_id if prior_bq else None),
            state.eff_loc,
        )
        if store.is_active:
            identity = extract_task_identity(context, fallback_task_id=self.task_id)
            if identity is not None:
                base_gen = 0
                if prior_bq is not None and prior_bq.phase == 'failed':
                    base_gen = prior_bq.generation + 1
                deterministic = build_deterministic_job_id(
                    identity,
                    operation=_BQ_LOAD_OPERATION,
                    fingerprint=bq_fp,
                    phase_key=_BQ_LOAD_PHASE_KEY,
                    generation=base_gen,
                )
                _add(
                    deterministic,
                    state.bq_project_id or (prior_bq.project_id if prior_bq else None),
                    state.eff_loc,
                )
        return candidates

    def _probe_existing_load(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        bq_fp: str,
    ) -> _LoadProbe:
        raw_bq = store.load(_BQ_LOAD_PHASE_KEY)
        prior_bq = (
            raw_bq if raw_bq is not None and raw_bq.fingerprint == bq_fp else None
        )
        candidates = self._lookup_probe_candidates(
            context, store, state, bq_fp, prior_bq
        )
        if not candidates:
            return _LoadProbe(state='not_found', prior_bq=prior_bq)
        hook = self._make_bq_hook(state.eff_loc)
        client = hook.get_client(location=state.eff_loc)
        adapter = cmn.BigQueryTransferJobAdapter(
            client=client,
            project_id=state.bq_project_id,
            location=state.eff_loc,
            submit_fn=lambda _jid: None,
            on_submit=lambda _info: None,
        )
        failed: _LoadProbe | None = None
        for job_id, project_id, location in candidates:
            outcome, job = adapter.lookup(job_id, project_id, location)
            if outcome == 'failed':
                failed = _LoadProbe(
                    state=outcome,
                    prior_bq=prior_bq,
                    job_id=job_id,
                    project_id=project_id,
                    location=location,
                    job=job,
                )
                continue
            if outcome != 'not_found':
                return _LoadProbe(
                    state=outcome,
                    prior_bq=prior_bq,
                    job_id=job_id,
                    project_id=project_id,
                    location=location,
                    job=job,
                )
        if failed is not None:
            return failed
        return _LoadProbe(state='not_found', prior_bq=prior_bq)

    def _resume_staged(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
        *,
        started_at: float | None = None,
    ) -> str:
        bq_fp = state.bq_fingerprint or self._bq_load_fingerprint(state)
        probe = self._probe_existing_load(context, store, state, bq_fp)
        effective_started_at = None if state.started_at_iso else started_at
        if probe.state == 'succeeded':
            self._apply_probe_job(state, probe, bq_fp)
            return self._finalize_bq_load_and_cleanup(
                context=context,
                store=store,
                state=state,
                gcs_hook=gcs_hook,
                job_id=state.bq_job_id,
                fingerprint=bq_fp,
                project_id=state.bq_project_id,
                location=state.eff_loc,
                generation=state.bq_generation,
                deadline_iso=state.deadline_iso,
                metadata=(
                    dict(probe.prior_bq.metadata)
                    if probe.prior_bq is not None
                    else None
                ),
                job=probe.job,
                started_at=effective_started_at,
            )
        if probe.state == 'active':
            return self._run_bq_load(
                context, store, state, gcs_hook, started_at=effective_started_at
            )
        if probe.state == 'failed':
            self._mark_bq_failed_if_active(
                store,
                job_id=probe.job_id or state.bq_job_id,
                fingerprint=bq_fp,
                project_id=probe.project_id or state.bq_project_id,
                location=probe.location or state.eff_loc,
                generation=(
                    probe.prior_bq.generation
                    if probe.prior_bq is not None
                    else state.bq_generation
                ),
                deadline_iso=state.deadline_iso,
                metadata=(
                    dict(probe.prior_bq.metadata)
                    if probe.prior_bq is not None
                    else None
                ),
            )
            state.bq_job_id = probe.job_id or state.bq_job_id
        self._refresh_expired_deadline(state)
        if cmn.verify_gcs_receipts(
            gcs_hook, state.bucket, state.receipts, state.staged_objects
        ):
            return self._run_bq_load(
                context, store, state, gcs_hook, started_at=effective_started_at
            )
        if self.cleanup_temp_files and state.receipts:
            cmn.cleanup_gcs_owned(gcs_hook, state.bucket, state.receipts, log=self.log)
        fresh = self._extract_to_gcs_staging(
            context,
            store,
            gcs_hook,
            state.eff_loc or '',
            state.op_fingerprint,
            started_at=started_at,
        )
        if isinstance(fresh, str):
            return fresh
        return self._run_bq_load(context, store, fresh, gcs_hook, started_at=started_at)

    def _extract_to_gcs_staging(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        gcs_hook: Any,  # noqa: ANN401
        eff_loc: str,
        op_fp: str,
        *,
        started_at: float | None = None,
    ) -> _ManagedState | str:
        t0 = started_at if started_at is not None else time.monotonic()
        dst, bkt, cid = self.destination_table, self.gcs_bucket, self.gcp_conn_id
        src = cmn.build_pg_source_sql(
            self.sql, self.source_project_dataset_table, self.where
        )
        if self.check_source_exists:
            cmn.run_source_sensor(
                'postgres',
                context,
                self.task_id,
                self.postgres_conn_id,
                src,
                self.source_table_check_sql,
            )
        gp = self._resolve_temp_path(context)
        sch = self.schema_filename or f'{gp}.schema.json'
        self._snapshot_staging(gcs_hook, bkt, gp, sch)
        timeout_s = resolve_timeout_seconds(
            execution_timeout=getattr(self, 'execution_timeout', None),
            job_timeout_ms=self.job_timeout_ms,
        )
        deadline_dt = resolve_deadline_utc(timeout_seconds=timeout_s)
        deadline_iso = deadline_dt.isoformat() if deadline_dt is not None else None
        state = _ManagedState(
            destination_table=dst,
            bucket=bkt,
            conn_id=cid,
            eff_loc=eff_loc,
            deadline_dt=deadline_dt,
            deadline_iso=deadline_iso,
            staging_object=gp,
            schema_object=sch,
            actual_export_format=self.export_format,
            op_fingerprint=op_fp,
            checkpoint_job_id='staged',
            stage='pg_staged',
            started_at_iso=datetime.now(UTC).isoformat(),
        )
        ext = PostgresToGCSOperator(**self._extract_kwargs(gp, sch))
        try:
            uri = ext.execute(context)
        except TaskDeferred:
            raise
        except Exception:
            receipts = self._owned_receipts(ext)
            if self.cleanup_temp_files and receipts:
                cmn.cleanup_gcs_owned(gcs_hook, bkt, receipts, log=self.log)
            state.receipts = _as_receipts(receipts)
            if op_fp:
                self._save_transfer(store, state, phase='failed', stage='failed')
            raise
        return self._finish_staging_extract(
            context, store, gcs_hook, state, ext, uri, src, gp, sch, started_at=t0
        )

    def _finish_empty_extract(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        gcs_hook: Any,  # noqa: ANN401
        state: _ManagedState,
        src: str,
        actual_fmt: str,
        summary: object,
        *,
        started_at: float | None,
    ) -> str:
        dst, bkt, receipts = state.destination_table, state.bucket, state.receipts
        e_arg = (src, self._empty_table_config()) if self.create_if_empty else None
        try:
            cmn.ensure_bq_dataset(self.gcp_conn_id, dst, state.eff_loc or '', e_arg)
        except Exception:
            if self.cleanup_temp_files and receipts:
                cmn.cleanup_gcs_owned(gcs_hook, bkt, receipts, log=self.log)
            self._mark_transfer_failed(store, state)
            raise
        if not self.create_if_empty:
            self.log.info('0 rows extracted; skipping load.')
        if self.cleanup_temp_files and receipts:
            cmn.cleanup_gcs_owned(gcs_hook, bkt, receipts, log=self.log)
        duration_s = (
            _resolve_duration(started_at, state.started_at_iso)
            if started_at is not None or state.started_at_iso
            else (
                _non_bool_non_negative_float(getattr(summary, 'duration_seconds', None))
                or 0.0
            )
        )
        measured_bytes = _non_bool_non_negative_int(
            getattr(summary, 'bytes_processed', None)
        )
        measured_mb = _non_bool_non_negative_float(
            getattr(summary, 'file_size_mb', None)
        )
        self.last_summary = modes.OperationSummary(
            operation_type=_TRANSFER_OPERATION,
            rows_extracted=0,
            rows_loaded=0,
            duration_seconds=duration_s,
            file_size_mb=measured_mb,
            format_used=actual_fmt,
            bytes_processed=measured_bytes,
        )
        state.rows_extracted = 0
        state.bytes_processed = measured_bytes
        state.file_size_mb = measured_mb
        state.summary_rows_loaded = 0
        state.summary_duration = duration_s
        state.summary_rows_measured = True
        self._save_transfer(store, state, phase='completed', stage='completed')
        self._publish_write_outcome(context, self.last_summary)
        return dst

    def _finish_staging_extract(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        gcs_hook: Any,  # noqa: ANN401
        state: _ManagedState,
        ext: Any,  # noqa: ANN401
        uri: str,
        src: str,
        gp: str,
        sch: str,
        *,
        started_at: float | None = None,
    ) -> _ManagedState | str:
        _ = gp
        bkt = state.bucket
        obj = uri.removeprefix(f'gs://{bkt}/')
        sch = getattr(ext, 'schema_filename', None) or sch
        actual_fmt = getattr(ext, 'actual_export_format', None) or self.export_format
        summary = getattr(ext, 'last_summary', None)
        rows_extracted = getattr(summary, 'rows_extracted', None)
        receipts = self._owned_receipts(ext)
        state.receipts = _as_receipts(receipts)
        if rows_extracted == 0:
            return self._finish_empty_extract(
                context,
                store,
                gcs_hook,
                state,
                src,
                actual_fmt,
                summary,
                started_at=started_at,
            )
        recorded = getattr(ext, 'last_uploaded_objects', None)
        all_data_objects = (
            sorted(k for k in recorded if isinstance(k, str) and k and k != sch)
            if isinstance(recorded, Mapping)
            else []
        )
        state.staging_object = obj
        state.schema_object = sch
        state.source_uris = (
            [f'gs://{bkt}/{name}' for name in all_data_objects]
            if 0 < len(all_data_objects) <= _MAX_BQ_SOURCE_URIS
            else [f'gs://{bkt}/{obj}']
        )
        state.staged_objects = (
            sorted(receipts) if receipts else sorted({obj, *([sch] if sch else [])})
        )
        state.actual_export_format = actual_fmt
        state.rows_extracted = _non_bool_non_negative_int(rows_extracted)
        state.bytes_processed = _non_bool_non_negative_int(
            getattr(summary, 'bytes_processed', None)
        )
        state.file_size_mb = _non_bool_non_negative_float(
            getattr(summary, 'file_size_mb', None)
        )
        state.checkpoint_job_id = 'staged'
        self._save_transfer(store, state, phase='preparing', stage='pg_staged')
        return state

    def _resolve_load_client(self, state: _ManagedState) -> tuple[Any, Any]:
        cid = self.gcp_conn_id
        eff_loc = (
            state.eff_loc
            or cmn.resolve_bq_location(cid, self.dataset_location)
            or 'us-central1'
        )
        state.eff_loc = eff_loc
        bq_hook = cmn.ensure_bq_dataset(cid, state.destination_table, eff_loc, None)
        if bq_hook is None:
            bq_hook = self._make_bq_hook(eff_loc)
        return bq_hook, bq_hook.get_client(location=eff_loc)

    def _build_load_adapter(
        self,
        *,
        client: Any,  # noqa: ANN401
        state: _ManagedState,
        cfg: Any,  # noqa: ANN401
        qualified_dst: str,
        default_project: str | None,
        eff_loc: str,
    ) -> cmn.BigQueryTransferJobAdapter:
        def _submit(job_id: str | None) -> Any:  # noqa: ANN401
            remaining = remaining_timeout(state.deadline_dt)
            if remaining is not None and remaining.total_seconds() <= 0:
                raise AirflowTaskTimeout(
                    f'BigQuery {_BQ_LOAD_OPERATION} job {job_id or ""} timed out.'
                )
            return client.load_table_from_uri(
                state.source_uris,
                qualified_dst,
                job_config=cfg,
                location=eff_loc,
                **cmn.optional_job_id_kw(job_id),
            )

        def _on_submit(info: tuple[str, str | None, str | None]) -> None:
            self._active_bq_job = info

        return cmn.BigQueryTransferJobAdapter(
            client=client,
            project_id=default_project,
            location=eff_loc,
            submit_fn=_submit,
            on_submit=_on_submit,
        )

    def _run_bq_load(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
        *,
        started_at: float | None = None,
    ) -> str:
        t0 = started_at if started_at is not None else time.monotonic()
        bq_fp = state.bq_fingerprint or self._bq_load_fingerprint(state)
        state.bq_fingerprint = bq_fp
        try:
            bq_hook, client = self._resolve_load_client(state)
            eff_loc = state.eff_loc or 'us-central1'
            default_project = (
                getattr(client, 'project', None)
                or getattr(bq_hook, 'project_id', None)
                or ''
            )
            qualified_dst = _qualify_destination_table(
                state.destination_table, default_project
            )
            fmt = state.actual_export_format.lower()
            schema_fields = self._require_schema_fields(gcs_hook, state, fmt)
            cfg = self._build_load_job_config(
                fmt, schema_fields, has_schema_object=bool(state.schema_object)
            )
            identity = (
                extract_task_identity(context, fallback_task_id=self.task_id)
                if store.is_active
                else None
            )
            request = ReconciliationRequest(
                store=store,
                identity=identity,
                backend='bigquery',
                operation=_BQ_LOAD_OPERATION,
                fingerprint=bq_fp,
                phase_key=_BQ_LOAD_PHASE_KEY,
                conn_id=state.conn_id,
                project_id=default_project,
                location=eff_loc,
                deadline_iso=state.deadline_iso,
                target_phase='deferred' if self.deferrable else 'submitted',
            )
            adapter = self._build_load_adapter(
                client=client,
                state=state,
                cfg=cfg,
                qualified_dst=qualified_dst,
                default_project=default_project,
                eff_loc=eff_loc,
            )
            reconciled = reconcile_external_job(request, adapter)
            cp = reconciled.checkpoint
            self._apply_reconciled_checkpoint(state, cp, bq_fp)
            self._save_transfer(
                store,
                state,
                phase=(
                    'deferred'
                    if (self.deferrable and reconciled.state == 'active')
                    else 'submitted'
                ),
                stage='bq_load_pending',
            )
            if reconciled.state == 'failed':
                self._fail_reconciled_load(store, state, reconciled, gcs_hook)
            if self.deferrable and reconciled.state == 'active':
                return self._defer_load(
                    store, state, reconciled, client, default_project, gcs_hook
                )
            cmn.wait_for_bq_job(
                reconciled.job,
                operation=_BQ_LOAD_OPERATION,
                job_id=cp.job_id,
                deadline_dt=state.deadline_dt,
                cancel_on_kill=self.cancel_on_kill,
                client=client,
                project_id=cp.project_id,
                location=cp.location,
                log=self.log,
            )
            return self._finalize_bq_load_and_cleanup(
                context=context,
                store=store,
                state=state,
                gcs_hook=gcs_hook,
                job_id=cp.job_id,
                fingerprint=bq_fp,
                project_id=cp.project_id,
                location=cp.location,
                generation=cp.generation,
                deadline_iso=cp.deadline_iso,
                metadata=dict(cp.metadata),
                job=reconciled.job,
                started_at=t0,
            )
        except TaskDeferred:
            raise
        except Exception:
            self._handle_managed_failure(store, state, gcs_hook)
            raise

    def _post_bq_commit_delete_receipts(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
    ) -> None:
        state.stage = 'bq_load_committed'
        self._save_transfer(store, state, phase='polling', stage='bq_load_committed')
        if self.cleanup_temp_files and state.receipts:
            cmn.cleanup_gcs_owned(gcs_hook, state.bucket, state.receipts, log=self.log)
        self._save_transfer(store, state, phase='completed', stage='completed')

    def _finalize_bq_load_and_cleanup(
        self,
        *,
        context: Context | None = None,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
        job_id: str | None = None,
        fingerprint: str | None = None,
        project_id: str | None = None,
        location: str | None = None,
        generation: int | None = None,
        deadline_iso: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        job: Any = None,  # noqa: ANN401
        started_at: float | None = None,
    ) -> str:
        self._active_bq_job = None
        jid = job_id or state.bq_job_id or state.checkpoint_job_id or 'pending'
        bq_fp = fingerprint or state.bq_fingerprint or self._bq_load_fingerprint(state)
        proj = project_id if project_id is not None else state.bq_project_id
        loc = location if location is not None else state.eff_loc
        gen = generation if generation is not None else state.bq_generation
        ddl = deadline_iso if deadline_iso is not None else state.deadline_iso
        state.bq_job_id = jid
        state.bq_project_id = proj
        state.bq_generation = gen
        state.bq_fingerprint = bq_fp
        if jid and jid != 'pending':
            state.checkpoint_job_id = jid
        job_rows = (
            _non_bool_non_negative_int(getattr(job, 'output_rows', None))
            if job is not None
            else None
        )
        job_bytes = _extract_job_bytes(job)
        ext_rows = _non_bool_non_negative_int(state.rows_extracted)
        has_measured_rows = job_rows is not None or ext_rows is not None
        rows_loaded = (
            job_rows
            if job_rows is not None
            else (ext_rows if ext_rows is not None else 0)
        )
        rows_extracted = ext_rows if ext_rows is not None else rows_loaded
        bytes_processed = job_bytes if job_bytes is not None else state.bytes_processed
        duration_s = _resolve_duration(started_at, state.started_at_iso)
        self.last_summary = modes.OperationSummary(
            operation_type=_TRANSFER_OPERATION,
            rows_extracted=rows_extracted,
            rows_loaded=rows_loaded,
            duration_seconds=duration_s,
            file_size_mb=state.file_size_mb,
            format_used=state.actual_export_format,
            bytes_processed=bytes_processed,
        )
        state.summary_rows_loaded = rows_loaded
        if has_measured_rows:
            state.rows_extracted = rows_extracted
        state.bytes_processed = bytes_processed
        state.summary_duration = duration_s
        state.summary_rows_measured = has_measured_rows
        self._save_bq_checkpoint(
            store,
            phase='completed',
            job_id=jid,
            fingerprint=bq_fp,
            project_id=proj,
            location=loc,
            generation=gen,
            deadline_iso=ddl,
            metadata=metadata,
        )
        self._post_bq_commit_delete_receipts(store, state, gcs_hook)
        self._publish_write_outcome(
            context, self.last_summary, rows_measured=has_measured_rows
        )
        return state.destination_table

    def _require_schema_fields(
        self,
        gcs_hook: Any,  # noqa: ANN401
        state: _ManagedState,
        fmt: str,
    ) -> list[dict[str, Any]] | None:
        schema_fields = self._read_gcs_json_schema(
            gcs_hook, state.bucket, state.schema_object
        )
        if (
            state.schema_object
            and fmt != 'parquet'
            and (state.schema_object in state.receipts or self.schema_filename)
            and schema_fields is None
        ):
            raise FileNotFoundError(
                f'BigQuery schema object '
                f'gs://{state.bucket}/{state.schema_object} could not be read'
            )
        return schema_fields

    def _build_load_job_config(
        self,
        fmt: str,
        schema_fields: Sequence[Mapping[str, Any]] | None,
        *,
        has_schema_object: bool,
    ) -> Any:  # noqa: ANN401
        bq = _bq()
        kw: dict[str, Any] = {
            'source_format': _BQ_FMT[fmt],
            'write_disposition': self.write_disposition,
            'create_disposition': self.create_disposition,
            'autodetect': (
                False if (schema_fields or has_schema_object) else (fmt == 'jsonl')
            ),
        }
        if fmt == 'csv':
            kw |= {
                'skip_leading_rows': 1,
                'quote_character': '"',
                'allow_quoted_newlines': True,
            }
        if schema_fields:
            kw['schema'] = [
                bq.SchemaField.from_api_repr(dict(f)) for f in schema_fields
            ]
        if self.partition_by:
            tp_cls = getattr(bq, 'TimePartitioning', None)
            if callable(tp_cls):
                kw['time_partitioning'] = tp_cls(
                    type_=self.partition_type, field=self.partition_by
                )
            else:
                kw['time_partitioning'] = {
                    'type': self.partition_type,
                    'field': self.partition_by,
                }
        if self.cluster_fields:
            kw['clustering_fields'] = list(self.cluster_fields)
        if self.job_timeout_ms is not None:
            kw['job_timeout_ms'] = self.job_timeout_ms
        return bq.LoadJobConfig(**kw)

    def _get_gcs_blob(
        self,
        gcs_hook: Any,  # noqa: ANN401
        bkt: str,
        sch: str,
    ) -> Any:  # noqa: ANN401
        get_conn = getattr(gcs_hook, 'get_conn', None)
        if not callable(get_conn):
            return None
        try:
            conn = get_conn()
            bucket_fn = getattr(conn, 'bucket', None)
            bucket = bucket_fn(bkt) if callable(bucket_fn) else None
            get_blob = getattr(bucket, 'get_blob', None) if bucket else None
            return get_blob(sch) if callable(get_blob) else None
        except _gcs_missing_errors():
            return None

    def _read_blob_bytes(self, blob: Any) -> bytes | str | None:  # noqa: ANN401
        download_bytes = getattr(blob, 'download_as_bytes', None)
        if callable(download_bytes):
            try:
                return download_bytes()
            except _gcs_missing_errors():
                return None
        opener = getattr(blob, 'open', None)
        if callable(opener):
            try:
                with opener('rb') as handle:
                    return handle.read()
            except _gcs_missing_errors():
                return None
        return None

    def _blob_schema_bytes(
        self,
        gcs_hook: Any,  # noqa: ANN401
        bkt: str,
        sch: str,
    ) -> bytes | str | None:
        blob = self._get_gcs_blob(gcs_hook, bkt, sch)
        if blob is None:
            return None
        return self._read_blob_bytes(blob)

    def _hook_download_schema(
        self,
        gcs_hook: Any,  # noqa: ANN401
        bkt: str,
        sch: str,
    ) -> bytes | str | None:
        download = getattr(gcs_hook, 'download', None)
        if not callable(download):
            return None
        try:
            try:
                raw = download(bucket_name=bkt, object_name=sch)
            except TypeError:
                raw = download(bkt, sch)
        except _gcs_missing_errors():
            return None
        if raw is not None:
            return raw
        return self._download_schema_to_tmp(download, bkt, sch)

    def _download_schema_to_tmp(
        self,
        download: Callable[..., Any],
        bkt: str,
        sch: str,
    ) -> bytes | str | None:
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                path = Path(tmpdir) / 'schema.json'
                try:
                    raw = download(bucket_name=bkt, object_name=sch, filename=str(path))
                except TypeError:
                    raw = download(bkt, sch, str(path))
                if path.exists():
                    return path.read_bytes()
                if isinstance(raw, (bytes, bytearray, str)):
                    return raw
        except _gcs_missing_errors():
            return None
        except TypeError:
            return None
        return None

    def _read_gcs_json_schema(
        self,
        gcs_hook: Any,  # noqa: ANN401
        bkt: str,
        sch: str | None,
    ) -> list[dict[str, Any]] | None:
        if not sch:
            return None
        raw = self._blob_schema_bytes(gcs_hook, bkt, sch)
        if raw is None:
            raw = self._hook_download_schema(gcs_hook, bkt, sch)
        if raw is None:
            return None
        if isinstance(raw, (bytes, bytearray)):
            text = bytes(raw).decode('utf-8')
        elif isinstance(raw, str):
            text = raw
        else:
            return None
        parsed = json.loads(text)
        if not isinstance(parsed, list):
            raise TypeError('BigQuery schema object must contain a JSON list')
        fields = [item for item in parsed if isinstance(item, dict)]
        if len(fields) != len(parsed):
            raise ValueError('BigQuery schema fields must be JSON objects')
        parsed_map = schema_map_from_fields(fields)
        if parsed_map:
            self._last_schema = parsed_map
        return fields

    def _resolve_deferred_state(
        self,
        prior_tr: JobCheckpoint | None,
        prior_bq: JobCheckpoint | None,
        event: Mapping[str, Any] | None,
        deferred_state: Mapping[str, Any] | None,
    ) -> _ManagedState:
        event_map = event if isinstance(event, Mapping) else None
        ds_map = deferred_state if isinstance(deferred_state, Mapping) else None
        meta: Mapping[str, Any] = prior_tr.metadata if prior_tr is not None else {}
        job_id = (
            _first_str(
                _extract_str(event_map, 'job_id'),
                _extract_str(ds_map, 'job_id'),
                _extract_str(meta, 'bq_job_id'),
                prior_bq.job_id if prior_bq is not None else None,
                prior_tr.job_id
                if prior_tr is not None and prior_tr.job_id != 'pending'
                else None,
            )
            or ''
        )
        project_id = _first_str(
            _extract_str(event_map, 'project_id'),
            _extract_str(ds_map, 'project_id'),
            _extract_str(meta, 'bq_project_id'),
            prior_bq.project_id if prior_bq is not None else None,
        )
        location = _first_str(
            _extract_str(event_map, 'location'),
            _extract_str(ds_map, 'location'),
            _extract_str(meta, 'eff_location'),
            prior_tr.location if prior_tr is not None else None,
            prior_bq.location if prior_bq is not None else None,
            self.location,
            self.dataset_location,
        )
        staging_object = (
            _first_str(
                _extract_str(ds_map, 'staging_object'),
                _extract_str(meta, 'staging_object'),
            )
            or ''
        )
        schema_object = _first_str(
            _extract_str(ds_map, 'schema_object'),
            _extract_str(meta, 'schema_object'),
        )
        source_uris = cmn.decode_json_list(
            ds_map.get('source_uris') if ds_map is not None else None
        ) or cmn.decode_json_list(meta.get('source_uris_json'))
        if not source_uris and staging_object:
            source_uris = [f'gs://{self.gcs_bucket}/{staging_object}']
        receipts = cmn.decode_gcs_receipts(
            ds_map.get('receipts') if ds_map is not None else None
        )
        if not receipts:
            receipts = cmn.decode_gcs_receipts(meta.get('receipts_json'))
        staged = cmn.decode_json_list(
            ds_map.get('staged_objects') if ds_map is not None else None
        ) or cmn.decode_json_list(meta.get('staged_objects_json'))
        if not staged:
            staged = sorted(receipts)
        fmt = (
            _first_str(
                _extract_str(ds_map, 'actual_export_format'),
                _extract_str(meta, 'actual_export_format'),
            )
            or self.export_format
        )
        deadline_iso = _first_str(
            _extract_str(ds_map, 'deadline_iso'),
            _extract_str(meta, 'deadline_iso'),
            prior_tr.deadline_iso if prior_tr is not None else None,
            prior_bq.deadline_iso if prior_bq is not None else None,
        )
        deadline_dt = (
            resolve_deadline_utc(deadline_iso=deadline_iso)
            if deadline_iso is not None
            else None
        )
        generation = _extract_int(ds_map, 'generation', default=-1)
        if generation < 0:
            generation = _extract_int(meta, 'bq_generation', default=-1)
        if generation < 0:
            if prior_bq is not None:
                generation = prior_bq.generation
            elif prior_tr is not None:
                generation = prior_tr.generation
            else:
                generation = 0
        dst = _extract_str(ds_map, 'destination_table') or self.destination_table
        return _ManagedState(
            destination_table=dst,
            bucket=self.gcs_bucket,
            conn_id=self.gcp_conn_id,
            eff_loc=location,
            deadline_dt=deadline_dt,
            deadline_iso=deadline_iso,
            staging_object=staging_object,
            schema_object=schema_object,
            source_uris=source_uris,
            staged_objects=staged,
            actual_export_format=fmt,
            receipts=receipts,
            bq_job_id=job_id or None,
            bq_project_id=project_id,
            bq_generation=generation,
            bq_fingerprint=_first_str(
                _extract_str(ds_map, 'bq_fingerprint'),
                _extract_str(meta, 'bq_fingerprint'),
                prior_bq.fingerprint if prior_bq is not None else None,
            ),
            op_fingerprint=_first_str(
                _extract_str(ds_map, 'op_fingerprint'),
                prior_tr.fingerprint if prior_tr is not None else None,
            )
            or '',
            checkpoint_job_id=(
                job_id or (prior_tr.job_id if prior_tr is not None else 'pending')
            ),
            stage=_extract_str(meta, 'stage') or 'bq_load_pending',
            started_at_iso=_first_str(
                _extract_str(ds_map, 'started_at_iso'),
                _extract_str(meta, 'started_at_iso'),
            ),
            rows_extracted=_non_bool_non_negative_int(
                ds_map.get('rows_extracted')
                if ds_map is not None and ds_map.get('rows_extracted') is not None
                else meta.get('rows_extracted')
            ),
            bytes_processed=_non_bool_non_negative_int(
                ds_map.get('bytes_processed')
                if ds_map is not None and ds_map.get('bytes_processed') is not None
                else meta.get('bytes_processed')
            ),
            file_size_mb=_non_bool_non_negative_float(
                ds_map.get('file_size_mb')
                if ds_map is not None and ds_map.get('file_size_mb') is not None
                else meta.get('file_size_mb')
            ),
            summary_rows_loaded=_non_bool_non_negative_int(
                meta.get('summary_rows_loaded')
            ),
            summary_duration=_non_bool_non_negative_float(meta.get('summary_duration')),
            summary_rows_measured=(
                meta.get('summary_rows_measured')
                if isinstance(meta.get('summary_rows_measured'), bool)
                else None
            ),
        )

    def _require_complete_event(
        self, event: Mapping[str, Any] | None, state: _ManagedState
    ) -> Mapping[str, Any]:
        if not isinstance(event, Mapping) or not event:
            raise AirflowException('BigQuery trigger returned no event.')
        if not state.bq_job_id:
            self._validate_deferred_event(event, state)
        return event

    def _validate_deferred_event(
        self, event: Mapping[str, Any] | None, state: _ManagedState
    ) -> None:
        if not isinstance(event, Mapping) or not event:
            raise AirflowException('BigQuery trigger returned no event.')
        if event.get('status') == 'error':
            raise AirflowException(str(event.get('message', 'BigQuery trigger failed')))
        if not state.bq_job_id:
            raise AirflowException('BigQuery trigger event is missing job_id.')

    def _check_deadline_and_cancel(
        self,
        state: _ManagedState,
        client: Any,  # noqa: ANN401
    ) -> None:
        remaining = remaining_timeout(state.deadline_dt)
        if remaining is None or remaining.total_seconds() > 0:
            return
        if self.cancel_on_kill and state.bq_job_id:
            self._safe_cancel_bq_job(
                client,
                state.bq_job_id,
                state.bq_project_id,
                state.eff_loc,
            )
        raise AirflowTaskTimeout(
            f'BigQuery {_BQ_LOAD_OPERATION} job {state.bq_job_id or ""} timed out.'
        )

    def _resolve_complete_job(
        self,
        event: Mapping[str, Any],
        state: _ManagedState,
        client: Any,  # noqa: ANN401
        eff_loc: str,
    ) -> Any:  # noqa: ANN401
        is_error = event.get('status') == 'error'
        err_msg = str(event.get('message', 'BigQuery trigger failed'))
        try:
            job = client.get_job(
                state.bq_job_id or '',
                project=state.bq_project_id,
                location=eff_loc,
            )
        except optional_exception_types(
            ('google.api_core.exceptions', 'NotFound'),
            ('google.cloud.exceptions', 'NotFound'),
        ):
            if is_error:
                raise AirflowException(err_msg) from None
            raise
        self._active_bq_job = (state.bq_job_id or '', state.bq_project_id, eff_loc)
        job_state = cmn.classify_bq_job_state(job)
        if job_state == 'succeeded':
            cmn.raise_if_bq_job_error(job, _BQ_LOAD_OPERATION, state.bq_job_id or '')
            return job
        if is_error:
            if job_state == 'failed':
                raise AirflowException(cmn.bq_job_error_message(job, err_msg))
            raise AirflowException(err_msg)
        if job_state == 'failed':
            cmn.raise_if_bq_job_error(job, _BQ_LOAD_OPERATION, state.bq_job_id or '')
        self._check_deadline_and_cancel(state, client)
        cmn.wait_for_bq_job(
            job,
            operation=_BQ_LOAD_OPERATION,
            job_id=state.bq_job_id or '',
            deadline_dt=state.deadline_dt,
            cancel_on_kill=self.cancel_on_kill,
            client=client,
            project_id=state.bq_project_id,
            location=eff_loc,
            log=self.log,
        )
        return job

    def _handle_complete_failure(
        self,
        *,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
        prior_bq: JobCheckpoint | None,
    ) -> None:
        self._active_bq_job = None
        if state.stage in {'completed', 'bq_load_committed', 'failed'}:
            return
        if self._current_transfer_stage(store, state) in {
            'completed',
            'bq_load_committed',
            'failed',
        }:
            return
        probe_state = self._probe_failure_job_state(
            store,
            state,
            job_id=state.bq_job_id,
            project_id=state.bq_project_id,
            location=state.eff_loc,
        )
        if probe_state in {'succeeded', 'unknown'}:
            self.log.warning(
                'Preserving staging for BigQuery load job %s (probed state=%s)',
                state.bq_job_id,
                probe_state,
            )
            return
        if probe_state == 'active' and not self._can_cleanup_active_job(
            store,
            state,
            job_id=state.bq_job_id,
            project_id=state.bq_project_id,
            location=state.eff_loc,
        ):
            self.log.warning(
                'Preserving staging for BigQuery load job %s (still active)',
                state.bq_job_id,
            )
            return
        self._cleanup_staged(gcs_hook, state)
        self._mark_bq_failed_if_active(
            store,
            job_id=state.bq_job_id,
            fingerprint=state.bq_fingerprint or '',
            project_id=state.bq_project_id,
            location=state.eff_loc,
            generation=state.bq_generation,
            deadline_iso=state.deadline_iso,
            metadata=(dict(prior_bq.metadata) if prior_bq is not None else None),
        )
        self._mark_transfer_failed(store, state)

    def execute_complete(
        self,
        context: Context,
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> str:
        """Finalize a deferred PostgreSQL-to-BigQuery transfer on a fresh worker."""
        complete_t0 = time.monotonic()
        store = TaskStateCheckpointStore(context, durable=self.durable)
        ds_map = deferred_state if isinstance(deferred_state, Mapping) else None
        ds_op_fp = _extract_str(ds_map, 'op_fingerprint')
        ds_bq_fp = _extract_str(ds_map, 'bq_fingerprint')
        raw_tr = store.load(_TRANSFER_PHASE_KEY)
        prior_tr = (
            None
            if (raw_tr is not None and ds_op_fp and raw_tr.fingerprint != ds_op_fp)
            else raw_tr
        )
        raw_bq = store.load(_BQ_LOAD_PHASE_KEY)
        prior_bq = (
            None
            if (raw_bq is not None and ds_bq_fp and raw_bq.fingerprint != ds_bq_fp)
            else raw_bq
        )
        state = self._resolve_deferred_state(prior_tr, prior_bq, event, deferred_state)
        dst = state.destination_table
        stage = state.stage
        if stage == 'completed':
            self._publish_cached_outcome(context, prior_tr)
            return dst
        gcs_hook = cmn.get_gcs_hook_cls()(gcp_conn_id=self.gcp_conn_id)
        if stage == 'bq_load_committed':
            if self.cleanup_temp_files and state.receipts:
                cmn.cleanup_gcs_owned(
                    gcs_hook, self.gcs_bucket, state.receipts, log=self.log
                )
            if prior_tr is not None:
                self._complete_transfer_from_prior(store, prior_tr)
            else:
                self._save_transfer(store, state, phase='completed', stage='completed')
            self._publish_cached_outcome(context, prior_tr)
            return dst
        try:
            valid_event = self._require_complete_event(event, state)
            eff_loc = (
                state.eff_loc
                or cmn.resolve_bq_location(self.gcp_conn_id, self.dataset_location)
                or 'us-central1'
            )
            state.eff_loc = eff_loc
            bq_hook = self._make_bq_hook(eff_loc)
            client = bq_hook.get_client(location=eff_loc)
            job = self._resolve_complete_job(valid_event, state, client, eff_loc)
            bq_fp = state.bq_fingerprint or (
                prior_bq.fingerprint
                if prior_bq is not None
                else self._bq_load_fingerprint(state)
            )
            return self._finalize_bq_load_and_cleanup(
                context=context,
                store=store,
                state=state,
                gcs_hook=gcs_hook,
                job_id=state.bq_job_id or '',
                fingerprint=bq_fp,
                project_id=state.bq_project_id,
                location=eff_loc,
                generation=state.bq_generation,
                deadline_iso=state.deadline_iso,
                metadata=dict(prior_bq.metadata) if prior_bq is not None else None,
                job=job,
                started_at=(None if state.started_at_iso else complete_t0),
            )
        except TaskDeferred:
            raise
        except Exception:
            self._handle_complete_failure(
                store=store,
                state=state,
                gcs_hook=gcs_hook,
                prior_bq=prior_bq,
            )
            raise

    def _execute_managed(
        self, context: Context, store: TaskStateCheckpointStore
    ) -> str:
        started_at = time.monotonic()
        dst, cid = self.destination_table, self.gcp_conn_id
        eff_loc = cmn.resolve_bq_location(cid, self.dataset_location) or 'us-central1'
        op_fp = self._operation_fingerprint(eff_loc)
        raw_prior = store.load(_TRANSFER_PHASE_KEY)
        prior = (
            raw_prior
            if raw_prior is not None and raw_prior.fingerprint == op_fp
            else None
        )
        meta = dict(prior.metadata) if prior is not None else {}
        stage = _extract_str(meta, 'stage')
        if stage == 'completed':
            self._publish_cached_outcome(context, prior)
            return dst
        gcs_hook = cmn.get_gcs_hook_cls()(gcp_conn_id=cid)
        if stage == 'bq_load_committed' and prior is not None:
            return self._resume_bq_load_committed(context, store, gcs_hook, prior)
        if prior is not None and stage in {'pg_staged', 'bq_load_pending'}:
            state = self._state_from_metadata(prior, meta, stage=stage, eff_loc=eff_loc)
            return self._resume_staged(
                context, store, state, gcs_hook, started_at=started_at
            )
        fresh = self._extract_to_gcs_staging(
            context, store, gcs_hook, eff_loc, op_fp, started_at=started_at
        )
        if isinstance(fresh, str):
            return fresh
        return self._run_bq_load(context, store, fresh, gcs_hook, started_at=started_at)

    def execute(self, context: Context) -> str:
        """Execute PostgreSQL-to-BigQuery transfer via GCS staging."""
        dst = self.destination_table
        if self._dry_run:
            self.log.info('[DRY RUN] PG -> BQ %s', dst)
            self._publish_write_outcome(context, None, dry=True)
            return dst
        store = TaskStateCheckpointStore(context, durable=self.durable)
        if not self.deferrable and not store.is_active and self.job_timeout_ms is None:
            return self._execute_legacy_sync(context)
        return self._execute_managed(context, store)

    def _execute_legacy_sync(self, context: Context) -> str:
        t0 = time.monotonic()
        dst, bkt, cid = self.destination_table, self.gcs_bucket, self.gcp_conn_id
        src = cmn.build_pg_source_sql(
            self.sql, self.source_project_dataset_table, self.where
        )
        if self.check_source_exists:
            cmn.run_source_sensor(
                'postgres',
                context,
                self.task_id,
                self.postgres_conn_id,
                src,
                self.source_table_check_sql,
            )
        gp = self._resolve_temp_path(context)
        obj, sch = gp, self.schema_filename or f'{gp}.schema.json'
        gcs_hook = cmn.get_gcs_hook_cls()(gcp_conn_id=cid)
        self._snapshot_staging(gcs_hook, bkt, gp, sch)
        ext = PostgresToGCSOperator(**self._extract_kwargs(gp, sch))
        try:
            obj = ext.execute(context).removeprefix(f'gs://{bkt}/')
            sch = ext.schema_filename or sch
            ext_sum = getattr(ext, 'last_summary', None)
            parsed_rows = _non_bool_non_negative_int(
                getattr(ext_sum, 'rows_extracted', None)
            )
            ext_rows = parsed_rows if parsed_rows is not None else 0
            emp = parsed_rows == 0
            e_arg = (
                (src, self._empty_table_config())
                if (emp and self.create_if_empty)
                else None
            )
            eff_loc = (
                cmn.resolve_bq_location(cid, self.dataset_location) or 'us-central1'
            )
            cmn.ensure_bq_dataset(cid, dst, eff_loc, e_arg)
            if not emp:
                self._load_bq(
                    context, obj, ext.actual_export_format, sch, location=eff_loc
                )
            elif not self.create_if_empty:
                self.log.info('0 rows extracted; skipping load.')
        finally:
            if self.cleanup_temp_files:
                cmn.cleanup_gcs_owned(
                    gcs_hook,
                    bkt,
                    self._owned_receipts(ext),
                    log=self.log,
                )
        summary = modes.OperationSummary(
            operation_type=_TRANSFER_OPERATION,
            rows_extracted=ext_rows,
            rows_loaded=0 if emp else ext_rows,
            duration_seconds=time.monotonic() - t0,
            file_size_mb=getattr(ext_sum, 'file_size_mb', None),
            format_used=(
                getattr(ext, 'actual_export_format', None) or self.export_format
            ),
            bytes_processed=getattr(ext_sum, 'bytes_processed', None),
        )
        self.last_summary = summary
        self._publish_write_outcome(context, summary, rows_measured=ext_sum is not None)
        return dst
