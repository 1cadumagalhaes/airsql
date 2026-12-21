"""Operator to transfer data from BigQuery to PostgreSQL."""

from __future__ import annotations

import math
import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, NoReturn

from airflow.sdk import Asset, BaseOperator
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowTaskTimeout,
    TaskDeferred,
)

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
from airsql._extras import optional_exception_types, require_attr, require_module
from airsql._lineage import build_openlineage_facets, is_transient_staging_uri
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
from airsql.transfers import _common as cmn
from airsql.transfers.gcs_postgres import (
    GCSToPostgresOperator,
    _validate_replace_options,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Sequence
    from types import ModuleType

    import jinja2
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.providers.google.cloud.operators.bigquery import (
        BigQueryInsertJobOperator,
    )
    from airflow.sdk import Context

    from airsql._assets import AssetPartitionKeyInput
    from airsql._recovery import ReconciledJob, RecoveryPhase
    from airsql.schema import SchemaContract
else:
    BigQueryInsertJobOperator: Any = None
    BigQueryHook: Any = None

_EXTRACT_FMT = {
    'parquet': 'PARQUET',
    'csv': 'CSV',
    'jsonl': 'NEWLINE_DELIMITED_JSON',
    'json': 'NEWLINE_DELIMITED_JSON',
}
_EXPORT_SQL_FMT = {
    'parquet': 'PARQUET',
    'csv': 'CSV',
    'jsonl': 'JSON',
    'json': 'JSON',
}
_TF = [
    'source_table',
    'destination_table',
    'gcs_temp_path',
    'sql',
    'where',
    'delete_where',
    'update_where',
    'source_table_check_sql',
    'asset_partition_key',
]
_GCS_BUCKET_RE = re.compile(r'^[A-Za-z0-9](?:[A-Za-z0-9._-]{0,220}[A-Za-z0-9])?$')
_FORBIDDEN_OPTION_CHARS = frozenset({"'", '"', '`', ';', '\\', '\n', '\r', '\t', '\0'})
_ASCII_PRINTABLE_MIN = 32
_ASCII_DEL = 127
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
_BQ_EXPORT_PHASE_KEY = 'bq_export'
_TRANSFER_OPERATION = 'bigquery_to_postgres'
_BQ_EXPORT_OPERATION = 'bq_export'
_BQ_TABLE_PARTS = 3
_TRANSFER_MODES = frozenset({'gcs_staging', 'direct_arrow'})
_ARROW_COMPRESSIONS = frozenset({'uncompressed', 'lz4', 'zstd'})
_COPY_FORMATS = frozenset({'csv', 'binary', 'adbc', 'auto'})


@dataclass(slots=True)
class _ManagedState:
    destination_table: str
    bucket: str
    conn_id: str
    eff_loc: str | None
    deadline_dt: datetime | None
    deadline_iso: str | None
    staging_out: str
    staging_prefix: str
    staging_uri: str
    export_format: str
    bq_schema: dict[str, str] = field(default_factory=dict)
    receipts: dict[str, int | str] = field(default_factory=dict)
    staged_objects: list[str] = field(default_factory=list)
    bq_job_id: str | None = None
    bq_project_id: str | None = None
    bq_generation: int = 0
    bq_fingerprint: str | None = None
    op_fingerprint: str = ''
    checkpoint_job_id: str = 'pending'
    stage: str = 'bq_export_pending'
    summary_operation: str | None = None
    summary_rows: int | None = None
    summary_duration: float | None = None
    summary_bytes: int | None = None
    summary_file_size_mb: float | None = None
    summary_format: str | None = None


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


def _stash_summary_fields(
    state: _ManagedState, summary: modes.OperationSummary | None
) -> None:
    if summary is None:
        return
    state.summary_operation = summary.operation_type
    state.summary_rows = _non_bool_non_negative_int(summary.rows_loaded)
    state.summary_duration = _non_bool_non_negative_float(summary.duration_seconds)
    state.summary_bytes = _non_bool_non_negative_int(summary.bytes_processed)
    state.summary_file_size_mb = _non_bool_non_negative_float(summary.file_size_mb)
    state.summary_format = summary.format_used


def _restore_summary_from_meta(
    meta: Mapping[str, Any],
) -> modes.OperationSummary | None:
    op_name = _extract_str(meta, 'summary_operation')
    rows = _non_bool_non_negative_int(meta.get('summary_rows'))
    duration = _non_bool_non_negative_float(meta.get('summary_duration'))
    bytes_val = _non_bool_non_negative_int(meta.get('summary_bytes'))
    file_mb = _non_bool_non_negative_float(meta.get('summary_file_size_mb'))
    if (
        op_name is None
        and rows is None
        and duration is None
        and bytes_val is None
        and file_mb is None
    ):
        return None
    fmt = _extract_str(meta, 'summary_format') or 'parquet'
    resolved_rows = rows if rows is not None else 0
    return modes.OperationSummary(
        operation_type=op_name or _TRANSFER_OPERATION,
        rows_extracted=resolved_rows,
        rows_loaded=resolved_rows,
        duration_seconds=duration if duration is not None else 0.0,
        file_size_mb=file_mb,
        format_used=fmt,
        bytes_processed=bytes_val,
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
        feature='BigQueryToPostgresOperator',
    )


def _qualify_source_table(table: str, default_project: str | None) -> str:
    parts = table.split('.')
    if len(parts) == _BQ_TABLE_PARTS and all(parts):
        return table
    project, dataset, name = cmn.split_bq_table(table, default_project or '')
    if not project:
        raise ValueError(f"Cannot qualify BigQuery table '{table}' without a project")
    return f'{project}.{dataset}.{name}'


def _has_forbidden_option_chars(value: str) -> bool:
    return (
        any(
            ch in _FORBIDDEN_OPTION_CHARS
            or ch.isspace()
            or ord(ch) < _ASCII_PRINTABLE_MIN
            or ord(ch) == _ASCII_DEL
            for ch in value
        )
        or '--' in value
        or '/*' in value
        or '*/' in value
    )


def _get_insert_job_operator_cls() -> Callable[..., Any]:
    """Return the BigQuery insert-job operator class lazily."""
    if BigQueryInsertJobOperator is not None:
        return BigQueryInsertJobOperator
    return require_attr(
        'airflow.providers.google.cloud.operators.bigquery',
        'BigQueryInsertJobOperator',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQueryToPostgresOperator',
    )


def _bigquery_to_gcs_module() -> Any:  # noqa: ANN401
    return globals().get('bigquery_to_gcs') or require_module(
        'airflow.providers.google.cloud.transfers.bigquery_to_gcs',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQueryToPostgresOperator',
    )


def __getattr__(name: str) -> Any:  # noqa: ANN401
    if name == 'bigquery_to_gcs':
        return _bigquery_to_gcs_module()
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


def _validate_export_options(
    bucket: str, object_path: str, export_format_token: str
) -> str:
    if export_format_token not in {*_EXTRACT_FMT.values(), *_EXPORT_SQL_FMT.values()}:
        raise ValueError(f'Invalid BigQuery export format {export_format_token!r}')
    if not isinstance(bucket, str) or not _GCS_BUCKET_RE.fullmatch(bucket):
        raise ValueError(f'Invalid GCS bucket name {bucket!r}')
    if (
        not isinstance(object_path, str)
        or not object_path
        or object_path.startswith(('gs://', '/'))
        or '//' in object_path
        or _has_forbidden_option_chars(object_path)
    ):
        raise ValueError(f'Invalid GCS staging path {object_path!r}')
    uri = f'gs://{bucket}/{object_path}'
    if _has_forbidden_option_chars(uri):
        raise ValueError(f'Invalid GCS export URI {uri!r}')
    return uri


def _build_export_data_sql(
    uri: str, export_format_sql: str, source_query: str, *, include_header: bool
) -> str:
    options = [f"uri='{uri}'", f"format='{export_format_sql}'", 'overwrite=false']
    if include_header:
        options.append('header=true')
    return f'EXPORT DATA OPTIONS({", ".join(options)}) AS {source_query}'


def _inject_execution_nonce(path: str) -> str:
    if not path or path.startswith(('gs://', '/')) or '//' in path:
        return path
    nonce = f'run_{uuid.uuid4().hex[:8]}'
    parent, sep, name = path.rpartition('/')
    if not sep:
        return f'{nonce}/{name}'
    if not name:
        return f'{parent}/{nonce}/data'
    return f'{parent}/{nonce}/{name}'


def _execution_prefix_pattern(out: str) -> str:
    parent, sep, _ = out.rpartition('/')
    if sep and parent and '*' not in parent:
        return f'{parent}/*'
    return out


def _validate_init_params(
    *,
    source_project_dataset_table: str | None,
    sql_query: str | None,
    where: str | None,
    fmt: str,
    replace: bool,
    conflict_columns: Sequence[str] | None,
    partition_column: str | None,
    delete_where: str | None,
    maximum_bytes_billed: int | None,
    replace_mode: modes.ReplaceMode | None,
    replace_writer_lock: modes.WriterLockMode | None,
    allow_empty_snapshot: bool | None,
    create_if_empty: bool,
    create_if_missing: bool,
    evolve_schema: bool,
) -> None:
    cmn.validate_source(source_project_dataset_table, sql_query, where)
    if fmt not in enums.BigQueryExportFormat.values():
        raise ValueError(f"Unsupported export_format '{fmt}'")
    strategies = (replace, conflict_columns, partition_column, delete_where)
    if sum(map(bool, strategies)) > 1:
        raise ValueError('Load strategies are mutually exclusive')
    if maximum_bytes_billed is not None and (
        isinstance(maximum_bytes_billed, bool) or maximum_bytes_billed <= 0
    ):
        raise ValueError('maximum_bytes_billed must be a positive integer')
    _validate_replace_options(
        replace_mode,
        replace_writer_lock,
        allow_empty_snapshot,
        replace=replace,
        create_if_missing=create_if_missing,
        create_if_empty=create_if_empty,
        evolve_schema=evolve_schema,
    )


def _validate_non_bool_int(name: str, value: object, *, minimum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        op = '> 0' if minimum == 1 else f'>= {minimum}'
        raise ValueError(f'{name} must be an integer {op}, got {value!r}')


def _validate_snapshot_time(snapshot_time: datetime | None, sql: str | None) -> None:
    if snapshot_time is None:
        return
    if not isinstance(snapshot_time, datetime):
        raise ValueError(  # noqa: TRY004
            f'snapshot_time must be a timezone-aware datetime, got {type(snapshot_time).__name__}'
        )
    if sql is not None:
        raise ValueError('snapshot_time cannot be used with sql')
    if snapshot_time.tzinfo is None or snapshot_time.utcoffset() is None:
        raise ValueError('snapshot_time must be timezone-aware')


def _validate_selected_fields(selected_fields: Sequence[str] | None) -> None:
    if selected_fields is None:
        return
    if isinstance(selected_fields, (str, bytes)):
        raise ValueError(  # noqa: TRY004
            'selected_fields must be a sequence of column names, not str'
        )
    for field_name in selected_fields:
        if not isinstance(field_name, str) or not field_name.strip():
            raise ValueError(
                f'selected_fields entries must be non-empty strings, got {field_name!r}'
            )


def _validate_direct_arrow_options(
    *,
    transfer_mode: str,
    gcs_bucket: str | None,
    deferrable: bool,
    sql: str | None,
    selected_fields: Sequence[str] | None,
    snapshot_time: datetime | None,
    copy_format: str,
    arrow_compression: str,
    max_stream_count: int,
    parallel_copy_workers: int,
    max_queue_batches: int,
    max_queue_bytes: int,
) -> None:
    if transfer_mode not in _TRANSFER_MODES:
        raise ValueError(
            f"Unsupported transfer_mode {transfer_mode!r}; expected 'gcs_staging' or 'direct_arrow'"
        )
    if transfer_mode == 'gcs_staging' and gcs_bucket is None:
        raise ValueError("gcs_bucket is required when transfer_mode='gcs_staging'")
    if transfer_mode == 'direct_arrow' and deferrable:
        raise ValueError(
            "deferrable=True is not supported when transfer_mode='direct_arrow'"
        )
    _validate_selected_fields(selected_fields)
    _validate_snapshot_time(snapshot_time, sql)
    if copy_format not in _COPY_FORMATS:
        raise ValueError(f'Unsupported copy_format {copy_format!r}')
    if arrow_compression not in _ARROW_COMPRESSIONS:
        raise ValueError(f'Unsupported arrow_compression {arrow_compression!r}')
    _validate_non_bool_int('max_stream_count', max_stream_count, minimum=0)
    _validate_non_bool_int('parallel_copy_workers', parallel_copy_workers, minimum=1)
    _validate_non_bool_int('max_queue_batches', max_queue_batches, minimum=1)
    _validate_non_bool_int('max_queue_bytes', max_queue_bytes, minimum=1)


def _build_load_strategy(
    op: BigQueryToPostgresOperator, bq_schema: Mapping[str, str]
) -> modes.LoadStrategy:
    if op.update_where and not op.conflict_columns:
        raise ValueError('update_where requires conflict_columns')
    if op.replace:
        if op.replace_mode == 'reader_safe':
            return modes.LoadReaderSafeReplace(
                writer_lock=op.replace_writer_lock or 'serialize',
                allow_empty_snapshot=(
                    True if op.allow_empty_snapshot is None else op.allow_empty_snapshot
                ),
            )
        return modes.LoadReplace()
    if op.conflict_columns:
        return modes.LoadUpsert(
            tuple(op.conflict_columns),
            modes.DEFAULT_AUDIT_EXCLUDE_COLS,
            op.update_where,
        )
    if pc := op.partition_column:
        bq_type = bq_schema.get(pc, '').upper()
        pg_type = op.postgres_type_overrides.get(pc) or cmn.BQ_TO_PG_TYPE_MAP.get(
            bq_type
        )
        return modes.LoadPartitionSwap(column=pc, pg_type=pg_type)
    if w := op.delete_where:
        return modes.LoadDeleteInsert(w)
    return modes.LoadAppend()


def _build_table_creation(
    op: BigQueryToPostgresOperator, bq_schema: Mapping[str, str]
) -> modes.TableCreation:
    if op.create_if_missing or op.create_if_empty or op.evolve_schema:
        return modes.CreateTable(
            op.create_if_empty,
            op.postgres_type_overrides,
            bq_schema,
            op.primary_key,
            op.evolve_schema,
        )
    return modes.RequireExisting()


class BigQueryToPostgresOperator(BaseOperator):
    """Transfer data from BigQuery to PostgreSQL via GCS staging or direct Arrow."""

    template_fields: Collection[str] = _TF
    ui_color = '#336791'

    def __init__(
        self,
        *,
        source_project_dataset_table: str | None = None,
        sql: str | None = None,
        where: str | None = None,
        postgres_conn_id: str,
        destination_table: str,
        gcp_conn_id: str = 'google_cloud_default',
        gcs_bucket: str | None = None,
        gcs_temp_path: str | None = None,
        export_format: str = enums.BigQueryExportFormat.PARQUET,
        auto_detect_json_columns: bool = True,
        check_source_exists: bool = True,
        source_table_check_sql: str | None = None,
        conflict_columns: Sequence[str] | None = None,
        replace: bool = True,
        delete_where: str | None = None,
        create_if_empty: bool = False,
        create_if_missing: bool = False,
        evolve_schema: bool = False,
        primary_key: Sequence[str] | None = None,
        update_where: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        partition_column: str | None = None,
        postgres_type_overrides: Mapping[str, str] | None = None,
        grant_table_privileges: bool = False,
        emit_asset: bool = True,
        cleanup_temp_files: bool = True,
        dry_run: bool = False,
        batch_size: int | None = 50_000,
        maximum_bytes_billed: int | None = None,
        location: str | None = None,
        replace_mode: modes.ReplaceMode | None = None,
        replace_writer_lock: modes.WriterLockMode | None = None,
        allow_empty_snapshot: bool | None = None,
        deferrable: bool = False,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        durable: bool = True,
        job_timeout_ms: int | None = None,
        transfer_mode: Literal['gcs_staging', 'direct_arrow'] = 'gcs_staging',
        selected_fields: Sequence[str] | None = None,
        snapshot_time: datetime | None = None,
        max_stream_count: int = 0,
        arrow_compression: Literal['uncompressed', 'lz4', 'zstd'] = 'lz4',
        copy_format: Literal['csv', 'binary', 'adbc', 'auto'] = 'csv',
        parallel_copy_workers: int = 1,
        max_queue_batches: int = 8,
        max_queue_bytes: int = 64 * 1024 * 1024,
        allow_query_fallback: bool = True,
        schema_contract: SchemaContract | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        user_supplied_outlets = 'outlets' in kwargs
        super().__init__(**kwargs)
        validate_asset_partition_key_spec(asset_partition_key)
        fmt = export_format.lower()
        self._init_deferral(
            deferrable=deferrable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
            durable=durable,
            job_timeout_ms=job_timeout_ms,
        )
        self._init_direct_arrow(
            transfer_mode=transfer_mode,
            gcs_bucket=gcs_bucket,
            deferrable=deferrable,
            sql=sql,
            selected_fields=selected_fields,
            snapshot_time=snapshot_time,
            max_stream_count=max_stream_count,
            arrow_compression=arrow_compression,
            copy_format=copy_format,
            parallel_copy_workers=parallel_copy_workers,
            max_queue_batches=max_queue_batches,
            max_queue_bytes=max_queue_bytes,
            allow_query_fallback=allow_query_fallback,
            schema_contract=schema_contract,
        )
        _validate_init_params(
            source_project_dataset_table=source_project_dataset_table,
            sql_query=sql,
            where=where,
            fmt=fmt,
            replace=replace,
            conflict_columns=conflict_columns,
            partition_column=partition_column,
            delete_where=delete_where,
            maximum_bytes_billed=maximum_bytes_billed,
            replace_mode=replace_mode,
            replace_writer_lock=replace_writer_lock,
            allow_empty_snapshot=allow_empty_snapshot,
            create_if_empty=create_if_empty,
            create_if_missing=create_if_missing,
            evolve_schema=evolve_schema,
        )
        self._init_source_options(
            source_project_dataset_table=source_project_dataset_table,
            sql=sql,
            where=where,
            gcs_temp_path=gcs_temp_path,
            fmt=fmt,
            auto_detect_json_columns=auto_detect_json_columns,
            check_source_exists=check_source_exists,
            source_table_check_sql=source_table_check_sql,
        )
        self.postgres_conn_id = postgres_conn_id
        self.destination_table = destination_table
        self.gcp_conn_id = gcp_conn_id
        self.gcs_bucket = gcs_bucket
        self.conflict_columns: list[str] | None = (
            list(conflict_columns) if conflict_columns else None
        )
        self.replace = replace
        self.replace_mode = replace_mode
        self.replace_writer_lock = replace_writer_lock
        self.allow_empty_snapshot = allow_empty_snapshot
        self.delete_where = delete_where
        self.create_if_empty = create_if_empty
        self.create_if_missing = create_if_missing
        self.evolve_schema = evolve_schema
        self.primary_key: tuple[str, ...] = tuple(primary_key or ())
        self.update_where = update_where
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self.partition_column = partition_column
        self.postgres_type_overrides: dict[str, str] = dict(
            postgres_type_overrides or {}
        )
        self.grant_table_privileges = grant_table_privileges
        self.emit_asset = emit_asset
        self.asset_partition_key: AssetPartitionKeyInput = asset_partition_key
        self.cleanup_temp_files = cleanup_temp_files
        self._dry_run = dry_run
        self.batch_size: int = batch_size or 50_000
        self.maximum_bytes_billed = maximum_bytes_billed
        self.location = location
        self._render_hints: dict[str, Any] = {}
        self._last_bq_schema: dict[str, str] = {}
        self._init_assets(emit_asset, user_supplied_outlets=user_supplied_outlets)

    def _init_source_options(
        self,
        *,
        source_project_dataset_table: str | None,
        sql: str | None,
        where: str | None,
        gcs_temp_path: str | None,
        fmt: str,
        auto_detect_json_columns: bool,
        check_source_exists: bool,
        source_table_check_sql: str | None,
    ) -> None:
        self.source_project_dataset_table = source_project_dataset_table
        self.source_table: str = source_project_dataset_table or ''
        self.sql = sql
        self.where = where
        self.gcs_temp_path = gcs_temp_path
        self._explicit_gcs_temp_path = gcs_temp_path is not None
        self._temp_path_isolated: bool = False
        self.export_format = fmt
        self.auto_detect_json_columns = auto_detect_json_columns
        self.check_source_exists = check_source_exists
        self.source_table_check_sql = source_table_check_sql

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

    def _init_direct_arrow(
        self,
        *,
        transfer_mode: Literal['gcs_staging', 'direct_arrow'],
        gcs_bucket: str | None,
        deferrable: bool,
        sql: str | None,
        selected_fields: Sequence[str] | None,
        snapshot_time: datetime | None,
        max_stream_count: int,
        arrow_compression: Literal['uncompressed', 'lz4', 'zstd'],
        copy_format: Literal['csv', 'binary', 'adbc', 'auto'],
        parallel_copy_workers: int,
        max_queue_batches: int,
        max_queue_bytes: int,
        allow_query_fallback: bool,
        schema_contract: SchemaContract | None,
    ) -> None:
        _validate_direct_arrow_options(
            transfer_mode=transfer_mode,
            gcs_bucket=gcs_bucket,
            deferrable=deferrable,
            sql=sql,
            selected_fields=selected_fields,
            snapshot_time=snapshot_time,
            copy_format=copy_format,
            arrow_compression=arrow_compression,
            max_stream_count=max_stream_count,
            parallel_copy_workers=parallel_copy_workers,
            max_queue_batches=max_queue_batches,
            max_queue_bytes=max_queue_bytes,
        )
        self.transfer_mode = transfer_mode
        self.selected_fields: tuple[str, ...] = (
            tuple(selected_fields) if selected_fields else ()
        )
        self.snapshot_time = snapshot_time
        self.max_stream_count = max_stream_count
        self.arrow_compression = arrow_compression
        self.copy_format = copy_format
        self.parallel_copy_workers = parallel_copy_workers
        self.max_queue_batches = max_queue_batches
        self.max_queue_bytes = max_queue_bytes
        self.allow_query_fallback = allow_query_fallback
        self.schema_contract = schema_contract
        self.last_summary: modes.OperationSummary | None = None
        self._active_arrow_reader: Any | None = None

    def _require_gcs_bucket(self) -> str:
        if not self.gcs_bucket:
            raise ValueError("gcs_bucket is required when transfer_mode='gcs_staging'")
        return self.gcs_bucket

    def _init_assets(
        self, emit_asset: bool, *, user_supplied_outlets: bool = False
    ) -> None:
        if emit_asset:
            if not self.inlets:
                self.inlets = (
                    [cmn.table_asset('bigquery', self.gcp_conn_id, self.source_table)]
                    if self.source_table
                    else []
                )
            if not self.outlets:
                self.outlets = [
                    cmn.table_asset(
                        'postgres', self.postgres_conn_id, self.destination_table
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
                [
                    cmn.table_asset(
                        'postgres', self.postgres_conn_id, self.destination_table
                    )
                ],
            )
        )

    def _publish_write_outcome(
        self,
        context: Mapping[str, Any] | None,
        summary: modes.OperationSummary | None,
        *,
        dry: bool = False,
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
                partition_key=self.asset_partition_key,
            )

    def _publish_cached_outcome(
        self,
        context: Mapping[str, Any] | None,
        prior: JobCheckpoint | None,
    ) -> None:
        meta = prior.metadata if prior is not None else {}
        restored = _restore_summary_from_meta(meta)
        if restored is not None:
            self.last_summary = restored
            self._publish_write_outcome(context, restored)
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
        schemas: dict[str, dict[str, str]] = {}
        dst_uri = (
            self.outlets[0].uri
            if self.outlets
            else cmn.table_asset(
                'postgres', self.postgres_conn_id, self.destination_table
            ).uri
        )
        if self._last_bq_schema:
            if self.inlets and len(self.inlets) == 1:
                in_uri = getattr(self.inlets[0], 'uri', None)
                if (
                    isinstance(in_uri, str)
                    and in_uri
                    and not is_transient_staging_uri(in_uri)
                ):
                    schemas[in_uri] = dict(self._last_bq_schema)
            pg_schema = {
                col: (
                    self.postgres_type_overrides.get(col)
                    or cmn.BQ_TO_PG_TYPE_MAP.get(bqt.upper(), bqt)
                )
                for col, bqt in self._last_bq_schema.items()
            }
            for col, pg_type in self.postgres_type_overrides.items():
                if col not in pg_schema:
                    pg_schema[col] = pg_type
            if pg_schema and not is_transient_staging_uri(dst_uri):
                schemas[dst_uri] = pg_schema
        elif self.postgres_type_overrides and not is_transient_staging_uri(dst_uri):
            schemas[dst_uri] = dict(self.postgres_type_overrides)
        return schemas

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

    def _load_kwargs(self, bq_schema: dict[str, str]) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            'task_id': f'{self.task_id}_load',
            'postgres_conn_id': self.postgres_conn_id,
            'gcp_conn_id': self.gcp_conn_id,
            'conflict_columns': self.conflict_columns,
            'replace': self.replace,
            'replace_mode': self.replace_mode,
            'replace_writer_lock': self.replace_writer_lock,
            'allow_empty_snapshot': self.allow_empty_snapshot,
            'delete_where': self.delete_where,
            'partition_column': self.partition_column,
            'grant_table_privileges': self.grant_table_privileges,
            'create_if_empty': self.create_if_empty,
            'create_if_missing': self.create_if_missing,
            'evolve_schema': self.evolve_schema,
            'primary_key': self.primary_key,
            'update_where': self.update_where,
            'lock_timeout': self.lock_timeout,
            'statement_timeout': self.statement_timeout,
            'postgres_type_overrides': self.postgres_type_overrides,
            'batch_size': self.batch_size,
            'source_schema': bq_schema,
        }
        if self.schema_contract is not None:
            kwargs['schema_contract'] = self.schema_contract
        return kwargs

    def _get_source_query(self) -> str:
        if self.sql:
            return self.sql
        t, w = cmn.quote_bq_table(self.source_table), self.where
        q = cmn.raw_sql('SELECT * FROM {} WHERE {}' if w else 'SELECT * FROM {}')
        return q.format(t, *([cmn.raw_sql(w)] if w else ())).as_string(None)

    def _resolve_temp_path(self, context: Mapping[str, Any], fmt: str) -> str:
        if self._explicit_gcs_temp_path and self.gcs_temp_path is not None:
            path = (
                self.gcs_temp_path
                if self._temp_path_isolated
                else _inject_execution_nonce(self.gcs_temp_path)
            )
            if fmt == 'jsonl' and path.endswith('.parquet'):
                return f'{path.removesuffix(".parquet")}.jsonl'
            return path
        merged: dict[str, Any] = {**self._render_hints, **context}
        return cmn.build_attempt_temp_path(
            'temp/bq_to_postgres',
            getattr(self, 'dag_id', None),
            self.task_id,
            merged,
            fmt,
        )

    def _prep_export(
        self, context: Context, *, location: str | None = None
    ) -> tuple[dict[str, str], str, str, str]:
        has_f = bool(self.sql or self.where)
        st = None if has_f else self.source_table
        sq = self._get_source_query() if has_f else None
        sch, jc = cmn.inspect_bigquery_schema(
            self.gcp_conn_id, table=st, sql_query=sq, location=location
        )
        if sch:
            self._last_bq_schema = dict(sch)
        fmt = self.export_format
        if self.auto_detect_json_columns and fmt == 'parquet' and jc:
            self.log.info('Detected JSON columns %s; switching to JSONL', jc)
            fmt = 'jsonl'
        path = self._resolve_temp_path(context, fmt)
        b, d, e = path.rpartition('.')
        wp = f'{b}-*.{e}' if d else f'{path}-*.data'
        return sch, fmt, path, (path if '*' in path else wp)

    def _extract_to_gcs(
        self, context: Context, fmt: str, uri: str, *, location: str | None = None
    ) -> None:
        eid = f'{self.task_id}_extract'
        if self.sql or self.where:
            q = _build_export_data_sql(
                uri,
                _EXPORT_SQL_FMT[fmt],
                self._get_source_query(),
                include_header=(fmt == 'csv'),
            )
            query_cfg: dict[str, Any] = {'query': q, 'useLegacySql': False}
            if self.maximum_bytes_billed is not None:
                query_cfg['maximumBytesBilled'] = str(self.maximum_bytes_billed)
            _get_insert_job_operator_cls()(
                task_id=eid,
                configuration={'query': query_cfg},
                gcp_conn_id=self.gcp_conn_id,
                location=location,
                deferrable=False,
            ).execute(context)
            return
        _bigquery_to_gcs_module().BigQueryToGCSOperator(
            task_id=eid,
            source_project_dataset_table=self.source_table,
            destination_cloud_storage_uris=[uri],
            gcp_conn_id=self.gcp_conn_id,
            export_format=_EXTRACT_FMT[fmt],
            print_header=(fmt == 'csv'),
            location=location,
            deferrable=False,
        ).execute(context)

    @staticmethod
    def _select_load_object(
        bkt: str,
        out: str,
        pre_existing: Mapping[str, object],
        owned: Mapping[str, object],
    ) -> str | list[str]:
        if pre_existing:
            raise ValueError(
                f'GCS staging path gs://{bkt}/{out} has colliding pre-existing objects'
            )
        if owned:
            manifest = sorted(owned)
            return manifest[0] if len(manifest) == 1 else manifest
        raise FileNotFoundError(f'No objects matched gs://{bkt}/{out}')

    def on_kill(self) -> None:
        """Cancel active BigQuery export job or Arrow reader when the task is killed."""
        if not self.cancel_on_kill:
            return
        arrow_reader = self._active_arrow_reader
        if arrow_reader is not None:
            try:
                arrow_reader.cancel()
            except Exception as exc:  # noqa: BLE001
                self.log.warning(
                    'Failed to cancel active Arrow reader during on_kill: %s', exc
                )
        active = self._active_bq_job
        if active is None:
            return
        job_id, project_id, location = active
        if not job_id:
            return
        hook = self._make_bq_hook(location)
        client = hook.get_client(location=location)
        cmn.cancel_bq_job(client, job_id, project_id, location, log=self.log)

    def _make_bq_hook(self, location: str | None) -> Any:  # noqa: ANN401
        loc_kw = {'location': location} if location is not None else {}
        return _get_bigquery_hook_cls()(
            gcp_conn_id=self.gcp_conn_id,
            use_legacy_sql=False,
            **loc_kw,
        )

    def _operation_fingerprint(self, eff_loc: str | None) -> str:
        return compute_operation_fingerprint(
            'bigquery_to_postgres',
            self.gcp_conn_id,
            self.postgres_conn_id,
            self.source_table,
            self.sql,
            self.where,
            self.destination_table,
            self.gcs_bucket,
            self.gcs_temp_path,
            self.export_format,
            self.auto_detect_json_columns,
            self.replace,
            self.replace_mode,
            self.replace_writer_lock,
            self.allow_empty_snapshot,
            tuple(self.conflict_columns or ()),
            self.partition_column,
            self.delete_where,
            self.update_where,
            self.maximum_bytes_billed,
            eff_loc,
        )

    def _state_metadata(self, state: _ManagedState) -> dict[str, Any]:
        meta: dict[str, Any] = {
            'stage': state.stage,
            'staging_out': state.staging_out,
            'staging_prefix': state.staging_prefix,
            'staging_uri': state.staging_uri,
            'export_format': state.export_format,
            'bq_schema_json': cmn.encode_json_str(state.bq_schema),
            'eff_location': state.eff_loc,
            'deadline_iso': state.deadline_iso,
            'receipts_json': cmn.encode_gcs_receipts(state.receipts),
            'staged_objects_json': cmn.encode_json_str(state.staged_objects),
            'bq_job_id': state.bq_job_id,
            'bq_project_id': state.bq_project_id,
            'bq_generation': state.bq_generation,
            'bq_fingerprint': state.bq_fingerprint,
        }
        optional_summary: dict[str, Any] = {
            'summary_operation': state.summary_operation,
            'summary_rows': state.summary_rows,
            'summary_duration': state.summary_duration,
            'summary_bytes': state.summary_bytes,
            'summary_file_size_mb': state.summary_file_size_mb,
            'summary_format': state.summary_format,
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
            operation=_BQ_EXPORT_OPERATION,
            phase=phase,
            job_id=job_id,
            fingerprint=fingerprint,
            phase_key=_BQ_EXPORT_PHASE_KEY,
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
        current = store.load(_BQ_EXPORT_PHASE_KEY)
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

    def _cleanup_partial_staging(
        self,
        gcs_hook: Any,  # noqa: ANN401
        state: _ManagedState,
    ) -> None:
        if state.receipts:
            cmn.cleanup_gcs_owned(gcs_hook, state.bucket, state.receipts, log=self.log)
            return
        if not state.staging_prefix:
            return
        snap = cmn.snapshot_gcs_objects(gcs_hook, state.bucket, state.staging_prefix)
        owned = {
            name: gen
            for name, gen in snap.items()
            if gen is not None and not isinstance(gen, bool)
        }
        cmn.cleanup_gcs_owned(gcs_hook, state.bucket, owned, log=self.log)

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

    def _state_from_metadata(
        self,
        prior: JobCheckpoint,
        meta: Mapping[str, Any],
        *,
        stage: str,
        eff_loc: str | None,
    ) -> _ManagedState:
        out = _extract_str(meta, 'staging_out') or ''
        prefix = _extract_str(meta, 'staging_prefix') or _execution_prefix_pattern(out)
        fmt = _extract_str(meta, 'export_format') or self.export_format
        schema = cmn.decode_json_dict(
            meta.get('bq_schema_json')
        ) or cmn.decode_json_dict(meta.get('bq_schema'))
        receipts = cmn.decode_gcs_receipts(meta.get('receipts_json'))
        staged = cmn.decode_json_list(meta.get('staged_objects_json')) or sorted(
            receipts
        )
        deadline_dt, deadline_iso = self._deadline_from_meta(meta, prior)
        job_id = _extract_str(meta, 'bq_job_id')
        gen_val = meta.get('bq_generation')
        generation = (
            gen_val
            if isinstance(gen_val, int) and not isinstance(gen_val, bool)
            else prior.generation
        )
        return _ManagedState(
            destination_table=self.destination_table,
            bucket=self._require_gcs_bucket(),
            conn_id=self.gcp_conn_id,
            eff_loc=_extract_str(meta, 'eff_location') or eff_loc,
            deadline_dt=deadline_dt,
            deadline_iso=deadline_iso,
            staging_out=out,
            staging_prefix=prefix,
            staging_uri=_extract_str(meta, 'staging_uri') or '',
            export_format=fmt,
            bq_schema=schema,
            receipts=receipts,
            staged_objects=staged,
            bq_job_id=job_id,
            bq_project_id=_extract_str(meta, 'bq_project_id'),
            bq_generation=generation,
            bq_fingerprint=_extract_str(meta, 'bq_fingerprint'),
            op_fingerprint=prior.fingerprint,
            checkpoint_job_id=job_id or prior.job_id or 'pending',
            stage=stage,
        )

    def _resume_pg_load_committed(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        gcs_hook: Any,  # noqa: ANN401
        prior: JobCheckpoint,
    ) -> str:
        receipts = cmn.decode_gcs_receipts(prior.metadata.get('receipts_json'))
        if self.cleanup_temp_files and receipts:
            cmn.cleanup_gcs_owned(
                gcs_hook, self._require_gcs_bucket(), receipts, log=self.log
            )
        self._complete_transfer_from_prior(store, prior)
        self._publish_cached_outcome(context, prior)
        return self.destination_table

    def _resume_export_done(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        gcs_hook: Any,  # noqa: ANN401
        prior: JobCheckpoint,
        meta: Mapping[str, Any],
        eff_loc: str | None,
    ) -> str | None:
        bkt = self._require_gcs_bucket()
        state = self._state_from_metadata(
            prior, meta, stage='bq_export_done', eff_loc=eff_loc
        )
        remaining = remaining_timeout(state.deadline_dt)
        if remaining is not None and remaining.total_seconds() <= 0:
            if self.cleanup_temp_files and state.receipts:
                cmn.cleanup_gcs_owned(gcs_hook, bkt, state.receipts, log=self.log)
            self._mark_transfer_failed(store, state)
            raise AirflowTaskTimeout(
                f'BigQuery export job '
                f'{state.bq_job_id or state.checkpoint_job_id} timed out.'
            )
        if cmn.verify_gcs_receipts(gcs_hook, bkt, state.receipts, state.staged_objects):
            return self._load_staged_to_postgres_and_cleanup(
                context=context, store=store, state=state, gcs_hook=gcs_hook
            )
        if self.cleanup_temp_files and state.receipts:
            cmn.cleanup_gcs_owned(gcs_hook, bkt, state.receipts, log=self.log)
        return None

    def _prepare_fresh_state(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        gcs_hook: Any,  # noqa: ANN401
        eff_loc: str | None,
        op_fp: str,
        *,
        deadline_dt: datetime | None = None,
        deadline_iso: str | None = None,
    ) -> _ManagedState:
        cid, bkt = self.gcp_conn_id, self._require_gcs_bucket()
        if self.check_source_exists:
            cmn.run_source_sensor(
                'bigquery',
                context,
                self.task_id,
                cid,
                self._get_source_query(),
                self.source_table_check_sql,
                maximum_bytes_billed=self.maximum_bytes_billed,
                location=eff_loc,
            )
        bq_schema, fmt, _, out = self._prep_export(context, location=eff_loc)
        fmt_tok = (
            _EXPORT_SQL_FMT[fmt] if (self.sql or self.where) else _EXTRACT_FMT[fmt]
        )
        uri = _validate_export_options(bkt, out, fmt_tok)
        prefix = _execution_prefix_pattern(out)
        pre_existing = cmn.snapshot_gcs_objects(gcs_hook, bkt, prefix)
        if pre_existing:
            raise ValueError(
                f'GCS staging path gs://{bkt}/{out} already contains existing objects: '
                f'{sorted(pre_existing)[:5]}'
            )
        if deadline_iso is not None:
            resolved_dt = deadline_dt or resolve_deadline_utc(deadline_iso=deadline_iso)
            resolved_iso = deadline_iso
        elif deadline_dt is not None:
            resolved_dt = deadline_dt
            resolved_iso = deadline_dt.isoformat()
        else:
            timeout_s = resolve_timeout_seconds(
                execution_timeout=getattr(self, 'execution_timeout', None),
                job_timeout_ms=self.job_timeout_ms,
            )
            resolved_dt = resolve_deadline_utc(timeout_seconds=timeout_s)
            resolved_iso = resolved_dt.isoformat() if resolved_dt is not None else None
        state = _ManagedState(
            destination_table=self.destination_table,
            bucket=bkt,
            conn_id=cid,
            eff_loc=eff_loc,
            deadline_dt=resolved_dt,
            deadline_iso=resolved_iso,
            staging_out=out,
            staging_prefix=prefix,
            staging_uri=uri,
            export_format=fmt,
            bq_schema=bq_schema,
            op_fingerprint=op_fp,
            checkpoint_job_id='pending',
            stage='bq_export_pending',
        )
        self._save_transfer(store, state, phase='preparing')
        return state

    def _bq_export_fingerprint(self, state: _ManagedState) -> str:
        source_spec = (
            ('sql', self._get_source_query())
            if (self.sql or self.where)
            else ('table', self.source_table)
        )
        return compute_operation_fingerprint(
            'bigquery_to_postgres',
            _BQ_EXPORT_OPERATION,
            state.conn_id,
            state.staging_uri,
            state.export_format,
            state.eff_loc,
            source_spec,
            self.maximum_bytes_billed,
        )

    def _probe_prior_export(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
    ) -> tuple[str, JobCheckpoint | None]:
        expected_fp = state.bq_fingerprint or self._bq_export_fingerprint(state)
        raw_bq = store.load(_BQ_EXPORT_PHASE_KEY)
        prior_bq = (
            raw_bq if raw_bq is not None and raw_bq.fingerprint == expected_fp else None
        )
        if prior_bq is not None and prior_bq.phase == 'failed':
            return 'failed', prior_bq
        job_id = state.bq_job_id or (
            prior_bq.job_id if prior_bq is not None and prior_bq.job_id else None
        )
        if not job_id:
            return 'not_found', prior_bq
        project_id = state.bq_project_id or (
            prior_bq.project_id if prior_bq is not None else None
        )
        loc = state.eff_loc or (prior_bq.location if prior_bq is not None else None)
        bq_hook = self._make_bq_hook(loc)
        client = bq_hook.get_client(location=loc)
        adapter = cmn.BigQueryTransferJobAdapter(
            client=client,
            project_id=project_id,
            location=loc,
            submit_fn=lambda _jid: None,
            on_submit=lambda _info: None,
        )
        job_state, _ = adapter.lookup(job_id, project_id, loc)
        return job_state, prior_bq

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

    def _execute_managed(
        self, context: Context, store: TaskStateCheckpointStore
    ) -> str:
        dst, cid = self.destination_table, self.gcp_conn_id
        eff_loc = cmn.resolve_bq_location(cid, self.location)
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
        if stage == 'pg_load_committed' and prior is not None:
            return self._resume_pg_load_committed(context, store, gcs_hook, prior)
        if prior is not None and stage == 'bq_export_pending':
            state = self._state_from_metadata(
                prior, meta, stage='bq_export_pending', eff_loc=eff_loc
            )
            job_state, prior_bq = self._probe_prior_export(store, state)
            if job_state == 'failed':
                if self.cleanup_temp_files:
                    self._cleanup_partial_staging(gcs_hook, state)
                if prior_bq is not None:
                    self._mark_bq_failed_if_active(
                        store,
                        job_id=prior_bq.job_id,
                        fingerprint=prior_bq.fingerprint,
                        project_id=prior_bq.project_id,
                        location=prior_bq.location,
                        generation=prior_bq.generation,
                        deadline_iso=prior_bq.deadline_iso,
                        metadata=dict(prior_bq.metadata),
                    )
                self._mark_transfer_failed(store, state)
                state = self._prepare_fresh_state(
                    context, store, gcs_hook, eff_loc, op_fp
                )
            elif job_state == 'not_found':
                self._refresh_expired_deadline(state)
        elif prior is not None and stage == 'bq_export_done':
            resumed = self._resume_export_done(
                context, store, gcs_hook, prior, meta, eff_loc
            )
            if resumed is not None:
                return resumed
            state = self._prepare_fresh_state(context, store, gcs_hook, eff_loc, op_fp)
        else:
            state = self._prepare_fresh_state(context, store, gcs_hook, eff_loc, op_fp)
        return self._run_export(context, store, state, gcs_hook)

    def _submit_export_job(
        self,
        *,
        client: Any,  # noqa: ANN401
        uri: str,
        fmt: str,
        eff_loc: str | None,
        default_project: str | None,
        job_id: str | None,
    ) -> Any:  # noqa: ANN401
        if self.sql or self.where:
            cfg_kw: dict[str, Any] = {'use_legacy_sql': False}
            if self.maximum_bytes_billed is not None:
                cfg_kw['maximum_bytes_billed'] = self.maximum_bytes_billed
            if self.job_timeout_ms is not None:
                cfg_kw['job_timeout_ms'] = self.job_timeout_ms
            cfg = _bq().QueryJobConfig(**cfg_kw)
            query = _build_export_data_sql(
                uri,
                _EXPORT_SQL_FMT[fmt],
                self._get_source_query(),
                include_header=(fmt == 'csv'),
            )
            return client.query(
                query,
                job_config=cfg,
                location=eff_loc,
                **cmn.optional_query_job_kw(client.query, job_id),
            )
        cfg_kw = {'destination_format': _EXTRACT_FMT[fmt]}
        if fmt == 'csv':
            cfg_kw['print_header'] = True
        if self.job_timeout_ms is not None:
            cfg_kw['job_timeout_ms'] = self.job_timeout_ms
        cfg = _bq().ExtractJobConfig(**cfg_kw)
        qualified = _qualify_source_table(self.source_table, default_project)
        return client.extract_table(
            qualified,
            [uri],
            job_config=cfg,
            location=eff_loc,
            **cmn.optional_job_id_kw(job_id),
        )

    def _apply_reconciled_checkpoint(
        self, state: _ManagedState, cp: JobCheckpoint
    ) -> None:
        state.bq_job_id = cp.job_id
        state.bq_project_id = cp.project_id
        state.bq_generation = cp.generation
        state.checkpoint_job_id = cp.job_id or state.checkpoint_job_id
        self._active_bq_job = (cp.job_id, cp.project_id, cp.location)

    def _apply_export_failure(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
        cp: JobCheckpoint,
    ) -> None:
        self._active_bq_job = None
        if self.cleanup_temp_files:
            self._cleanup_partial_staging(gcs_hook, state)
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

    def _fail_reconciled_export(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        reconciled: ReconciledJob[Any],
        gcs_hook: Any,  # noqa: ANN401
    ) -> NoReturn:
        cp = reconciled.checkpoint
        self._apply_export_failure(store, state, gcs_hook, cp)
        raise AirflowException(
            cmn.bq_job_error_message(
                reconciled.job, f'BigQuery export job {cp.job_id} failed'
            )
        )

    def _defer_export(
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
            if self.cancel_on_kill:
                cmn.cancel_bq_job(
                    client, cp.job_id, cp.project_id, cp.location, log=self.log
                )
            self._apply_export_failure(store, state, gcs_hook, cp)
            raise AirflowTaskTimeout(
                f'BigQuery {_BQ_EXPORT_OPERATION} job {cp.job_id} timed out.'
            )
        trigger_project = cp.project_id or default_project or ''
        if not trigger_project:
            raise ValueError('BigQuery project_id is required for deferrable execution')
        if not cp.job_id:
            raise AirflowException(
                f'BigQuery {_BQ_EXPORT_OPERATION} job did not return a job_id.'
            )
        deferred_state = {
            'job_id': cp.job_id,
            'project_id': trigger_project,
            'location': cp.location or state.eff_loc,
            'destination_table': state.destination_table,
            'staging_out': state.staging_out,
            'staging_prefix': state.staging_prefix,
            'staging_uri': state.staging_uri,
            'export_format': state.export_format,
            'bq_schema': dict(state.bq_schema),
            'deadline_iso': cp.deadline_iso or state.deadline_iso,
            'op_fingerprint': state.op_fingerprint,
            'bq_fingerprint': state.bq_fingerprint or cp.fingerprint,
            'generation': cp.generation,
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
        current = store.load(_BQ_EXPORT_PHASE_KEY)
        if current is not None and current.phase in {'completed', 'failed'}:
            return
        try:
            hook = self._make_bq_hook(location)
            client = hook.get_client(location=location)
            cmn.cancel_bq_job(client, job_id, project_id, location, log=self.log)
        except (
            AirflowException,
            OSError,
            RuntimeError,
            LookupError,
            ValueError,
            *optional_exception_types(
                ('google.api_core.exceptions', 'GoogleAPICallError'),
                ('google.cloud.exceptions', 'GoogleCloudError'),
            ),
        ) as exc:
            self.log.warning(
                'Failed to cancel BigQuery export job %s during failure cleanup: %s',
                job_id,
                exc,
            )

    def _handle_managed_failure(
        self,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
    ) -> None:
        active = self._active_bq_job
        self._active_bq_job = None
        if state.stage in {'completed', 'pg_load_committed', 'failed'}:
            return
        if self._current_transfer_stage(store, state) in {
            'completed',
            'pg_load_committed',
            'failed',
        }:
            return
        job_id = state.bq_job_id or (active[0] if active is not None else None)
        project_id = (
            state.bq_project_id
            if state.bq_project_id is not None
            else (active[1] if active is not None else None)
        )
        location = (
            active[2] if active is not None and active[2] is not None else state.eff_loc
        )
        self._cancel_if_active(
            store, job_id=job_id, project_id=project_id, location=location
        )
        if self.cleanup_temp_files:
            self._cleanup_partial_staging(gcs_hook, state)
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

    def _run_export(
        self,
        context: Context,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
    ) -> str:
        bq_hook = self._make_bq_hook(state.eff_loc)
        client = bq_hook.get_client(location=state.eff_loc)
        default_project = getattr(client, 'project', None) or getattr(
            bq_hook, 'project_id', None
        )
        bq_fp = self._bq_export_fingerprint(state)
        state.bq_fingerprint = bq_fp
        request = ReconciliationRequest(
            store=store,
            identity=(
                extract_task_identity(context, fallback_task_id=self.task_id)
                if store.is_active
                else None
            ),
            backend='bigquery',
            operation=_BQ_EXPORT_OPERATION,
            fingerprint=bq_fp,
            phase_key=_BQ_EXPORT_PHASE_KEY,
            conn_id=state.conn_id,
            project_id=default_project,
            location=state.eff_loc,
            deadline_iso=state.deadline_iso,
            target_phase='deferred' if self.deferrable else 'submitted',
        )

        def _on_submit(info: tuple[str, str | None, str | None]) -> None:
            self._active_bq_job = info

        adapter = cmn.BigQueryTransferJobAdapter(
            client=client,
            project_id=default_project,
            location=state.eff_loc,
            submit_fn=lambda job_id: self._submit_export_job(
                client=client,
                uri=state.staging_uri,
                fmt=state.export_format,
                eff_loc=state.eff_loc,
                default_project=default_project,
                job_id=job_id,
            ),
            on_submit=_on_submit,
        )
        try:
            reconciled = reconcile_external_job(request, adapter)
            cp = reconciled.checkpoint
            self._apply_reconciled_checkpoint(state, cp)
            self._save_transfer(
                store,
                state,
                phase=(
                    'deferred'
                    if (self.deferrable and reconciled.state == 'active')
                    else 'submitted'
                ),
            )
            if reconciled.state == 'failed':
                self._fail_reconciled_export(store, state, reconciled, gcs_hook)
            if self.deferrable and reconciled.state == 'active':
                return self._defer_export(
                    store, state, reconciled, client, default_project, gcs_hook
                )
            cmn.wait_for_bq_job(
                reconciled.job,
                operation=_BQ_EXPORT_OPERATION,
                job_id=cp.job_id,
                deadline_dt=state.deadline_dt,
                cancel_on_kill=self.cancel_on_kill,
                client=client,
                project_id=cp.project_id,
                location=cp.location,
                log=self.log,
            )
            self._save_bq_checkpoint(
                store,
                phase='completed',
                job_id=cp.job_id,
                fingerprint=bq_fp,
                project_id=cp.project_id,
                location=cp.location,
                generation=cp.generation,
                deadline_iso=cp.deadline_iso,
                metadata=dict(cp.metadata),
            )
            result = self._after_bq_export_succeeded(
                context=context,
                store=store,
                state=state,
                gcs_hook=gcs_hook,
            )
        except TaskDeferred:
            raise
        except Exception:
            self._handle_managed_failure(store, state, gcs_hook)
            raise
        return result

    def _after_bq_export_succeeded(
        self,
        *,
        context: Context,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
    ) -> str:
        self._active_bq_job = None
        post_objects = cmn.snapshot_gcs_objects(
            gcs_hook, state.bucket, state.staging_out
        )
        if not post_objects:
            raise FileNotFoundError(
                f'No objects matched gs://{state.bucket}/{state.staging_out}'
            )
        state.staged_objects = sorted(post_objects)
        state.receipts = {
            key: value
            for key, value in post_objects.items()
            if value is not None
            and not isinstance(value, bool)
            and isinstance(value, (int, str))
        }
        self._save_transfer(store, state, phase='polling', stage='bq_export_done')
        return self._load_staged_to_postgres_and_cleanup(
            context=context, store=store, state=state, gcs_hook=gcs_hook
        )

    def _load_staged_to_postgres_and_cleanup(
        self,
        *,
        context: Context,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
    ) -> str:
        if state.bq_schema:
            self._last_bq_schema = dict(state.bq_schema)
        dst, bkt = state.destination_table, state.bucket
        if not state.staged_objects and state.receipts:
            state.staged_objects = sorted(state.receipts)
        remaining = remaining_timeout(state.deadline_dt)
        if remaining is not None and remaining.total_seconds() <= 0:
            if self.cleanup_temp_files and state.receipts:
                cmn.cleanup_gcs_owned(gcs_hook, bkt, state.receipts, log=self.log)
            self._mark_transfer_failed(store, state)
            raise AirflowTaskTimeout(
                f'BigQuery to Postgres transfer to {dst} timed out.'
            )
        if not state.staged_objects:
            raise FileNotFoundError(
                f'No objects matched gs://{bkt}/{state.staging_out}'
            )
        load_obj: str | list[str] = (
            state.staged_objects[0]
            if len(state.staged_objects) == 1
            else list(state.staged_objects)
        )
        try:
            load_op = GCSToPostgresOperator(
                target_table_name=dst,
                bucket_name=bkt,
                object_name=load_obj,
                emit_asset=False,
                **self._load_kwargs(state.bq_schema),
            )
            load_op.execute(context)
        except Exception:
            if self.cleanup_temp_files and state.receipts:
                cmn.cleanup_gcs_owned(gcs_hook, bkt, state.receipts, log=self.log)
            self._mark_transfer_failed(store, state)
            raise
        self.last_summary = getattr(load_op, 'last_summary', None)
        _stash_summary_fields(state, self.last_summary)
        state.stage = 'pg_load_committed'
        self._save_transfer(store, state, phase='polling', stage='pg_load_committed')
        if self.cleanup_temp_files:
            cmn.cleanup_gcs_owned(gcs_hook, bkt, state.receipts, log=self.log)
        self._save_transfer(store, state, phase='completed', stage='completed')
        self._publish_write_outcome(context, self.last_summary)
        return dst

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
            prior_bq.location if prior_bq is not None else None,
            self.location,
        )
        out = (
            _first_str(
                _extract_str(ds_map, 'staging_out'),
                _extract_str(meta, 'staging_out'),
            )
            or ''
        )
        prefix = _first_str(
            _extract_str(ds_map, 'staging_prefix'),
            _extract_str(meta, 'staging_prefix'),
        ) or _execution_prefix_pattern(out)
        uri = (
            _first_str(
                _extract_str(ds_map, 'staging_uri'),
                _extract_str(meta, 'staging_uri'),
            )
            or ''
        )
        fmt = (
            _first_str(
                _extract_str(ds_map, 'export_format'),
                _extract_str(meta, 'export_format'),
            )
            or self.export_format
        )
        schema = (
            cmn.decode_json_dict(ds_map.get('bq_schema'))
            if ds_map is not None and ds_map.get('bq_schema') is not None
            else {}
        )
        if not schema:
            schema = cmn.decode_json_dict(
                meta.get('bq_schema_json')
            ) or cmn.decode_json_dict(meta.get('bq_schema'))
        receipts = cmn.decode_gcs_receipts(meta.get('receipts_json'))
        staged = cmn.decode_json_list(meta.get('staged_objects_json')) or sorted(
            receipts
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
        gen_default = 0
        if prior_bq is not None:
            gen_default = prior_bq.generation
        elif prior_tr is not None:
            gen_default = prior_tr.generation
        dst = _extract_str(ds_map, 'destination_table') or self.destination_table
        return _ManagedState(
            destination_table=dst,
            bucket=self._require_gcs_bucket(),
            conn_id=self.gcp_conn_id,
            eff_loc=location,
            deadline_dt=deadline_dt,
            deadline_iso=deadline_iso,
            staging_out=out,
            staging_prefix=prefix,
            staging_uri=uri,
            export_format=fmt,
            bq_schema=schema,
            receipts=receipts,
            staged_objects=staged,
            bq_job_id=job_id or None,
            bq_project_id=project_id,
            bq_generation=_extract_int(
                ds_map,
                'generation',
                default=gen_default,
            ),
            bq_fingerprint=_first_str(
                _extract_str(ds_map, 'bq_fingerprint'),
                prior_bq.fingerprint if prior_bq is not None else None,
            ),
            op_fingerprint=_first_str(
                _extract_str(ds_map, 'op_fingerprint'),
                prior_tr.fingerprint if prior_tr is not None else None,
            )
            or '',
            checkpoint_job_id=job_id
            or (prior_tr.job_id if prior_tr is not None else 'pending'),
            stage=_extract_str(meta, 'stage') or 'bq_export_pending',
        )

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
            cmn.cancel_bq_job(
                client,
                state.bq_job_id,
                state.bq_project_id,
                state.eff_loc,
                log=self.log,
            )
        raise AirflowTaskTimeout(
            f'BigQuery {_BQ_EXPORT_OPERATION} job {state.bq_job_id or ""} timed out.'
        )

    def _handle_complete_failure(
        self,
        *,
        store: TaskStateCheckpointStore,
        state: _ManagedState,
        gcs_hook: Any,  # noqa: ANN401
        prior_bq: JobCheckpoint | None,
    ) -> None:
        self._active_bq_job = None
        if state.stage in {'completed', 'pg_load_committed', 'failed'}:
            return
        if self._current_transfer_stage(store, state) in {
            'completed',
            'pg_load_committed',
            'failed',
        }:
            return
        self._cancel_if_active(
            store,
            job_id=state.bq_job_id,
            project_id=state.bq_project_id,
            location=state.eff_loc,
        )
        if self.cleanup_temp_files:
            self._cleanup_partial_staging(gcs_hook, state)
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

    def _wait_complete_export_job(
        self,
        state: _ManagedState,
        client: Any,  # noqa: ANN401
        eff_loc: str | None,
    ) -> None:
        job = client.get_job(
            state.bq_job_id or '',
            project=state.bq_project_id,
            location=eff_loc,
        )
        self._active_bq_job = (state.bq_job_id or '', state.bq_project_id, eff_loc)
        job_state = cmn.classify_bq_job_state(job)
        if job_state == 'active':
            self._check_deadline_and_cancel(state, client)
            cmn.wait_for_bq_job(
                job,
                operation=_BQ_EXPORT_OPERATION,
                job_id=state.bq_job_id or '',
                deadline_dt=state.deadline_dt,
                cancel_on_kill=self.cancel_on_kill,
                client=client,
                project_id=state.bq_project_id,
                location=eff_loc,
                log=self.log,
            )
            return
        cmn.raise_if_bq_job_error(job, _BQ_EXPORT_OPERATION, state.bq_job_id or '')

    def execute_complete(
        self,
        context: Context,
        event: dict[str, Any] | None = None,
        *,
        deferred_state: dict[str, Any] | None = None,
    ) -> str:
        """Finalize a deferred BigQuery export transfer on a fresh worker."""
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
        raw_bq = store.load(_BQ_EXPORT_PHASE_KEY)
        prior_bq = (
            None
            if (raw_bq is not None and ds_bq_fp and raw_bq.fingerprint != ds_bq_fp)
            else raw_bq
        )
        state = self._resolve_deferred_state(prior_tr, prior_bq, event, deferred_state)
        if state.bq_schema:
            self._last_bq_schema = dict(state.bq_schema)
        meta = prior_tr.metadata if prior_tr is not None else {}
        stage = _extract_str(meta, 'stage')
        dst = state.destination_table
        if stage == 'completed':
            self._publish_cached_outcome(context, prior_tr)
            return dst
        gcs_hook = cmn.get_gcs_hook_cls()(gcp_conn_id=self.gcp_conn_id)
        if stage == 'pg_load_committed':
            if self.cleanup_temp_files and state.receipts:
                cmn.cleanup_gcs_owned(
                    gcs_hook, state.bucket, state.receipts, log=self.log
                )
            self._complete_transfer_from_prior(store, prior_tr)
            self._publish_cached_outcome(context, prior_tr)
            return dst
        try:
            if stage == 'bq_export_done' and cmn.verify_gcs_receipts(
                gcs_hook, state.bucket, state.receipts, state.staged_objects
            ):
                return self._load_staged_to_postgres_and_cleanup(
                    context=context, store=store, state=state, gcs_hook=gcs_hook
                )
            self._validate_deferred_event(event, state)
            bq_hook = self._make_bq_hook(state.eff_loc)
            eff_loc = (
                state.eff_loc
                if state.eff_loc is not None
                else getattr(bq_hook, 'location', None)
            )
            state.eff_loc = eff_loc
            client = bq_hook.get_client(location=eff_loc)
            self._wait_complete_export_job(state, client, eff_loc)
            self._save_bq_checkpoint(
                store,
                phase='completed',
                job_id=state.bq_job_id or '',
                fingerprint=state.bq_fingerprint or '',
                project_id=state.bq_project_id,
                location=eff_loc,
                generation=state.bq_generation,
                deadline_iso=state.deadline_iso,
                metadata=dict(prior_bq.metadata) if prior_bq is not None else None,
            )
            return self._after_bq_export_succeeded(
                context=context, store=store, state=state, gcs_hook=gcs_hook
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

    def execute(self, context: Context) -> str:
        """Execute BigQuery-to-PostgreSQL transfer."""
        dst = self.destination_table
        if self._dry_run:
            self.log.info('[DRY RUN] BQ -> %s', dst)
            self._publish_write_outcome(context, None, dry=True)
            return dst
        if self.transfer_mode == 'direct_arrow':
            return self._execute_direct_arrow(context)
        store = TaskStateCheckpointStore(context, durable=self.durable)
        if not self.deferrable and not store.is_active and self.job_timeout_ms is None:
            return self._execute_legacy_sync(context)
        return self._execute_managed(context, store)

    def _execute_direct_arrow(self, context: Context) -> str:
        eff_loc = cmn.resolve_bq_location(self.gcp_conn_id, self.location)
        if self.check_source_exists:
            cmn.run_source_sensor(
                'bigquery',
                context,
                self.task_id,
                self.gcp_conn_id,
                self._get_source_query(),
                self.source_table_check_sql,
                maximum_bytes_billed=self.maximum_bytes_billed,
                location=eff_loc,
            )
        from airsql.transfers._arrow import ArrowTransportConfig  # noqa: PLC0415
        from airsql.transfers._bq_storage_read import (  # noqa: PLC0415
            BigQueryStorageArrowReader,
            BigQueryStorageReadConfig,
        )
        from airsql.transfers._pg_copy import load_arrow_to_postgres  # noqa: PLC0415

        cfg = BigQueryStorageReadConfig(
            selected_fields=self.selected_fields,
            row_restriction=self.where,
            snapshot_time=self.snapshot_time,
            max_stream_count=self.max_stream_count,
            arrow_compression=self.arrow_compression,
            max_queue_batches=self.max_queue_batches,
            max_queue_bytes=self.max_queue_bytes,
            maximum_bytes_billed=self.maximum_bytes_billed,
            location=eff_loc,
            job_timeout_ms=self.job_timeout_ms,
            allow_query_fallback=self.allow_query_fallback,
        )
        reader = BigQueryStorageArrowReader(
            self._make_bq_hook(eff_loc),
            table=None if self.sql else self.source_table,
            sql=self.sql,
            config=cfg,
            log=self.log,
        )
        self._active_arrow_reader = reader
        try:
            reader.open()
            bq_schema = reader.bq_schema
            if bq_schema:
                self._last_bq_schema = dict(bq_schema)
            strategy = _build_load_strategy(self, bq_schema)
            table_creation = _build_table_creation(self, bq_schema)
            stream_cfg = ArrowTransportConfig(
                max_queue_batches=self.max_queue_batches,
                max_queue_bytes=self.max_queue_bytes,
            )
            self.last_summary = load_arrow_to_postgres(
                self.postgres_conn_id,
                self.destination_table,
                reader,
                strategy,
                table_creation,
                schema=reader.schema,
                source_schema=bq_schema,
                copy_format=self.copy_format,
                parallel_copy_workers=self.parallel_copy_workers,
                grant_table_privileges=self.grant_table_privileges,
                lock_timeout=self.lock_timeout,
                statement_timeout=self.statement_timeout,
                log=self.log,
                schema_contract=self.schema_contract,
                stream_config=stream_cfg,
            )
        finally:
            self._active_arrow_reader = None
            reader.close()
        self._publish_write_outcome(context, self.last_summary)
        return self.destination_table

    def _execute_legacy_sync(self, context: Context) -> str:
        dst, bkt, cid = (
            self.destination_table,
            self._require_gcs_bucket(),
            self.gcp_conn_id,
        )
        eff_loc = cmn.resolve_bq_location(cid, self.location)
        if self.check_source_exists:
            cmn.run_source_sensor(
                'bigquery',
                context,
                self.task_id,
                cid,
                self._get_source_query(),
                self.source_table_check_sql,
                maximum_bytes_billed=self.maximum_bytes_billed,
                location=eff_loc,
            )
        bq_schema, fmt, _, out = self._prep_export(context, location=eff_loc)
        fmt_tok = (
            _EXPORT_SQL_FMT[fmt] if (self.sql or self.where) else _EXTRACT_FMT[fmt]
        )
        uri = _validate_export_options(bkt, out, fmt_tok)
        gcs_hook = cmn.get_gcs_hook_cls()(gcp_conn_id=cid)
        prefix_pat = _execution_prefix_pattern(out)
        pre_existing = cmn.snapshot_gcs_objects(gcs_hook, bkt, prefix_pat)
        if pre_existing:
            raise ValueError(
                f'GCS staging path gs://{bkt}/{out} already contains existing objects: '
                f'{sorted(pre_existing)[:5]}'
            )
        owned: dict[str, object] = {}
        try:
            self._extract_to_gcs(context, fmt, uri, location=eff_loc)
            listed_prefix = cmn.snapshot_gcs_objects(gcs_hook, bkt, prefix_pat)
            if pre_existing or any(name in pre_existing for name in listed_prefix):
                raise ValueError(
                    f'GCS staging path gs://{bkt}/{out} has colliding pre-existing objects'
                )
            post_objects = cmn.snapshot_gcs_objects(gcs_hook, bkt, out)
            owned = cmn.owned_gcs_objects(pre_existing, post_objects)
            load_obj = self._select_load_object(bkt, out, pre_existing, owned)
            lk = self._load_kwargs(bq_schema)
            load_op = GCSToPostgresOperator(
                target_table_name=dst,
                bucket_name=bkt,
                object_name=load_obj,
                emit_asset=False,
                **lk,
            )
            load_op.execute(context)
            self.last_summary = getattr(load_op, 'last_summary', None)
        finally:
            if self.cleanup_temp_files:
                if not owned:
                    post_objects = cmn.snapshot_gcs_objects(gcs_hook, bkt, prefix_pat)
                    owned = cmn.owned_gcs_objects(pre_existing, post_objects)
                cmn.cleanup_gcs_owned(
                    gcs_hook,
                    bkt,
                    {name: gen for name, gen in owned.items() if gen is not None},
                    log=self.log,
                )
        self._publish_write_outcome(context, self.last_summary)
        return dst
