"""BigQuery Storage Read API Arrow reader with bounded streaming backpressure."""

from __future__ import annotations

import contextlib
import importlib
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from airsql._extras import optional_exception_types, require_module
from airsql.transfers import _common as cmn

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence
    from types import ModuleType

    import pyarrow as pa
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

__all__ = [
    'BigQueryReadSessionInfo',
    'BigQueryStorageArrowReader',
    'BigQueryStoragePermissionError',
    'BigQueryStorageReadConfig',
    'BigQueryStorageReadError',
    'BigQueryStorageUnsupportedTableError',
]

_logger = logging.getLogger(__name__)

_ARROW_COMPRESSION_VALUES = frozenset({'uncompressed', 'lz4', 'zstd'})
_QUERY_READ_MODE_VALUES = frozenset({'read_session', 'to_arrow_iterable'})
_EXTENSION_NAME_KEY = b'ARROW:extension:name'
_EXTENSION_BQ_TYPES: dict[str, str] = {
    'google:sqlType:json': 'JSON',
    'google:sqlType:geography': 'GEOGRAPHY',
    'google:sqlType:datetime': 'DATETIME',
}
_PERMISSION_TOKENS = ('readsession', 'createreadsession', 'readrows')
_UNSUPPORTED_TABLE_TOKENS = (
    'view',
    'materialized',
    'external',
    'biglake',
    'wildcard',
    'unsupported',
    'not supported',
    'cannot read',
    'cannot be read',
    'not a table',
    'table type',
    'only native',
    'direct read',
    'read api does not support',
)
_STRONG_UNSUPPORTED_PHRASES = (
    'materialized view',
    'external table',
    'biglake',
    'wildcard table',
    'is a view',
    'views are not supported',
    'unsupported table type',
)
_PERMISSION_EXTRA_TOKENS = ('permission', 'access denied', '403')


class BigQueryStorageReadError(RuntimeError):
    """Base error raised when BigQuery Storage Arrow reads fail."""


class BigQueryStoragePermissionError(BigQueryStorageReadError):
    """Raised when the caller lacks BigQuery Storage Read API permissions."""


class BigQueryStorageUnsupportedTableError(BigQueryStorageReadError):
    """Raised when a table cannot be read directly via the Storage Read API."""


def _validate_int(
    name: str, value: object, *, minimum: int, allow_none: bool = False
) -> None:
    if value is None and allow_none:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        op = '> 0' if minimum == 1 else f'>= {minimum}'
        raise ValueError(f'{name} must be an integer {op}, got {value!r}')


def _validate_choice(name: str, value: str, allowed: frozenset[str]) -> None:
    if value not in allowed:
        choices = ', '.join(sorted(allowed))
        raise ValueError(f'{name} must be one of {{{choices}}}, got {value!r}')


@dataclass(frozen=True, slots=True, kw_only=True)
class BigQueryStorageReadConfig:
    """Configuration for reading BigQuery tables or queries as Arrow batches."""

    selected_fields: tuple[str, ...] = ()
    row_restriction: str | None = None
    snapshot_time: datetime | None = None
    max_stream_count: int = 0
    max_workers: int | None = None
    arrow_compression: Literal['uncompressed', 'lz4', 'zstd'] = 'lz4'
    max_queue_batches: int = 8
    max_queue_bytes: int = 64 * 1024 * 1024
    maximum_bytes_billed: int | None = None
    location: str | None = None
    job_timeout_ms: int | None = None
    allow_query_fallback: bool = True
    query_read_mode: Literal['read_session', 'to_arrow_iterable'] = 'read_session'
    project_id: str | None = None

    def __post_init__(self) -> None:
        _validate_int('max_stream_count', self.max_stream_count, minimum=0)
        _validate_int('max_workers', self.max_workers, minimum=1, allow_none=True)
        _validate_int('max_queue_batches', self.max_queue_batches, minimum=1)
        _validate_int('max_queue_bytes', self.max_queue_bytes, minimum=1)
        _validate_int(
            'maximum_bytes_billed',
            self.maximum_bytes_billed,
            minimum=1,
            allow_none=True,
        )
        _validate_int('job_timeout_ms', self.job_timeout_ms, minimum=1, allow_none=True)
        _validate_choice(
            'arrow_compression', self.arrow_compression, _ARROW_COMPRESSION_VALUES
        )
        _validate_choice(
            'query_read_mode', self.query_read_mode, _QUERY_READ_MODE_VALUES
        )
        if self.snapshot_time is not None and (
            self.snapshot_time.tzinfo is None or self.snapshot_time.utcoffset() is None
        ):
            raise ValueError('snapshot_time must be timezone-aware')


@dataclass(frozen=True, slots=True, kw_only=True)
class BigQueryReadSessionInfo:
    """Metadata captured when a BigQuery Storage Read session is opened."""

    session_name: str
    stream_count: int
    estimated_row_count: int | None = None
    estimated_total_bytes_scanned: int | None = None
    estimated_total_physical_file_size: int | None = None
    source_mode: Literal['direct_storage_read', 'query_temp_table'] = (
        'direct_storage_read'
    )
    destination_table: str | None = None
    query_job_id: str | None = None


def _pa_mod() -> ModuleType:
    return require_module(
        'pyarrow',
        extra='dataframe',
        package='pyarrow',
        feature='BigQuery Storage Arrow reads',
    )


def _bqs_mod() -> ModuleType:
    return require_module(
        'google.cloud.bigquery_storage',
        extra='bigquery',
        package='google-cloud-bigquery-storage',
        feature='BigQuery Storage Arrow reads',
    )


def _bq_mod() -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature='BigQuery Storage Arrow reads',
    )


def _timestamp_pb2_mod() -> ModuleType:
    return require_module(
        'google.protobuf.timestamp_pb2',
        extra='bigquery',
        package='protobuf',
        feature='BigQuery Storage Arrow reads',
    )


def _create_batch_queue(
    *, max_batches: int, max_bytes: int, producer_count: int
) -> Any:  # noqa: ANN401
    arrow_mod = importlib.import_module('airsql.transfers._arrow')
    return arrow_mod.BoundedArrowBatchQueue(
        max_batches=max_batches,
        max_bytes=max_bytes,
        producer_count=producer_count,
    )


def _optional_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _non_empty_bytes(value: object) -> bytes | bytearray | memoryview | None:
    if isinstance(value, (bytes, bytearray, memoryview)) and len(value) > 0:
        return value
    return None


def _decode_ipc_schema(pa: ModuleType, serialized_schema: object) -> pa.Schema | None:
    raw = _non_empty_bytes(serialized_schema)
    if raw is None:
        return None
    return pa.ipc.read_schema(pa.py_buffer(raw))


def _decode_ipc_batch(
    pa: ModuleType, serialized_batch: object, schema: pa.Schema
) -> pa.RecordBatch | None:
    raw = _non_empty_bytes(serialized_batch)
    if raw is None:
        return None
    return pa.ipc.read_record_batch(pa.py_buffer(raw), schema)


def _is_permission_error(exc: BaseException) -> bool:
    if isinstance(
        exc,
        optional_exception_types(('google.api_core.exceptions', 'PermissionDenied')),
    ):
        return True
    msg = str(exc).lower()
    if 'bigquery.readsessions' in msg:
        return True
    return any(tok in msg for tok in _PERMISSION_EXTRA_TOKENS) and any(
        tok in msg for tok in _PERMISSION_TOKENS
    )


def _is_unsupported_table_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    if any(phrase in msg for phrase in _STRONG_UNSUPPORTED_PHRASES):
        return True
    api_types = optional_exception_types(
        ('google.api_core.exceptions', 'InvalidArgument'),
        ('google.api_core.exceptions', 'FailedPrecondition'),
        ('google.api_core.exceptions', 'Unimplemented'),
    )
    return isinstance(exc, api_types) and any(
        tok in msg for tok in _UNSUPPORTED_TABLE_TOKENS
    )


def _permission_error(
    target: str, project_id: str, exc: BaseException
) -> BigQueryStoragePermissionError:
    return BigQueryStoragePermissionError(
        f'Permission denied reading {target} via BigQuery Storage Read API. '
        f'Grant bigquery.readSessionUser (roles/bigquery.readSessionUser) on '
        f'project {project_id!r} and ensure table read access. Original error: {exc}'
    )


def _unsupported_table_error(
    table: str, exc: BaseException
) -> BigQueryStorageUnsupportedTableError:
    return BigQueryStorageUnsupportedTableError(
        f'Table {table!r} cannot be read directly via BigQuery Storage Read API '
        f'(views, materialized views, external/BigLake, or wildcard tables are '
        f'unsupported). Use sql=... or set allow_query_fallback=True to read via '
        f'a BigQuery query job. Original error: {exc}'
    )


def _cleanup_errors() -> tuple[type[BaseException], ...]:
    return (
        OSError,
        RuntimeError,
        *optional_exception_types(
            ('google.api_core.exceptions', 'GoogleAPICallError'),
            ('google.cloud.exceptions', 'GoogleCloudError'),
            ('grpc', 'RpcError'),
        ),
    )


def _close_client_transport(client: object, log: cmn.LoggerLike) -> None:
    close_fn = getattr(getattr(client, 'transport', None), 'close', None)
    if not callable(close_fn):
        return
    try:
        close_fn()
    except _cleanup_errors() as exc:
        log.warning(
            'Failed to close BigQuery Storage Read client transport: %s',
            exc,
        )


def _safe_cancel_stream(stream_handle: object, log: cmn.LoggerLike) -> None:
    cancel_fn = getattr(stream_handle, 'cancel', None)
    if not callable(cancel_fn):
        return
    try:
        cancel_fn()
    except _cleanup_errors() as exc:
        log.warning('Failed to cancel BigQuery Storage Read stream: %s', exc)


def _extension_bq_type(metadata: Mapping[bytes, bytes] | None) -> str | None:
    if not metadata:
        return None
    raw = metadata.get(_EXTENSION_NAME_KEY)
    if raw is None:
        return None
    ext_name = raw.decode('utf-8', errors='ignore') if isinstance(raw, bytes) else raw
    return _EXTENSION_BQ_TYPES.get(ext_name)


def _arrow_type_to_bq_type(pa: ModuleType, arrow_type: Any) -> str:  # noqa: ANN401
    types = pa.types
    for predicate, bq_type in _arrow_type_predicates(types):
        if predicate(arrow_type):
            return bq_type
    if types.is_timestamp(arrow_type):
        return 'TIMESTAMP' if getattr(arrow_type, 'tz', None) else 'DATETIME'
    if (
        types.is_binary(arrow_type)
        or types.is_large_binary(arrow_type)
        or types.is_fixed_size_binary(arrow_type)
    ):
        return 'BYTES'
    if (
        types.is_list(arrow_type)
        or types.is_large_list(arrow_type)
        or types.is_fixed_size_list(arrow_type)
    ):
        value_type = getattr(arrow_type, 'value_type', None)
        inner = (
            _arrow_type_to_bq_type(pa, value_type)
            if value_type is not None
            else 'STRING'
        )
        return f'ARRAY<{inner}>'
    return 'STRING'


def _arrow_type_predicates(types: Any) -> tuple[tuple[Any, str], ...]:  # noqa: ANN401
    return (
        (types.is_decimal128, 'NUMERIC'),
        (types.is_decimal256, 'BIGNUMERIC'),
        (types.is_date, 'DATE'),
        (types.is_time, 'TIME'),
        (types.is_struct, 'STRUCT'),
        (types.is_boolean, 'BOOL'),
        (types.is_integer, 'INT64'),
        (types.is_floating, 'FLOAT64'),
    )


def _bq_field_type_label(field: Any) -> str:  # noqa: ANN401
    field_type = str(field.field_type).upper()
    mode = str(getattr(field, 'mode', '') or '').upper()
    if mode == 'REPEATED' and not field_type.startswith('ARRAY<'):
        return f'ARRAY<{field_type}>'
    return field_type


def _build_bq_schema_map(
    pa: ModuleType,
    arrow_schema: pa.Schema | None,
    bq_fields: Sequence[Any] = (),
) -> dict[str, str]:
    smap = {
        field.name: _bq_field_type_label(field)
        for field in bq_fields
        if getattr(field, 'name', None) and getattr(field, 'field_type', None)
    }
    if arrow_schema is None:
        return smap
    for field in arrow_schema:
        if field.name in smap:
            continue
        ext_type = _extension_bq_type(field.metadata)
        smap[field.name] = ext_type or _arrow_type_to_bq_type(pa, field.type)
    return smap


def _build_compression_codec(bqs: ModuleType, name: str) -> Any:  # noqa: ANN401
    codec = bqs.types.ArrowSerializationOptions.CompressionCodec
    mapping = {
        'uncompressed': codec.COMPRESSION_UNSPECIFIED,
        'lz4': codec.LZ4_FRAME,
        'zstd': codec.ZSTD,
    }
    return mapping[name]


def _build_read_session_request(
    bqs: ModuleType,
    *,
    table_resource: str,
    selected_fields: Sequence[str],
    row_restriction: str | None,
    arrow_compression: str,
    snapshot_time: datetime | None,
) -> Any:  # noqa: ANN401
    arrow_opts = bqs.types.ArrowSerializationOptions(
        buffer_compression=_build_compression_codec(bqs, arrow_compression)
    )
    read_opts_kwargs: dict[str, Any] = {'arrow_serialization_options': arrow_opts}
    if selected_fields:
        read_opts_kwargs['selected_fields'] = list(selected_fields)
    if row_restriction:
        read_opts_kwargs['row_restriction'] = row_restriction

    session_kwargs: dict[str, Any] = {
        'table': table_resource,
        'data_format': bqs.types.DataFormat.ARROW,
        'read_options': bqs.types.ReadSession.TableReadOptions(**read_opts_kwargs),
    }
    if snapshot_time is not None:
        ts_mod = _timestamp_pb2_mod()
        ts = ts_mod.Timestamp()
        ts.FromDatetime(snapshot_time.astimezone(UTC))
        session_kwargs['table_modifiers'] = bqs.types.ReadSession.TableModifiers(
            snapshot_time=ts
        )
    return bqs.types.ReadSession(**session_kwargs)


def _extract_destination_parts(
    destination: Any,  # noqa: ANN401
    default_project: str | None,
) -> tuple[str, str, str]:
    if isinstance(destination, str):
        if not default_project:
            parts = destination.split('.')
            if len(parts) == 3:  # noqa: PLR2004
                return (parts[0], parts[1], parts[2])
            raise BigQueryStorageReadError(
                f'Cannot resolve destination table {destination!r} without a project_id'
            )
        return cmn.split_bq_table(destination, default_project)
    project = getattr(destination, 'project', None) or default_project
    dataset_id = getattr(destination, 'dataset_id', None)
    table_id = getattr(destination, 'table_id', None)
    if not (project and dataset_id and table_id):
        raise BigQueryStorageReadError(
            f'Query job destination {destination!r} lacks project, dataset_id, or table_id'
        )
    return (str(project), str(dataset_id), str(table_id))


def _build_fallback_sql(
    table: str, selected_fields: Sequence[str], row_restriction: str | None
) -> str:
    if '`' in table:
        raise ValueError(f'Invalid BigQuery table identifier: {table!r}')
    for col in selected_fields:
        if '`' in col:
            raise ValueError(f'Invalid BigQuery column identifier: {col!r}')
    cols = ', '.join(f'`{col}`' for col in selected_fields) if selected_fields else '*'
    sql_query = f'SELECT {cols} FROM `{table}`'  # noqa: S608
    return f'{sql_query} WHERE {row_restriction}' if row_restriction else sql_query


def _session_info_from_session(
    session: Any,  # noqa: ANN401
    *,
    source_mode: Literal['direct_storage_read', 'query_temp_table'],
    destination_table: str | None = None,
    query_job_id: str | None = None,
) -> BigQueryReadSessionInfo:
    streams = list(getattr(session, 'streams', None) or ())
    name = getattr(session, 'name', '')
    return BigQueryReadSessionInfo(
        session_name=str(name) if name is not None else '',
        stream_count=len(streams),
        estimated_row_count=_optional_int(
            getattr(session, 'estimated_row_count', None)
        ),
        estimated_total_bytes_scanned=_optional_int(
            getattr(session, 'estimated_total_bytes_scanned', None)
        ),
        estimated_total_physical_file_size=_optional_int(
            getattr(session, 'estimated_total_physical_file_size', None)
        ),
        source_mode=source_mode,
        destination_table=destination_table,
        query_job_id=query_job_id,
    )


class BigQueryStorageArrowReader:
    """Stream BigQuery table or query results as Arrow RecordBatches."""

    def __init__(
        self,
        bq_hook: BigQueryHook | str,
        *,
        table: str | None = None,
        sql: str | None = None,
        config: BigQueryStorageReadConfig | None = None,
        read_client: Any | None = None,  # noqa: ANN401
        log: cmn.LoggerLike | None = None,
    ) -> None:
        cfg = config or BigQueryStorageReadConfig()
        if bool(table) == bool(sql):
            raise ValueError('Exactly one of table or sql must be provided')
        if cfg.snapshot_time is not None and sql is not None:
            raise ValueError('snapshot_time cannot be used with sql')

        self._bq_conn_id = bq_hook if isinstance(bq_hook, str) else None
        self._hook: Any | None = None if isinstance(bq_hook, str) else bq_hook
        self._table = table
        self._sql = sql
        self._config = cfg
        self._read_client = read_client
        self._owns_read_client = False
        self._log: cmn.LoggerLike = log or _logger

        self._lock = threading.Lock()
        self._cancel_event = threading.Event()
        self._opened = False
        self._closed = False
        self._arrow_schema: pa.Schema | None = None
        self._has_session_schema = False
        self._bq_fields: tuple[Any, ...] = ()
        self._bq_schema: dict[str, str] = {}
        self._session: Any | None = None
        self._session_info: BigQueryReadSessionInfo | None = None
        self._row_iter: Any | None = None
        self._parent_project: str = ''
        self._target_label: str = table or 'query result'
        self._query_job: Any | None = None
        self._query_job_id: str | None = None
        self._query_client: Any | None = None
        self._query_project_id: str | None = None
        self._query_location: str | None = None
        self._active_streams: list[Any] = []
        self._active_queue: Any | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._producer_thread: threading.Thread | None = None

    @property
    def schema(self) -> pa.Schema | None:
        """Return the Arrow schema once discovered."""
        with self._lock:
            return self._arrow_schema

    @property
    def bq_schema(self) -> dict[str, str]:
        """Return the resolved BigQuery column type mapping."""
        with self._lock:
            return dict(self._bq_schema)

    @property
    def session_info(self) -> BigQueryReadSessionInfo | None:
        """Return metadata about the active read session."""
        return self._session_info

    def __enter__(self) -> BigQueryStorageArrowReader:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _ensure_hook(self) -> Any:  # noqa: ANN401
        if self._hook is None:
            kwargs: dict[str, Any] = {
                'gcp_conn_id': self._bq_conn_id,
                'use_legacy_sql': False,
            }
            if self._config.location is not None:
                kwargs['location'] = self._config.location
            self._hook = cmn.get_bigquery_hook_cls()(**kwargs)
        return self._hook

    def _ensure_read_client(self) -> Any:  # noqa: ANN401
        with self._lock:
            if self._closed:
                raise BigQueryStorageReadError('BigQueryStorageArrowReader is closed')
            if self._read_client is not None:
                return self._read_client
        hook = self._ensure_hook()
        bqs = _bqs_mod()
        kwargs: dict[str, Any] = {}
        get_creds = getattr(hook, 'get_credentials', None)
        if callable(get_creds) and (creds := get_creds()) is not None:
            kwargs['credentials'] = creds
        get_opts = getattr(hook, 'get_client_options', None)
        if callable(get_opts) and (opts := get_opts()) is not None:
            kwargs['client_options'] = opts
        client = bqs.BigQueryReadClient(**kwargs)
        with self._lock:
            if self._closed:
                close_later = True
            elif self._read_client is not None:
                close_later = False
                existing = self._read_client
            else:
                self._read_client = client
                self._owns_read_client = True
                return client
        if close_later:
            _close_client_transport(client, self._log)
            raise BigQueryStorageReadError('BigQueryStorageArrowReader is closed')
        _close_client_transport(client, self._log)
        return existing

    def _resolve_project_id(self, fallback: str | None = None) -> str:
        if self._config.project_id:
            return self._config.project_id
        hook = self._ensure_hook()
        hook_project = getattr(hook, 'project_id', None)
        if isinstance(hook_project, str) and hook_project:
            return hook_project
        if fallback:
            return fallback
        raise BigQueryStorageReadError(
            'Could not determine GCP project_id for BigQuery Storage Read API'
        )

    def _resolve_location(self) -> str | None:
        if self._config.location is not None:
            return self._config.location
        hook = self._ensure_hook()
        hook_loc = getattr(hook, 'location', None)
        if isinstance(hook_loc, str) and hook_loc:
            return hook_loc
        if self._bq_conn_id is not None:
            return cmn.resolve_bq_location(self._bq_conn_id)
        return None

    def _raise_if_cancelled(self) -> None:
        if self._cancel_event.is_set():
            raise BigQueryStorageReadError('BigQuery Storage Read cancelled')

    def open(self) -> pa.Schema:
        """Open the read session (or run the SQL query) and return the Arrow schema."""
        with self._lock:
            if self._closed:
                raise BigQueryStorageReadError('BigQueryStorageArrowReader is closed')
            already_open = self._opened
            current_schema = self._arrow_schema
        self._raise_if_cancelled()
        if already_open:
            return current_schema or _pa_mod().schema([])
        pa = _pa_mod()
        if self._table is not None:
            schema = self._open_table(self._table, pa)
        else:
            schema = self._open_query(self._sql or '', pa)
        with self._lock:
            self._opened = True
        return schema

    def _open_table(self, table: str, pa: ModuleType) -> pa.Schema:
        self._raise_if_cancelled()
        bqs = _bqs_mod()
        parts = table.split('.')
        default_proj = (
            parts[0] if len(parts) == 3 else self._resolve_project_id()  # noqa: PLR2004
        )
        tbl_proj, dataset, tbl_name = cmn.split_bq_table(table, default_proj)
        parent_project = self._resolve_project_id(fallback=tbl_proj)
        self._parent_project = parent_project
        self._target_label = f'{tbl_proj}.{dataset}.{tbl_name}'
        resource = f'projects/{tbl_proj}/datasets/{dataset}/tables/{tbl_name}'
        request = _build_read_session_request(
            bqs,
            table_resource=resource,
            selected_fields=self._config.selected_fields,
            row_restriction=self._config.row_restriction,
            arrow_compression=self._config.arrow_compression,
            snapshot_time=self._config.snapshot_time,
        )
        try:
            session = self._ensure_read_client().create_read_session(
                parent=f'projects/{parent_project}',
                read_session=request,
                max_stream_count=self._config.max_stream_count,
            )
        except Exception as exc:
            if _is_permission_error(exc):
                raise _permission_error(
                    self._target_label, parent_project, exc
                ) from exc
            if _is_unsupported_table_error(exc):
                if (
                    self._config.allow_query_fallback
                    and self._config.snapshot_time is None
                ):
                    self._log.info(
                        'Falling back to BigQuery query job for %s: %s',
                        self._target_label,
                        exc,
                    )
                    fallback_sql = _build_fallback_sql(
                        table,
                        self._config.selected_fields,
                        self._config.row_restriction,
                    )
                    return self._open_query(fallback_sql, pa)
                raise _unsupported_table_error(self._target_label, exc) from exc
            raise
        return self._bind_session(pa, session, source_mode='direct_storage_read')

    def _cancel_query_job_safely(
        self,
        query_client: Any,  # noqa: ANN401
        query_job_id: str,
        query_project: str | None,
        query_location: str | None,
    ) -> None:
        try:
            cmn.cancel_bq_job(
                query_client,
                query_job_id,
                query_project,
                query_location,
                log=self._log,
            )
        except _cleanup_errors() as exc:
            self._log.warning(
                'Failed to cancel BigQuery query job %s: %s', query_job_id, exc
            )

    def _open_query(self, sql_query: str, pa: ModuleType) -> pa.Schema:
        self._raise_if_cancelled()
        hook = self._ensure_hook()
        bq = _bq_mod()
        parent_project = self._resolve_project_id()
        location = self._resolve_location()
        self._parent_project = parent_project
        bq_client = hook.get_client(project_id=parent_project, location=location)
        cfg_kwargs: dict[str, Any] = {'use_legacy_sql': False}
        if self._config.maximum_bytes_billed is not None:
            cfg_kwargs['maximum_bytes_billed'] = self._config.maximum_bytes_billed
        if self._config.job_timeout_ms is not None:
            cfg_kwargs['job_timeout_ms'] = self._config.job_timeout_ms
        job = bq_client.query(
            sql_query,
            job_config=bq.QueryJobConfig(**cfg_kwargs),
            location=location,
        )
        job_id = cmn.extract_bq_job_id(job, None)
        job_project = getattr(job, 'project', None) or parent_project
        job_location = getattr(job, 'location', None) or location
        with self._lock:
            cancelled_during_submit = self._cancel_event.is_set()
            if not cancelled_during_submit:
                self._query_job = job
                self._query_job_id = job_id or None
                self._query_client = bq_client
                self._query_project_id = job_project
                self._query_location = job_location
        if cancelled_during_submit:
            if job_id:
                self._cancel_query_job_safely(
                    bq_client, job_id, job_project, job_location
                )
            raise BigQueryStorageReadError('BigQuery Storage Read cancelled')
        timeout_s = (
            self._config.job_timeout_ms / 1000.0
            if self._config.job_timeout_ms is not None
            else None
        )
        try:
            row_iter = job.result(timeout=timeout_s)
        finally:
            with self._lock:
                self._query_job = None
        bq_fields = tuple(
            getattr(row_iter, 'schema', None) or getattr(job, 'schema', None) or ()
        )
        self._bq_fields = bq_fields
        destination = getattr(job, 'destination', None)
        if self._config.query_read_mode == 'to_arrow_iterable':
            return self._bind_row_iterator(
                pa, row_iter, bq_fields, destination, job_id or None
            )
        return self._open_query_destination_session(
            pa, destination, parent_project, bq_fields, job_id or None
        )

    def _bind_row_iterator(
        self,
        pa: ModuleType,
        row_iter: Any,  # noqa: ANN401
        bq_fields: Sequence[Any],
        destination: Any,  # noqa: ANN401
        job_id: str | None,
    ) -> pa.Schema:
        dest_str = None
        if destination is not None:
            dp, dd, dt = _extract_destination_parts(destination, self._parent_project)
            dest_str = f'{dp}.{dd}.{dt}'
        self._row_iter = row_iter
        self._target_label = dest_str or 'query result'
        with self._lock:
            self._bq_schema = _build_bq_schema_map(pa, None, bq_fields)
        self._session_info = BigQueryReadSessionInfo(
            session_name='',
            stream_count=self._config.max_stream_count,
            estimated_row_count=_optional_int(getattr(row_iter, 'total_rows', None)),
            source_mode='query_temp_table',
            destination_table=dest_str,
            query_job_id=job_id,
        )
        return pa.schema([])

    def _open_query_destination_session(
        self,
        pa: ModuleType,
        destination: Any,  # noqa: ANN401
        parent_project: str,
        bq_fields: Sequence[Any],
        job_id: str | None,
    ) -> pa.Schema:
        if destination is None:
            raise BigQueryStorageReadError(
                'BigQuery query job did not expose a destination table for Storage Read'
            )
        bqs = _bqs_mod()
        dp, dd, dt = _extract_destination_parts(destination, parent_project)
        dest_str = f'{dp}.{dd}.{dt}'
        self._target_label = dest_str
        request = _build_read_session_request(
            bqs,
            table_resource=f'projects/{dp}/datasets/{dd}/tables/{dt}',
            selected_fields=(),
            row_restriction=None,
            arrow_compression=self._config.arrow_compression,
            snapshot_time=None,
        )
        try:
            session = self._ensure_read_client().create_read_session(
                parent=f'projects/{parent_project}',
                read_session=request,
                max_stream_count=self._config.max_stream_count,
            )
        except Exception as exc:
            if _is_permission_error(exc):
                raise _permission_error(dest_str, parent_project, exc) from exc
            raise
        return self._bind_session(
            pa,
            session,
            source_mode='query_temp_table',
            destination_table=dest_str,
            query_job_id=job_id,
            bq_fields=bq_fields,
        )

    def _bind_session(
        self,
        pa: ModuleType,
        session: Any,  # noqa: ANN401
        *,
        source_mode: Literal['direct_storage_read', 'query_temp_table'],
        destination_table: str | None = None,
        query_job_id: str | None = None,
        bq_fields: Sequence[Any] = (),
    ) -> pa.Schema:
        raw_schema = getattr(
            getattr(session, 'arrow_schema', None), 'serialized_schema', None
        )
        decoded = _decode_ipc_schema(pa, raw_schema)
        self._session = session
        self._session_info = _session_info_from_session(
            session,
            source_mode=source_mode,
            destination_table=destination_table,
            query_job_id=query_job_id,
        )
        with self._lock:
            self._arrow_schema = decoded
            self._has_session_schema = decoded is not None
            self._bq_schema = _build_bq_schema_map(pa, decoded, bq_fields)
        return decoded if decoded is not None else pa.schema([])

    def _record_schema_if_missing(self, pa: ModuleType, schema: pa.Schema) -> None:
        with self._lock:
            if self._arrow_schema is None:
                self._arrow_schema = schema
                self._bq_schema = _build_bq_schema_map(pa, schema, self._bq_fields)

    def iter_batches(self) -> Iterator[pa.RecordBatch]:
        """Yield Arrow RecordBatches using a bounded queue for backpressure."""
        self.open()
        if self._closed:
            raise BigQueryStorageReadError('BigQueryStorageArrowReader is closed')
        pa = _pa_mod()
        if self._row_iter is not None:
            yield from self._iter_via_to_arrow_iterable(pa, self._row_iter)
            return
        yield from self._iter_via_read_session(pa)

    def _iter_via_to_arrow_iterable(
        self,
        pa: ModuleType,
        row_iter: Any,  # noqa: ANN401
    ) -> Iterator[pa.RecordBatch]:
        queue = _create_batch_queue(
            max_batches=self._config.max_queue_batches,
            max_bytes=self._config.max_queue_bytes,
            producer_count=1,
        )
        with self._lock:
            self._active_queue = queue
        thread = threading.Thread(
            target=self._run_to_arrow_iterable,
            args=(row_iter, queue, pa),
            name='airsql-bqs-arrow-iterable',
            daemon=True,
        )
        with self._lock:
            self._producer_thread = thread
        thread.start()
        completed = False
        try:
            yield from queue.iter_batches()
            self._raise_if_cancelled()
            completed = True
        finally:
            if not completed:
                self._stop_streams_and_jobs(cancel_error=None)
            thread.join(timeout=5.0)
            with self._lock:
                if self._producer_thread is thread and not thread.is_alive():
                    self._producer_thread = None
                if self._active_queue is queue:
                    self._active_queue = None

    def _run_to_arrow_iterable(
        self,
        row_iter: Any,  # noqa: ANN401
        queue: Any,  # noqa: ANN401
        pa: ModuleType,
    ) -> None:
        err: BaseException | None = None
        try:
            read_client = self._ensure_read_client()
            max_streams = self._config.max_stream_count or None
            iterable = row_iter.to_arrow_iterable(
                bqstorage_client=read_client, max_stream_count=max_streams
            )
            for batch in iterable:
                if self._cancel_event.is_set():
                    break
                self._record_schema_if_missing(pa, batch.schema)
                if batch.num_rows == 0:
                    continue
                if not queue.put(batch):
                    break
        except Exception as exc:  # noqa: BLE001
            if not self._cancel_event.is_set():
                err = (
                    _permission_error(self._target_label, self._parent_project, exc)
                    if _is_permission_error(exc)
                    else exc
                )
        finally:
            queue.finish_producer(err)

    def _iter_via_read_session(self, pa: ModuleType) -> Iterator[pa.RecordBatch]:
        streams = list(getattr(self._session, 'streams', None) or ())
        if not streams:
            return
        max_workers = min(len(streams), self._config.max_workers or len(streams))
        queue = _create_batch_queue(
            max_batches=self._config.max_queue_batches,
            max_bytes=self._config.max_queue_bytes,
            producer_count=len(streams),
        )
        executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix='airsql-bqs-read'
        )
        with self._lock:
            self._active_queue = queue
            self._executor = executor
        completed = False
        try:
            for stream in streams:
                executor.submit(self._consume_stream, stream, queue, pa)
            yield from queue.iter_batches()
            self._raise_if_cancelled()
            completed = True
        finally:
            if not completed:
                self._stop_streams_and_jobs(cancel_error=None)
            executor.shutdown(wait=True, cancel_futures=not completed)
            with self._lock:
                if self._executor is executor:
                    self._executor = None
                if self._active_queue is queue:
                    self._active_queue = None

    def _register_stream(self, stream_handle: Any) -> bool:  # noqa: ANN401
        with self._lock:
            if self._cancel_event.is_set():
                return False
            self._active_streams.append(stream_handle)
            return True

    def _unregister_stream(self, stream_handle: Any) -> None:  # noqa: ANN401
        with self._lock, contextlib.suppress(ValueError):
            self._active_streams.remove(stream_handle)

    def _decode_response(
        self,
        pa: ModuleType,
        response: Any,  # noqa: ANN401
        current_schema: pa.Schema | None,
    ) -> tuple[pa.RecordBatch | None, pa.Schema | None]:
        if isinstance(response, pa.RecordBatch):
            self._record_schema_if_missing(pa, response.schema)
            return (response, response.schema)
        raw_schema = getattr(
            getattr(response, 'arrow_schema', None), 'serialized_schema', None
        )
        decoded_schema = _decode_ipc_schema(pa, raw_schema)
        if decoded_schema is not None:
            current_schema = decoded_schema
            self._record_schema_if_missing(pa, decoded_schema)
        raw_batch = getattr(
            getattr(response, 'arrow_record_batch', None),
            'serialized_record_batch',
            None,
        )
        if _non_empty_bytes(raw_batch) is None:
            return (None, current_schema)
        if current_schema is None:
            raise BigQueryStorageReadError(
                'BigQuery Storage Read stream returned an Arrow batch without a schema'
            )
        return (_decode_ipc_batch(pa, raw_batch, current_schema), current_schema)

    def _consume_stream(
        self,
        stream: Any,  # noqa: ANN401
        queue: Any,  # noqa: ANN401
        pa: ModuleType,
    ) -> None:
        stream_handle: Any | None = None
        err: BaseException | None = None
        with self._lock:
            current_schema = self._arrow_schema if self._has_session_schema else None
        try:
            if self._cancel_event.is_set():
                return
            stream_handle = self._ensure_read_client().read_rows(stream.name)
            if not self._register_stream(stream_handle):
                _safe_cancel_stream(stream_handle, self._log)
                return
            for response in stream_handle:
                if self._cancel_event.is_set():
                    break
                batch, current_schema = self._decode_response(
                    pa, response, current_schema
                )
                if batch is None or batch.num_rows == 0:
                    continue
                if not queue.put(batch):
                    _safe_cancel_stream(stream_handle, self._log)
                    break
        except Exception as exc:  # noqa: BLE001
            if not self._cancel_event.is_set():
                err = (
                    _permission_error(self._target_label, self._parent_project, exc)
                    if _is_permission_error(exc)
                    else exc
                )
        finally:
            if stream_handle is not None:
                self._unregister_stream(stream_handle)
            queue.finish_producer(err)

    def _stop_streams_and_jobs(self, *, cancel_error: BaseException | None) -> None:
        self._cancel_event.set()
        with self._lock:
            streams = list(self._active_streams)
            self._active_streams.clear()
            queue = self._active_queue
            query_job = self._query_job
            query_job_id = self._query_job_id
            query_client = self._query_client
            query_project = self._query_project_id
            query_location = self._query_location
            self._query_job = None
        for handle in streams:
            _safe_cancel_stream(handle, self._log)
        if query_job is not None and query_job_id and query_client is not None:
            self._cancel_query_job_safely(
                query_client, query_job_id, query_project, query_location
            )
        if queue is not None:
            if cancel_error is not None:
                queue.cancel(cancel_error)
            else:
                queue.cancel()

    def cancel(self) -> None:
        """Cancel active streams, query jobs, and queue operations."""
        self._stop_streams_and_jobs(
            cancel_error=BigQueryStorageReadError('BigQuery Storage Read cancelled')
        )

    def close(self) -> None:
        """Cancel active work, join workers, and close an owned read client."""
        with self._lock:
            should_cancel = not self._closed
            self._closed = True
        if should_cancel:
            self.cancel()
        with self._lock:
            executor = self._executor
            self._executor = None
            thread = self._producer_thread
            self._producer_thread = None
            owned_client = self._read_client if self._owns_read_client else None
            if self._owns_read_client:
                self._read_client = None
                self._owns_read_client = False
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        if owned_client is not None:
            _close_client_transport(owned_client, self._log)
