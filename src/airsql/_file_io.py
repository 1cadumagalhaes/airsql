"""Incremental Parquet export and table load engine for AirSQL SQL tasks."""

from __future__ import annotations

import contextlib
import inspect
import io
import json
import tempfile
import time
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from datetime import time as dt_time
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, cast
from urllib.parse import SplitResult, urlsplit, urlunsplit
from uuid import uuid4

from airflow.sdk import ObjectStoragePath

from airsql import storage
from airsql._extras import require_module
from airsql.modes import OperationSummary

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator
    from types import ModuleType

    import pyarrow as pa

    from airsql.backends import Backend
    from airsql.storage import ObjectOwnershipToken, StoragePathLike
    from airsql.table import Table

__all__ = [
    'EXPORT_REF_KIND',
    'EXPORT_REF_VERSION',
    'SUPPORTED_PARQUET_COMPRESSIONS',
    'VALID_IF_EXISTS',
    'ExportExecutionResult',
    'ExportOptions',
    'LoadExecutionResult',
    'LoadOptions',
    'ResolvedLoadSource',
    'build_export_ref',
    'build_shard_paths',
    'export_sql_to_parquet',
    'is_export_ref',
    'is_sharded_destination',
    'load_parquet_to_table',
    'normalize_clean_uri',
    'parse_export_ref',
    'resolve_load_source',
    'validate_export_options',
    'validate_load_options',
]

EXPORT_REF_KIND = 'airsql.parquet_export'
EXPORT_REF_VERSION = 1
SUPPORTED_PARQUET_COMPRESSIONS: frozenset[str] = frozenset({
    'snappy',
    'zstd',
    'gzip',
    'brotli',
    'lz4',
    'none',
})
VALID_IF_EXISTS: tuple[str, ...] = ('append', 'replace', 'truncate', 'fail')

_BYTES_PER_MB = 1024 * 1024
_SPOOL_MAX_BYTES = 16 * _BYTES_PER_MB
_COPY_CHUNK_BYTES = 1 * _BYTES_PER_MB
_DEFAULT_BQ_TIMEOUT_S = 600.0
_MAX_DECIMAL128_PRECISION = 38
_MAX_DECIMAL128_AUTO_SCALE = 18
_MAX_DECIMAL256_PRECISION = 76
_MIN_DECIMAL_CONTEXT_PREC = 80
_DEFAULT_DECIMAL_SCALE = 9
_DESC_MIN_TYPE_IDX = 2
_DESC_MIN_PRECISION_IDX = 5
_DESC_MIN_SCALE_IDX = 6

_PG_OID_BOOL = 16
_PG_OID_INT2 = 21
_PG_OID_INT4 = 23
_PG_OID_INT8 = 20
_PG_OID_FLOAT4 = 700
_PG_OID_FLOAT8 = 701
_PG_OID_NUMERIC = 1700
_PG_OID_DATE = 1082
_PG_OID_TIME = 1083
_PG_OID_TIMESTAMP = 1114
_PG_OID_TIMESTAMPTZ = 1184
_PG_OID_BYTEA = 17
_PG_OID_JSON = 114
_PG_OID_JSONB = 3802
_PG_JSON_OIDS: frozenset[int] = frozenset({_PG_OID_JSON, _PG_OID_JSONB})

_PG_FAMILY_MAP: dict[str, str] = {
    'bool': 'bool',
    'boolean': 'bool',
    'smallint': 'int',
    'int2': 'int',
    'integer': 'int',
    'int': 'int',
    'int4': 'int',
    'bigint': 'int',
    'int8': 'int',
    'numeric': 'decimal',
    'decimal': 'decimal',
    'real': 'float',
    'float4': 'float',
    'double precision': 'float',
    'float8': 'float',
    'float': 'float',
    'date': 'date',
    'time': 'time',
    'time without time zone': 'time',
    'time with time zone': 'time',
    'timetz': 'time',
    'timestamp': 'timestamp',
    'timestamp without time zone': 'timestamp',
    'timestamp with time zone': 'timestamp',
    'timestamptz': 'timestamp',
    'bytea': 'binary',
    'json': 'json',
    'jsonb': 'json',
    'text': 'text',
    'character varying': 'text',
    'varchar': 'text',
    'character': 'text',
    'char': 'text',
    'uuid': 'text',
}
_SAFE_PG_WIDENINGS: frozenset[tuple[str, str]] = frozenset({
    ('int', 'decimal'),
    ('int', 'float'),
})


@dataclass(frozen=True, slots=True, kw_only=True)
class ExportOptions:
    """Configuration for streaming SQL-to-Parquet exports."""

    storage_conn_id: str | None = None
    batch_size: int = 50_000
    max_rows_per_file: int | None = None
    shard_size_mb: float | None = None
    compression: str | None = 'snappy'
    dry_run: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class LoadOptions:
    """Configuration for streaming Parquet-to-table loads."""

    if_exists: str = 'append'
    storage_conn_id: str | None = None
    batch_size: int = 50_000
    create_if_missing: bool = True
    create_if_empty: bool = True
    evolve_schema: bool = False
    timestamp_column: str | None = None
    dry_run: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class ResolvedLoadSource:
    """Normalized load source paths and metadata derived from an input or ref."""

    paths: tuple[str, ...]
    storage_conn_id: str | None
    expected_shard_count: int | None
    from_export_ref: bool
    ref_dry_run: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class ExportExecutionResult:
    """Return payload for an incremental Parquet export operation."""

    ref: dict[str, Any]
    summary: OperationSummary
    written_uris: tuple[str, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class LoadExecutionResult:
    """Return payload for an incremental Parquet table load operation."""

    summary: OperationSummary
    loaded_uris: tuple[str, ...]


@dataclass(slots=True)
class _PgColumnMeta:
    name: str
    type_code: int | None
    precision: int | None
    scale: int | None


@dataclass(slots=True)
class _ActiveShard:
    stack: contextlib.ExitStack
    stream: IO[bytes]
    writer: Any
    uri: str
    rows: int = 0


def _pa(feature: str) -> ModuleType:
    return require_module(
        'pyarrow', extra='dataframe', package='pyarrow', feature=feature
    )


def _pq(feature: str) -> ModuleType:
    return require_module(
        'pyarrow.parquet', extra='dataframe', package='pyarrow', feature=feature
    )


def _pacsv(feature: str) -> ModuleType:
    return require_module(
        'pyarrow.csv', extra='dataframe', package='pyarrow', feature=feature
    )


def _bq(feature: str) -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature=feature,
    )


def validate_export_options(options: ExportOptions) -> None:
    """Validate export configuration parameters before executing any query or I/O."""
    if options.batch_size < 1:
        raise ValueError(f'batch_size must be >= 1, got {options.batch_size}')
    if options.max_rows_per_file is not None and options.max_rows_per_file < 1:
        raise ValueError(
            f'max_rows_per_file must be >= 1, got {options.max_rows_per_file}'
        )
    if options.shard_size_mb is not None and options.shard_size_mb <= 0:
        raise ValueError(f'shard_size_mb must be > 0, got {options.shard_size_mb}')
    if (
        options.compression is not None
        and options.compression.lower() not in SUPPORTED_PARQUET_COMPRESSIONS
    ):
        supported = ', '.join(sorted(SUPPORTED_PARQUET_COMPRESSIONS))
        raise ValueError(
            f'Unsupported Parquet compression {options.compression!r}; '
            f'expected one of: {supported}'
        )


def validate_load_options(options: LoadOptions) -> None:
    """Validate load configuration parameters before resolving sources or I/O."""
    if options.if_exists not in VALID_IF_EXISTS:
        allowed = ', '.join(VALID_IF_EXISTS)
        raise ValueError(
            f'Invalid if_exists={options.if_exists!r}; expected one of: {allowed}'
        )
    if options.batch_size < 1:
        raise ValueError(f'batch_size must be >= 1, got {options.batch_size}')
    if options.timestamp_column is not None and not options.timestamp_column.strip():
        raise ValueError('timestamp_column must not be empty or whitespace')


def _rebuild_uri(parts: SplitResult, new_path: str) -> str:
    if parts.scheme and not parts.netloc and new_path.startswith('/'):
        base = f'{parts.scheme}://{new_path}'
        if parts.query:
            base = f'{base}?{parts.query}'
        if parts.fragment:
            base = f'{base}#{parts.fragment}'
        return base
    return urlunsplit(parts._replace(path=new_path))


def _raw_path_string(path: StoragePathLike) -> str:
    if isinstance(path, ObjectStoragePath):
        return path.as_uri()
    if isinstance(path, Path):
        return str(path)
    return path


def _strip_userinfo(uri: str) -> str:
    parts = urlsplit(uri)
    _, have_info, hostinfo = parts.netloc.rpartition('@')
    if not have_info:
        return uri
    return _rebuild_uri(parts._replace(netloc=hostinfo), parts.path)


def normalize_clean_uri(path: StoragePathLike) -> tuple[str, str | None]:
    """Return ``(clean_uri, embedded_conn_id)`` stripping any ``conn_id@`` authority."""
    raw_str = _raw_path_string(path)
    parsed, conn_id = storage.parse_storage_path(path)
    clean_uri = _strip_userinfo(storage.to_asset_uri(parsed))
    raw_has_trailing_slash = urlsplit(raw_str).path.endswith('/')
    if raw_has_trailing_slash:
        clean_parts = urlsplit(clean_uri)
        if not clean_parts.path.endswith('/'):
            clean_uri = _rebuild_uri(clean_parts, f'{clean_parts.path}/')
    return clean_uri, conn_id


def is_export_ref(value: object) -> bool:
    """Return True when ``value`` is a mapping carrying the AirSQL export ref kind."""
    return isinstance(value, Mapping) and value.get('kind') == EXPORT_REF_KIND


def build_export_ref(
    *,
    path: str,
    sharded: bool,
    shard_count: int,
    row_count: int,
    storage_conn_id: str | None,
    dry_run: bool,
) -> dict[str, Any]:
    """Build the canonical serializable Parquet export reference dictionary."""
    return {
        'kind': EXPORT_REF_KIND,
        'version': EXPORT_REF_VERSION,
        'format': 'parquet',
        'path': path,
        'sharded': sharded,
        'shard_count': shard_count,
        'row_count': row_count,
        'empty': row_count == 0,
        'storage_conn_id': storage_conn_id,
        'dry_run': dry_run,
    }


def parse_export_ref(
    value: Mapping[str, Any],
    *,
    storage_conn_id: str | None = None,
    dry_run: bool = False,
) -> ResolvedLoadSource:
    """Validate and resolve a Parquet export reference mapping."""
    if value.get('kind') != EXPORT_REF_KIND:
        raise ValueError(f'Invalid export reference kind: {value.get("kind")!r}')
    version = value.get('version')
    if isinstance(version, bool) or version != EXPORT_REF_VERSION:
        raise ValueError(f'Unsupported export reference version: {version!r}')
    if value.get('format') != 'parquet':
        raise ValueError(
            f'Unsupported export reference format: {value.get("format")!r}'
        )
    raw_path = value.get('path')
    if not isinstance(raw_path, str) or not raw_path.strip():
        raise ValueError('Export reference path must be a non-empty string')
    shard_count = value.get('shard_count')
    if (
        isinstance(shard_count, bool)
        or not isinstance(shard_count, int)
        or shard_count < 0
    ):
        raise ValueError(
            f'Export reference shard_count must be an int >= 0, got {shard_count!r}'
        )
    ref_dry_run = bool(value.get('dry_run', False))
    if ref_dry_run and not dry_run:
        raise ValueError('Cannot load from a dry-run export reference')
    ref_conn = value.get('storage_conn_id')
    if ref_conn is not None and not isinstance(ref_conn, str):
        raise ValueError('Export reference storage_conn_id must be a str or None')
    eff_conn = storage_conn_id if storage_conn_id is not None else ref_conn
    return ResolvedLoadSource(
        paths=(raw_path,),
        storage_conn_id=eff_conn,
        expected_shard_count=shard_count,
        from_export_ref=True,
        ref_dry_run=ref_dry_run,
    )


def _normalize_single_load_path(item: object) -> tuple[str, str | None]:
    if not isinstance(item, (ObjectStoragePath, str, Path)):
        raise TypeError(
            f'Expected ObjectStoragePath, str, or Path, got {type(item).__name__}'
        )
    if isinstance(item, str) and not item.strip():
        raise ValueError('path must not be empty')
    raw_str = _raw_path_string(item)
    if urlsplit(raw_str).path.endswith('/') or raw_str.endswith('/'):
        raise ValueError(
            f'Directory-only path {raw_str!r} is not supported for load; '
            'pass a file path or a /*.parquet glob pattern'
        )
    return normalize_clean_uri(item)


def resolve_load_source(
    source: object,
    *,
    storage_conn_id: str | None = None,
    dry_run: bool = False,
) -> ResolvedLoadSource:
    """Resolve an export ref, storage path, or sequence of paths into a load spec."""
    if is_export_ref(source):
        return parse_export_ref(
            cast('Mapping[str, Any]', source),
            storage_conn_id=storage_conn_id,
            dry_run=dry_run,
        )
    if isinstance(source, (ObjectStoragePath, str, Path)):
        clean_uri, embedded_conn = _normalize_single_load_path(source)
        eff_conn = embedded_conn or storage_conn_id
        return ResolvedLoadSource(
            paths=(clean_uri,),
            storage_conn_id=eff_conn,
            expected_shard_count=None,
            from_export_ref=False,
        )
    if isinstance(source, Sequence) and not isinstance(source, (str, bytes, Mapping)):
        if not source:
            raise ValueError('Load source sequence must not be empty')
        clean_uris: list[str] = []
        embedded_conns: set[str] = set()
        for item in source:
            clean_uri, embedded_conn = _normalize_single_load_path(item)
            clean_uris.append(clean_uri)
            if embedded_conn is not None:
                embedded_conns.add(embedded_conn)
        if len(embedded_conns) > 1:
            raise ValueError(
                'Multiple conflicting storage conn_ids in load source paths; '
                'pass a single conn_id across paths'
            )
        eff_conn = next(iter(embedded_conns), None) or storage_conn_id
        return ResolvedLoadSource(
            paths=tuple(clean_uris),
            storage_conn_id=eff_conn,
            expected_shard_count=None,
            from_export_ref=False,
        )
    raise TypeError(
        'Expected an export reference mapping, ObjectStoragePath, str, Path, '
        f'or sequence of paths, got {type(source).__name__}'
    )


def is_sharded_destination(raw_path: str, options: ExportOptions) -> bool:
    """Return True when the export should write sharded Parquet files."""
    return (
        options.max_rows_per_file is not None
        or options.shard_size_mb is not None
        or '*' in raw_path
        or raw_path.endswith('/')
    )


def build_shard_paths(
    clean_uri: str,
    *,
    attempt_tag: str | None = None,
) -> tuple[Callable[[int], str], str]:
    """Build a shard URI formatter and matching glob URI for ``clean_uri``."""
    tag = attempt_tag or uuid4().hex[:12]
    parts = urlsplit(clean_uri)
    path_part = parts.path
    if path_part.endswith('/'):
        return (
            lambda idx: _rebuild_uri(parts, f'{path_part}part-{tag}-{idx:05d}.parquet'),
            _rebuild_uri(parts, f'{path_part}part-{tag}-*.parquet'),
        )
    if '*' in path_part:
        prefix, rest = path_part.split('*', 1)
        suffix = rest or '.parquet'
        return (
            lambda idx: _rebuild_uri(parts, f'{prefix}{tag}-{idx:05d}{suffix}'),
            _rebuild_uri(parts, f'{prefix}{tag}-*{suffix}'),
        )
    parent, sep, name = path_part.rpartition('/')
    base, dot, ext = name.rpartition('.')
    if dot and base:
        stem, suffix = base, f'.{ext}'
    else:
        stem, suffix = name, '.parquet'
    prefix = f'{parent}{sep}'
    return (
        lambda idx: _rebuild_uri(parts, f'{prefix}{stem}-{tag}-{idx:05d}{suffix}'),
        _rebuild_uri(parts, f'{prefix}{stem}-{tag}-*{suffix}'),
    )


def _supports_named_cursor(conn: object) -> bool:
    cursor_fn = getattr(conn, 'cursor', None)
    if not callable(cursor_fn):
        return False
    try:
        sig = inspect.signature(cursor_fn)
    except (TypeError, ValueError):
        return False
    return 'name' in sig.parameters or any(
        param.kind is inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values()
    )


def _extract_pg_columns(description: Sequence[Any]) -> list[_PgColumnMeta]:
    if not description:
        raise ValueError('Query returned no columns')
    cols: list[_PgColumnMeta] = []
    seen: set[str] = set()
    for raw in description:
        name = str(getattr(raw, 'name', None) or raw[0])
        if name in seen:
            raise ValueError(f'Query returned duplicate column name: {name!r}')
        seen.add(name)
        type_code = getattr(raw, 'type_code', None)
        if (
            type_code is None
            and isinstance(raw, Sequence)
            and len(raw) >= _DESC_MIN_TYPE_IDX
        ):
            type_code = raw[1]
        precision = getattr(raw, 'precision', None)
        if (
            precision is None
            and isinstance(raw, Sequence)
            and len(raw) >= _DESC_MIN_PRECISION_IDX
        ):
            precision = raw[4]
        scale = getattr(raw, 'scale', None)
        if (
            scale is None
            and isinstance(raw, Sequence)
            and len(raw) >= _DESC_MIN_SCALE_IDX
        ):
            scale = raw[5]
        cols.append(
            _PgColumnMeta(
                name=name,
                type_code=int(type_code) if isinstance(type_code, int) else None,
                precision=int(precision) if isinstance(precision, int) else None,
                scale=int(scale) if isinstance(scale, int) else None,
            )
        )
    return cols


def _decimal_type_for_values(
    pa: ModuleType,
    values: Sequence[Any],
    col_name: str,
) -> pa.DataType:
    """Infer an Arrow decimal type for unconstrained PostgreSQL NUMERIC columns.

    Fixes the Arrow decimal scale from the first batch (minimum scale 9,
    widening to ``decimal128(38, max_scale)`` when ``9 < max_scale <= 18`` and
    integer+scale digits fit in 38, or ``decimal256(76, max_scale)`` when
    ``max_scale > 18`` or total digits exceed 38). If a later batch exceeds the
    fixed scale or precision, ``_normalize_decimal_value`` raises a
    ``ValueError`` advising an explicit ``CAST(... AS NUMERIC(p, s))`` rather
    than silently truncating or downcasting to float.
    """
    max_scale = _DEFAULT_DECIMAL_SCALE
    max_int_digits = 1
    for raw in values:
        if raw is None:
            continue
        try:
            dec = raw if isinstance(raw, Decimal) else Decimal(raw)
        except InvalidOperation as exc:
            raise ValueError(
                f'Invalid Decimal value {raw!r} in column {col_name!r}; '
                'use an explicit CAST(... AS NUMERIC(p, s)) in the query'
            ) from exc
        if not dec.is_finite():
            raise ValueError(
                f'Non-finite Decimal value {dec!r} in column {col_name!r} '
                'cannot be exported to Parquet'
            )
        tup = dec.as_tuple()
        exp = tup.exponent
        if isinstance(exp, int) and exp < 0:
            max_scale = max(max_scale, -exp)
        if not dec.is_zero():
            max_int_digits = max(max_int_digits, dec.adjusted() + 1, 1)
    if (
        max_scale <= _MAX_DECIMAL128_AUTO_SCALE
        and max_int_digits + max_scale <= _MAX_DECIMAL128_PRECISION
    ):
        return pa.decimal128(_MAX_DECIMAL128_PRECISION, max_scale)
    if (
        max_scale <= _MAX_DECIMAL256_PRECISION
        and max_int_digits + max_scale <= _MAX_DECIMAL256_PRECISION
    ):
        return pa.decimal256(_MAX_DECIMAL256_PRECISION, max_scale)
    raise ValueError(
        f'Decimal values in column {col_name!r} exceed Parquet decimal256 precision; '
        'use an explicit CAST(... AS NUMERIC(p, s)) in the query'
    )


def _infer_type_from_values(
    pa: ModuleType,
    values: Sequence[Any],
    col_name: str,
) -> pa.DataType:
    sample = [v for v in values if v is not None]
    if not sample:
        return pa.null()
    first = sample[0]
    if isinstance(first, Decimal):
        return _decimal_type_for_values(pa, sample, col_name)
    if isinstance(first, datetime):
        has_tz = any(isinstance(v, datetime) and v.tzinfo is not None for v in sample)
        return pa.timestamp('us', tz='UTC') if has_tz else pa.timestamp('us')
    simple_types: tuple[tuple[type | tuple[type, ...], Any], ...] = (
        (bool, pa.bool_),
        (int, pa.int64),
        (float, pa.float64),
        (date, pa.date32),
        (dt_time, lambda: pa.time64('us')),
        ((bytes, bytearray, memoryview), pa.binary),
    )
    factory = next((fn for cls, fn in simple_types if isinstance(first, cls)), None)
    return factory() if factory is not None else pa.string()


def _pg_col_arrow_type(
    pa: ModuleType,
    meta: _PgColumnMeta,
    values: Sequence[Any],
) -> pa.DataType:
    oid = meta.type_code
    if oid is None:
        return _infer_type_from_values(pa, values, meta.name)
    simple_oids = {
        _PG_OID_BOOL: pa.bool_(),
        _PG_OID_INT2: pa.int16(),
        _PG_OID_INT4: pa.int32(),
        _PG_OID_INT8: pa.int64(),
        _PG_OID_FLOAT4: pa.float32(),
        _PG_OID_FLOAT8: pa.float64(),
        _PG_OID_DATE: pa.date32(),
        _PG_OID_TIME: pa.time64('us'),
        _PG_OID_TIMESTAMP: pa.timestamp('us'),
        _PG_OID_TIMESTAMPTZ: pa.timestamp('us', tz='UTC'),
        _PG_OID_BYTEA: pa.binary(),
    }
    if oid in simple_oids:
        return simple_oids[oid]
    if oid == _PG_OID_NUMERIC:
        if meta.precision is not None and meta.scale is not None:
            if meta.precision <= _MAX_DECIMAL128_PRECISION:
                return pa.decimal128(meta.precision, meta.scale)
            return pa.decimal256(meta.precision, meta.scale)
        return _decimal_type_for_values(pa, values, meta.name)
    return pa.string()


def _normalize_decimal_value(
    raw: Any,  # noqa: ANN401
    precision: int,
    scale: int,
    col_name: str,
) -> Decimal | None:
    if raw is None:
        return None
    try:
        dec = raw if isinstance(raw, Decimal) else Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError(
            f'Invalid Decimal value {raw!r} in column {col_name!r} for '
            f'precision({precision}, {scale}); use an explicit '
            'CAST(... AS NUMERIC(p, s)) in the query'
        ) from exc
    if not dec.is_finite():
        raise ValueError(
            f'Non-finite Decimal value {dec!r} in column {col_name!r} '
            'cannot be exported to Parquet'
        )
    tup = dec.as_tuple()
    exp = tup.exponent
    if isinstance(exp, int) and -exp > scale:
        excess = -exp - scale
        digits = tup.digits
        tail = digits[-excess:] if excess <= len(digits) else digits
        if any(d != 0 for d in tail):
            raise ValueError(
                f'Decimal value {dec!r} in column {col_name!r} exceeds '
                f'Parquet scale {scale} for precision({precision}, {scale}); '
                'use an explicit CAST(... AS NUMERIC(p, s)) in the query'
            )
    try:
        with localcontext() as ctx:
            ctx.prec = max(_MIN_DECIMAL_CONTEXT_PREC, precision + 4)
            quantized = dec.quantize(Decimal(10) ** -scale)
    except InvalidOperation as exc:
        raise ValueError(
            f'Decimal value {dec!r} in column {col_name!r} cannot be '
            f'represented at precision({precision}, {scale}); use an explicit '
            'CAST(... AS NUMERIC(p, s)) in the query'
        ) from exc
    if not quantized.is_zero() and quantized.adjusted() + 1 > precision - scale:
        raise ValueError(
            f'Decimal value {dec!r} in column {col_name!r} overflows '
            f'Parquet precision({precision}, {scale}); use an explicit '
            'CAST(... AS NUMERIC(p, s)) in the query'
        )
    return quantized


def _json_default(value: object) -> Any:  # noqa: ANN401
    if isinstance(value, (datetime, date, dt_time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f'\\x{bytes(value).hex()}'
    return str(value)


def _convert_column_to_arrow(
    pa: ModuleType,
    values: Sequence[Any],
    arrow_type: pa.DataType,
    col_name: str,
    *,
    is_json: bool = False,
) -> pa.Array:
    types = pa.types
    if types.is_decimal(arrow_type):
        converted: list[Any] = [
            _normalize_decimal_value(
                v, arrow_type.precision, arrow_type.scale, col_name
            )
            for v in values
        ]
    elif types.is_timestamp(arrow_type) and arrow_type.tz is not None:
        converted = [
            None
            if v is None
            else (v.astimezone(UTC) if v.tzinfo is not None else v.replace(tzinfo=UTC))
            for v in values
        ]
    elif is_json:
        converted = [
            None if v is None else json.dumps(v, default=_json_default) for v in values
        ]
    elif types.is_string(arrow_type):
        converted = [
            None
            if v is None
            else (
                v
                if isinstance(v, str)
                else (
                    json.dumps(v, default=_json_default)
                    if isinstance(v, (dict, list))
                    else str(v)
                )
            )
            for v in values
        ]
    elif types.is_binary(arrow_type):
        converted = [
            None if v is None else (v if isinstance(v, bytes) else bytes(v))
            for v in values
        ]
    else:
        converted = list(values)
    try:
        return pa.array(converted, type=arrow_type)
    except pa.ArrowException as exc:
        raise ValueError(
            f'Failed to convert column {col_name!r} to Arrow type {arrow_type}: {exc}'
        ) from exc


def _rows_to_record_batch(
    pa: ModuleType,
    rows: Sequence[Sequence[Any]],
    schema: pa.Schema,
    *,
    json_cols: frozenset[str] = frozenset(),
) -> pa.RecordBatch:
    columns = list(zip(*rows, strict=True)) if rows else [[] for _ in schema]
    arrays = [
        _convert_column_to_arrow(
            pa,
            col_vals,
            field.type,
            field.name,
            is_json=field.name in json_cols,
        )
        for field, col_vals in zip(schema, columns, strict=True)
    ]
    return pa.RecordBatch.from_arrays(arrays, schema=schema)


@contextmanager
def _pg_readonly_conn(backend: Any) -> Generator[tuple[Any, bool]]:  # noqa: ANN401
    """Yield ``(conn, is_dedicated_readonly)`` without poisoning a caller session."""
    session_conn = getattr(backend, '_session_conn', None)
    if session_conn is not None:
        from airsql.backends.postgres import _lit  # noqa: PLC0415

        sp = f'_airsql_exp_sp_{uuid4().hex[:8]}'
        with session_conn.cursor() as sp_cur:
            backend._apply_timeouts(sp_cur)
            sp_cur.execute(_lit(f'SAVEPOINT {sp}'))
        failed = False
        try:
            yield session_conn, False
        except BaseException:
            failed = True
            raise
        finally:
            with contextlib.suppress(Exception), session_conn.cursor() as sp_cur:
                if failed:
                    sp_cur.execute(_lit(f'ROLLBACK TO SAVEPOINT {sp}'))
                sp_cur.execute(_lit(f'RELEASE SAVEPOINT {sp}'))
        return
    with backend._get_hook().get_conn() as conn:
        try:
            yield conn, True
        finally:
            rollback = getattr(conn, 'rollback', None)
            if callable(rollback):
                rollback()


def _iter_cursor_chunks(
    cur: Any,  # noqa: ANN401
    batch_size: int,
) -> Generator[Sequence[Any]]:
    fetchmany = getattr(cur, 'fetchmany', None)
    if callable(fetchmany):
        while rows := fetchmany(batch_size):
            yield rows
        return
    all_rows = list(cur.fetchall())
    for offset in range(0, len(all_rows), batch_size):
        yield all_rows[offset : offset + batch_size]


def _probe_pg_schema(
    conn: object,
    normalized_sql: str,
    qp: dict[str, Any] | None,
) -> Sequence[Any]:
    from airsql.backends.postgres import _lit, _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    probe = pg_sql.SQL('SELECT * FROM ({}) AS _airsql_schema WHERE 1 = 0').format(
        pg_sql.SQL(_lit(normalized_sql))
    )
    with cast('Any', conn).cursor() as schema_cur:
        schema_cur.execute(probe, qp)
        return schema_cur.description or ()


def _iter_pg_batches(
    backend: Any,  # noqa: ANN401
    sql: str,
    *,
    batch_size: int,
    params: Mapping[str, Any] | None,
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    from airsql.backends.postgres import (  # noqa: PLC0415
        _lit,
        _validate_single_statement,
    )

    pa = _pa('export_sql_to_parquet')
    normalized = _validate_single_statement(sql)
    if not normalized:
        raise ValueError('SQL query must not be empty')
    qp = dict(params) if params else None
    with _pg_readonly_conn(backend) as (conn, is_dedicated):
        if is_dedicated:
            with conn.cursor() as setup_cur:
                backend._apply_timeouts(setup_cur)
                setup_cur.execute('SET LOCAL TRANSACTION READ ONLY')
        cur_cm = (
            conn.cursor(name=f'_airsql_exp_{uuid4().hex[:12]}')
            if _supports_named_cursor(conn)
            else conn.cursor()
        )
        with cur_cm as cur:
            cur.execute(_lit(normalized), qp)
            chunks = _iter_cursor_chunks(cur, batch_size)
            first_rows = list(next(chunks, ()))
            desc = cur.description
            if not desc:
                desc = _probe_pg_schema(conn, normalized, qp)
            col_metas = _extract_pg_columns(desc)
            json_cols = frozenset(
                meta.name for meta in col_metas if meta.type_code in _PG_JSON_OIDS
            )
            col_samples = (
                list(zip(*first_rows, strict=True))
                if first_rows
                else [[] for _ in col_metas]
            )
            schema = pa.schema([
                pa.field(meta.name, _pg_col_arrow_type(pa, meta, sample))
                for meta, sample in zip(col_metas, col_samples, strict=True)
            ])
            if not first_rows:
                yield (schema, None)
                return
            yield (
                schema,
                _rows_to_record_batch(pa, first_rows, schema, json_cols=json_cols),
            )
            for batch_rows in chunks:
                yield (
                    schema,
                    _rows_to_record_batch(pa, batch_rows, schema, json_cols=json_cols),
                )


def _bq_field_to_arrow(pa: ModuleType, field: Any) -> pa.DataType:  # noqa: ANN401
    if str(getattr(field, 'mode', '') or '').upper() == 'REPEATED':
        return pa.string()
    field_type = str(getattr(field, 'field_type', '') or '').upper()
    simple_types = {
        'INT64': pa.int64(),
        'INTEGER': pa.int64(),
        'FLOAT64': pa.float64(),
        'FLOAT': pa.float64(),
        'BOOL': pa.bool_(),
        'BOOLEAN': pa.bool_(),
        'TIMESTAMP': pa.timestamp('us', tz='UTC'),
        'DATETIME': pa.timestamp('us'),
        'DATE': pa.date32(),
        'TIME': pa.time64('us'),
        'BYTES': pa.binary(),
    }
    if field_type in simple_types:
        return simple_types[field_type]
    if field_type in {'NUMERIC', 'DECIMAL'}:
        prec = getattr(field, 'precision', None) or _MAX_DECIMAL128_PRECISION
        scale = getattr(field, 'scale', None)
        return pa.decimal128(
            prec, _DEFAULT_DECIMAL_SCALE if scale is None else int(scale)
        )
    if field_type in {'BIGNUMERIC', 'BIGDECIMAL'}:
        prec = getattr(field, 'precision', None) or _MAX_DECIMAL256_PRECISION
        scale = getattr(field, 'scale', None)
        return pa.decimal256(prec, 38 if scale is None else int(scale))
    return pa.string()


def _extract_bq_schema(pa: ModuleType, bq_schema: Sequence[Any] | None) -> pa.Schema:
    if not bq_schema:
        raise ValueError('Query returned no columns')
    fields: list[pa.Field] = []
    seen: set[str] = set()
    for bq_field in bq_schema:
        name = str(bq_field.name)
        if name in seen:
            raise ValueError(f'Query returned duplicate column name: {name!r}')
        seen.add(name)
        fields.append(pa.field(name, _bq_field_to_arrow(pa, bq_field)))
    return pa.schema(fields)


def _extract_row_tuple(row: object, col_names: Sequence[str]) -> tuple[Any, ...]:
    if isinstance(row, Mapping):
        return tuple(row.get(name) for name in col_names)
    values_fn = getattr(row, 'values', None)
    if callable(values_fn):
        return tuple(values_fn())
    return tuple(cast('Sequence[Any]', row))


def _is_nested_arrow_type(pa: ModuleType, arrow_type: pa.DataType) -> bool:
    t = pa.types
    return bool(
        t.is_list(arrow_type)
        or t.is_large_list(arrow_type)
        or t.is_fixed_size_list(arrow_type)
        or t.is_struct(arrow_type)
        or t.is_map(arrow_type)
    )


def _align_arrow_batch(
    pa: ModuleType,
    item: Any,  # noqa: ANN401
    schema: pa.Schema,
) -> Iterator[pa.RecordBatch]:
    batches = item.to_batches() if isinstance(item, pa.Table) else [item]
    for batch in batches:
        if batch.num_rows == 0:
            continue
        arrays: list[pa.Array] = []
        for field in schema:
            col = batch.column(field.name)
            if pa.types.is_string(field.type) and _is_nested_arrow_type(pa, col.type):
                if pa.types.is_map(col.type):
                    serialized = [
                        None
                        if v is None
                        else json.dumps(
                            {str(k): val for k, val in v}, default=_json_default
                        )
                        for v in col.to_pylist()
                    ]
                else:
                    serialized = [
                        None if v is None else json.dumps(v, default=_json_default)
                        for v in col.to_pylist()
                    ]
                arrays.append(pa.array(serialized, type=pa.string()))
                continue
            try:
                arrays.append(col.cast(field.type))
            except pa.ArrowException as exc:
                raise ValueError(
                    f'Failed to cast BigQuery column {field.name!r} from '
                    f'{col.type} to {field.type}: {exc}'
                ) from exc
        yield pa.RecordBatch.from_arrays(arrays, schema=schema)


def _call_bq_job_result(
    job: Any,  # noqa: ANN401
    *,
    batch_size: int,
    timeout: float,
) -> Any:  # noqa: ANN401
    result_fn = job.result
    kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(result_fn)
    except (TypeError, ValueError):
        kwargs = {'page_size': batch_size, 'timeout': timeout}
    else:
        params = sig.parameters
        has_var_kw = any(
            p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
        if has_var_kw or (
            'page_size' in params
            and params['page_size'].kind is not inspect.Parameter.POSITIONAL_ONLY
        ):
            kwargs['page_size'] = batch_size
        if has_var_kw or (
            'timeout' in params
            and params['timeout'].kind is not inspect.Parameter.POSITIONAL_ONLY
        ):
            kwargs['timeout'] = timeout
    return result_fn(**kwargs)


def _iter_bq_row_batches(
    pa: ModuleType,
    rows_iter: object,
    schema: pa.Schema,
    batch_size: int,
) -> Generator[pa.RecordBatch]:
    col_names = schema.names
    pages = getattr(rows_iter, 'pages', None)
    source: Iterator[Any]
    if pages is not None:
        source = (row for page in pages for row in page)
    else:
        source = iter(cast('Any', rows_iter))
    buf: list[tuple[Any, ...]] = []
    for row in source:
        buf.append(_extract_row_tuple(row, col_names))
        if len(buf) >= batch_size:
            yield _rows_to_record_batch(pa, buf, schema)
            buf.clear()
    if buf:
        yield _rows_to_record_batch(pa, buf, schema)


def _iter_bq_batches(
    backend: Any,  # noqa: ANN401
    sql: str,
    *,
    batch_size: int,
    params: Mapping[str, Any] | None,
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    from airsql.backends.bigquery import _qp  # noqa: PLC0415

    pa = _pa('export_sql_to_parquet')
    cl, loc = backend._read_ctx()
    cfg = backend._qcfg(_qp(params))
    job = cl.query(sql, job_config=cfg, location=loc)
    tmo_ms = getattr(backend, 'job_timeout_ms', None)
    timeout = (tmo_ms / 1000.0) if tmo_ms is not None else _DEFAULT_BQ_TIMEOUT_S
    rows_iter = _call_bq_job_result(job, batch_size=batch_size, timeout=timeout)
    bq_schema = getattr(rows_iter, 'schema', None) or getattr(job, 'schema', None)
    schema = _extract_bq_schema(pa, bq_schema)
    emitted = False
    to_arrow_iterable = getattr(rows_iter, 'to_arrow_iterable', None)
    if callable(to_arrow_iterable):
        for item in to_arrow_iterable():
            for batch in _align_arrow_batch(pa, item, schema):
                emitted = True
                yield (schema, batch)
    else:
        for batch in _iter_bq_row_batches(pa, rows_iter, schema, batch_size):
            emitted = True
            yield (schema, batch)
    if not emitted:
        yield (schema, None)


def _cleanup_receipts(
    receipts: Mapping[str, ObjectOwnershipToken],
    *,
    conn_id: str | None,
    log: object,
) -> None:
    if not receipts:
        return
    owned = {
        storage.resolve_storage_path(uri, conn_id=conn_id): token
        for uri, token in receipts.items()
    }
    storage.cleanup_owned_objects(owned, conn_id=conn_id, log=log)


def _open_parquet_shard(
    pq: ModuleType,
    uri: str,
    schema: pa.Schema,
    *,
    conn_id: str | None,
    compression: str | None,
    receipt_out: dict[str, ObjectOwnershipToken],
    log: object,
) -> _ActiveShard:
    stack = contextlib.ExitStack()
    try:
        stream = stack.enter_context(
            storage.open_write(
                uri,
                conn_id=conn_id,
                receipt_out=receipt_out,
                log=log,
            )
        )
        writer = stack.enter_context(
            pq.ParquetWriter(stream, schema, compression=compression)
        )
    except Exception:
        stack.close()
        raise
    return _ActiveShard(stack=stack, stream=stream, writer=writer, uri=uri)


def _close_parquet_shard(shard: _ActiveShard) -> int:
    bytes_written = int(getattr(shard.stream, 'bytes_written', 0))
    shard.stack.close()
    return int(getattr(shard.stream, 'bytes_written', bytes_written))


def _should_rotate_shard(
    shard: _ActiveShard,
    options: ExportOptions,
    shard_max_bytes: int | None,
) -> bool:
    if shard.rows <= 0:
        return False
    if (
        options.max_rows_per_file is not None
        and shard.rows >= options.max_rows_per_file
    ):
        return True
    bytes_written = int(getattr(shard.stream, 'bytes_written', 0))
    return shard_max_bytes is not None and bytes_written >= shard_max_bytes


@dataclass(slots=True)
class _ExportWriterState:
    pa: ModuleType
    pq: ModuleType
    clean_uri: str
    make_shard_uri: Callable[[int], str]
    sharded: bool
    options: ExportOptions
    conn_id: str | None
    compression: str | None
    shard_max_bytes: int | None
    log: object
    receipts: dict[str, ObjectOwnershipToken]
    written_uris: list[str]
    total_rows: int = 0
    total_bytes: int = 0
    shard_idx: int = 0
    active: _ActiveShard | None = None

    def open_next(self, schema: pa.Schema) -> _ActiveShard:
        uri = self.make_shard_uri(self.shard_idx) if self.sharded else self.clean_uri
        self.shard_idx += 1
        shard = _open_parquet_shard(
            self.pq,
            uri,
            schema,
            conn_id=self.conn_id,
            compression=self.compression,
            receipt_out=self.receipts,
            log=self.log,
        )
        self.active = shard
        return shard

    def finish_active(self) -> None:
        if self.active is None:
            return
        self.total_bytes += _close_parquet_shard(self.active)
        self.written_uris.append(self.active.uri)
        self.active = None

    def write_batch(self, schema: pa.Schema, batch: pa.RecordBatch) -> None:
        offset = 0
        while offset < batch.num_rows:
            if (
                self.sharded
                and self.active is not None
                and _should_rotate_shard(
                    self.active, self.options, self.shard_max_bytes
                )
            ):
                self.finish_active()
            shard = self.active if self.active is not None else self.open_next(schema)
            take = batch.num_rows - offset
            if self.sharded and self.options.max_rows_per_file is not None:
                take = min(take, self.options.max_rows_per_file - shard.rows)
            chunk = (
                batch
                if offset == 0 and take == batch.num_rows
                else batch.slice(offset, take)
            )
            shard.writer.write_table(self.pa.Table.from_batches([chunk]))
            shard.rows += chunk.num_rows
            self.total_rows += chunk.num_rows
            offset += take

    def abort_and_cleanup(self) -> None:
        if self.active is not None:
            with contextlib.suppress(Exception):
                self.active.stack.__exit__(
                    RuntimeError, RuntimeError('export failed'), None
                )
            self.active = None
        _cleanup_receipts(self.receipts, conn_id=self.conn_id, log=self.log)


def _finalize_empty_export(state: _ExportWriterState, schema: pa.Schema | None) -> None:
    if state.active is None:
        if schema is None:
            raise ValueError('Query returned no schema metadata')
        state.open_next(schema)
    state.finish_active()


def _write_export_stream(
    batches: Iterator[tuple[pa.Schema, pa.RecordBatch | None]],
    *,
    clean_uri: str,
    sharded: bool,
    options: ExportOptions,
    conn_id: str | None,
    log: object,
) -> tuple[tuple[str, ...], int, int, str]:
    pa = _pa('export_sql_to_parquet')
    pq = _pq('export_sql_to_parquet')
    compression = (
        None
        if options.compression is None or options.compression.lower() == 'none'
        else options.compression.lower()
    )
    shard_max_bytes = (
        int(options.shard_size_mb * _BYTES_PER_MB)
        if options.shard_size_mb is not None
        else None
    )
    make_shard_uri, glob_uri = build_shard_paths(clean_uri)
    state = _ExportWriterState(
        pa=pa,
        pq=pq,
        clean_uri=clean_uri,
        make_shard_uri=make_shard_uri,
        sharded=sharded,
        options=options,
        conn_id=conn_id,
        compression=compression,
        shard_max_bytes=shard_max_bytes,
        log=log,
        receipts={},
        written_uris=[],
    )
    schema: pa.Schema | None = None
    failed = False
    try:
        for batch_schema, batch in batches:
            schema = batch_schema
            if batch is not None and batch.num_rows > 0:
                state.write_batch(schema, batch)
        _finalize_empty_export(state, schema)
    except BaseException:
        failed = True
        state.abort_and_cleanup()
        raise
    finally:
        close_fn = getattr(batches, 'close', None)
        if callable(close_fn):
            if failed:
                with contextlib.suppress(Exception):
                    close_fn()
            else:
                close_fn()
    ref_path = glob_uri if sharded else clean_uri
    return tuple(state.written_uris), state.total_rows, state.total_bytes, ref_path


def _export_dry_run(
    backend: Backend,
    sql: str,
    *,
    clean_uri: str,
    sharded: bool,
    eff_conn: str | None,
    params: Mapping[str, Any] | None,
    t0: float,
) -> ExportExecutionResult:
    if backend.dialect == 'postgres':
        from airsql.backends.postgres import (  # noqa: PLC0415
            _lit,
            _pg_sql,
            _validate_single_statement,
        )

        normalized = _validate_single_statement(sql)
        pg_sql = _pg_sql()
        with cast('Any', backend)._rollback_cur() as cur:
            cur.execute('SET LOCAL TRANSACTION READ ONLY')
            cur.execute(
                pg_sql.SQL('EXPLAIN {}').format(pg_sql.SQL(_lit(normalized))),
                dict(params) if params else None,
            )
    elif backend.dialect == 'bigquery':
        from airsql.backends.bigquery import _qp  # noqa: PLC0415

        cl, loc = cast('Any', backend)._read_ctx()
        cfg = cast('Any', backend)._qcfg(_qp(params), dry=True)
        cl.query(sql, job_config=cfg, location=loc)
    else:
        raise ValueError(f'Unsupported backend dialect: {backend.dialect!r}')
    dt = time.monotonic() - t0
    ref = build_export_ref(
        path=clean_uri,
        sharded=sharded,
        shard_count=0,
        row_count=0,
        storage_conn_id=eff_conn,
        dry_run=True,
    )
    summary = OperationSummary('export', 0, 0, 0, dt, None, 'parquet', dry_run=True)
    return ExportExecutionResult(ref=ref, summary=summary, written_uris=())


def export_sql_to_parquet(
    backend: Backend,
    sql: str,
    path: StoragePathLike,
    *,
    options: ExportOptions,
    params: Mapping[str, Any] | None = None,
    log: object = None,
) -> ExportExecutionResult:
    """Stream query results from Postgres or BigQuery into Parquet object(s)."""
    t0 = time.monotonic()
    validate_export_options(options)
    if not sql.strip():
        raise ValueError('SQL query must not be empty')
    clean_uri, embedded_conn = normalize_clean_uri(path)
    eff_conn = embedded_conn or options.storage_conn_id
    sharded = is_sharded_destination(clean_uri, options)
    if options.dry_run:
        return _export_dry_run(
            backend,
            sql,
            clean_uri=clean_uri,
            sharded=sharded,
            eff_conn=eff_conn,
            params=params,
            t0=t0,
        )
    if backend.dialect == 'postgres':
        batches = _iter_pg_batches(
            backend, sql, batch_size=options.batch_size, params=params
        )
    elif backend.dialect == 'bigquery':
        batches = _iter_bq_batches(
            backend, sql, batch_size=options.batch_size, params=params
        )
    else:
        raise ValueError(f'Unsupported backend dialect: {backend.dialect!r}')
    written_uris, total_rows, total_bytes, ref_path = _write_export_stream(
        batches,
        clean_uri=clean_uri,
        sharded=sharded,
        options=options,
        conn_id=eff_conn,
        log=log,
    )
    dt = time.monotonic() - t0
    ref = build_export_ref(
        path=ref_path,
        sharded=sharded,
        shard_count=len(written_uris),
        row_count=total_rows,
        storage_conn_id=eff_conn,
        dry_run=False,
    )
    summary = OperationSummary(
        'export',
        total_rows,
        0,
        0,
        dt,
        total_bytes / _BYTES_PER_MB,
        'parquet',
        bytes_processed=total_bytes,
    )
    return ExportExecutionResult(ref=ref, summary=summary, written_uris=written_uris)


def _expand_all_paths(
    resolved: ResolvedLoadSource,
) -> list[ObjectStoragePath]:
    expanded: list[ObjectStoragePath] = []
    for item in resolved.paths:
        expanded.extend(
            storage.expand_storage_paths(item, conn_id=resolved.storage_conn_id)
        )
    if (
        resolved.expected_shard_count is not None
        and len(expanded) != resolved.expected_shard_count
    ):
        raise ValueError(
            f'Expected {resolved.expected_shard_count} Parquet shard(s) from export '
            f'reference, found {len(expanded)}'
        )
    if not expanded:
        raise ValueError('No Parquet objects found to load')
    return expanded


@contextmanager
def _open_seekable_stream(
    path: ObjectStoragePath,
    *,
    conn_id: str | None,
) -> Generator[tuple[IO[bytes], int | None]]:
    with storage.open_read(path, conn_id=conn_id) as stream:
        if stream.seekable():
            yield stream, None
            return
        with tempfile.SpooledTemporaryFile(max_size=_SPOOL_MAX_BYTES) as spool:
            copied = 0
            while chunk := stream.read(_COPY_CHUNK_BYTES):
                spool.write(chunk)
                copied += len(chunk)
            spool.seek(0)
            yield cast('IO[bytes]', spool), copied


def _probe_object_bytes(
    path: ObjectStoragePath,
    stream: IO[bytes],
    spooled_size: int | None,
    *,
    conn_id: str | None,
) -> int:
    try:
        return storage.object_size(path, conn_id=conn_id)
    except (OSError, NotImplementedError, ValueError, KeyError, AttributeError):
        pass
    if spooled_size is not None:
        return spooled_size
    try:
        pos = stream.tell()
        stream.seek(0, io.SEEK_END)
        end = stream.tell()
        stream.seek(pos)
    except (OSError, io.UnsupportedOperation, AttributeError):
        return 0
    return int(end)


def _inspect_parquet_sources(
    expanded: Sequence[ObjectStoragePath],
    *,
    conn_id: str | None,
) -> tuple[pa.Schema, int, int, list[ObjectStoragePath]]:
    pa = _pa('load_parquet_to_table')
    pq = _pq('load_parquet_to_table')
    schemas: list[pa.Schema] = []
    non_empty_paths: list[ObjectStoragePath] = []
    total_rows = 0
    total_bytes = 0
    for path in expanded:
        with _open_seekable_stream(path, conn_id=conn_id) as (stream, spooled_size):
            try:
                pf = pq.ParquetFile(stream)
                schemas.append(pf.schema_arrow)
                row_count = int(pf.metadata.num_rows)
            except pa.ArrowException as exc:
                raise ValueError(
                    f'Failed to read Parquet metadata for {path.as_uri()}: {exc}'
                ) from exc
            total_bytes += _probe_object_bytes(
                path, stream, spooled_size, conn_id=conn_id
            )
        total_rows += row_count
        if row_count > 0:
            non_empty_paths.append(path)
    try:
        unified_schema = pa.unify_schemas(schemas, promote_options='permissive')
    except pa.ArrowException as exc:
        raise ValueError(f'Incompatible Parquet schemas across shards: {exc}') from exc
    if len(unified_schema) == 0:
        raise ValueError('Parquet schema contains no columns')
    return unified_schema, total_rows, total_bytes, non_empty_paths


def _arrow_to_pg_type(pa: ModuleType, arrow_type: pa.DataType) -> str:
    t = pa.types
    if t.is_dictionary(arrow_type):
        return _arrow_to_pg_type(pa, arrow_type.value_type)
    if t.is_decimal(arrow_type):
        return f'NUMERIC({arrow_type.precision}, {arrow_type.scale})'
    if t.is_timestamp(arrow_type):
        return 'TIMESTAMPTZ' if arrow_type.tz else 'TIMESTAMP'
    type_map: tuple[tuple[Callable[[Any], bool], str], ...] = (
        (t.is_date, 'DATE'),
        (t.is_time, 'TIME'),
        (lambda dt: t.is_int8(dt) or t.is_int16(dt) or t.is_uint8(dt), 'SMALLINT'),
        (lambda dt: t.is_int32(dt) or t.is_uint16(dt), 'INTEGER'),
        (lambda dt: t.is_int64(dt) or t.is_uint32(dt), 'BIGINT'),
        (t.is_uint64, 'NUMERIC(20, 0)'),
        (lambda dt: t.is_float16(dt) or t.is_float32(dt), 'REAL'),
        (t.is_float64, 'DOUBLE PRECISION'),
        (t.is_boolean, 'BOOLEAN'),
        (
            lambda dt: (
                t.is_binary(dt) or t.is_large_binary(dt) or t.is_fixed_size_binary(dt)
            ),
            'BYTEA',
        ),
        (lambda dt: _is_nested_arrow_type(pa, dt), 'JSONB'),
    )
    return next((pg_t for pred, pg_t in type_map if pred(arrow_type)), 'TEXT')


def _pg_type_family(pg_type: str) -> str:
    base = pg_type.strip().lower().split('(', 1)[0].strip()
    return _PG_FAMILY_MAP.get(base, base)


def _pg_types_compatible(
    pa: ModuleType,
    arrow_type: pa.DataType,
    source_pg_type: str,
    existing_pg_type: str,
) -> bool:
    t = pa.types
    if t.is_dictionary(arrow_type):
        arrow_type = arrow_type.value_type
    if (
        t.is_null(arrow_type)
        or t.is_string(arrow_type)
        or t.is_large_string(arrow_type)
    ):
        return True
    src_fam = _pg_type_family(source_pg_type)
    dst_fam = _pg_type_family(existing_pg_type)
    if src_fam == dst_fam:
        return True
    return (src_fam, dst_fam) in _SAFE_PG_WIDENINGS


def _create_pg_table(
    cur: Any,  # noqa: ANN401
    tid: Any,  # noqa: ANN401
    target_cols: Sequence[tuple[str, str]],
) -> None:
    from airsql.backends.postgres import _cdef, _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    defs = pg_sql.SQL(', ').join(_cdef(name, pg_t) for name, pg_t in target_cols)
    cur.execute(pg_sql.SQL('CREATE TABLE {} ({})').format(tid, defs))


def _validate_and_evolve_pg_schema(
    pa: ModuleType,
    cur: Any,  # noqa: ANN401
    tid: Any,  # noqa: ANN401
    existing_schema: Mapping[str, str],
    target_cols: Sequence[tuple[str, str]],
    arrow_types: Mapping[str, pa.DataType],
    *,
    evolve_schema: bool,
) -> list[str]:
    from airsql.backends.postgres import _cdef, _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    existing_lower = {
        name.lower(): (name, dtype) for name, dtype in existing_schema.items()
    }
    load_cols: list[str] = []
    missing_cols: list[tuple[str, str]] = []
    for col_name, src_pg_type in target_cols:
        match = existing_lower.get(col_name.lower())
        if match is None:
            missing_cols.append((col_name, src_pg_type))
            continue
        existing_name, existing_pg_type = match
        if not _pg_types_compatible(
            pa, arrow_types[col_name], src_pg_type, existing_pg_type
        ):
            raise ValueError(
                f'Incompatible type for column {col_name!r}: Parquet {src_pg_type} '
                f'vs existing PostgreSQL {existing_pg_type}'
            )
        load_cols.append(existing_name)
    if not load_cols and not (evolve_schema and missing_cols):
        raise ValueError(
            'No matching columns between Parquet source and target PostgreSQL table'
        )
    if evolve_schema:
        for col_name, pg_type in missing_cols:
            cur.execute(
                pg_sql.SQL('ALTER TABLE {} ADD COLUMN IF NOT EXISTS {}').format(
                    tid, _cdef(col_name, pg_type)
                )
            )
            load_cols.append(col_name)
    return load_cols


@dataclass(frozen=True, slots=True)
class _PgTableSpec:
    target_cols: tuple[tuple[str, str], ...]
    arrow_types: Mapping[str, pa.DataType]


def _prepare_pg_target(
    pa: ModuleType,
    backend: Any,  # noqa: ANN401
    cur: Any,  # noqa: ANN401
    target: Table,
    tid: Any,  # noqa: ANN401
    spec: _PgTableSpec,
    *,
    options: LoadOptions,
    has_rows: bool,
) -> list[str]:
    from airsql.backends.postgres import _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    exists = backend._exists(cur, target)
    if options.if_exists == 'fail':
        if exists:
            raise ValueError(f'Table {target} already exists')
        if has_rows or options.create_if_empty:
            _create_pg_table(cur, tid, spec.target_cols)
        return [name for name, _ in spec.target_cols]
    if options.if_exists == 'replace':
        cur.execute(pg_sql.SQL('DROP TABLE IF EXISTS {}').format(tid))
        if has_rows or options.create_if_empty or exists:
            _create_pg_table(cur, tid, spec.target_cols)
        return [name for name, _ in spec.target_cols]
    if not exists:
        if not options.create_if_missing:
            raise ValueError(f'Table {target} does not exist')
        if has_rows or options.create_if_empty:
            _create_pg_table(cur, tid, spec.target_cols)
        return [name for name, _ in spec.target_cols]
    existing_schema = backend._schema(cur, target)
    load_cols = _validate_and_evolve_pg_schema(
        pa,
        cur,
        tid,
        existing_schema,
        spec.target_cols,
        spec.arrow_types,
        evolve_schema=options.evolve_schema,
    )
    if options.if_exists == 'truncate':
        cur.execute(pg_sql.SQL('TRUNCATE TABLE {}').format(tid))
    return load_cols


def _normalize_array_for_pg_csv(
    pa: ModuleType,
    arr: pa.Array,
) -> pa.Array:
    while pa.types.is_dictionary(arr.type):
        arr = arr.dictionary_decode()
    t = arr.type
    if pa.types.is_decimal(t):
        return pa.array(
            [None if v is None else str(v) for v in arr.to_pylist()],
            type=pa.string(),
        )
    if (
        pa.types.is_binary(t)
        or pa.types.is_large_binary(t)
        or pa.types.is_fixed_size_binary(t)
    ):
        return pa.array(
            [None if v is None else f'\\x{bytes(v).hex()}' for v in arr.to_pylist()],
            type=pa.string(),
        )
    if pa.types.is_map(t):
        return pa.array(
            [
                None
                if v is None
                else json.dumps({str(k): val for k, val in v}, default=_json_default)
                for v in arr.to_pylist()
            ],
            type=pa.string(),
        )
    if _is_nested_arrow_type(pa, t):
        return pa.array(
            [
                None if v is None else json.dumps(v, default=_json_default)
                for v in arr.to_pylist()
            ],
            type=pa.string(),
        )
    if pa.types.is_timestamp(t):
        if t.unit == 'ns':
            arr = arr.cast(pa.timestamp('us', tz=t.tz), safe=False)
        return pa.array(
            [None if v is None else v.isoformat() for v in arr.to_pylist()],
            type=pa.string(),
        )
    return arr


def _batch_to_pg_csv_table(
    pa: ModuleType,
    batch: pa.RecordBatch,
    load_cols: Sequence[str],
    arrow_types: Mapping[str, pa.DataType],
    *,
    ts_col: str | None,
    load_ts_iso: str,
) -> pa.Table:
    batch_col_map = {name.lower(): name for name in batch.schema.names}
    arrays: list[pa.Array] = []
    out_names: list[str] = []
    for col in load_cols:
        out_names.append(col)
        if ts_col is not None and col.lower() == ts_col.lower():
            arrays.append(pa.array([load_ts_iso] * batch.num_rows, type=pa.string()))
            continue
        actual = batch_col_map.get(col.lower())
        if actual is None:
            arrays.append(pa.nulls(batch.num_rows, type=pa.string()))
            continue
        raw_arr = batch.column(actual)
        target_type = arrow_types.get(col, arrow_types.get(actual, raw_arr.type))
        if pa.types.is_null(raw_arr.type) and not pa.types.is_null(target_type):
            arrays.append(pa.nulls(batch.num_rows, type=pa.string()))
        else:
            arrays.append(_normalize_array_for_pg_csv(pa, raw_arr))
    return pa.Table.from_arrays(arrays, names=out_names)


def _load_postgres(
    backend: Any,  # noqa: ANN401
    target: Table,
    non_empty_paths: Sequence[ObjectStoragePath],
    unified_schema: pa.Schema,
    *,
    options: LoadOptions,
    conn_id: str | None,
    total_rows: int,
) -> int:
    from airsql.backends.postgres import _ident, _jc, _pg_sql  # noqa: PLC0415

    pa = _pa('load_parquet_to_table')
    pq = _pq('load_parquet_to_table')
    pacsv = _pacsv('load_parquet_to_table')
    pg_sql = _pg_sql()
    ts_col = options.timestamp_column.strip() if options.timestamp_column else None
    target_cols = [
        (field.name, _arrow_to_pg_type(pa, field.type)) for field in unified_schema
    ]
    arrow_types: dict[str, pa.DataType] = {
        field.name: field.type for field in unified_schema
    }
    if ts_col and ts_col.lower() not in {f.name.lower() for f in unified_schema}:
        target_cols.append((ts_col, 'TIMESTAMPTZ'))
        arrow_types[ts_col] = pa.timestamp('us', tz='UTC')
    load_ts_iso = datetime.now(UTC).isoformat()
    has_rows = total_rows > 0
    spec = _PgTableSpec(target_cols=tuple(target_cols), arrow_types=arrow_types)
    with backend._cur(commit=True) as cur:
        tid = _ident(target)
        load_cols = _prepare_pg_target(
            pa,
            backend,
            cur,
            target,
            tid,
            spec,
            options=options,
            has_rows=has_rows,
        )
        if not has_rows or not load_cols:
            return 0
        copy_sql = pg_sql.SQL(
            'COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER false)'
        ).format(tid, _jc('{c}', load_cols))
        with cur.copy(copy_sql) as cp:
            for path in non_empty_paths:
                with _open_seekable_stream(path, conn_id=conn_id) as (stream, _):
                    pf = pq.ParquetFile(stream)
                    for batch in pf.iter_batches(batch_size=options.batch_size):
                        if batch.num_rows == 0:
                            continue
                        csv_table = _batch_to_pg_csv_table(
                            pa,
                            batch,
                            load_cols,
                            arrow_types,
                            ts_col=ts_col,
                            load_ts_iso=load_ts_iso,
                        )
                        buf = io.BytesIO()
                        pacsv.write_csv(
                            csv_table,
                            buf,
                            write_options=pacsv.WriteOptions(include_header=False),
                        )
                        cp.write(buf.getvalue())
        rc = cur.rowcount
        return (
            rc
            if isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0
            else total_rows
        )


@contextmanager
def _open_bq_parquet_stream(
    path: ObjectStoragePath,
    *,
    conn_id: str | None,
    ts_col: str | None,
    load_ts: datetime,
) -> Generator[IO[bytes]]:
    pa = _pa('load_parquet_to_table')
    pq = _pq('load_parquet_to_table')
    with _open_seekable_stream(path, conn_id=conn_id) as (stream, _):
        if ts_col is None:
            yield stream
            return
        pf = pq.ParquetFile(stream)
        with tempfile.SpooledTemporaryFile(max_size=_SPOOL_MAX_BYTES) as spool:
            base_fields = [f for f in pf.schema_arrow if f.name != ts_col]
            out_schema = pa.schema([
                *base_fields,
                pa.field(ts_col, pa.timestamp('us', tz='UTC')),
            ])
            with pq.ParquetWriter(spool, out_schema) as writer:
                for batch in pf.iter_batches():
                    cols = [batch.column(f.name) for f in base_fields]
                    ts_arr = pa.array(
                        [load_ts] * batch.num_rows,
                        type=pa.timestamp('us', tz='UTC'),
                    )
                    cols.append(ts_arr)
                    writer.write_table(pa.Table.from_arrays(cols, schema=out_schema))
            spool.seek(0)
            yield cast('IO[bytes]', spool)


def _evolve_bq_dest_schema(
    cl: Any,  # noqa: ANN401
    stage_tid: str,
    dst: str,
) -> None:
    get_table = getattr(cl, 'get_table', None)
    update_table = getattr(cl, 'update_table', None)
    if not (callable(get_table) and callable(update_table)):
        return
    dst_table = get_table(dst)
    stg_table = get_table(stage_tid)
    existing_names = {field.name.lower() for field in dst_table.schema}
    new_fields = [
        field for field in stg_table.schema if field.name.lower() not in existing_names
    ]
    if new_fields:
        dst_table.schema = [*dst_table.schema, *new_fields]
        update_table(dst_table, ['schema'])


def _load_bq_job_rows(job: object, default_rows: int) -> int:
    out_rows = getattr(job, 'output_rows', None)
    if isinstance(out_rows, int) and not isinstance(out_rows, bool) and out_rows >= 0:
        return out_rows
    return default_rows


@dataclass(frozen=True, slots=True, kw_only=True)
class _BqLoadCtx:
    bq: ModuleType
    cl: Any
    dst: str
    loc: str
    options: LoadOptions
    conn_id: str | None
    wd: str
    cd: str
    exists: bool
    ts_col: str | None
    load_ts: datetime
    timeout: float
    total_rows: int


def _load_bigquery_multi_shard(
    ctx: _BqLoadCtx,
    expanded: Sequence[ObjectStoragePath],
) -> int:
    bq = ctx.bq
    stage_tid = f'{ctx.dst}_airsql_stg_{uuid4().hex[:12]}'
    try:
        for idx, path in enumerate(expanded):
            stg_kw: dict[str, Any] = {
                'source_format': bq.SourceFormat.PARQUET,
                'write_disposition': 'WRITE_TRUNCATE' if idx == 0 else 'WRITE_APPEND',
                'create_disposition': 'CREATE_IF_NEEDED',
            }
            if idx > 0 and hasattr(bq, 'SchemaUpdateOption'):
                stg_kw['schema_update_options'] = [
                    bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION
                ]
            with _open_bq_parquet_stream(
                path,
                conn_id=ctx.conn_id,
                ts_col=ctx.ts_col,
                load_ts=ctx.load_ts,
            ) as stream:
                job = ctx.cl.load_table_from_file(
                    stream,
                    stage_tid,
                    job_config=bq.LoadJobConfig(**stg_kw),
                    location=ctx.loc,
                )
                job.result(timeout=ctx.timeout)
        if (
            ctx.options.evolve_schema
            and ctx.options.if_exists == 'append'
            and ctx.exists
        ):
            _evolve_bq_dest_schema(ctx.cl, stage_tid, ctx.dst)
        copy_job = ctx.cl.copy_table(
            stage_tid,
            ctx.dst,
            job_config=bq.CopyJobConfig(
                write_disposition=ctx.wd,
                create_disposition=ctx.cd,
            ),
            location=ctx.loc,
        )
        copy_job.result(timeout=ctx.timeout)
        return _load_bq_job_rows(copy_job, ctx.total_rows)
    finally:
        ctx.cl.delete_table(stage_tid, not_found_ok=True)


def _load_bigquery(
    backend: Any,  # noqa: ANN401
    target: Table,
    expanded: Sequence[ObjectStoragePath],
    *,
    options: LoadOptions,
    conn_id: str | None,
    total_rows: int,
) -> int:
    bq = _bq('load_parquet_to_table')
    cl, dst, loc = backend._ctx(target)
    wd_map = {
        'append': 'WRITE_APPEND',
        'replace': 'WRITE_TRUNCATE',
        'truncate': 'WRITE_TRUNCATE',
        'fail': 'WRITE_EMPTY',
    }
    wd = wd_map[options.if_exists]
    cd = 'CREATE_IF_NEEDED' if options.create_if_missing else 'CREATE_NEVER'
    exists = bool(backend.table_exists(target))
    has_rows = total_rows > 0
    if options.if_exists == 'fail' and exists:
        raise ValueError(f'Table {target} already exists')
    if not has_rows and not options.create_if_empty and not exists:
        return 0
    if not has_rows and options.if_exists == 'append' and exists:
        return 0
    tmo_ms = getattr(backend, 'job_timeout_ms', None)
    timeout = (tmo_ms / 1000.0) if tmo_ms is not None else _DEFAULT_BQ_TIMEOUT_S
    ts_col = options.timestamp_column.strip() if options.timestamp_column else None
    load_ts = datetime.now(UTC)
    load_kw: dict[str, Any] = {
        'source_format': bq.SourceFormat.PARQUET,
        'write_disposition': wd,
        'create_disposition': cd,
    }
    if options.evolve_schema and options.if_exists == 'append':
        load_kw['schema_update_options'] = [bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
    all_native_gcs = ts_col is None and all(
        storage.is_gcs_path(p)
        and not storage.has_custom_attached_fs(p, conn_id=conn_id)
        for p in expanded
    )
    if all_native_gcs:
        uris = [storage.to_gcs_uri(p) for p in expanded]
        job = cl.load_table_from_uri(
            uris,
            dst,
            job_config=bq.LoadJobConfig(**load_kw),
            location=loc,
        )
        job.result(timeout=timeout)
        return _load_bq_job_rows(job, total_rows)
    if len(expanded) == 1:
        with _open_bq_parquet_stream(
            expanded[0], conn_id=conn_id, ts_col=ts_col, load_ts=load_ts
        ) as stream:
            job = cl.load_table_from_file(
                stream,
                dst,
                job_config=bq.LoadJobConfig(**load_kw),
                location=loc,
            )
            job.result(timeout=timeout)
        return _load_bq_job_rows(job, total_rows)
    ctx = _BqLoadCtx(
        bq=bq,
        cl=cl,
        dst=dst,
        loc=loc,
        options=options,
        conn_id=conn_id,
        wd=wd,
        cd=cd,
        exists=exists,
        ts_col=ts_col,
        load_ts=load_ts,
        timeout=timeout,
        total_rows=total_rows,
    )
    return _load_bigquery_multi_shard(ctx, expanded)


def load_parquet_to_table(
    backend: Backend,
    target: Table,
    source: object,
    *,
    options: LoadOptions,
    log: object = None,
) -> LoadExecutionResult:
    """Stream Parquet object(s) into a PostgreSQL or BigQuery table."""
    _ = log
    t0 = time.monotonic()
    validate_load_options(options)
    resolved = resolve_load_source(
        source,
        storage_conn_id=options.storage_conn_id,
        dry_run=options.dry_run,
    )
    if options.dry_run:
        return LoadExecutionResult(
            summary=OperationSummary(
                'load', 0, 0, 0, 0.0, None, 'parquet', dry_run=True
            ),
            loaded_uris=resolved.paths,
        )
    expanded = _expand_all_paths(resolved)
    unified_schema, total_rows, total_bytes, non_empty_paths = _inspect_parquet_sources(
        expanded, conn_id=resolved.storage_conn_id
    )
    if backend.dialect == 'postgres':
        loaded_rows = _load_postgres(
            backend,
            target,
            non_empty_paths,
            unified_schema,
            options=options,
            conn_id=resolved.storage_conn_id,
            total_rows=total_rows,
        )
    elif backend.dialect == 'bigquery':
        loaded_rows = _load_bigquery(
            backend,
            target,
            expanded,
            options=options,
            conn_id=resolved.storage_conn_id,
            total_rows=total_rows,
        )
    else:
        raise ValueError(f'Unsupported backend dialect: {backend.dialect!r}')
    dt = time.monotonic() - t0
    loaded_uris = tuple(storage.to_asset_uri(p) for p in expanded)
    summary = OperationSummary(
        'load',
        total_rows,
        loaded_rows,
        0,
        dt,
        total_bytes / _BYTES_PER_MB,
        'parquet',
        bytes_processed=total_bytes,
    )
    return LoadExecutionResult(summary=summary, loaded_uris=loaded_uris)
