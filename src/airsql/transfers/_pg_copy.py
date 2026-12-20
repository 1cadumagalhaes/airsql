"""Streaming PostgreSQL <-> GCS engine powered by psycopg3 COPY and PyArrow."""

from __future__ import annotations

import csv
import datetime
import hashlib
import inspect
import io
import json
import logging
import math
import re
import tempfile
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path, PurePosixPath
from typing import IO, TYPE_CHECKING, Any, assert_never, cast

from airsql import modes
from airsql._extras import optional_exception_types, require_module
from airsql.enums import PostgresExportFormat
from airsql.schema import (
    SchemaContractError,
    SchemaSpec,
    column_spec_to_postgres_ddl,
    evaluate_schema_contract,
    schema_from_arrow,
    schema_from_postgres_columns,
)
from airsql.transfers import _common as cmn

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
    from types import ModuleType
    from typing import LiteralString

    import pyarrow as pa
    from airflow.providers.google.cloud.hooks.gcs import GCSHook
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg import Copy, Cursor, sql
    from psycopg.sql import Identifier

    from airsql.schema import SchemaContract, SchemaDiff

    type _Cur = Cursor[Any]
    type _Map = Mapping[str, str]
    type _Seq = Sequence[str]
    type _Strat = modes.LoadStrategy
    type _TC = modes.TableCreation
    type _Eng = modes.ExportEngine
    type _Sum = modes.OperationSummary
    type _Gcs = tuple[GCSHook, str, str, str, bool]
else:
    GCSHook: Any = None
    PostgresHook: Any = None

_logger, _RW, _CHUNK = logging.getLogger(__name__), cmn.raw_sql, 4 * 1024 * 1024
_JSONL_CHUNK = 1024 * 1024
_I64_MIN, _I64_MAX = -(1 << 63), (1 << 63) - 1
_PART_KEY_MAX_LEN = 18
_MIN_QUOTED_LEN = 2
_PART_ROW_BOUND_IDX = 2
_INT_PG = frozenset({
    'int2',
    'int4',
    'int8',
    'smallint',
    'integer',
    'bigint',
    'serial',
    'bigserial',
    'smallserial',
})
_NUMERIC_PG = frozenset({'numeric', 'decimal'})
_FLOAT_PG = frozenset({'float4', 'float8', 'real', 'double precision'})
_BOOL_PG = frozenset({'bool', 'boolean'})
_TEMPORAL_PG = frozenset({'date', 'time', 'timetz', 'timestamp', 'timestamptz'})
_TEXT_PG = frozenset({'uuid', 'inet', 'cidr', 'macaddr'})
_TS_TYPES = frozenset({
    'TIMESTAMP',
    'TIMESTAMPTZ',
    'TIMESTAMP WITH TIME ZONE',
    'TIMESTAMP WITHOUT TIME ZONE',
})
_MIME = {'csv': 'text/csv', 'jsonl': 'application/x-ndjson'}
_SNAPSHOT_LOCK_NS = 0x4153514C
_SNAPSHOT_RELKINDS = frozenset({'r', 'p'})
_PART_TRANS = str.maketrans({' ': '_', '-': '', ':': '', '+': '', '.': ''})
_OP: dict[type[modes.LoadStrategy], str] = {
    modes.LoadAppend: 'append',
    modes.LoadReplace: 'replace',
    modes.LoadReaderSafeReplace: 'reader_safe_replace',
    modes.LoadDeleteInsert: 'delete_insert',
    modes.LoadUpsert: 'upsert',
    modes.LoadPartitionSwap: 'partition_swap',
}
_PQ_SUB = (
    'SELECT n.nspname, c.relname, pg_get_expr(c.relpartbound, c.oid) '
    'FROM pg_inherits i '
    'JOIN pg_class c ON c.oid = i.inhrelid '
    'JOIN pg_namespace n ON n.oid = c.relnamespace '
    'WHERE i.inhparent = to_regclass(%s)'
)
_CSV_SCAN_CHUNK = 64 * 1024
_ASCII_WS = b' \t\r\n'
_PART_BOUND_RE = re.compile(
    r'FOR\s+VALUES\s+FROM\s+\((.+?)\)\s+TO\s+\((.+?)\)',
    re.IGNORECASE,
)
_DESTRUCTIVE_STRATEGIES = (
    modes.LoadReplace,
    modes.LoadReaderSafeReplace,
    modes.LoadDeleteInsert,
    modes.LoadUpsert,
    modes.LoadPartitionSwap,
)


@dataclass(frozen=True, slots=True)
class ExportResult:
    gcs_uri: str
    object_name: str
    export_format: str
    schema_filename: str | None
    summary: _Sum
    uploaded_objects: Mapping[str, object] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _Load:
    cur: _Cur
    s: str
    t: str
    tgt: Identifier
    st: _Strat
    tc: _TC
    lto: int | str | None
    grant: bool


def _pa() -> ModuleType:
    return require_module(
        'pyarrow',
        extra='dataframe',
        package='pyarrow',
        feature='GCS/PostgreSQL Arrow transfer',
    )


def _pc() -> ModuleType:
    return require_module(
        'pyarrow.compute',
        extra='dataframe',
        package='pyarrow',
        feature='GCS/PostgreSQL Arrow transfer',
    )


def _pacsv() -> ModuleType:
    return require_module(
        'pyarrow.csv',
        extra='dataframe',
        package='pyarrow',
        feature='GCS/PostgreSQL Arrow transfer',
    )


def _pq() -> ModuleType:
    return require_module(
        'pyarrow.parquet',
        extra='dataframe',
        package='pyarrow',
        feature='GCS/PostgreSQL Arrow transfer',
    )


def _pt() -> ModuleType:
    return require_module(
        'pyarrow.types',
        extra='dataframe',
        package='pyarrow',
        feature='GCS/PostgreSQL Arrow transfer',
    )


def _pg_sql() -> ModuleType:
    return require_module(
        'psycopg.sql',
        extra='postgres',
        package='psycopg',
        feature='PostgreSQL COPY transfer',
    )


def _arrow_cast_errs() -> tuple[type[Exception], ...]:
    pa = _pa()
    return (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError)


def _nested_arrow_types() -> tuple[type, ...]:
    pa = _pa()
    return (pa.StructType, pa.ListType, pa.LargeListType, pa.MapType)


def _arrow_pg_map() -> tuple[tuple[Callable[[pa.DataType], bool], str], ...]:
    pt = _pt()
    return (
        (pt.is_int64, 'BIGINT'),
        (pt.is_uint32, 'BIGINT'),
        (pt.is_uint64, 'BIGINT'),
        (pt.is_integer, 'INTEGER'),
        (pt.is_floating, 'DOUBLE PRECISION'),
        (pt.is_decimal, 'NUMERIC'),
        (pt.is_boolean, 'BOOLEAN'),
        (pt.is_date, 'DATE'),
        (pt.is_time, 'TIME'),
        (pt.is_binary, 'BYTEA'),
        (pt.is_large_binary, 'BYTEA'),
    )


def _pg_hook_cls() -> Callable[..., Any]:
    return PostgresHook if PostgresHook is not None else cmn.get_postgres_hook_cls()


def _gcs_hook_cls() -> Callable[..., Any]:
    return GCSHook if GCSHook is not None else cmn.get_gcs_hook_cls()


def _exec(cur: _Cur, tmpl: LiteralString, *args: sql.Composable) -> None:
    SQL = _pg_sql().SQL
    cur.execute(SQL(tmpl).format(*args) if args else tmpl)


def _hooks(
    pg_h: PostgresHook | str, gcs_h: GCSHook | str
) -> tuple[PostgresHook, GCSHook]:
    pg = _pg_hook_cls()(postgres_conn_id=pg_h) if isinstance(pg_h, str) else pg_h
    gcs = _gcs_hook_cls()(gcp_conn_id=gcs_h) if isinstance(gcs_h, str) else gcs_h
    return pg, gcs


def _supports_kwarg(fn: object, kwarg: str) -> bool:
    if not callable(fn):
        return False
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    return kwarg in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )


def _gcs_blob(h: GCSHook, b: str, o: str) -> tuple[Any, Any]:
    gc = getattr(h, 'get_conn', None)
    if not callable(gc):
        return None, None
    client = gc()
    bucket_fn = getattr(client, 'bucket', None)
    if not callable(bucket_fn):
        return None, None
    bucket_obj = bucket_fn(b)
    blob_fn = getattr(bucket_obj, 'blob', None)
    blob = blob_fn(o) if callable(blob_fn) else None
    return bucket_obj, blob


def _open_blob_stream(
    h: GCSHook, b: str, o: str, m: str, *, create_only: bool
) -> tuple[Any, IO[bytes]] | None:
    _, blob = _gcs_blob(h, b, o)
    open_fn = getattr(blob, 'open', None) if blob is not None else None
    if not callable(open_fn):
        return None
    open_kw: dict[str, Any] = {}
    if 'w' in m and create_only and _supports_kwarg(open_fn, 'if_generation_match'):
        open_kw['if_generation_match'] = 0
    s = open_fn(m, **open_kw)
    return (blob, cast('IO[bytes]', s)) if isinstance(s, io.IOBase) else None


def _blob_generation(blob: object) -> object:
    """Return the blob's generation, recovering it after a streamed upload.

    ``BlobWriter.close()`` finalizes the resumable upload without refreshing the
    blob properties, so ``blob.generation`` stays unset. The receipt needs the
    real generation to delete the object with a generation precondition, so
    reload the metadata once the stream is closed.
    """
    gen = getattr(blob, 'generation', None)
    if gen is not None:
        return gen
    reload_fn = getattr(blob, 'reload', None)
    if not callable(reload_fn):
        return None
    try:
        reload_fn()
    except optional_exception_types(('google.api_core.exceptions', 'NotFound')):
        return None
    return getattr(blob, 'generation', None)


def _open_stream_if_allowed(
    h: GCSHook,
    b: str,
    o: str,
    m: str,
    *,
    vt: bool,
    create_only: bool,
) -> tuple[Any, IO[bytes]] | None:
    if vt:
        return None
    return _open_blob_stream(h, b, o, m, create_only=create_only)


def _upload_file_to_gcs(
    h: GCSHook,
    b: str,
    o: str,
    file_obj: IO[bytes],
    *,
    mime: str = '',
    create_only: bool = False,
    filename: str | None = None,
) -> object:
    _, blob = _gcs_blob(h, b, o)
    upload_fn = getattr(blob, 'upload_from_file', None) if blob is not None else None
    if callable(upload_fn):
        kw: dict[str, Any] = {}
        if mime and _supports_kwarg(upload_fn, 'content_type'):
            kw['content_type'] = mime
        if create_only and _supports_kwarg(upload_fn, 'if_generation_match'):
            kw['if_generation_match'] = 0
        file_obj.seek(0)
        upload_fn(file_obj, **kw)
        return getattr(blob, 'generation', None)
    if filename is not None:
        h.upload(bucket_name=b, object_name=o, filename=filename, mime_type=mime)
    else:
        file_obj.seek(0)
        h.upload(bucket_name=b, object_name=o, data=file_obj.read(), mime_type=mime)
    return getattr(blob, 'generation', None) if blob is not None else None


@contextmanager
def _open_gcs(
    h: GCSHook,
    b: str,
    o: str,
    m: str,
    mime: str = '',
    *,
    vt: bool = False,
    create_only: bool = False,
    receipt: dict[str, object] | None = None,
) -> Generator[IO[bytes]]:
    if (
        opened := _open_stream_if_allowed(h, b, o, m, vt=vt, create_only=create_only)
    ) is not None:
        blob, s = opened
        try:
            with s:
                yield s
        except optional_exception_types((
            'google.api_core.exceptions',
            'PreconditionFailed',
        )):
            raise
        except Exception:
            if receipt is not None and 'w' in m:
                receipt[o] = getattr(blob, 'generation', None)
            raise
        if receipt is not None and 'w' in m:
            receipt[o] = _blob_generation(blob)
        return
    with tempfile.NamedTemporaryFile(suffix=Path(o).suffix or '.dat') as tmp:
        if m == 'rb':
            dl = h.download(bucket_name=b, object_name=o, filename=tmp.name)
            if isinstance(dl, (bytes, bytearray)):
                tmp.write(dl)
                tmp.flush()
            tmp.seek(0)
            yield tmp
        else:
            yield tmp
            tmp.flush()
            gen = _upload_file_to_gcs(
                h, b, o, tmp, mime=mime, create_only=create_only, filename=tmp.name
            )
            if receipt is not None:
                receipt[o] = gen


def _timeouts(cur: _Cur, lto: int | str | None, sto: int | str | None) -> None:
    if sto is not None:
        cur.execute("SELECT set_config('statement_timeout', %s, true)", (str(sto),))
    if lto is not None:
        cur.execute("SELECT set_config('lock_timeout', %s, true)", (str(lto),))


def _trunc_utf8(text: str, max_bytes: int) -> str:
    raw = text.encode('utf-8')
    if len(raw) <= max_bytes:
        return text
    return raw[:max_bytes].decode('utf-8', errors='ignore')


def _temp_name(prefix: str, base: str, salt: str = '') -> str:
    h = hashlib.sha1(
        f'{time.time_ns()}:{salt}'.encode(), usedforsecurity=False
    ).hexdigest()[:12]
    ml = max(1, cmn.POSTGRES_IDENTIFIER_MAX_LENGTH - len(prefix) - len(h) - 2)
    return f'{prefix}_{_trunc_utf8(base, ml)}_{h}'


def _partition_name(table: str, key_str: str) -> str:
    norm = f'neg_{key_str[1:]}' if key_str.startswith('-') else key_str
    clean = norm.translate(_PART_TRANS)
    digest = hashlib.sha256(key_str.encode('utf-8')).hexdigest()[:8]
    full = f'{table}_{clean}_{digest}'
    if len(full.encode('utf-8')) <= cmn.POSTGRES_IDENTIFIER_MAX_LENGTH:
        return full
    tail = (
        f'_{clean}_{digest}'
        if len(clean.encode('utf-8')) <= _PART_KEY_MAX_LEN
        else f'_{digest}'
    )
    budget = max(1, cmn.POSTGRES_IDENTIFIER_MAX_LENGTH - len(tail.encode('utf-8')))
    return f'{_trunc_utf8(table, budget)}{tail}'


def _pg_col_type(
    col: str, t: pa.DataType | None, ct: modes.CreateTable, dflt: str = 'TEXT'
) -> str:
    if col in ct.type_overrides:
        return ct.type_overrides[col]
    if (bq := ct.source_schema.get(col, '').upper()) in cmn.BQ_TO_PG_TYPE_MAP:
        return cmn.BQ_TO_PG_TYPE_MAP[bq]
    if t is None:
        return dflt
    if _pt().is_timestamp(t):
        return 'TIMESTAMPTZ' if t.tz else 'TIMESTAMP'
    return (
        'JSONB'
        if isinstance(t, _nested_arrow_types())
        else next((p for f, p in _arrow_pg_map() if f(t)), 'TEXT')
    )


def _create_tbl(ld: _Load, inc: pa.Schema, ct: modes.CreateTable) -> None:
    SQL, Identifier = _pg_sql().SQL, _pg_sql().Identifier
    pc_ = ld.st.column if isinstance(ld.st, modes.LoadPartitionSwap) else None
    els: list[sql.Composable] = []
    for f in inc:
        pt_ = _pg_col_type(f.name, f.type, ct, 'DATE' if f.name == pc_ else 'TEXT')
        els.append(SQL('{} {}').format(Identifier(f.name), _RW(pt_)))
    if ct.primary_key:
        els.append(
            SQL('PRIMARY KEY ({})').format(
                SQL(', ').join(Identifier(c) for c in ct.primary_key)
            )
        )
    q = SQL('CREATE TABLE {} ({})').format(ld.tgt, SQL(', ').join(els))
    ld.cur.execute(
        SQL('{} PARTITION BY RANGE ({})').format(q, Identifier(pc_)) if pc_ else q
    )


def _with_source_columns(inc: pa.Schema, source_schema: _Map) -> pa.Schema:
    pa = _pa()
    missing = [
        pa.field(name, pa.null()) for name in source_schema if name not in inc.names
    ]
    return pa.schema([*inc, *missing]) if missing else inc


def _ensure_table(ld: _Load, inc: pa.Schema) -> dict[str, str]:
    qe = 'SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name=%s)'
    ld.cur.execute(qe, (ld.s, ld.t))
    exists = bool((row := ld.cur.fetchone()) and row[0])
    if not exists:
        if not isinstance(ld.tc, modes.CreateTable):
            raise ValueError(f'Table {ld.s}.{ld.t} missing.')
        _create_tbl(ld, inc, ld.tc)
    qc = 'SELECT column_name, udt_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position'
    ld.cur.execute(qc, (ld.s, ld.t))
    cols = {str(r[0]): str(r[1]) for r in ld.cur.fetchall()}
    if exists and isinstance(ld.tc, modes.CreateTable) and ld.tc.evolve_schema:
        qa: LiteralString = 'ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}'
        for f in inc:
            if f.name not in cols:
                pt_ = _pg_col_type(f.name, f.type, ld.tc)
                _exec(ld.cur, qa, ld.tgt, _pg_sql().Identifier(f.name), _RW(pt_))
                cols[f.name] = pt_.lower()
    return cols


def _map_py(arr: pa.Array[Any], fn: Callable[[Any], str]) -> pa.Array[Any]:
    pa = _pa()
    vals = [None if v is None else fn(v) for v in arr.to_pylist()]
    return pa.array(vals, type=pa.string())


def _parse_str_decimal(val: str, target_label: str) -> Decimal | None:
    s = val.strip()
    if not s:
        return None
    try:
        d = Decimal(s)
    except InvalidOperation as exc:
        raise ValueError(f'Invalid {target_label} value {val!r}') from exc
    if not d.is_finite():
        raise ValueError(f'Non-finite value {val!r} invalid for {target_label}')
    return d


def _parse_decimal(val: object, target_label: str) -> Decimal | None:
    d: Decimal | None = None
    if isinstance(val, str):
        return _parse_str_decimal(val, target_label)
    if isinstance(val, int) and not isinstance(val, bool):
        d = Decimal(val)
    elif isinstance(val, float):
        if math.isnan(val):
            return None
        if math.isfinite(val):
            d = Decimal(str(val))
    elif isinstance(val, Decimal) and val.is_finite():
        d = val
    elif val is not None:
        raise ValueError(f'Invalid {target_label} value {val!r}')
    if val is not None and d is None:
        raise ValueError(f'Non-finite value {val!r} invalid for {target_label}')
    return d


def _to_exact_int64(val: object) -> int | None:
    d = _parse_decimal(val, 'integer')
    if d is None:
        return None
    if d != d.to_integral_value():
        raise ValueError(
            f'Fractional value {val!r} cannot be loaded into integer column'
        )
    n = int(d)
    if n < _I64_MIN or n > _I64_MAX:
        raise ValueError(f'Integer value {val!r} overflows 64-bit signed range')
    return n


def _to_exact_decimal_str(val: object) -> str | None:
    d = _parse_decimal(val, 'numeric')
    if d is None:
        return None
    return val.strip() if isinstance(val, str) else str(d)


def _cast_int64(arr: pa.Array[Any]) -> pa.Array[Any]:
    pa, pt = _pa(), _pt()
    t = arr.type
    if pt.is_integer(t) and not pt.is_uint64(t):
        return arr
    return pa.array([_to_exact_int64(v) for v in arr.to_pylist()], type=pa.int64())


def _cast_numeric(arr: pa.Array[Any]) -> pa.Array[Any]:
    pa, pt = _pa(), _pt()
    t = arr.type
    if pt.is_decimal(t) or (pt.is_integer(t) and not pt.is_uint64(t)):
        return arr
    return pa.array(
        [_to_exact_decimal_str(v) for v in arr.to_pylist()], type=pa.string()
    )


def _cast_str(arr: pa.Array[Any], pg_lower: str) -> pa.Array[Any]:
    pa, pc = _pa(), _pc()
    if pg_lower in _FLOAT_PG:
        return pc.cast(arr, pa.float64())
    if pg_lower in _BOOL_PG:
        return pc.cast(pc.call_function('utf8_lower', [arr]), pa.bool_())
    return arr


def _dumps_json_scalar(val: object) -> str:
    if val is None:
        out = 'null'
    elif isinstance(val, bool):
        out = 'true' if val else 'false'
    elif isinstance(val, int):
        out = str(val)
    elif isinstance(val, Decimal):
        if not val.is_finite():
            raise ValueError(f'Non-finite Decimal value {val!r} is not valid JSON')
        out = str(val)
    elif isinstance(val, float):
        if not math.isfinite(val):
            raise ValueError(f'Non-finite float value {val!r} is not valid JSON')
        out = json.dumps(val)
    elif isinstance(val, (datetime.datetime, datetime.date)):
        out = json.dumps(val.isoformat())
    else:
        out = json.dumps(val)
    return out


def _dumps_json_lossless(val: object) -> str:
    if isinstance(val, dict):
        items = (
            f'{json.dumps(k if isinstance(k, str) else str(k))}: '
            f'{_dumps_json_lossless(v)}'
            for k, v in val.items()
        )
        return '{' + ', '.join(items) + '}'
    if isinstance(val, (list, tuple)):
        return '[' + ', '.join(_dumps_json_lossless(item) for item in val) + ']'
    return _dumps_json_scalar(val)


def _normalize_arrow_column(arr: pa.Array[Any], pg_type: str) -> pa.Array[Any]:
    pa, pt = _pa(), _pt()
    t, pg_lower = arr.type, pg_type.lower()
    out: pa.Array[Any] = arr
    if pt.is_null(t):
        out = pa.nulls(len(arr), type=pa.string())
    elif isinstance(t, _nested_arrow_types()):
        out = _map_py(arr, _dumps_json_lossless)
    elif pt.is_binary(t) or pt.is_large_binary(t):
        out = _map_py(arr, lambda v: f'\\x{v.hex()}')
    elif pg_lower in _INT_PG:
        out = _cast_int64(arr)
    elif pg_lower in _NUMERIC_PG:
        out = _cast_numeric(arr)
    elif pt.is_string(t) or pt.is_large_string(t):
        out = _cast_str(arr, pg_lower)
    return out


def _jsonl_col_array(vals: list[Any]) -> pa.Array[Any]:
    pa = _pa()
    if all(v is None for v in vals):
        return pa.nulls(len(vals), type=pa.null())
    if any(isinstance(v, Decimal) for v in vals) and all(
        v is None or (isinstance(v, (int, Decimal)) and not isinstance(v, bool))
        for v in vals
    ):
        norm = [Decimal(v) if isinstance(v, int) else v for v in vals]
        try:
            return pa.array(norm)
        except (*_arrow_cast_errs(), OverflowError):
            return pa.array(
                [None if v is None else str(v) for v in vals], type=pa.string()
            )
    try:
        return pa.array(vals)
    except (*_arrow_cast_errs(), OverflowError, TypeError):
        return pa.array([None if v is None else str(v) for v in vals], type=pa.string())


def _rows_to_batch(
    rows: list[dict[str, Any]], fallback_cols: _Seq | None = None
) -> pa.RecordBatch:
    keys = list(dict.fromkeys(k for r in rows for k in r))
    if not keys and fallback_cols:
        keys = list(fallback_cols)
    arrs = [_jsonl_col_array([r.get(k) for r in rows]) for k in keys]
    return _pa().record_batch(arrs, names=keys)


def _jsonl_record(line: bytes) -> dict[str, Any]:
    d = json.loads(line, parse_float=Decimal)
    if not isinstance(d, dict):
        raise ValueError('JSONL lines must be JSON objects')  # noqa: TRY004
    return {
        k: _dumps_json_lossless(v) if isinstance(v, (dict, list)) else v
        for k, v in d.items()
    }


def _jsonl_records(stream: IO[bytes]) -> Iterator[dict[str, Any]]:
    buf = b''
    while chunk := stream.read(_JSONL_CHUNK):
        buf += chunk
        lines = buf.split(b'\n')
        buf = lines.pop()
        for line in lines:
            if s := line.strip():
                yield _jsonl_record(s)
    if s := buf.strip():
        yield _jsonl_record(s)


def _jsonl_batches(
    stream: IO[bytes], bsz: int, fallback_cols: _Seq | None = None
) -> Iterator[pa.RecordBatch]:
    rows: list[dict[str, Any]] = []
    for rec in _jsonl_records(stream):
        rows.append(rec)
        if len(rows) >= bsz:
            yield _rows_to_batch(rows, fallback_cols)
            rows = []
    if rows:
        yield _rows_to_batch(rows, fallback_cols)


def _merge_field_type(name: str, schemas: list[pa.Schema]) -> pa.DataType:
    pa, pt = _pa(), _pt()
    types = [
        f.type
        for sch in schemas
        if (idx := sch.get_field_index(name)) != -1
        and not pt.is_null((f := sch.field(idx)).type)
    ]
    if not types:
        return pa.null()
    if len(types) == 1:
        return types[0]
    try:
        merged = pa.unify_schemas(
            [pa.schema([(name, t)]) for t in types], promote_options='permissive'
        )
        return merged.field(0).type
    except _arrow_cast_errs():
        return pa.string()


def _unify_schemas(schemas: list[pa.Schema]) -> pa.Schema:
    pa = _pa()
    try:
        return pa.unify_schemas(schemas, promote_options='permissive')
    except _arrow_cast_errs():
        names = list(dict.fromkeys(f.name for sch in schemas for f in sch))
        return pa.schema([(n, _merge_field_type(n, schemas)) for n in names])


def _arrow_batches(
    stream: IO[bytes], fmt: str, bsz: int, fallback_cols: _Seq | None = None
) -> tuple[pa.Schema, Iterator[pa.RecordBatch]]:
    pa = _pa()
    if fmt == 'parquet':
        pf = _pq().ParquetFile(stream)
        return pf.schema_arrow, pf.iter_batches(batch_size=bsz)
    if fmt == 'csv':
        pacsv = _pacsv()
        start_pos = stream.tell()
        if not (hdr := _read_csv_header(stream)):
            return pa.schema([]), iter(())
        cols = next(csv.reader([hdr.decode('utf-8-sig')]), [])
        if not cols:
            return pa.schema([]), iter(())
        stream.seek(start_pos)
        opts = pacsv.ConvertOptions(column_types={c: pa.string() for c in cols})
        r = pacsv.open_csv(stream, convert_options=opts)
        return r.schema, r
    gen = _jsonl_batches(stream, bsz, fallback_cols)
    if (first := next(gen, None)) is None:
        return pa.schema([]), iter(())
    return first.schema, (b for it in ([first], gen) for b in it)


def _merge_opt_schema(acc: pa.Schema | None, nxt: pa.Schema) -> pa.Schema:
    if acc is None:
        return nxt
    return _unify_schemas([acc, nxt])


def _inspect_jsonl_shard(stream: IO[bytes], bsz: int) -> tuple[pa.Schema, bool]:
    unified: pa.Schema | None = None
    has_records = False
    rows: list[dict[str, Any]] = []
    for rec in _jsonl_records(stream):
        has_records = True
        rows.append(rec)
        if len(rows) >= bsz:
            batch = _rows_to_batch(rows)
            if len(batch.schema) > 0:
                unified = _merge_opt_schema(unified, batch.schema)
            rows = []
    if rows:
        batch = _rows_to_batch(rows)
        if len(batch.schema) > 0:
            unified = _merge_opt_schema(unified, batch.schema)
    return (unified or _pa().schema([])), has_records


def _find_header_end(chunk: bytes, in_quote: bool) -> tuple[int, bool]:
    pos = 0
    while True:
        q = chunk.find(b'"', pos)
        nl = chunk.find(b'\n', pos)
        if not in_quote and nl != -1 and (q == -1 or nl < q):
            return nl + 1, False
        if q == -1:
            return -1, in_quote
        in_quote = not in_quote
        pos = q + 1


def _read_csv_header(stream: IO[bytes]) -> bytes:
    buf = bytearray()
    in_quote = False
    while chunk := stream.read(_CSV_SCAN_CHUNK):
        end, in_quote = _find_header_end(chunk, in_quote)
        if end != -1:
            buf.extend(chunk[:end])
            break
        buf.extend(chunk)
    return bytes(buf)


def _csv_has_data_rows(stream: IO[bytes]) -> bool:
    in_quote = False
    while chunk := stream.read(_CSV_SCAN_CHUNK):
        end, in_quote = _find_header_end(chunk, in_quote)
        if end != -1:
            if chunk[end:].strip(_ASCII_WS):
                return True
            break
    else:
        return False
    while chunk := stream.read(_CSV_SCAN_CHUNK):
        if chunk.strip(_ASCII_WS):
            return True
    return False


def _inspect_one_shard(stream: IO[bytes], fmt: str, bsz: int) -> tuple[pa.Schema, bool]:
    pa = _pa()
    if fmt == 'jsonl':
        return _inspect_jsonl_shard(stream, bsz)
    if fmt == 'csv':
        if not (hdr := _read_csv_header(stream)):
            return pa.schema([]), False
        cols = next(csv.reader([hdr.decode('utf-8-sig')]), [])
        sch = pa.schema([(h, pa.string()) for h in cols])
        stream.seek(0)
        return sch, bool(cols) and _csv_has_data_rows(stream)
    sch, it = _arrow_batches(stream, fmt, bsz)
    return sch, len(sch) > 0 and any(b.num_rows > 0 for b in it)


def _inspect_shards(
    hook: GCSHook, bkt: str, objs: _Seq, fmt: str, bsz: int
) -> tuple[pa.Schema, bool, list[tuple[str, pa.Schema]]]:
    non_empty: list[tuple[str, pa.Schema]] = []
    unified: pa.Schema | None = None
    fallback: pa.Schema | None = None
    for obj in objs:
        with _open_gcs(hook, bkt, obj, 'rb') as stream:
            sch, has_rows = _inspect_one_shard(stream, fmt, bsz)
        if len(sch) > 0:
            fallback = _merge_opt_schema(fallback, sch)
        if has_rows:
            non_empty.append((obj, sch))
            if len(sch) > 0:
                unified = _merge_opt_schema(unified, sch)
    if not non_empty:
        return (fallback or _pa().schema([])), False, []
    if unified is None or len(unified) == 0:
        raise ValueError(
            'Incoming data contains rows with 0 columns; cannot determine schema'
        )
    return unified, True, non_empty


def _incompat_rules() -> tuple[
    tuple[Callable[[pa.DataType], bool], frozenset[str]], ...
]:
    pt = _pt()
    nested = _nested_arrow_types()
    return (
        (
            lambda t: isinstance(t, nested),
            _INT_PG
            | _NUMERIC_PG
            | _FLOAT_PG
            | _BOOL_PG
            | _TEMPORAL_PG
            | {'bytea', 'uuid'},
        ),
        (
            lambda t: pt.is_binary(t) or pt.is_large_binary(t),
            _INT_PG | _NUMERIC_PG | _FLOAT_PG | _BOOL_PG | _TEMPORAL_PG,
        ),
        (
            lambda t: pt.is_date(t) or pt.is_time(t) or pt.is_timestamp(t),
            _INT_PG | _NUMERIC_PG | _FLOAT_PG | _BOOL_PG | {'bytea'},
        ),
        (
            pt.is_boolean,
            _INT_PG | _NUMERIC_PG | _FLOAT_PG | _TEMPORAL_PG | {'bytea'},
        ),
        (pt.is_floating, _BOOL_PG | _TEMPORAL_PG | {'bytea'}),
        (lambda t: pt.is_integer(t) or pt.is_decimal(t), _TEMPORAL_PG | {'bytea'}),
    )


def _is_compatible_arrow_type(t: pa.DataType, pg_lower: str) -> bool:
    pt = _pt()
    if pt.is_null(t) or pt.is_string(t) or pt.is_large_string(t):
        return True
    return not any(pred(t) and pg_lower in bad for pred, bad in _incompat_rules())


def _validate_load_schema(
    inc: pa.Schema, pg_cols: _Map, st: _Strat, s: str, t: str
) -> None:
    matched = [f for f in inc if f.name in pg_cols]
    if not matched:
        raise ValueError(f'No incoming columns match target table {s}.{t}')
    if isinstance(st, modes.LoadUpsert):
        if not st.conflict_columns:
            raise ValueError('conflict_columns must not be empty for upsert')
        missing_tgt = [c for c in st.conflict_columns if c not in pg_cols]
        missing_src = [c for c in st.conflict_columns if c not in inc.names]
        if missing_tgt or missing_src:
            raise ValueError(
                f'Conflict columns missing: target={missing_tgt}, source={missing_src}'
            )
    if isinstance(st, modes.LoadPartitionSwap) and (
        st.column not in pg_cols or st.column not in inc.names
    ):
        raise ValueError(
            f"Partition column '{st.column}' missing from source or target schema"
        )
    for f in matched:
        pg_lower = pg_cols[f.name].lower()
        if not _is_compatible_arrow_type(f.type, pg_lower):
            raise ValueError(
                f"Incompatible type {f.type} for column '{f.name}' (target {pg_cols[f.name]})"
            )


def _rc(cur: _Cur, fb: int) -> int:
    rc = getattr(cur, 'rowcount', -1)
    return rc if isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0 else fb


def _copy_csv_fast(
    cur: _Cur, dest: Identifier, stream: IO[bytes], pg_cols: _Map
) -> tuple[list[str], int, int] | None:
    SQL = _pg_sql().SQL
    Identifier = _pg_sql().Identifier
    start_pos = stream.tell()
    if not (hdr := _read_csv_header(stream)):
        return [], 0, 0
    headers = next(csv.reader([hdr.decode('utf-8-sig')]), [])
    if not headers or any(c not in pg_cols for c in headers):
        return None
    stream.seek(start_pos + len(hdr))
    if not (chunk := stream.read(_CHUNK)):
        return headers, 0, len(hdr)
    cs = SQL(', ').join(Identifier(c) for c in headers)
    csql = SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER true)').format(dest, cs)
    nl, nb = 0, len(hdr)
    with cur.copy(csql) as copy:
        copy.write(hdr)
        while chunk:
            nb, nl = nb + len(chunk), nl + chunk.count(b'\n')
            copy.write(chunk)
            chunk = stream.read(_CHUNK)
    return headers, _rc(cur, nl), nb


def _batch_col(
    batch: pa.RecordBatch, col: str, target_schema: pa.Schema | None
) -> pa.Array[Any]:
    pa, pt = _pa(), _pt()
    if col in batch.schema.names:
        return batch.column(col)
    ft = target_schema.field(col).type if target_schema is not None else pa.string()
    return pa.nulls(batch.num_rows, type=pa.string() if pt.is_null(ft) else ft)


def _write_batches(
    cur: _Cur,
    dest: Identifier,
    cols: list[str],
    batches: Iterator[pa.RecordBatch],
    pg_cols: _Map,
    target_schema: pa.Schema | None = None,
) -> tuple[int, int]:
    SQL = _pg_sql().SQL
    Identifier = _pg_sql().Identifier
    pa, pacsv = _pa(), _pacsv()
    cs = SQL(', ').join(Identifier(c) for c in cols)
    csql = SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER false)').format(dest, cs)
    rows, nb, opts = 0, 0, pacsv.WriteOptions(include_header=False)
    with cur.copy(csql) as copy:
        for batch in batches:
            if batch.num_rows == 0:
                continue
            arrs = [
                _normalize_arrow_column(_batch_col(batch, c, target_schema), pg_cols[c])
                for c in cols
            ]
            buf = io.BytesIO()
            pacsv.write_csv(pa.record_batch(arrs, names=cols), buf, write_options=opts)
            pl = buf.getvalue()
            nb, rows = nb + len(pl), rows + batch.num_rows
            copy.write(pl)
    return (_rc(cur, rows) if rows else 0), nb


def _stream_obj(
    cur: _Cur,
    dest: Identifier,
    g: _Gcs,
    pg_cols: _Map,
    bsz: int,
    target_schema: pa.Schema | None = None,
) -> tuple[list[str], int, int]:
    hook, bkt, obj, fmt, _ = g
    with _open_gcs(hook, bkt, obj, 'rb') as stream:
        if (
            fmt == 'csv'
            and (fast := _copy_csv_fast(cur, dest, stream, pg_cols)) is not None
        ):
            return fast
        if fmt == 'csv':
            stream.seek(0)
        fb = list(target_schema.names) if target_schema is not None else None
        schema, batches = _arrow_batches(stream, fmt, bsz, fallback_cols=fb)
        eff_schema = target_schema or schema
        if not (cols := [n for n in eff_schema.names if n in pg_cols]):
            if any(b.num_rows > 0 for b in batches):
                raise ValueError(f'No incoming columns in {obj} match target table')
            return [], 0, 0
        rows, nb = _write_batches(
            cur, dest, cols, batches, pg_cols, target_schema=eff_schema
        )
    return cols, rows, nb


def _upsert_action(dcols: _Seq, strat: modes.LoadUpsert) -> sql.Composable:
    SQL = _pg_sql().SQL
    Identifier = _pg_sql().Identifier
    excl = {c.lower() for c in strat.exclude_update_columns}
    cset = set(strat.conflict_columns)
    if not (ucols := [c for c in dcols if c not in cset and c.lower() not in excl]):
        return SQL('NOTHING')
    tmpl = SQL('{c} = EXCLUDED.{c}')
    sets = SQL(', ').join(tmpl.format(c=Identifier(c)) for c in ucols)
    tc = SQL(', ').join(SQL('target.{c}').format(c=Identifier(c)) for c in ucols)
    ec = SQL(', ').join(SQL('EXCLUDED.{c}').format(c=Identifier(c)) for c in ucols)
    dist = SQL('({t}) IS DISTINCT FROM ({e})').format(t=tc, e=ec)
    if strat.update_where:
        dist = SQL('{} AND ({})').format(dist, _RW(strat.update_where))
    return SQL('UPDATE SET {} WHERE {}').format(sets, dist)


def _upsert_merge(
    ld: _Load, stg: Identifier, dcols: _Seq, strat: modes.LoadUpsert
) -> None:
    SQL = _pg_sql().SQL
    Identifier = _pg_sql().Identifier
    if missing := [c for c in strat.conflict_columns if c not in dcols]:
        raise ValueError(f'Conflict columns not found in source data: {missing}')
    cs = SQL(', ').join(Identifier(c) for c in dcols)
    cfs = SQL(', ').join(Identifier(c) for c in strat.conflict_columns)
    q = 'INSERT INTO {} AS target ({}) SELECT {} FROM (SELECT DISTINCT ON ({}) {}, _airsql_seq FROM {} ORDER BY {}, _airsql_seq DESC) AS _src ON CONFLICT ({}) DO {}'
    _exec(
        ld.cur, q, ld.tgt, cs, cs, cfs, cs, stg, cfs, cfs, _upsert_action(dcols, strat)
    )


def _part_bounds(val: object, pg_t: str) -> tuple[str, str, str]:
    if val is None:
        raise ValueError('Partition key value cannot be NULL')
    v, td = val, datetime.timedelta
    if isinstance(v, str) and pg_t in ({'DATE'} | _TS_TYPES):
        v = (
            datetime.date.fromisoformat(v[:10])
            if pg_t == 'DATE'
            else datetime.datetime.fromisoformat(v)
        )
    if isinstance(v, datetime.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(datetime.UTC)
        day = v.replace(hour=0, minute=0, second=0, microsecond=0)
        return day.isoformat(sep=' '), (day + td(days=1)).isoformat(sep=' '), pg_t
    if isinstance(v, datetime.date):
        return v.isoformat(), (v + td(days=1)).isoformat(), pg_t
    if isinstance(v, int) and not isinstance(v, bool):
        return str(v), str(v + 1), pg_t
    raise ValueError(f'Unsupported partition key type {type(v).__name__!r}')


def _strip_pg_bound_token(tok: str) -> str:
    val = tok.strip()
    if '::' in val and val.startswith("'"):
        if (end_q := val.rfind("'")) > 0:
            val = val[: end_q + 1]
    elif '::' in val:
        val = val.rsplit('::', 1)[0].strip()
    if len(val) >= _MIN_QUOTED_LEN and val[0] == "'" and val[-1] == "'":
        val = val[1:-1].replace("''", "'")
    return val


def _bound_matches(bound_expr: object, s0: str, s1: str, pg_t: str) -> bool:
    if not isinstance(bound_expr, str):
        return False
    if (m := _PART_BOUND_RE.search(bound_expr)) is None:
        return False
    a0, a1 = _strip_pg_bound_token(m.group(1)), _strip_pg_bound_token(m.group(2))
    matched = (a0, a1) == (s0, s1)
    try:
        if pg_t == 'DATE':
            matched = datetime.date.fromisoformat(
                a0[:10]
            ) == datetime.date.fromisoformat(s0) and datetime.date.fromisoformat(
                a1[:10]
            ) == datetime.date.fromisoformat(s1)
        elif pg_t in _TS_TYPES:
            matched = datetime.datetime.fromisoformat(
                a0
            ) == datetime.datetime.fromisoformat(
                s0
            ) and datetime.datetime.fromisoformat(
                a1
            ) == datetime.datetime.fromisoformat(s1)
        elif pg_t.lower() in _INT_PG:
            matched = int(a0) == int(s0) and int(a1) == int(s1)
    except ValueError:
        matched = False
    return matched


def _detach_matching_partitions(
    cur: _Cur,
    par: Identifier,
    schema: str,
    pn: str,
    bounds: tuple[str, str, str],
) -> None:
    s0, s1, ct = bounds
    cur.execute(_PQ_SUB, (par.as_string(None),))
    to_drop: list[tuple[str, str]] = []
    for ex in cur.fetchall():
        ex_schema, ex_name = str(ex[0]), str(ex[1])
        bound_expr = ex[_PART_ROW_BOUND_IDX] if len(ex) > _PART_ROW_BOUND_IDX else None
        if _bound_matches(bound_expr, s0, s1, ct):
            to_drop.append((ex_schema, ex_name))
        elif ex_schema == schema and ex_name == pn:
            raise ValueError(
                f'Existing partition {ex_schema}.{ex_name} bounds {bound_expr!r} '
                f'do not match expected FROM ({s0}) TO ({s1})'
            )
    for ex_schema, ex_name in to_drop:
        ex_id = cmn.quote_pg_table(ex_schema, ex_name)
        _exec(cur, 'ALTER TABLE {} DETACH PARTITION {}', par, ex_id)
        _exec(cur, 'DROP TABLE IF EXISTS {}', ex_id)


def _swap_one_part(
    ld: _Load,
    stg: Identifier,
    pcol: Identifier,
    par: Identifier,
    key: object,
    pg_t: str,
    *,
    is_ts: bool,
) -> None:
    cur = ld.cur
    SQL, Identifier, Literal = (
        _pg_sql().SQL,
        _pg_sql().Identifier,
        _pg_sql().Literal,
    )
    s0, s1, ct = _part_bounds(key, pg_t)
    pn = _partition_name(ld.t, s0)
    un = cmn.quote_pg_table(ld.s, _temp_name('_swap', pn, s0))
    pid = cmn.quote_pg_table(ld.s, pn)
    _exec(
        cur,
        'CREATE TABLE {} (LIKE {} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)',
        un,
        par,
    )
    rct = _RW(ct)
    if is_ts:
        cur.execute(
            SQL(
                'INSERT INTO {} SELECT * FROM {} WHERE {} >= {}::{} AND {} < {}::{}'
            ).format(un, stg, pcol, Literal(s0), rct, pcol, Literal(s1), rct)
        )
    else:
        cur.execute(
            SQL('INSERT INTO {} SELECT * FROM {} WHERE {} = %s').format(un, stg, pcol),
            (key,),
        )
    _timeouts(cur, ld.lto, None)
    _detach_matching_partitions(cur, par, ld.s, pn, (s0, s1, ct))
    _exec(cur, 'ALTER TABLE {} RENAME TO {}', un, Identifier(pn))
    _exec(
        cur,
        'ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}::{}) TO ({}::{})',
        par,
        pid,
        Literal(s0),
        rct,
        Literal(s1),
        rct,
    )


def _swap_parts(
    ld: _Load, stg: Identifier, st: modes.LoadPartitionSwap, pg_cols: _Map
) -> None:
    SQL = _pg_sql().SQL
    Identifier = _pg_sql().Identifier
    if st.column not in pg_cols:
        raise ValueError(f"Partition column '{st.column}' not found in table")
    par, pcol, cur = ld.tgt, Identifier(st.column), ld.cur
    cur.execute(
        SQL('SELECT EXISTS (SELECT 1 FROM {s} WHERE {c} IS NULL)').format(s=stg, c=pcol)
    )
    if (null_row := cur.fetchone()) and null_row[0]:
        raise ValueError(f"Partition column '{st.column}' contains NULL values")
    pg_t = (st.pg_type or pg_cols[st.column] or 'DATE').upper()
    is_ts = pg_t in _TS_TYPES
    if is_ts:
        key_expr = (
            SQL("date_trunc('day', {c}, 'UTC')").format(c=pcol)
            if 'TZ' in pg_t or 'WITH TIME ZONE' in pg_t
            else SQL("date_trunc('day', {c})").format(c=pcol)
        )
    else:
        key_expr = pcol
    cur.execute(
        SQL('SELECT DISTINCT {k} FROM {s} ORDER BY 1').format(k=key_expr, s=stg)
    )
    if not (keys := [row[0] for row in cur.fetchall()]):
        raise ValueError(f"No values found in partition column '{st.column}'")
    for key in keys:
        _swap_one_part(ld, stg, pcol, par, key, pg_t, is_ts=is_ts)


def _prepare_dest(ld: _Load, pg_cols: _Map) -> Identifier:
    Identifier = _pg_sql().Identifier
    match ld.st:
        case modes.LoadAppend():
            return ld.tgt
        case modes.LoadReplace():
            _exec(ld.cur, 'TRUNCATE TABLE {}', ld.tgt)
            return ld.tgt
        case modes.LoadDeleteInsert(where=where):
            _exec(ld.cur, 'DELETE FROM {} WHERE {}', ld.tgt, _RW(where))
            return ld.tgt
        case modes.LoadUpsert():
            if '_airsql_seq' in pg_cols:
                raise ValueError(
                    'Target table cannot contain reserved column _airsql_seq'
                )
            stg = Identifier(_temp_name('_stg', ld.t))
            _exec(
                ld.cur,
                'CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP',
                stg,
                ld.tgt,
            )
            _exec(ld.cur, 'ALTER TABLE {} ADD COLUMN _airsql_seq BIGSERIAL', stg)
            return stg
        case modes.LoadPartitionSwap():
            stg = Identifier(_temp_name('_stg', ld.t))
            _exec(
                ld.cur,
                'CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS INCLUDING CONSTRAINTS) ON COMMIT DROP',
                stg,
                ld.tgt,
            )
            return stg
        case modes.LoadReaderSafeReplace():
            raise ValueError(
                'LoadReaderSafeReplace destination must be prepared with dcols'
            )
        case _:
            assert_never(ld.st)


def _sm(
    op: str, fmt: str, t0: float, r: int = 0, nb: int = 0, mb: float | None = None
) -> _Sum:
    dt = time.monotonic() - t0
    return modes.OperationSummary(op, r, r, 0, dt, mb, fmt, (), (), bytes_processed=nb)


def _load_empty(ld: _Load, inc: pa.Schema) -> None:
    if isinstance(ld.tc, modes.CreateTable) and ld.tc.create_if_empty:
        _ensure_table(ld, inc)
        if ld.grant:
            _exec(ld.cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', ld.tgt)


def _finalize(ld: _Load, dest: Identifier, pg_cols: _Map, dcols: _Seq) -> None:
    if isinstance(ld.st, modes.LoadUpsert):
        _upsert_merge(ld, dest, dcols or list(pg_cols), ld.st)
    elif isinstance(ld.st, modes.LoadPartitionSwap):
        _swap_parts(ld, dest, ld.st, pg_cols)
    if ld.grant:
        _exec(ld.cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', ld.tgt)


def _resolve_target_oid(cur: _Cur, s: str, t: str) -> int:
    cur.execute(
        'SELECT c.oid, c.relkind FROM pg_class c '
        'JOIN pg_namespace n ON n.oid = c.relnamespace '
        'WHERE n.nspname = %s AND c.relname = %s',
        (s, t),
    )
    row = cur.fetchone()
    if not row:
        raise ValueError(f'Table {s}.{t} missing.')
    if str(row[1]) not in _SNAPSHOT_RELKINDS:
        raise ValueError(
            f'Target {s}.{t} must be a regular or partitioned table '
            f'(got relkind={row[1]!r})'
        )
    return int(row[0])


def _acquire_snapshot_writer_lock(
    cur: _Cur, s: str, t: str, st: modes.LoadReaderSafeReplace
) -> None:
    oid = _resolve_target_oid(cur, s, t)
    lock_key = (_SNAPSHOT_LOCK_NS << 32) | (oid & 0xFFFFFFFF)
    if st.writer_lock == 'serialize':
        cur.execute('SELECT pg_advisory_xact_lock(%s)', (lock_key,))
        return
    cur.execute('SELECT pg_try_advisory_xact_lock(%s)', (lock_key,))
    row = cur.fetchone()
    if not (row and row[0]):
        raise modes.ConcurrentSnapshotReplaceError(
            f'Concurrent snapshot replace already running on {s}.{t}'
        )


def _prepare_snap_dest(ld: _Load, dcols: _Seq) -> Identifier:
    if not dcols:
        raise ValueError(f'No incoming columns match target table {ld.s}.{ld.t}')
    stg = _pg_sql().Identifier(_temp_name('_snap', ld.t))
    cs = _pg_sql().SQL(', ').join(_pg_sql().Identifier(c) for c in dcols)
    _exec(
        ld.cur,
        'CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT {} FROM {} WITH NO DATA',
        stg,
        cs,
        ld.tgt,
    )
    return stg


def _snapshot_replace_swap(
    ld: _Load, stg: Identifier, dcols: _Seq, staged_rows: int
) -> int:
    cs = _pg_sql().SQL(', ').join(_pg_sql().Identifier(c) for c in dcols)
    _exec(ld.cur, 'DELETE FROM {}', ld.tgt)
    _exec(ld.cur, 'INSERT INTO {} ({}) SELECT {} FROM {}', ld.tgt, cs, cs, stg)
    inserted = _rc(ld.cur, staged_rows)
    if staged_rows > 0 and inserted == 0:
        raise ValueError(
            'Preflight detected data rows, but 0 rows were inserted into target; '
            'aborting reader-safe replace'
        )
    return inserted


def _load_empty_snapshot(
    ld: _Load,
    inc: pa.Schema,
    st: modes.LoadReaderSafeReplace,
    fmt: str,
    source_schema: _Map | None,
) -> None:
    if not st.allow_empty_snapshot:
        raise ValueError('Empty snapshot rejected because allow_empty_snapshot=False')
    pg_cols = _ensure_table(ld, inc)
    eff_inc = (
        _with_source_columns(inc, source_schema)
        if (len(inc) == 0 and fmt == 'jsonl' and source_schema)
        else inc
    )
    if len(eff_inc) == 0:
        raise ValueError(
            'Empty snapshot has no schema; cannot validate reader-safe replace'
        )
    _validate_load_schema(eff_inc, pg_cols, st, ld.s, ld.t)
    _acquire_snapshot_writer_lock(ld.cur, ld.s, ld.t, st)
    _exec(ld.cur, 'DELETE FROM {}', ld.tgt)
    if ld.grant:
        _exec(ld.cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', ld.tgt)


def _validate_shards(
    inc: pa.Schema,
    non_empty: list[tuple[str, pa.Schema]],
    pg_cols: _Map,
    st: _Strat,
    s: str,
    t: str,
) -> None:
    _validate_load_schema(inc, pg_cols, st, s, t)
    for obj, shard_sch in non_empty:
        if len(shard_sch) == 0:
            if isinstance(st, (modes.LoadUpsert, modes.LoadPartitionSwap)):
                raise ValueError(
                    f'Shard {obj} contains empty objects without required key columns'
                )
            continue
        _validate_load_schema(shard_sch, pg_cols, st, s, t)


def _detect_load_format(object_name: str | _Seq) -> str:
    if isinstance(object_name, str):
        return cmn.detect_file_format(object_name)
    objs = list(object_name)
    if not objs:
        raise ValueError('object_name must not be empty')
    fmts = {cmn.detect_file_format(o) for o in objs}
    if len(fmts) > 1:
        raise ValueError(f'Mixed file formats in object_name: {sorted(fmts)}')
    return next(iter(fmts))


def _load_rows(
    cur: _Cur,
    ld: _Load,
    inc: pa.Schema,
    non_empty: list[tuple[str, pa.Schema]],
    gcs: GCSHook,
    bucket_name: str,
    fmt: str,
    batch_size: int,
) -> tuple[int, int, int]:
    st = ld.st
    pg_cols = _ensure_table(ld, inc)
    _validate_shards(inc, non_empty, pg_cols, st, ld.s, ld.t)
    if isinstance(st, modes.LoadReaderSafeReplace):
        _acquire_snapshot_writer_lock(cur, ld.s, ld.t, st)
    dcols = [f.name for f in inc if f.name in pg_cols]
    dest = (
        _prepare_snap_dest(ld, dcols)
        if isinstance(st, modes.LoadReaderSafeReplace)
        else _prepare_dest(ld, pg_cols)
    )
    rows, nb = 0, 0
    for obj, _ in non_empty:
        _, r, b = _stream_obj(
            cur,
            dest,
            (gcs, bucket_name, obj, fmt, False),
            pg_cols,
            batch_size,
            target_schema=inc,
        )
        rows, nb = rows + r, nb + b
    if rows == 0 and isinstance(st, _DESTRUCTIVE_STRATEGIES):
        raise ValueError(
            'Preflight detected data rows, but 0 rows were copied; '
            'aborting destructive load'
        )
    if isinstance(st, modes.LoadReaderSafeReplace):
        inserted = _snapshot_replace_swap(ld, dest, dcols, rows)
        if ld.grant:
            _exec(cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', ld.tgt)
        return rows, inserted, nb
    _finalize(ld, dest, pg_cols, dcols)
    return rows, rows, nb


def _rows_summary(
    st: _Strat,
    op: str,
    fmt: str,
    t0: float,
    rows: int,
    inserted: int,
    mb: float | None,
    nb: int,
) -> _Sum:
    if isinstance(st, modes.LoadReaderSafeReplace):
        return modes.OperationSummary(
            op,
            rows,
            inserted,
            max(0, rows - inserted),
            time.monotonic() - t0,
            mb,
            fmt,
            (),
            (),
            bytes_processed=nb,
        )
    return _sm(op, fmt, t0, rows, nb, mb)


@dataclass(frozen=True, slots=True)
class _ContractEnv:
    op: str
    fmt: str
    t0: float
    mb: float | None
    s: str
    t: str
    eff_src: Mapping[str, str] | None
    overrides: Mapping[str, str]
    contract: SchemaContract
    source_schema: Mapping[str, str] | None


def _table_exists(cur: _Cur, s: str, t: str) -> bool:
    q: LiteralString = 'SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name=%s)'
    cur.execute(q, (s, t))
    return bool((row := cur.fetchone()) and row[0])


def _fetch_pg_cols(cur: _Cur, s: str, t: str) -> dict[str, str]:
    qc: LiteralString = 'SELECT column_name, udt_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position'
    cur.execute(qc, (s, t))
    return {str(r[0]): str(r[1]) for r in cur.fetchall()}


def _fetch_pg_schema_spec(cur: _Cur, s: str, t: str) -> SchemaSpec:
    q: LiteralString = (
        'SELECT a.attname, format_type(a.atttypid, a.atttypmod), '
        'NOT a.attnotnull, '
        "(a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> ''), "
        'pg_get_expr(d.adbin, d.adrelid) '
        'FROM pg_attribute a '
        'JOIN pg_class c ON c.oid = a.attrelid '
        'JOIN pg_namespace n ON n.oid = c.relnamespace '
        'LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum '
        'WHERE n.nspname = %s AND c.relname = %s '
        'AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum'
    )
    cur.execute(q, (s, t))
    rows = cur.fetchall()
    if not rows:
        qf: LiteralString = 'SELECT column_name, udt_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position'
        cur.execute(qf, (s, t))
        rows = cur.fetchall()
    if not rows:
        return SchemaSpec(columns=(), dialect='postgres')
    return schema_from_postgres_columns(rows)


def _source_arrow_spec(
    inc: pa.Schema,
    fmt: str,
    eff_src_schema: Mapping[str, str] | None,
    overrides: Mapping[str, str],
) -> SchemaSpec:
    return schema_from_arrow(
        inc,
        source_schema=eff_src_schema,
        type_overrides=overrides or None,
        csv_untyped=(fmt == 'csv'),
    )


def _merged_type_overrides(tc: _TC, contract: SchemaContract) -> dict[str, str]:
    base = dict(tc.type_overrides) if isinstance(tc, modes.CreateTable) else {}
    return {**base, **contract.type_overrides}


def _create_table_with_overrides(
    tc: modes.CreateTable, overrides: Mapping[str, str]
) -> modes.CreateTable:
    return modes.CreateTable(
        create_if_empty=tc.create_if_empty,
        type_overrides=overrides,
        source_schema=tc.source_schema,
        primary_key=tc.primary_key,
        evolve_schema=tc.evolve_schema,
    )


def _empty_effective_inc(
    inc: pa.Schema, fmt: str, source_schema: Mapping[str, str] | None
) -> pa.Schema:
    if len(inc) == 0 and fmt == 'jsonl' and source_schema:
        return _with_source_columns(inc, source_schema)
    return inc


def _contract_diff(
    cur: _Cur,
    env: _ContractEnv,
    src_spec: SchemaSpec,
    *,
    allow_ddl: bool,
) -> SchemaDiff:
    tgt_spec = _fetch_pg_schema_spec(cur, env.s, env.t)
    return evaluate_schema_contract(
        src_spec, tgt_spec, env.contract, allow_target_ddl=allow_ddl
    )


def _contract_evolve_columns(
    cur: _Cur,
    tgt: Identifier,
    diff: SchemaDiff,
    overrides: Mapping[str, str],
) -> None:
    for col in diff.columns_to_add:
        ddl = column_spec_to_postgres_ddl(col, type_overrides=overrides)
        _exec(
            cur,
            'ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}',
            tgt,
            _pg_sql().Identifier(col.name),
            _RW(ddl),
        )


def _dry_summary(
    env: _ContractEnv,
    errors: tuple[str, ...] = (),
    warnings: tuple[str, ...] = (),
) -> _Sum:
    return modes.OperationSummary(
        env.op,
        0,
        0,
        0,
        time.monotonic() - env.t0,
        env.mb,
        env.fmt,
        errors,
        warnings,
        dry_run=True,
    )


def _contract_dry_run(
    pg: PostgresHook,
    env: _ContractEnv,
    inc: pa.Schema,
    has_rows: bool,
    strategy: _Strat,
) -> _Sum:
    conn = pg.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute('SET LOCAL transaction_read_only = on')
            if not _table_exists(cur, env.s, env.t):
                return _dry_summary(env)
            eff_inc = (
                inc
                if has_rows
                else _empty_effective_inc(inc, env.fmt, env.source_schema)
            )
            src_spec = _source_arrow_spec(eff_inc, env.fmt, env.eff_src, env.overrides)
            diff = _contract_diff(
                cur,
                env,
                src_spec,
                allow_ddl=not isinstance(strategy, modes.LoadReaderSafeReplace),
            )
            return _dry_summary(env, diff.errors, diff.warnings)
    finally:
        rollback = getattr(conn, 'rollback', None)
        if callable(rollback):
            rollback()
        close = getattr(conn, 'close', None)
        if callable(close):
            close()


def _contract_prepare(
    cur: _Cur,
    ld: _Load,
    env: _ContractEnv,
    inc: pa.Schema,
    *,
    exists: bool,
) -> tuple[dict[str, str], list[str], tuple[str, ...]]:
    if not exists:
        if not isinstance(ld.tc, modes.CreateTable):
            raise ValueError(f'Table {ld.s}.{ld.t} missing.')
        _create_tbl(ld, inc, _create_table_with_overrides(ld.tc, env.overrides))
        cols = _fetch_pg_cols(cur, ld.s, ld.t)
        return cols, [n for n in inc.names if n in cols], ()
    src_spec = _source_arrow_spec(inc, env.fmt, env.eff_src, env.overrides)
    diff = _contract_diff(
        cur,
        env,
        src_spec,
        allow_ddl=not isinstance(ld.st, modes.LoadReaderSafeReplace),
    )
    if not diff.is_compatible:
        raise SchemaContractError(diff, f'{ld.s}.{ld.t}')
    _contract_evolve_columns(cur, ld.tgt, diff, env.overrides)
    full_pg_cols = _fetch_pg_cols(cur, ld.s, ld.t)
    if isinstance(ld.st, modes.LoadUpsert) and '_airsql_seq' in full_pg_cols:
        raise ValueError('Target table cannot contain reserved column _airsql_seq')
    dcols = [*diff.matched_columns, *(c.name for c in diff.columns_to_add)]
    allowed = set(dcols)
    pg_cols = {k: v for k, v in full_pg_cols.items() if k in allowed}
    return pg_cols, dcols, diff.warnings


def _contract_handle_empty(
    ld: _Load, env: _ContractEnv, inc: pa.Schema
) -> tuple[str, ...]:
    st = ld.st
    if isinstance(st, modes.LoadReaderSafeReplace):
        if not _table_exists(ld.cur, ld.s, ld.t):
            raise ValueError(f'Table {ld.s}.{ld.t} missing.')
        eff_inc = _empty_effective_inc(inc, env.fmt, env.source_schema)
        src_spec = _source_arrow_spec(eff_inc, env.fmt, env.eff_src, env.overrides)
        diff = _contract_diff(ld.cur, env, src_spec, allow_ddl=False)
        if not diff.is_compatible:
            raise SchemaContractError(diff, f'{ld.s}.{ld.t}')
        _load_empty_snapshot(ld, inc, st, env.fmt, env.source_schema)
        return diff.warnings
    if isinstance(ld.tc, modes.CreateTable) and ld.tc.create_if_empty:
        if not _table_exists(ld.cur, ld.s, ld.t):
            _create_tbl(ld, inc, _create_table_with_overrides(ld.tc, env.overrides))
        if ld.grant:
            _exec(ld.cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', ld.tgt)
    return ()


def _contract_load_rows(
    ld: _Load,
    inc: pa.Schema,
    non_empty: list[tuple[str, pa.Schema]],
    gcs: GCSHook,
    bucket_name: str,
    fmt: str,
    batch_size: int,
    dcols: _Seq,
    pg_cols: _Map,
) -> tuple[int, int, int]:
    st = ld.st
    _validate_shards(inc, non_empty, pg_cols, st, ld.s, ld.t)
    if isinstance(st, modes.LoadReaderSafeReplace):
        _acquire_snapshot_writer_lock(ld.cur, ld.s, ld.t, st)
        dest = _prepare_snap_dest(ld, dcols)
    else:
        dest = _prepare_dest(ld, pg_cols)
    rows, nb = 0, 0
    for obj, _ in non_empty:
        _, r, b = _stream_obj(
            ld.cur,
            dest,
            (gcs, bucket_name, obj, fmt, False),
            pg_cols,
            batch_size,
            target_schema=inc,
        )
        rows, nb = rows + r, nb + b
    if rows == 0 and isinstance(st, _DESTRUCTIVE_STRATEGIES):
        raise ValueError(
            'Preflight detected data rows, but 0 rows were copied; '
            'aborting destructive load'
        )
    if isinstance(st, modes.LoadReaderSafeReplace):
        inserted = _snapshot_replace_swap(ld, dest, dcols, rows)
        if ld.grant:
            _exec(ld.cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', ld.tgt)
        return rows, inserted, nb
    _finalize(ld, dest, pg_cols, dcols)
    return rows, rows, nb


def _contract_rows_summary(
    st: _Strat,
    env: _ContractEnv,
    rows: int,
    inserted: int,
    nb: int,
    warnings: tuple[str, ...],
) -> _Sum:
    skipped = (
        max(0, rows - inserted) if isinstance(st, modes.LoadReaderSafeReplace) else 0
    )
    loaded = inserted if isinstance(st, modes.LoadReaderSafeReplace) else rows
    return modes.OperationSummary(
        env.op,
        rows,
        loaded,
        skipped,
        time.monotonic() - env.t0,
        env.mb,
        env.fmt,
        (),
        warnings,
        bytes_processed=nb,
    )


def _load_contract(
    pg_hook: PostgresHook | str,
    gcs_hook: GCSHook | str,
    target_table: str,
    bucket_name: str,
    object_name: str | _Seq,
    strategy: _Strat,
    table_creation: _TC,
    batch_size: int,
    grant_table_privileges: bool,
    lock_timeout: int | str | None,
    statement_timeout: int | str | None,
    dry_run: bool,
    log: cmn.LoggerLike | None,
    source_schema: _Map | None,
    contract: SchemaContract,
) -> _Sum:
    lg: cmn.LoggerLike = log or _logger
    t0, op, fmt = (
        time.monotonic(),
        _OP[type(strategy)],
        _detect_load_format(object_name),
    )
    pg, gcs = _hooks(pg_hook, gcs_hook)
    objs = (
        cmn.resolve_gcs_objects(gcs, bucket_name, object_name)
        if isinstance(object_name, str)
        else list(object_name)
    )
    s, t = cmn.parse_pg_table(target_table)
    tgt = cmn.quote_pg_table(s, t)
    inc, has_rows, non_empty = _inspect_shards(gcs, bucket_name, objs, fmt, batch_size)
    tc_src = (
        table_creation.source_schema
        if isinstance(table_creation, modes.CreateTable)
        else None
    )
    if tc_src:
        inc = _with_source_columns(inc, tc_src)
    env = _ContractEnv(
        op=op,
        fmt=fmt,
        t0=t0,
        mb=cmn.get_total_gcs_size_mb(gcs, bucket_name, objs),
        s=s,
        t=t,
        eff_src=source_schema or tc_src,
        overrides=_merged_type_overrides(table_creation, contract),
        contract=contract,
        source_schema=source_schema,
    )
    if dry_run:
        return _contract_dry_run(pg, env, inc, has_rows, strategy)
    with pg.get_conn() as conn, conn.cursor() as cur:
        _timeouts(cur, lock_timeout, statement_timeout)
        ld = _Load(
            cur,
            s,
            t,
            tgt,
            strategy,
            table_creation,
            lock_timeout,
            grant_table_privileges,
        )
        if not has_rows:
            warnings = _contract_handle_empty(ld, env, inc)
            lg.info('Source GCS objects are empty; 0 rows loaded.')
            return modes.OperationSummary(
                op, 0, 0, 0, time.monotonic() - t0, env.mb, fmt, (), warnings
            )
        exists = _table_exists(cur, s, t)
        pg_cols, dcols, warnings = _contract_prepare(cur, ld, env, inc, exists=exists)
        rows, inserted, nb = _contract_load_rows(
            ld, inc, non_empty, gcs, bucket_name, fmt, batch_size, dcols, pg_cols
        )
    summary = _contract_rows_summary(strategy, env, rows, inserted, nb, warnings)
    lg.info(summary.to_log_summary())
    return summary


def load_gcs_to_postgres(
    pg_hook: PostgresHook | str,
    gcs_hook: GCSHook | str,
    target_table: str,
    bucket_name: str,
    object_name: str | _Seq,
    strategy: _Strat,
    table_creation: _TC,
    batch_size: int = 50_000,
    grant_table_privileges: bool = False,
    lock_timeout: int | str | None = None,
    statement_timeout: int | str | None = None,
    dry_run: bool = False,
    log: cmn.LoggerLike | None = None,
    source_schema: _Map | None = None,
    *,
    schema_contract: SchemaContract | None = None,
) -> _Sum:
    """Stream Parquet, CSV, or JSONL files from GCS into PostgreSQL via COPY."""
    if isinstance(strategy, modes.LoadReaderSafeReplace) and isinstance(
        table_creation, modes.CreateTable
    ):
        raise ValueError(  # noqa: TRY004
            'LoadReaderSafeReplace does not allow target DDL (CreateTable)'
        )
    if schema_contract is not None:
        return _load_contract(
            pg_hook,
            gcs_hook,
            target_table,
            bucket_name,
            object_name,
            strategy,
            table_creation,
            batch_size,
            grant_table_privileges,
            lock_timeout,
            statement_timeout,
            dry_run,
            log,
            source_schema,
            schema_contract,
        )
    lg: cmn.LoggerLike = log or _logger
    t0, op, fmt = (
        time.monotonic(),
        _OP[type(strategy)],
        _detect_load_format(object_name),
    )
    if dry_run:
        return modes.OperationSummary(op, 0, 0, 0, 0.0, None, fmt, dry_run=True)
    pg, gcs = _hooks(pg_hook, gcs_hook)
    objs = (
        cmn.resolve_gcs_objects(gcs, bucket_name, object_name)
        if isinstance(object_name, str)
        else list(object_name)
    )
    s, t = cmn.parse_pg_table(target_table)
    tgt = cmn.quote_pg_table(s, t)
    inc, has_rows, non_empty = _inspect_shards(gcs, bucket_name, objs, fmt, batch_size)
    if isinstance(table_creation, modes.CreateTable) and table_creation.source_schema:
        inc = _with_source_columns(inc, table_creation.source_schema)
    mb = cmn.get_total_gcs_size_mb(gcs, bucket_name, objs)
    st, tc, lto, gp = strategy, table_creation, lock_timeout, grant_table_privileges
    with pg.get_conn() as conn, conn.cursor() as cur:
        _timeouts(cur, lock_timeout, statement_timeout)
        ld = _Load(cur, s, t, tgt, st, tc, lto, gp)
        if not has_rows:
            if isinstance(st, modes.LoadReaderSafeReplace):
                _load_empty_snapshot(ld, inc, st, fmt, source_schema)
            else:
                _load_empty(ld, inc)
            lg.info('Source GCS objects are empty; 0 rows loaded.')
            return _sm(op, fmt, t0, mb=mb)
        rows, inserted, nb = _load_rows(
            cur, ld, inc, non_empty, gcs, bucket_name, fmt, batch_size
        )
    summary = _rows_summary(strategy, op, fmt, t0, rows, inserted, mb, nb)
    lg.info(summary.to_log_summary())
    return summary


def _pg_col_expr(s: cmn.PgColumnSpec, *, normalize_types: bool) -> sql.Composable:
    SQL, Identifier = _pg_sql().SQL, _pg_sql().Identifier
    c = Identifier(s.name)
    t = s.typname.lower()
    if t in _TEXT_PG or s.typtype == 'e':
        return SQL('CAST({c} AS TEXT) AS {c}').format(c=c)
    if normalize_types:
        if t == 'timestamp':
            return SQL("({c} AT TIME ZONE 'UTC') AS {c}").format(c=c)
        if t in _NUMERIC_PG:
            return SQL('CAST({c} AS DOUBLE PRECISION) AS {c}').format(c=c)
        if t in {'json', 'jsonb'}:
            return SQL('CAST({c} AS TEXT) AS {c}').format(c=c)
    return c


def _copy_out_sql(
    src: str,
    specs: Sequence[cmn.PgColumnSpec],
    eng: _Eng,
    fmt: str,
    *,
    normalize_types: bool = False,
) -> sql.Composed:
    SQL, Literal = _pg_sql().SQL, _pg_sql().Literal
    if fmt == PostgresExportFormat.JSONL.value:
        inner = SQL('SELECT row_to_json(_t)::text FROM ({}) AS _t').format(_RW(src))
        return SQL(
            "COPY ({}) TO STDOUT WITH (FORMAT CSV, HEADER false, DELIMITER E'\\x02', QUOTE E'\\x01')"
        ).format(inner)
    proj = [_pg_col_expr(s, normalize_types=normalize_types) for s in specs]
    cs = SQL(', ').join(proj) if proj else SQL('*')
    sel = SQL('SELECT {} FROM ({}) AS _airsql_src').format(cs, _RW(src))
    tmpl = 'COPY ({}) TO STDOUT WITH (FORMAT CSV, HEADER {}, DELIMITER {}, QUOTE {}, ESCAPE {}, NULL {})'
    args = (
        Literal(eng.delimiter),
        Literal(eng.quote),
        Literal(eng.escape),
        Literal(eng.null),
    )
    return SQL(tmpl).format(sel, SQL('true' if eng.include_header else 'false'), *args)


def _flush_shard(
    d: _Gcs,
    nm: str,
    hdr: bytes,
    body: bytes,
    uploaded: dict[str, object] | None = None,
    uploaded_receipt: dict[str, object] | None = None,
) -> int:
    hook, bkt, _, fmt, _ = d
    payload = hdr + body
    gen = _upload_file_to_gcs(
        hook,
        bkt,
        nm,
        io.BytesIO(payload),
        mime=_MIME[fmt],
        create_only=True,
    )
    if uploaded is not None:
        uploaded[nm] = gen
    if uploaded_receipt is not None:
        uploaded_receipt[nm] = gen
    return len(payload)


def _safe_nl(buf: bytearray, cap: int, *, is_csv: bool) -> int:
    pos = buf.rfind(b'\n', 0, cap)
    if not is_csv:
        return pos if pos != -1 else buf.find(b'\n')
    while pos != -1:
        if buf.count(b'"', 0, pos) % 2 == 0:
            return pos
        pos = buf.rfind(b'\n', 0, pos)
    pos = buf.find(b'\n', cap)
    while pos != -1:
        if buf.count(b'"', 0, pos) % 2 == 0:
            return pos
        pos = buf.find(b'\n', pos + 1)
    return -1


def _next_slice(
    buf: bytearray, lim: int, hlen: int, *, is_csv: bool
) -> tuple[bytes, bytearray] | None:
    if len(buf) + hlen < lim:
        return None
    if (nl := _safe_nl(buf, max(1, lim - hlen), is_csv=is_csv)) == -1:
        return None
    return bytes(buf[: nl + 1]), buf[nl + 1 :]


def _drain_hdr(buf: bytearray, on: bool, hdr: bytes) -> tuple[bytes, bytearray, bool]:
    if not on or hdr:
        return hdr, buf, True
    if (n := buf.find(b'\n')) == -1:
        return hdr, buf, False
    return bytes(buf[: n + 1]), buf[n + 1 :], True


def _copy_sharded(
    copy: Copy,
    d: _Gcs,
    limit: int,
    *,
    has_hdr: bool,
    uploaded_receipt: dict[str, object] | None = None,
) -> tuple[str, int, int, dict[str, object]]:
    hook, bkt, obj, fmt, _ = d
    px = PurePosixPath(obj)
    root, sfx = f'{px.with_suffix("")}-{uuid.uuid4().hex[:12]}', px.suffix or f'.{fmt}'
    is_csv = fmt == PostgresExportFormat.CSV.value
    uploaded: dict[str, object] = {}
    hdr, buf, tb, nl, idx = b'', bytearray(), 0, 0, 0
    try:
        while chunk := copy.read():
            buf.extend(bytes(chunk))
            hdr, buf, ready = _drain_hdr(buf, has_hdr, hdr)
            if not ready:
                continue
            while sl := _next_slice(buf, limit, len(hdr), is_csv=is_csv):
                part, buf = sl
                nm = f'{root}-{idx:05d}{sfx}'
                tb += _flush_shard(d, nm, hdr, part, uploaded, uploaded_receipt)
                nl, idx = nl + part.count(b'\n'), idx + 1
        if buf or not uploaded:
            nm = f'{root}-{idx:05d}{sfx}'
            tb += _flush_shard(d, nm, hdr, bytes(buf), uploaded, uploaded_receipt)
            if buf:
                nl += buf.count(b'\n') + (0 if buf.endswith(b'\n') else 1)
    except Exception:
        if uploaded:
            cmn.cleanup_gcs_owned(hook, bkt, uploaded)
        raise
    return f'{root}-*{sfx}', nl, tb, uploaded


def _copy_unsharded(
    copy: Copy,
    d: _Gcs,
    *,
    has_hdr: bool,
    create_only: bool = False,
    uploaded_receipt: dict[str, object] | None = None,
) -> tuple[str, int, int, dict[str, object]]:
    hook, bkt, obj, fmt, vt = d
    created_by_us = create_only or not cmn.gcs_object_exists(hook, bkt, obj)
    uploaded: dict[str, object] = {}
    tb, nl, wrote = 0, 0, False
    try:
        first = copy.read()
        with _open_gcs(
            hook,
            bkt,
            obj,
            'wb',
            _MIME[fmt],
            vt=vt,
            create_only=created_by_us,
            receipt=uploaded,
        ) as w:
            chunk = first
            while chunk:
                if raw := bytes(chunk):
                    tb, nl = tb + len(raw), nl + raw.count(b'\n')
                    w.write(raw)
                    if not vt:
                        wrote = True
                chunk = copy.read()
        wrote = True
    except Exception:
        if uploaded_receipt is not None and uploaded:
            uploaded_receipt.update(uploaded)
        if created_by_us and wrote and uploaded:
            cmn.cleanup_gcs_owned(hook, bkt, uploaded)
        raise
    if uploaded_receipt is not None and uploaded:
        uploaded_receipt.update(uploaded)
    return obj, max(0, nl - (1 if has_hdr and nl else 0)), tb, uploaded


def _prep_export(
    pg: PostgresHook,
    gcs: GCSHook,
    spec: modes.SourceSpec,
    bkt: str,
    eng: _Eng,
    sf: str | None,
    ov: _Map | None,
    normalize_types: bool = False,
    *,
    create_only: bool = False,
    uploaded_receipt: dict[str, object] | None = None,
) -> tuple[sql.Composed, bool, bool, dict[str, object], bool]:
    fmt = eng.fmt.value.lower()
    if isinstance(spec, modes.TableSource):
        src = cmn.build_pg_source_sql(None, spec.table, spec.where)
    else:
        src = spec.sql
    specs = cmn.inspect_pg_columns(pg, src)
    csql = _copy_out_sql(src, specs, eng, fmt, normalize_types=normalize_types)
    vtmp = eng.via_temp_file
    jm = fmt == PostgresExportFormat.JSONL.value
    hhdr = not jm and eng.include_header
    schema_uploaded: dict[str, object] = {}
    schema_created = False
    if sf:
        schema_created = create_only or not cmn.gcs_object_exists(gcs, bkt, sf)
        sd = cmn.build_bq_schema(
            specs, schema_overrides=ov, json_mode=jm, normalize_types=normalize_types
        )
        raw = json.dumps(sd, indent=2).encode('utf-8')
        gen = _upload_file_to_gcs(
            gcs,
            bkt,
            sf,
            io.BytesIO(raw),
            mime='application/json',
            create_only=schema_created,
        )
        schema_uploaded[sf] = gen
        if uploaded_receipt is not None:
            uploaded_receipt[sf] = gen
    return csql, vtmp, hhdr, schema_uploaded, schema_created


def export_postgres_to_gcs(
    pg_hook: PostgresHook | str,
    gcs_hook: GCSHook | str,
    source: modes.SourceSpec,
    bucket_name: str,
    object_name: str,
    engine: _Eng,
    shard_size_mb: float | None = None,
    schema_filename: str | None = None,
    schema_overrides: _Map | None = None,
    dry_run: bool = False,
    log: cmn.LoggerLike | None = None,
    normalize_types: bool = False,
    create_only: bool = False,
    uploaded_receipt: dict[str, object] | None = None,
) -> ExportResult:
    """Export PostgreSQL table or query results to GCS via COPY TO STDOUT."""
    lg: cmn.LoggerLike = log or _logger
    t0, fmt = time.monotonic(), engine.fmt.value.lower()
    if fmt not in PostgresExportFormat.values():
        raise ValueError(f"PostgreSQL COPY export supports CSV/JSONL only, got '{fmt}'")
    dflt = getattr(engine, 'shard_size_mb', None)
    sh = shard_size_mb if shard_size_mb is not None else dflt
    if sh is not None and sh <= 0:
        raise ValueError('shard_size_mb must be greater than zero')
    u = f'gs://{bucket_name}/{object_name}'
    if dry_run:
        sm = modes.OperationSummary('export', 0, 0, 0, 0.0, None, fmt, dry_run=True)
        return ExportResult(u, object_name, fmt, schema_filename, sm)
    pg, gcs = _hooks(pg_hook, gcs_hook)
    bkt, sf, ov = bucket_name, schema_filename, schema_overrides
    csql, vtmp, hhdr, schema_uploaded, schema_created = _prep_export(
        pg,
        gcs,
        source,
        bkt,
        engine,
        sf,
        ov,
        normalize_types=normalize_types,
        create_only=create_only,
        uploaded_receipt=uploaded_receipt,
    )
    dest: _Gcs = (gcs, bkt, object_name, fmt, vtmp)
    try:
        with pg.get_conn() as conn, conn.cursor() as cur, cur.copy(csql) as copy:
            if sh is not None:
                fobj, nl, tb, data_uploaded = _copy_sharded(
                    copy,
                    dest,
                    int(sh * 1024 * 1024),
                    has_hdr=hhdr,
                    uploaded_receipt=uploaded_receipt,
                )
            else:
                fobj, nl, tb, data_uploaded = _copy_unsharded(
                    copy,
                    dest,
                    has_hdr=hhdr,
                    create_only=create_only,
                    uploaded_receipt=uploaded_receipt,
                )
            rows = _rc(cur, nl)
    except Exception:
        if schema_created and schema_uploaded:
            cmn.cleanup_gcs_owned(gcs, bkt, schema_uploaded, log=lg)
        raise
    s = _sm('export', fmt, t0, rows, tb, tb / (1024 * 1024))
    lg.info(s.to_log_summary())
    return ExportResult(
        f'gs://{bkt}/{fobj}',
        fobj,
        fmt,
        sf,
        s,
        uploaded_objects={**schema_uploaded, **data_uploaded},
    )


__all__ = ['ExportResult', 'export_postgres_to_gcs', 'load_gcs_to_postgres']
