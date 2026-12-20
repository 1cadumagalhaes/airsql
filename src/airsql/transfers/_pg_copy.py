"""Streaming PostgreSQL <-> GCS engine powered by psycopg3 COPY and PyArrow."""

from __future__ import annotations

import csv
import datetime
import hashlib
import importlib.util
import inspect
import io
import ipaddress
import itertools
import json
import logging
import math
import re
import struct
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path, PurePosixPath
from typing import IO, TYPE_CHECKING, Any, Literal, assert_never, cast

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
    from collections.abc import (
        Callable,
        Generator,
        Iterable,
        Iterator,
        Mapping,
        Sequence,
    )
    from types import ModuleType
    from typing import LiteralString

    import pyarrow as pa
    from airflow.providers.google.cloud.hooks.gcs import GCSHook
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg import Copy, Cursor, sql
    from psycopg.sql import Identifier

    from airsql.schema import SchemaContract, SchemaDiff
    from airsql.transfers._arrow import (
        ArrowBatchReader,
        ArrowTransportConfig,
    )

    type _Cur = Cursor[Any]
    type _FastBatch = tuple[int, int]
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
_PGCOPY_HEADER = b'PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00'
_PGCOPY_TRAILER = b'\xff\xff'
_NULL_FIELD = b'\xff\xff\xff\xff'
_PG_EPOCH_DATE = datetime.date(2000, 1, 1)
_PG_EPOCH_NAIVE = datetime.datetime.fromisoformat('2000-01-01T00:00:00')
_PG_EPOCH_UTC = datetime.datetime.fromisoformat('2000-01-01T00:00:00+00:00')
_MICROS_PER_SECOND = 1_000_000
_ARROW_COPY_FORMATS = frozenset({'csv', 'binary', 'adbc', 'auto'})
_FAST_BINARY_PG = frozenset({
    'bool',
    'boolean',
    'int2',
    'smallint',
    'int4',
    'integer',
    'int8',
    'bigint',
    'float4',
    'real',
    'float8',
    'double precision',
    'text',
    'varchar',
    'character varying',
    'bpchar',
    'char',
    'character',
    'name',
    'bytea',
    'date',
    'time',
    'time without time zone',
    'timestamp',
    'timestamp without time zone',
    'timestamptz',
    'timestamp with time zone',
    'json',
    'jsonb',
})

type ArrowCopyFormat = Literal['csv', 'binary', 'adbc', 'auto']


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


def _is_pg_array_type(pg_lower: str) -> bool:
    return pg_lower.startswith('_') or pg_lower.endswith('[]')


def _is_arrow_list_type(t: pa.DataType) -> bool:
    pt = _pt()
    is_fixed = getattr(pt, 'is_fixed_size_list', None)
    return bool(
        pt.is_list(t) or pt.is_large_list(t) or (is_fixed is not None and is_fixed(t))
    )


def _is_fixed_size_binary_arrow(t: pa.DataType) -> bool:
    pred = getattr(_pt(), 'is_fixed_size_binary', None)
    return bool(pred is not None and pred(t))


def _arrow_is_json_type(t: pa.DataType) -> bool:
    pred = getattr(_pt(), 'is_json', None)
    return bool(pred is not None and pred(t))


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
    bq = ct.source_schema.get(col, '').upper()
    special = 'TEXT' if bq == 'GEOGRAPHY' else cmn.BQ_TO_PG_TYPE_MAP.get(bq)
    if special is not None:
        return special
    if t is None:
        return dflt
    if _pt().is_timestamp(t):
        return 'TIMESTAMPTZ' if t.tz else 'TIMESTAMP'
    if (
        _arrow_is_json_type(t)
        or _is_arrow_list_type(t)
        or isinstance(t, _nested_arrow_types())
    ):
        return 'JSONB'
    return next((p for f, p in _arrow_pg_map() if f(t)), 'TEXT')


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
    elif isinstance(val, (datetime.datetime, datetime.date, datetime.time)):
        out = json.dumps(val.isoformat())
    elif isinstance(val, (bytes, bytearray, memoryview)):
        out = json.dumps('\\x' + bytes(val).hex())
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


def _pg_quote_array_str(text: str) -> str:
    return '"' + text.replace('\\', '\\\\').replace('"', '\\"') + '"'


def _pg_array_atom(val: object) -> str:
    if isinstance(val, bool):
        return 'true' if val else 'false'
    if isinstance(val, (int, float, Decimal)):
        return str(val)
    if isinstance(val, (datetime.datetime, datetime.date, datetime.time)):
        return _pg_quote_array_str(val.isoformat())
    if isinstance(val, (bytes, bytearray, memoryview)):
        return _pg_quote_array_str('\\x' + bytes(val).hex())
    if isinstance(val, dict):
        return _pg_quote_array_str(_dumps_json_lossless(val))
    return _pg_quote_array_str(str(val))


def _pg_array_element(val: object) -> str:
    if val is None:
        return 'NULL'
    if isinstance(val, (list, tuple)):
        return _format_pg_array_literal(val)
    return _pg_array_atom(val)


def _format_pg_array_literal(val: object) -> str:
    if isinstance(val, (list, tuple)):
        return '{' + ','.join(_pg_array_element(v) for v in val) + '}'
    return _pg_array_element(val)


def _normalize_arrow_column(arr: pa.Array[Any], pg_type: str) -> pa.Array[Any]:
    pa, pt = _pa(), _pt()
    t, pg_lower = arr.type, pg_type.lower()
    out: pa.Array[Any] = arr
    if pt.is_null(t):
        out = pa.nulls(len(arr), type=pa.string())
    elif pt.is_decimal256(t):
        out = _map_py(arr, str)
    elif _is_arrow_list_type(t):
        fn = (
            _format_pg_array_literal
            if _is_pg_array_type(pg_lower)
            else _dumps_json_lossless
        )
        out = _map_py(arr, fn)
    elif isinstance(t, _nested_arrow_types()):
        out = _map_py(arr, _dumps_json_lossless)
    elif pt.is_binary(t) or pt.is_large_binary(t) or _is_fixed_size_binary_arrow(t):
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
    scalar_bad = (
        _INT_PG | _NUMERIC_PG | _FLOAT_PG | _BOOL_PG | _TEMPORAL_PG | {'bytea', 'uuid'}
    )
    return (
        (
            lambda t: isinstance(t, nested) and not _is_arrow_list_type(t),
            scalar_bad,
        ),
        (
            _is_arrow_list_type,
            scalar_bad,
        ),
        (
            lambda t: (
                pt.is_binary(t)
                or pt.is_large_binary(t)
                or _is_fixed_size_binary_arrow(t)
            ),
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
        (
            lambda t: pt.is_integer(t) or pt.is_decimal(t) or pt.is_decimal256(t),
            _TEMPORAL_PG | {'bytea'},
        ),
    )


def _is_compatible_arrow_type(t: pa.DataType, pg_lower: str) -> bool:
    pt = _pt()
    if pt.is_null(t) or pt.is_string(t) or pt.is_large_string(t):
        return True
    if (
        isinstance(t, _nested_arrow_types())
        and not _is_arrow_list_type(t)
        and _is_pg_array_type(pg_lower)
    ):
        return False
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


def _copy_from_stdin_sql(
    dest: Identifier, cols: Sequence[str], fmt: str
) -> sql.Composed:
    SQL, Identifier = _pg_sql().SQL, _pg_sql().Identifier
    cs = SQL(', ').join(Identifier(c) for c in cols)
    if fmt == 'binary':
        return SQL('COPY {} ({}) FROM STDIN (FORMAT BINARY)').format(dest, cs)
    return SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER false)').format(dest, cs)


def _can_use_fast_binary(cols: Sequence[str], pg_cols: _Map) -> bool:
    return bool(cols) and all(pg_cols[c].lower() in _FAST_BINARY_PG for c in cols)


def _as_date_value(val: Any) -> datetime.date:  # noqa: ANN401
    if isinstance(val, datetime.datetime):
        return val.date()
    if isinstance(val, datetime.date):
        return val
    if isinstance(val, str):
        return datetime.date.fromisoformat(val[:10])
    raise ValueError(f'Unsupported date value {val!r}')


def _as_datetime_value(val: Any) -> datetime.datetime:  # noqa: ANN401
    if isinstance(val, datetime.datetime):
        return val
    if isinstance(val, datetime.date):
        return datetime.datetime.fromisoformat(f'{val.isoformat()}T00:00:00')
    if isinstance(val, str):
        return datetime.datetime.fromisoformat(val)
    raise ValueError(f'Unsupported timestamp value {val!r}')


def _as_time_value(val: Any) -> datetime.time:  # noqa: ANN401
    if isinstance(val, datetime.time):
        return val
    if isinstance(val, datetime.datetime):
        return val.time()
    if isinstance(val, str):
        return datetime.time.fromisoformat(val)
    raise ValueError(f'Unsupported time value {val!r}')


def _datetime_to_micros(dt: datetime.datetime, epoch: datetime.datetime) -> int:
    delta = dt - epoch
    return (
        delta.days * 86400 + delta.seconds
    ) * _MICROS_PER_SECOND + delta.microseconds


def _bool_value(val: Any) -> bool:  # noqa: ANN401
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        low = val.strip().lower()
        if low in {'true', 't', '1', 'yes', 'y', 'on'}:
            return True
        if low in {'false', 'f', '0', 'no', 'n', 'off'}:
            return False
        raise ValueError(f'Invalid boolean value {val!r}')
    return bool(val)


def _exact_int_value(val: Any) -> int:  # noqa: ANN401
    if isinstance(val, Decimal):
        if not val.is_finite() or val != val.to_integral_value():
            raise ValueError(f'Non-integral Decimal {val!r} is not a valid integer')
        return int(val)
    if isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            raise ValueError(f'Non-integral float {val!r} is not a valid integer')
        return int(val)
    if isinstance(val, str):
        parsed = _parse_decimal(val, 'integer')
        if parsed is None or parsed != parsed.to_integral_value():
            raise ValueError(
                f'Non-integral numeric string {val!r} is not a valid integer'
            )
        return int(parsed)
    if isinstance(val, bool):
        return int(val)
    return int(val)


def _pack_signed(val: Any, fmt: str, bits: int) -> bytes:  # noqa: ANN401
    n = _exact_int_value(val)
    limit = 1 << (bits - 1)
    if n < -limit or n >= limit:
        raise ValueError(f'Integer value {val!r} overflows {bits}-bit signed range')
    return struct.pack(fmt, n)


def _text_payload(val: Any) -> str:  # noqa: ANN401
    if isinstance(val, bool):
        return 'true' if val else 'false'
    if isinstance(val, Decimal):
        return str(val)
    if isinstance(val, (datetime.datetime, datetime.date, datetime.time)):
        return val.isoformat()
    if isinstance(val, (bytes, bytearray, memoryview)):
        return '\\x' + bytes(val).hex()
    if isinstance(val, (dict, list, tuple)):
        return _dumps_json_lossless(val)
    return str(val)


def _json_payload(val: Any) -> bytes:  # noqa: ANN401
    if isinstance(val, str):
        return val.encode('utf-8')
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val)
    return _dumps_json_lossless(val).encode('utf-8')


def _bytes_payload(val: Any) -> bytes:  # noqa: ANN401
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val)
    if isinstance(val, str):
        if val.startswith('\\x'):
            try:
                return bytes.fromhex(val[2:])
            except ValueError:
                return val.encode('utf-8')
        return val.encode('utf-8')
    raise ValueError(f'Unsupported bytea value {val!r}')


def _encode_bool(val: Any) -> bytes:  # noqa: ANN401
    return b'\x01' if _bool_value(val) else b'\x00'


def _encode_int2(val: Any) -> bytes:  # noqa: ANN401
    return _pack_signed(val, '!h', 16)


def _encode_int4(val: Any) -> bytes:  # noqa: ANN401
    return _pack_signed(val, '!i', 32)


def _encode_int8(val: Any) -> bytes:  # noqa: ANN401
    return _pack_signed(val, '!q', 64)


def _encode_float4(val: Any) -> bytes:  # noqa: ANN401
    return struct.pack('!f', float(val))


def _encode_float8(val: Any) -> bytes:  # noqa: ANN401
    return struct.pack('!d', float(val))


def _encode_date(val: Any) -> bytes:  # noqa: ANN401
    return struct.pack('!i', (_as_date_value(val) - _PG_EPOCH_DATE).days)


def _encode_time(val: Any) -> bytes:  # noqa: ANN401
    t = _as_time_value(val)
    micros = (
        t.hour * 3600 + t.minute * 60 + t.second
    ) * _MICROS_PER_SECOND + t.microsecond
    return struct.pack('!q', micros)


def _encode_timestamp(val: Any) -> bytes:  # noqa: ANN401
    dt = _as_datetime_value(val)
    if dt.tzinfo is not None:
        dt = dt.astimezone(datetime.UTC).replace(tzinfo=None)
    return struct.pack('!q', _datetime_to_micros(dt, _PG_EPOCH_NAIVE))


def _encode_timestamptz(val: Any) -> bytes:  # noqa: ANN401
    dt = _as_datetime_value(val)
    dt = (
        dt.replace(tzinfo=datetime.UTC)
        if dt.tzinfo is None
        else dt.astimezone(datetime.UTC)
    )
    return struct.pack('!q', _datetime_to_micros(dt, _PG_EPOCH_UTC))


def _encode_text(val: Any) -> bytes:  # noqa: ANN401
    return _text_payload(val).encode('utf-8')


def _encode_json(val: Any) -> bytes:  # noqa: ANN401
    return _json_payload(val)


def _encode_jsonb(val: Any) -> bytes:  # noqa: ANN401
    return b'\x01' + _json_payload(val)


def _encode_bytea(val: Any) -> bytes:  # noqa: ANN401
    return _bytes_payload(val)


def _binary_encoder_map() -> dict[str, Callable[[Any], bytes]]:
    encoders: dict[str, Callable[[Any], bytes]] = {
        'date': _encode_date,
        'time': _encode_time,
        'time without time zone': _encode_time,
        'timestamp': _encode_timestamp,
        'timestamp without time zone': _encode_timestamp,
        'timestamptz': _encode_timestamptz,
        'timestamp with time zone': _encode_timestamptz,
        'json': _encode_json,
        'jsonb': _encode_jsonb,
        'bytea': _encode_bytea,
    }
    encoders.update(dict.fromkeys(_BOOL_PG, _encode_bool))
    encoders.update({
        'int2': _encode_int2,
        'smallint': _encode_int2,
        'int4': _encode_int4,
        'integer': _encode_int4,
        'int8': _encode_int8,
        'bigint': _encode_int8,
        'float4': _encode_float4,
        'real': _encode_float4,
        'float8': _encode_float8,
        'double precision': _encode_float8,
    })
    for name in (
        'text',
        'varchar',
        'character varying',
        'bpchar',
        'char',
        'character',
        'name',
    ):
        encoders[name] = _encode_text
    return encoders


def _binary_encoder(pg_lower: str) -> Callable[[Any], bytes]:
    return _binary_encoder_map()[pg_lower]


def _encode_fast_batch(
    batch: pa.RecordBatch,
    cols: Sequence[str],
    encoders: Sequence[Callable[[Any], bytes]],
    target_schema: pa.Schema | None,
) -> bytes:
    vals = [_batch_col(batch, c, target_schema).to_pylist() for c in cols]
    buf = bytearray()
    count = struct.pack('!h', len(cols))
    for i in range(batch.num_rows):
        buf.extend(count)
        for j, enc in enumerate(encoders):
            val = vals[j][i]
            if val is None:
                buf.extend(_NULL_FIELD)
            else:
                payload = enc(val)
                buf.extend(struct.pack('!i', len(payload)))
                buf.extend(payload)
    return bytes(buf)


def _write_fast_pgcopy(
    cur: _Cur,
    dest: Identifier,
    cols: Sequence[str],
    batches: Iterator[pa.RecordBatch],
    pg_cols: _Map,
    target_schema: pa.Schema | None,
) -> tuple[int, int]:
    csql = _copy_from_stdin_sql(dest, cols, 'binary')
    encoders = [_binary_encoder(pg_cols[c].lower()) for c in cols]
    rows, nb = 0, 0
    cm = None
    cp = None
    try:
        for batch in batches:
            if batch.num_rows == 0:
                continue
            payload = _encode_fast_batch(batch, cols, encoders, target_schema)
            if cp is None:
                cm = cur.copy(csql)
                cp = cm.__enter__()
                cp.write(_PGCOPY_HEADER)
                nb += len(_PGCOPY_HEADER)
            cp.write(payload)
            rows += batch.num_rows
            nb += len(payload)
        if cp is not None:
            cp.write(_PGCOPY_TRAILER)
            nb += len(_PGCOPY_TRAILER)
            assert cm is not None  # noqa: S101
            cm.__exit__(None, None, None)
            cm = None
            cp = None
    except BaseException as exc:
        if cm is not None:
            cm.__exit__(type(exc), exc, exc.__traceback__)
            cm = None
            cp = None
        raise
    return (_rc(cur, rows) if rows else 0), nb


def _psycopg_type_name(pg_lower: str) -> str:
    if pg_lower.endswith('[]'):
        return f'{_psycopg_type_name(pg_lower[:-2].strip())}[]'
    if pg_lower.startswith('_') and len(pg_lower) > 1:
        return f'{_psycopg_type_name(pg_lower[1:])}[]'
    if pg_lower == 'bpchar':
        return 'text'
    return '"char"' if pg_lower == 'char' else pg_lower


def _pg_array_element_type(pg_lower: str) -> str:
    if pg_lower.startswith('_'):
        return pg_lower[1:]
    if pg_lower.endswith('[]'):
        return pg_lower[:-2].strip()
    return 'text'


def _json_wrapper(val: Any, pg_lower: str) -> Any:  # noqa: ANN401
    mod = require_module(
        'psycopg.types.json',
        extra='postgres',
        package='psycopg',
        feature='PostgreSQL COPY transfer',
    )
    cls = mod.Jsonb if pg_lower == 'jsonb' else mod.Json
    if isinstance(val, str):
        obj = json.loads(val, parse_float=Decimal)
    elif isinstance(val, (bytes, bytearray, memoryview)):
        obj = json.loads(bytes(val).decode('utf-8'), parse_float=Decimal)
    else:
        obj = val
    return cls(obj, dumps=_dumps_json_lossless)


def _general_bool(val: Any) -> bool:  # noqa: ANN401
    return _bool_value(val)


def _general_int(val: Any) -> int | None:  # noqa: ANN401
    return _to_exact_int64(val)


def _general_float(val: Any) -> float:  # noqa: ANN401
    return float(val)


def _general_timestamp(val: Any) -> datetime.datetime:  # noqa: ANN401
    dt = _as_datetime_value(val)
    if dt.tzinfo is not None:
        return dt.astimezone(datetime.UTC).replace(tzinfo=None)
    return dt


def _general_timestamptz(val: Any) -> datetime.datetime:  # noqa: ANN401
    dt = _as_datetime_value(val)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=datetime.UTC)
    return dt.astimezone(datetime.UTC)


def _general_timetz(val: Any) -> datetime.time:  # noqa: ANN401
    t = _as_time_value(val)
    return t.replace(tzinfo=datetime.UTC) if t.tzinfo is None else t


def _general_inet(val: Any) -> Any:  # noqa: ANN401
    return ipaddress.ip_interface(val) if isinstance(val, str) else val


def _general_cidr(val: Any) -> Any:  # noqa: ANN401
    return ipaddress.ip_network(val) if isinstance(val, str) else val


def _build_general_scalar_handlers() -> dict[str, Callable[[Any], Any]]:
    handlers: dict[str, Callable[[Any], Any]] = {
        'bytea': _bytes_payload,
        'uuid': lambda v: uuid.UUID(str(v)),
        'inet': _general_inet,
        'cidr': _general_cidr,
        'date': _as_date_value,
        'time': _as_time_value,
        'time without time zone': _as_time_value,
        'timetz': _general_timetz,
        'timestamp': _general_timestamp,
        'timestamp without time zone': _general_timestamp,
        'timestamptz': _general_timestamptz,
        'timestamp with time zone': _general_timestamptz,
    }
    handlers.update(dict.fromkeys(_BOOL_PG, _general_bool))
    handlers.update(dict.fromkeys(_INT_PG, _general_int))
    handlers.update(dict.fromkeys(_FLOAT_PG, _general_float))
    return handlers


_GENERAL_SCALAR_HANDLERS = _build_general_scalar_handlers()


def _general_scalar_value(val: Any, pg_lower: str) -> Any:  # noqa: ANN401
    if pg_lower in {'json', 'jsonb'}:
        return _json_wrapper(val, pg_lower)
    if pg_lower in _NUMERIC_PG:
        return _parse_decimal(val, 'numeric')
    handler = _GENERAL_SCALAR_HANDLERS.get(pg_lower)
    if handler is not None:
        return handler(val)
    return val


def _general_array_value(val: Any, elem_type: str) -> Any:  # noqa: ANN401
    if val is None:
        return None
    if isinstance(val, (list, tuple)):
        return [_general_array_value(item, elem_type) for item in val]
    return _general_scalar_value(val, elem_type)


def _general_binary_value(val: Any, pg_lower: str) -> Any:  # noqa: ANN401
    if val is None:
        return None
    if _is_pg_array_type(pg_lower) and isinstance(val, (list, tuple)):
        elem = _pg_array_element_type(pg_lower)
        while _is_pg_array_type(elem):
            elem = _pg_array_element_type(elem)
        return _general_array_value(val, elem)
    if pg_lower in {'json', 'jsonb'}:
        return _json_wrapper(val, pg_lower)
    if pg_lower in _ADBC_TEXT_PG:
        return _text_payload(val)
    if isinstance(val, (list, tuple)):
        return [_general_binary_value(item, pg_lower) for item in val]
    return _general_scalar_value(val, pg_lower)


def _general_row_size(row: Sequence[Any]) -> int:
    total = 0
    for val in row:
        if val is None:
            total += 4
        elif isinstance(val, (bytes, bytearray, memoryview)):
            total += len(val)
        elif isinstance(val, str):
            total += len(val.encode('utf-8'))
        else:
            total += len(str(val).encode('utf-8'))
    return total


def _write_general_rows(
    copy_obj: Any,  # noqa: ANN401
    batch: pa.RecordBatch,
    cols: Sequence[str],
    pg_lower: Sequence[str],
    target_schema: pa.Schema | None,
) -> tuple[int, int]:
    vals = [_batch_col(batch, c, target_schema).to_pylist() for c in cols]
    nb = 0
    for i in range(batch.num_rows):
        row = [_general_binary_value(vals[j][i], pg_lower[j]) for j in range(len(cols))]
        copy_obj.write_row(row)
        nb += _general_row_size(row)
    return batch.num_rows, nb


def _write_general_pgcopy(
    cur: _Cur,
    dest: Identifier,
    cols: Sequence[str],
    batches: Iterator[pa.RecordBatch],
    pg_cols: _Map,
    target_schema: pa.Schema | None,
) -> tuple[int, int]:
    csql = _copy_from_stdin_sql(dest, cols, 'binary')
    pg_lower = [pg_cols[c].lower() for c in cols]
    pg_types = [_psycopg_type_name(t) for t in pg_lower]
    rows, nb = 0, 0
    cm = None
    cp = None
    try:
        for batch in batches:
            if batch.num_rows == 0:
                continue
            if cp is None:
                cm = cur.copy(csql)
                cp = cm.__enter__()
                cp.set_types(pg_types)
            batch_rows, batch_nb = _write_general_rows(
                cp, batch, cols, pg_lower, target_schema
            )
            rows += batch_rows
            nb += batch_nb
        if cp is not None:
            assert cm is not None  # noqa: S101
            cm.__exit__(None, None, None)
            cm = None
            cp = None
    except BaseException as exc:
        if cm is not None:
            cm.__exit__(type(exc), exc, exc.__traceback__)
            cm = None
            cp = None
        raise
    return (_rc(cur, rows) if rows else 0), nb


def _write_batches_binary(
    cur: _Cur,
    dest: Identifier,
    cols: Sequence[str],
    batches: Iterator[pa.RecordBatch],
    pg_cols: _Map,
    target_schema: pa.Schema | None = None,
) -> tuple[int, int]:
    if _can_use_fast_binary(cols, pg_cols):
        return _write_fast_pgcopy(cur, dest, cols, batches, pg_cols, target_schema)
    return _write_general_pgcopy(cur, dest, cols, batches, pg_cols, target_schema)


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


def _tx_action(conn: object, method: str) -> None:
    fn = getattr(conn, method, None)
    if callable(fn):
        fn()


def _commit_conn(conn: object) -> None:
    _tx_action(conn, 'commit')


def _rollback_conn(conn: object) -> None:
    _tx_action(conn, 'rollback')


def _quiet_call(fn: object, message: str) -> None:
    if not callable(fn):
        return
    try:
        fn()
    except Exception as exc:  # noqa: BLE001
        _logger.warning('%s: %s', message, exc)


def _guard_empty_destructive(rows: int, strategy: _Strat) -> None:
    if rows == 0 and isinstance(strategy, _DESTRUCTIVE_STRATEGIES):
        raise ValueError(
            'Preflight detected data rows, but 0 rows were copied; '
            'aborting destructive load'
        )


def _arrow_transport() -> ModuleType:
    return importlib.import_module('airsql.transfers._arrow')


def is_adbc_postgresql_available() -> bool:
    return importlib.util.find_spec('adbc_driver_postgresql') is not None


_ADBC_TEXT_PG = frozenset({
    'text',
    'varchar',
    'character varying',
    'bpchar',
    'char',
    'character',
    'name',
})


def _adbc_int_pg_allowed(arrow_type: pa.DataType, pg_lower: str) -> bool:
    pt = _pt()
    if pt.is_int16(arrow_type):
        return pg_lower in {'int2', 'smallint', 'smallserial'}
    if pt.is_int32(arrow_type):
        return pg_lower in {'int4', 'integer', 'int', 'serial', 'serial4'}
    if pt.is_int64(arrow_type):
        return pg_lower in {'int8', 'bigint', 'bigserial', 'serial8'}
    return False


def _adbc_float_pg_allowed(arrow_type: pa.DataType, pg_lower: str) -> bool:
    pt = _pt()
    if pt.is_float32(arrow_type):
        return pg_lower in {'float4', 'real'}
    if pt.is_float64(arrow_type):
        return pg_lower in {'float8', 'double precision'}
    return False


def _adbc_other_pg_allowed(arrow_type: pa.DataType, pg_lower: str) -> bool:
    pt = _pt()
    if pt.is_binary(arrow_type) or pt.is_large_binary(arrow_type):
        return pg_lower == 'bytea'
    if pt.is_date32(arrow_type):
        return pg_lower == 'date'
    if pt.is_time64(arrow_type):
        return pg_lower in {'time', 'time without time zone'}
    if pt.is_timestamp(arrow_type):
        allowed = (
            {'timestamptz', 'timestamp with time zone'}
            if arrow_type.tz
            else {'timestamp', 'timestamp without time zone'}
        )
        return pg_lower in allowed
    return False


def _adbc_pg_supported(arrow_type: pa.DataType, pg_lower: str) -> bool:
    pt = _pt()
    if pt.is_boolean(arrow_type):
        return pg_lower in _BOOL_PG
    if pt.is_integer(arrow_type):
        return _adbc_int_pg_allowed(arrow_type, pg_lower)
    if pt.is_floating(arrow_type):
        return _adbc_float_pg_allowed(arrow_type, pg_lower)
    if pt.is_string(arrow_type) or pt.is_large_string(arrow_type):
        return pg_lower in _ADBC_TEXT_PG
    return _adbc_other_pg_allowed(arrow_type, pg_lower)


def is_adbc_schema_supported(schema: pa.Schema, pg_cols: Mapping[str, str]) -> bool:
    matched = [f for f in schema if f.name in pg_cols]
    if not matched:
        return False
    return all(_adbc_pg_supported(f.type, pg_cols[f.name].lower()) for f in matched)


def _extract_pg_uri(pg_hook: Any) -> str | None:  # noqa: ANN401
    url = getattr(pg_hook, '_connection_url', None)
    if callable(url):
        try:
            url = url()
        except Exception:  # noqa: BLE001
            return None
    if not isinstance(url, str) or not url:
        get_uri = getattr(pg_hook, 'get_uri', None)
        if not callable(get_uri):
            return None
        try:
            url = get_uri()
        except Exception:  # noqa: BLE001
            return None
    if not isinstance(url, str) or not url:
        return None
    for prefix in ('postgresql+psycopg://', 'postgresql+psycopg2://'):
        if url.startswith(prefix):
            return 'postgresql://' + url[len(prefix) :]
    return url


def _project_adbc_batch(
    batch: pa.RecordBatch,
    cols: Sequence[str],
    projected_schema: pa.Schema,
) -> pa.RecordBatch:
    pa = _pa()
    arrs = [_batch_col(batch, c, projected_schema) for c in cols]
    return pa.RecordBatch.from_arrays(arrs, schema=projected_schema)


def _write_batches_adbc(
    conn_uri: str,
    schema_name: str,
    table_name: str,
    cols: list[str],
    batches: Iterator[pa.RecordBatch],
    arrow_schema: pa.Schema,
) -> tuple[int, int]:
    pa = _pa()
    adbc_dbapi = require_module(
        'adbc_driver_postgresql.dbapi',
        extra='postgres',
        package='adbc-driver-postgresql',
        feature='PostgreSQL ADBC COPY',
    )
    projected_schema = pa.schema([arrow_schema.field(c) for c in cols])
    counts = [0, 0]

    def _projected() -> Iterator[pa.RecordBatch]:
        for batch in batches:
            if batch.num_rows == 0:
                continue
            counts[0] += batch.num_rows
            counts[1] += int(batch.nbytes)
            yield _project_adbc_batch(batch, cols, projected_schema)

    reader = pa.RecordBatchReader.from_batches(projected_schema, _projected())
    with adbc_dbapi.connect(conn_uri) as conn, conn.cursor() as cur:
        cur.adbc_ingest(
            table_name,
            reader,
            mode='append',
            db_schema_name=schema_name,
        )
        conn.commit()
    return counts[0], counts[1]


def _require_adbc_available() -> None:
    if not is_adbc_postgresql_available():
        raise ImportError(
            "copy_format='adbc' requires optional package "
            "'adbc-driver-postgresql'; install airsql[postgres] "
            'and adbc-driver-postgresql'
        )


def _validate_adbc_request(
    pg_hook: PostgresHook,
    schema: pa.Schema,
    pg_cols: _Map,
) -> None:
    _require_adbc_available()
    if not is_adbc_schema_supported(schema, pg_cols):
        raise ValueError(
            "copy_format='adbc' requires compatible Arrow primitive "
            'and PostgreSQL column types'
        )
    if _extract_pg_uri(pg_hook) is None:
        raise ValueError("copy_format='adbc' requires a PostgreSQL connection URI")


def _resolve_pg_hook(pg_hook: PostgresHook | str) -> PostgresHook:
    if isinstance(pg_hook, str):
        return _pg_hook_cls()(postgres_conn_id=pg_hook)
    return pg_hook


def _validate_arrow_load_args(
    copy_format: str,
    parallel_copy_workers: object,
    strategy: _Strat,
    table_creation: _TC,
) -> None:
    if copy_format not in _ARROW_COPY_FORMATS:
        raise ValueError(
            f'Unsupported copy_format {copy_format!r}; expected one of '
            "'csv', 'binary', 'adbc', 'auto'"
        )
    if isinstance(parallel_copy_workers, bool) or not isinstance(
        parallel_copy_workers, int
    ):
        raise TypeError('parallel_copy_workers must be an integer > 0')
    if parallel_copy_workers < 1:
        raise ValueError('parallel_copy_workers must be an integer > 0')
    if isinstance(strategy, modes.LoadReaderSafeReplace) and isinstance(
        table_creation, modes.CreateTable
    ):
        raise ValueError(  # noqa: TRY004
            'LoadReaderSafeReplace does not allow target DDL (CreateTable)'
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class _ArrowLoadState:
    pg: PostgresHook
    s: str
    t: str
    tgt: Identifier
    strategy: _Strat
    table_creation: _TC
    source_schema: Mapping[str, str] | None
    schema_contract: SchemaContract | None
    inc_schema: pa.Schema
    base_schema: pa.Schema
    data_iter: Iterator[pa.RecordBatch]
    stream_config: ArrowTransportConfig
    copy_format: ArrowCopyFormat
    workers: int
    grant: bool
    lock_timeout: int | str | None
    statement_timeout: int | str | None
    log: cmn.LoggerLike
    t0: float
    op: str


def _arrow_dry_run(
    pg_hook: PostgresHook | str,
    target_table: str,
    strategy: _Strat,
    table_creation: _TC,
    *,
    schema: pa.Schema | None,
    source_schema: Mapping[str, str] | None,
    copy_format: ArrowCopyFormat,
    schema_contract: SchemaContract | None,
    t0: float,
) -> _Sum:
    op = _OP[type(strategy)]
    if schema is None or schema_contract is None:
        return modes.OperationSummary(
            op, 0, 0, 0, time.monotonic() - t0, None, copy_format, dry_run=True
        )
    pg = _resolve_pg_hook(pg_hook)
    s, t = cmn.parse_pg_table(target_table)
    tc_src = (
        table_creation.source_schema
        if isinstance(table_creation, modes.CreateTable)
        else None
    )
    eff_src = source_schema or tc_src
    inc = _with_source_columns(schema, tc_src) if tc_src else schema
    env = _ContractEnv(
        op=op,
        fmt='arrow',
        t0=t0,
        mb=None,
        s=s,
        t=t,
        eff_src=eff_src,
        overrides=_merged_type_overrides(table_creation, schema_contract),
        contract=schema_contract,
        source_schema=source_schema,
    )
    return _contract_dry_run(pg, env, inc, has_rows=True, strategy=strategy)


def _open_reader(reader: ArrowBatchReader | None) -> None:
    if reader is None:
        return
    open_fn = getattr(reader, 'open', None)
    if callable(open_fn):
        open_fn()


def _resolve_stream_schema(
    schema: pa.Schema | None,
    reader: ArrowBatchReader | None,
    iterator: Iterator[pa.RecordBatch],
) -> tuple[pa.Schema | None, Iterator[pa.RecordBatch]]:
    if schema is not None:
        return schema, iterator
    if reader is not None:
        rschema = getattr(reader, 'schema', None)
        if rschema is not None:
            return cast('pa.Schema', rschema), iterator
    fallback_schema: pa.Schema | None = None
    for batch in iterator:
        if batch.num_rows > 0:
            return batch.schema, _prepend_batch(batch, iterator)
        if len(batch.schema) > 0 and fallback_schema is None:
            fallback_schema = batch.schema
    return fallback_schema, iterator


def _prepend_batch(
    head: pa.RecordBatch, iterator: Iterator[pa.RecordBatch]
) -> Iterator[pa.RecordBatch]:
    return itertools.chain((head,), iterator)


def _peek_first_data_batch(
    iterator: Iterator[pa.RecordBatch],
) -> tuple[Iterator[pa.RecordBatch], bool]:
    for batch in iterator:
        if batch.num_rows > 0:
            return _prepend_batch(batch, iterator), True
    return iterator, False


def _adopt_null_arrow_schema(
    arrow_schema: pa.Schema,
    batch: pa.RecordBatch,
    cols: Sequence[str],
) -> tuple[pa.Schema, pa.RecordBatch]:
    pa, pt = _pa(), _pt()
    names = set(arrow_schema.names)
    adopted: dict[str, pa.DataType] = {}
    for col in cols:
        if col not in batch.schema.names:
            continue
        ft = arrow_schema.field(col).type if col in names else None
        if ft is not None and not pt.is_null(ft):
            continue
        bt = batch.schema.field(col).type
        if not pt.is_null(bt):
            adopted[col] = bt
    if not adopted:
        return arrow_schema, batch
    schema = pa.schema([
        pa.field(f.name, adopted.get(f.name, f.type), f.nullable) for f in arrow_schema
    ])
    arrays = [
        batch.column(c).cast(adopted[c])
        if c in adopted and c in batch.schema.names
        else _batch_col(batch, c, schema)
        for c in schema.names
    ]
    return schema, pa.RecordBatch.from_arrays(arrays, schema=schema)


def _reconcile_arrow_stream(
    batches: Iterator[pa.RecordBatch],
    arrow_schema: pa.Schema,
    stream_config: ArrowTransportConfig | None,
) -> Iterator[pa.RecordBatch]:
    if stream_config is not None and not stream_config.validate_batch_schema:
        for incoming in batches:
            if incoming.num_rows > 0:
                yield incoming
        return
    arrow = _arrow_transport()
    reconcile = arrow.reconcile_arrow_batch
    drift_error = arrow.ArrowSchemaDriftError
    state: dict[str, Any] = {'schema': arrow_schema, 'adopted_null': False}
    for incoming in batches:
        if incoming.num_rows == 0:
            continue
        active = state['schema']
        batch = incoming
        if not state['adopted_null']:
            state['adopted_null'] = True
            active, batch = _adopt_null_arrow_schema(active, incoming, active.names)
            state['schema'] = active
        try:
            rb = reconcile(
                batch,
                active,
                allow_column_reordering=(
                    stream_config.allow_column_reordering
                    if stream_config is not None
                    else True
                ),
                allow_extra_columns=(
                    stream_config.allow_extra_columns
                    if stream_config is not None
                    else False
                ),
                allow_missing_nullable=(
                    stream_config.allow_missing_nullable
                    if stream_config is not None
                    else False
                ),
            )
        except drift_error as exc:
            raise drift_error(str(exc)) from exc
        state['schema'] = rb.schema
        yield rb


def _resolve_copy_format(
    copy_format: ArrowCopyFormat,
    *,
    cols: Sequence[str],
    pg_cols: _Map,
    schema: pa.Schema,
    parallel_workers: int,
    pg_hook: PostgresHook,
) -> str:
    if copy_format == 'adbc':
        _validate_adbc_request(pg_hook, schema, pg_cols)
        return 'adbc'
    if copy_format == 'auto':
        if (
            parallel_workers == 1
            and is_adbc_postgresql_available()
            and is_adbc_schema_supported(schema, pg_cols)
            and _extract_pg_uri(pg_hook) is not None
        ):
            return 'adbc'
        # Fallback to PyArrow C++ CSV writer (17x faster than Python-packed binary on PG16).
        del cols
        return 'csv'
    if copy_format == 'binary':
        return 'binary'
    return 'csv'


def _empty_format_label(copy_format: ArrowCopyFormat) -> str:
    if copy_format == 'auto':
        return 'csv'
    return copy_format


def _arrow_empty_summary(
    op: str, fmt: str, t0: float, warnings: tuple[str, ...]
) -> _Sum:
    return modes.OperationSummary(
        op, 0, 0, 0, time.monotonic() - t0, None, fmt, (), warnings
    )


def _arrow_rows_summary(
    state: _ArrowLoadState,
    fmt: str,
    rows: int,
    inserted: int,
    nb: int,
    warnings: tuple[str, ...],
) -> _Sum:
    snapshot = isinstance(state.strategy, modes.LoadReaderSafeReplace)
    skipped = max(0, rows - inserted) if snapshot else 0
    loaded = inserted if snapshot else rows
    return modes.OperationSummary(
        state.op,
        rows,
        loaded,
        skipped,
        time.monotonic() - state.t0,
        None,
        fmt,
        (),
        warnings,
        bytes_processed=nb,
    )


def _arrow_contract_env(
    state: _ArrowLoadState, contract: SchemaContract
) -> _ContractEnv:
    tc_src = (
        state.table_creation.source_schema
        if isinstance(state.table_creation, modes.CreateTable)
        else None
    )
    return _ContractEnv(
        op=state.op,
        fmt='arrow',
        t0=state.t0,
        mb=None,
        s=state.s,
        t=state.t,
        eff_src=state.source_schema or tc_src,
        overrides=_merged_type_overrides(state.table_creation, contract),
        contract=contract,
        source_schema=state.source_schema,
    )


def _prepare_arrow_target(
    cur: _Cur, state: _ArrowLoadState, ld: _Load
) -> tuple[_Map, list[str], tuple[str, ...]]:
    if state.schema_contract is not None:
        env = _arrow_contract_env(state, state.schema_contract)
        exists = _table_exists(cur, state.s, state.t)
        return _contract_prepare(cur, ld, env, state.inc_schema, exists=exists)
    pg_cols = _ensure_table(ld, state.inc_schema)
    _validate_load_schema(state.inc_schema, pg_cols, state.strategy, state.s, state.t)
    if isinstance(state.strategy, modes.LoadUpsert) and '_airsql_seq' in pg_cols:
        raise ValueError('Target table cannot contain reserved column _airsql_seq')
    dcols = [f.name for f in state.inc_schema if f.name in pg_cols]
    return pg_cols, dcols, ()


def _write_arrow_dest(
    cur: _Cur,
    dest: Identifier,
    state: _ArrowLoadState,
    cols: list[str],
    pg_cols: _Map,
    batches: Iterator[pa.RecordBatch],
    fmt: str,
) -> tuple[int, int]:
    if fmt == 'binary':
        return _write_batches_binary(
            cur, dest, cols, batches, pg_cols, state.inc_schema
        )
    return _write_batches(cur, dest, cols, batches, pg_cols, state.inc_schema)


def _grant_if_requested(ld: _Load) -> None:
    if ld.grant:
        _exec(ld.cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', ld.tgt)


def _execute_direct_arrow(
    cur: _Cur,
    conn: Any,  # noqa: ANN401
    state: _ArrowLoadState,
    pg_cols: _Map,
    dcols: list[str],
    warnings: tuple[str, ...],
    fmt: str,
) -> _Sum:
    ld = _Load(
        cur,
        state.s,
        state.t,
        state.tgt,
        state.strategy,
        state.table_creation,
        state.lock_timeout,
        state.grant,
    )
    batches = _reconcile_arrow_stream(
        state.data_iter, state.base_schema, state.stream_config
    )
    dest = _prepare_arrow_destination(cur, state, ld, pg_cols, dcols)
    rows, nb = _write_arrow_dest(cur, dest, state, dcols, pg_cols, batches, fmt)
    _guard_empty_destructive(rows, state.strategy)
    if isinstance(state.strategy, modes.LoadReaderSafeReplace):
        inserted = _snapshot_replace_swap(ld, dest, dcols, rows)
        _grant_if_requested(ld)
    else:
        _finalize(ld, dest, pg_cols, dcols)
        inserted = rows
    _commit_conn(conn)
    summary = _arrow_rows_summary(state, fmt, rows, inserted, nb, warnings)
    state.log.info(summary.to_log_summary())
    return summary


def _prepare_arrow_destination(
    cur: _Cur,
    state: _ArrowLoadState,
    ld: _Load,
    pg_cols: _Map,
    dcols: list[str],
) -> Identifier:
    if isinstance(state.strategy, modes.LoadReaderSafeReplace):
        _acquire_snapshot_writer_lock(cur, state.s, state.t, state.strategy)
        return _prepare_snap_dest(ld, dcols)
    return _prepare_dest(ld, pg_cols)


def _adbc_ingest_cols(state: _ArrowLoadState, dcols: Sequence[str]) -> list[str]:
    adbc_cols = [c for c in dcols if c in state.base_schema.names]
    if not adbc_cols:
        raise ValueError('No incoming columns are supported by ADBC ingest')
    return adbc_cols


def _execute_direct_adbc(
    conn: Any,  # noqa: ANN401
    state: _ArrowLoadState,
    dcols: Sequence[str],
) -> _FastBatch:
    _commit_conn(conn)
    uri = _extract_pg_uri(state.pg)
    if uri is None:
        raise ValueError('copy_format=adbc requires a PostgreSQL connection URI')
    adbc_cols = _adbc_ingest_cols(state, dcols)
    batches = _reconcile_arrow_stream(
        state.data_iter, state.base_schema, state.stream_config
    )
    rows, nb = _write_batches_adbc(
        uri, state.s, state.t, adbc_cols, batches, state.base_schema
    )
    if state.grant:
        with conn.cursor() as cur:
            _timeouts(cur, state.lock_timeout, state.statement_timeout)
            _exec(cur, 'GRANT ALL PRIVILEGES ON {} TO PUBLIC', state.tgt)
        _commit_conn(conn)
    return rows, nb


def _create_unlogged_staging(
    conn: Any,  # noqa: ANN401
    tgt: Identifier,
    staging: Identifier,
    strategy: _Strat,
) -> None:
    with conn.cursor() as cur:
        if isinstance(strategy, modes.LoadPartitionSwap):
            _exec(
                cur,
                'CREATE UNLOGGED TABLE {} (LIKE {} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)',
                staging,
                tgt,
            )
        else:
            _exec(
                cur,
                'CREATE UNLOGGED TABLE {} (LIKE {} INCLUDING DEFAULTS)',
                staging,
                tgt,
            )
        if isinstance(strategy, modes.LoadUpsert):
            _exec(
                cur,
                'ALTER TABLE {} ADD COLUMN _airsql_seq BIGSERIAL',
                staging,
            )
    _commit_conn(conn)


def _queue_batches(queue: Any) -> Iterator[pa.RecordBatch]:  # noqa: ANN401
    while True:
        batch = queue.get()
        if batch is None:
            return
        yield batch


def _with_upsert_seq(
    batch: pa.RecordBatch, start_seq: int
) -> tuple[pa.RecordBatch, int]:
    pa = _pa()
    end_seq = start_seq + batch.num_rows
    seq_arr = pa.array(range(start_seq, end_seq), type=pa.int64())
    arrays = [
        batch.column(i)
        for i, name in enumerate(batch.schema.names)
        if name != '_airsql_seq'
    ]
    names = [name for name in batch.schema.names if name != '_airsql_seq']
    arrays.append(seq_arr)
    names.append('_airsql_seq')
    return pa.record_batch(arrays, names=names), end_seq


def _join_parallel_workers(threads: Sequence[threading.Thread], queue: Any) -> None:  # noqa: ANN401
    interrupted: BaseException | None = None
    while any(thread.is_alive() for thread in threads):
        try:
            for thread in threads:
                thread.join(timeout=0.5)
        except BaseException as exc:  # noqa: BLE001
            if interrupted is None:
                interrupted = exc
            queue.cancel(exc)
    if interrupted is not None:
        raise interrupted


def _parallel_copy_worker(
    state: _ArrowLoadState,
    staging: Identifier,
    cols: Sequence[str],
    pg_cols: _Map,
    worker_schema: pa.Schema,
    fmt: str,
    queue: Any,  # noqa: ANN401
    lock: threading.Lock,
    errors: list[BaseException],
    results: list[_FastBatch],
) -> None:
    rows, nb = 0, 0
    try:
        with state.pg.get_conn() as conn:
            try:
                with conn.cursor() as cur:
                    _timeouts(cur, state.lock_timeout, state.statement_timeout)
                    iterator = _queue_batches(queue)
                    if fmt == 'binary':
                        rows, nb = _write_batches_binary(
                            cur, staging, cols, iterator, pg_cols, worker_schema
                        )
                    else:
                        rows, nb = _write_batches(
                            cur,
                            staging,
                            list(cols),
                            iterator,
                            pg_cols,
                            worker_schema,
                        )
                _commit_conn(conn)
            except BaseException:
                _rollback_conn(conn)
                raise
        with lock:
            results.append((rows, nb))
    except BaseException as exc:  # noqa: BLE001
        with lock:
            if not errors:
                errors.append(exc)
        queue.cancel(exc)


def _parallel_worker_target(
    state: _ArrowLoadState,
    cols: Sequence[str],
    pg_cols: _Map,
) -> tuple[list[str], _Map, pa.Schema, bool]:
    if not isinstance(state.strategy, modes.LoadUpsert):
        return list(cols), pg_cols, state.inc_schema, False
    pa = _pa()
    worker_cols = [*cols, '_airsql_seq']
    worker_pg_cols = {**pg_cols, '_airsql_seq': 'int8'}
    worker_schema = pa.schema(
        [
            *[f for f in state.inc_schema if f.name != '_airsql_seq'],
            pa.field('_airsql_seq', pa.int64()),
        ],
        metadata=state.inc_schema.metadata,
    )
    return worker_cols, worker_pg_cols, worker_schema, True


def _finish_parallel_copy(
    errors: Sequence[BaseException],
    producer_error: BaseException | None,
    results: Sequence[_FastBatch],
    expected_workers: int,
) -> _FastBatch:
    if errors:
        raise errors[0]
    if producer_error is not None:
        raise producer_error
    if len(results) != expected_workers:
        raise RuntimeError(
            f'Parallel COPY completed with {len(results)} of {expected_workers} workers'
        )
    return sum(r for r, _ in results), sum(nb for _, nb in results)


def _run_parallel_copy_staging(
    state: _ArrowLoadState,
    staging: Identifier,
    cols: Sequence[str],
    pg_cols: _Map,
    fmt: str,
    batches: Iterator[pa.RecordBatch],
) -> _FastBatch:
    transport = _arrow_transport()
    cfg = state.stream_config or transport.ArrowTransportConfig()
    queue = transport.BoundedArrowBatchQueue(
        max_batches=cfg.max_queue_batches,
        max_bytes=cfg.max_queue_bytes,
        put_timeout_seconds=cfg.put_timeout_seconds,
        producer_count=1,
    )
    worker_cols, worker_pg_cols, worker_schema, add_seq = _parallel_worker_target(
        state, cols, pg_cols
    )
    lock = threading.Lock()
    errors: list[BaseException] = []
    results: list[_FastBatch] = []
    threads = [
        threading.Thread(
            target=_parallel_copy_worker,
            args=(
                state,
                staging,
                worker_cols,
                worker_pg_cols,
                worker_schema,
                fmt,
                queue,
                lock,
                errors,
                results,
            ),
            name=f'airsql-pg-copy-{index}',
            daemon=True,
        )
        for index in range(state.workers)
    ]
    producer_error: BaseException | None = None
    next_seq = 1
    for thread in threads:
        thread.start()
    try:
        for incoming in batches:
            if errors:
                break
            item = incoming
            if add_seq:
                item, next_seq = _with_upsert_seq(incoming, next_seq)
            if not queue.put(item):
                break
        queue.finish_producer()
    except BaseException as exc:  # noqa: BLE001
        producer_error = exc
        queue.finish_producer(exc)
    finally:
        try:
            _join_parallel_workers(threads, queue)
        finally:
            queue.close()
    return _finish_parallel_copy(errors, producer_error, results, state.workers)


def _execute_staging_adbc(
    state: _ArrowLoadState, staging_name: str, dcols: Sequence[str]
) -> _FastBatch:
    uri = _extract_pg_uri(state.pg)
    if uri is None:
        raise ValueError('copy_format=adbc requires a PostgreSQL connection URI')
    adbc_cols = _adbc_ingest_cols(state, dcols)
    batches = _reconcile_arrow_stream(
        state.data_iter, state.base_schema, state.stream_config
    )
    return _write_batches_adbc(
        uri,
        state.s,
        staging_name,
        adbc_cols,
        batches,
        state.base_schema,
    )


def _insert_from_staging(
    cur: _Cur,
    tgt: Identifier,
    staging: Identifier,
    cols: Sequence[str],
) -> None:
    SQL, Identifier = _pg_sql().SQL, _pg_sql().Identifier
    cs = SQL(', ').join(Identifier(c) for c in cols)
    q: LiteralString = 'INSERT INTO {} ({}) SELECT {} FROM {}'
    _exec(cur, q, tgt, cs, cs, staging)


def _finalize_staged_load(
    cur: _Cur,
    ld: _Load,
    staging: Identifier,
    dcols: Sequence[str],
    pg_cols: _Map,
    rows: int,
) -> tuple[int, int]:
    st = ld.st
    if isinstance(st, modes.LoadReaderSafeReplace):
        _acquire_snapshot_writer_lock(cur, ld.s, ld.t, st)
        inserted = _snapshot_replace_swap(ld, staging, dcols, rows)
        _grant_if_requested(ld)
        return rows, inserted
    if isinstance(st, modes.LoadReplace):
        _exec(cur, 'TRUNCATE TABLE {}', ld.tgt)
    elif isinstance(st, modes.LoadDeleteInsert):
        _exec(cur, 'DELETE FROM {} WHERE {}', ld.tgt, _RW(st.where))
    if isinstance(st, modes.LoadUpsert):
        _upsert_merge(ld, staging, dcols, st)
    elif isinstance(st, modes.LoadPartitionSwap):
        _swap_parts(ld, staging, st, pg_cols)
    else:
        _insert_from_staging(cur, ld.tgt, staging, dcols)
    _grant_if_requested(ld)
    return rows, rows


def _drop_staging_table(
    conn: Any,  # noqa: ANN401
    staging: Identifier,
    log: cmn.LoggerLike,
    *,
    rollback_first: bool,
) -> None:
    try:
        if rollback_first:
            _rollback_conn(conn)
        with conn.cursor() as cur:
            _exec(cur, 'DROP TABLE IF EXISTS {}', staging)
        _commit_conn(conn)
    except Exception as exc:  # noqa: BLE001
        log.warning('Failed to drop staging table %s: %s', staging, exc)


def _execute_staging_arrow(
    conn: Any,  # noqa: ANN401
    state: _ArrowLoadState,
    pg_cols: _Map,
    dcols: list[str],
    fmt: str,
) -> tuple[int, int, int]:
    staging_name = _temp_name('_air_arrow_stg', state.t)
    staging = _pg_sql().Identifier(state.s, staging_name)
    failed = True
    created = False
    try:
        created = True
        _create_unlogged_staging(conn, state.tgt, staging, state.strategy)
        if fmt == 'adbc':
            rows, nb = _execute_staging_adbc(state, staging_name, dcols)
        else:
            batches = _reconcile_arrow_stream(
                state.data_iter, state.base_schema, state.stream_config
            )
            rows, nb = _run_parallel_copy_staging(
                state, staging, dcols, pg_cols, fmt, batches
            )
        _guard_empty_destructive(rows, state.strategy)
        with conn.cursor() as cur:
            _timeouts(cur, state.lock_timeout, state.statement_timeout)
            ld = _Load(
                cur,
                state.s,
                state.t,
                state.tgt,
                state.strategy,
                state.table_creation,
                state.lock_timeout,
                state.grant,
            )
            rows, inserted = _finalize_staged_load(
                cur, ld, staging, dcols, pg_cols, rows
            )
            _commit_conn(conn)
        failed = False
        return rows, inserted, nb
    finally:
        if created:
            _drop_staging_table(conn, staging, state.log, rollback_first=failed)


def _execute_arrow_data(
    conn: Any,  # noqa: ANN401
    state: _ArrowLoadState,
) -> _Sum:
    with conn.cursor() as cur:
        _timeouts(cur, state.lock_timeout, state.statement_timeout)
        ld = _Load(
            cur,
            state.s,
            state.t,
            state.tgt,
            state.strategy,
            state.table_creation,
            state.lock_timeout,
            state.grant,
        )
        pg_cols, dcols, warnings = _prepare_arrow_target(cur, state, ld)
        fmt = _resolve_copy_format(
            state.copy_format,
            cols=dcols,
            pg_cols=pg_cols,
            schema=state.base_schema,
            parallel_workers=state.workers,
            pg_hook=state.pg,
        )
        use_staging = state.workers > 1 or (
            fmt == 'adbc' and not isinstance(state.strategy, modes.LoadAppend)
        )
        if not use_staging and fmt != 'adbc':
            return _execute_direct_arrow(
                cur, conn, state, pg_cols, dcols, warnings, fmt
            )
    if use_staging:
        rows, inserted, nb = _execute_staging_arrow(conn, state, pg_cols, dcols, fmt)
    else:
        rows, nb = _execute_direct_adbc(conn, state, dcols)
        inserted = rows
    summary = _arrow_rows_summary(state, fmt, rows, inserted, nb, warnings)
    state.log.info(summary.to_log_summary())
    return summary


def _execute_arrow_empty(
    conn: Any,  # noqa: ANN401
    state: _ArrowLoadState,
) -> _Sum:
    with conn.cursor() as cur:
        _timeouts(cur, state.lock_timeout, state.statement_timeout)
        ld = _Load(
            cur,
            state.s,
            state.t,
            state.tgt,
            state.strategy,
            state.table_creation,
            state.lock_timeout,
            state.grant,
        )
        if state.schema_contract is not None:
            env = _arrow_contract_env(state, state.schema_contract)
            warnings = _contract_handle_empty(ld, env, state.inc_schema)
        else:
            warnings = ()
            if isinstance(state.strategy, modes.LoadReaderSafeReplace):
                _load_empty_snapshot(
                    ld,
                    state.inc_schema,
                    state.strategy,
                    'arrow',
                    state.source_schema,
                )
            else:
                _load_empty(ld, state.inc_schema)
    _commit_conn(conn)
    fmt = _empty_format_label(state.copy_format)
    state.log.info('Arrow stream is empty; 0 rows loaded.')
    return _arrow_empty_summary(state.op, fmt, state.t0, warnings)


def _run_arrow_load(
    pg: PostgresHook,
    target_table: str,
    batches: object,
    reader: ArrowBatchReader | None,
    strategy: _Strat,
    table_creation: _TC,
    *,
    schema: pa.Schema | None,
    source_schema: Mapping[str, str] | None,
    copy_format: ArrowCopyFormat,
    parallel_copy_workers: int,
    grant_table_privileges: bool,
    lock_timeout: int | str | None,
    statement_timeout: int | str | None,
    log: cmn.LoggerLike,
    schema_contract: SchemaContract | None,
    stream_config: ArrowTransportConfig | None,
    op: str,
    t0: float,
) -> _Sum:
    pa = _pa()
    _open_reader(reader)
    iterator = (
        reader.iter_batches()
        if reader is not None
        else iter(cast('Iterable[pa.RecordBatch]', batches))
    )
    base_schema, iterator = _resolve_stream_schema(schema, reader, iterator)
    iterator, has_rows = _peek_first_data_batch(iterator)
    if base_schema is None:
        base_schema = pa.schema([])
    if source_schema is None and reader is not None:
        reader_bq_schema = getattr(reader, 'bq_schema', None)
        if reader_bq_schema:
            source_schema = reader_bq_schema
    tc_src = (
        table_creation.source_schema
        if isinstance(table_creation, modes.CreateTable)
        else None
    )
    inc_schema = _with_source_columns(base_schema, tc_src) if tc_src else base_schema
    s, t = cmn.parse_pg_table(target_table)
    tgt = cmn.quote_pg_table(s, t)
    cfg = stream_config or _arrow_transport().ArrowTransportConfig()
    state = _ArrowLoadState(
        pg=pg,
        s=s,
        t=t,
        tgt=tgt,
        strategy=strategy,
        table_creation=table_creation,
        source_schema=source_schema,
        schema_contract=schema_contract,
        inc_schema=inc_schema,
        base_schema=base_schema,
        data_iter=iterator,
        stream_config=cfg,
        copy_format=copy_format,
        workers=parallel_copy_workers,
        grant=grant_table_privileges,
        lock_timeout=lock_timeout,
        statement_timeout=statement_timeout,
        log=log,
        t0=t0,
        op=op,
    )
    with pg.get_conn() as conn:
        try:
            if not has_rows:
                return _execute_arrow_empty(conn, state)
            return _execute_arrow_data(conn, state)
        except BaseException:
            _rollback_conn(conn)
            raise


def load_arrow_to_postgres(
    pg_hook: PostgresHook | str,
    target_table: str,
    batches: Iterable[pa.RecordBatch] | ArrowBatchReader,
    strategy: modes.LoadStrategy | None = None,
    table_creation: modes.TableCreation | None = None,
    *,
    schema: pa.Schema | None = None,
    source_schema: Mapping[str, str] | None = None,
    copy_format: ArrowCopyFormat = 'csv',
    parallel_copy_workers: int = 1,
    grant_table_privileges: bool = False,
    lock_timeout: int | str | None = None,
    statement_timeout: int | str | None = None,
    dry_run: bool = False,
    log: cmn.LoggerLike | None = None,
    schema_contract: SchemaContract | None = None,
    stream_config: ArrowTransportConfig | None = None,
) -> modes.OperationSummary:
    t0 = time.monotonic()
    st: _Strat = modes.LoadAppend() if strategy is None else strategy
    tc: _TC = modes.RequireExisting() if table_creation is None else table_creation
    _validate_arrow_load_args(copy_format, parallel_copy_workers, st, tc)
    if (
        schema_contract is not None
        and stream_config is not None
        and not stream_config.validate_batch_schema
    ):
        raise ValueError(
            'validate_batch_schema=False cannot be combined with a schema contract'
        )
    if copy_format == 'adbc':
        _require_adbc_available()
    log = _logger if log is None else log
    if dry_run:
        return _arrow_dry_run(
            pg_hook,
            target_table,
            st,
            tc,
            schema=schema,
            source_schema=source_schema,
            copy_format=copy_format,
            schema_contract=schema_contract,
            t0=t0,
        )
    pg = _resolve_pg_hook(pg_hook)
    if copy_format == 'adbc' and _extract_pg_uri(pg) is None:
        raise ValueError("copy_format='adbc' requires a PostgreSQL connection URI")
    reader = (
        cast('ArrowBatchReader', batches) if hasattr(batches, 'iter_batches') else None
    )
    op = _OP[type(st)]
    try:
        return _run_arrow_load(
            pg,
            target_table,
            batches,
            reader,
            st,
            tc,
            schema=schema,
            source_schema=source_schema,
            copy_format=copy_format,
            parallel_copy_workers=parallel_copy_workers,
            grant_table_privileges=grant_table_privileges,
            lock_timeout=lock_timeout,
            statement_timeout=statement_timeout,
            log=log,
            schema_contract=schema_contract,
            stream_config=stream_config,
            op=op,
            t0=t0,
        )
    except BaseException:
        if reader is not None:
            _quiet_call(getattr(reader, 'cancel', None), 'Arrow reader cancel failed')
        raise
    finally:
        if reader is not None:
            _quiet_call(getattr(reader, 'close', None), 'Arrow reader close failed')


class PostgresArrowCopyWriter:
    """Stream Arrow record batches into a PostgreSQL table via COPY."""

    def __init__(
        self,
        pg_hook: PostgresHook | str,
        target_table: str,
        *,
        cols: Sequence[str] | None = None,
        schema: pa.Schema | None = None,
        strategy: modes.LoadStrategy | None = None,
        table_creation: modes.TableCreation | None = None,
        copy_format: ArrowCopyFormat = 'csv',
        source_schema: Mapping[str, str] | None = None,
        grant_table_privileges: bool = False,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        schema_contract: SchemaContract | None = None,
        log: cmn.LoggerLike | None = None,
    ) -> None:
        self._pg_hook = pg_hook
        self._target_table = target_table
        self._cols_opt = cols
        self._initial_schema = schema
        self._strategy = modes.LoadAppend() if strategy is None else strategy
        self._table_creation = (
            modes.RequireExisting() if table_creation is None else table_creation
        )
        if isinstance(self._strategy, modes.LoadReaderSafeReplace) and isinstance(
            self._table_creation, modes.CreateTable
        ):
            raise ValueError(  # noqa: TRY004
                'LoadReaderSafeReplace does not allow target DDL (CreateTable)'
            )
        if copy_format == 'adbc':
            raise ValueError(
                'PostgresArrowCopyWriter supports csv and binary; '
                'use load_arrow_to_postgres for adbc'
            )
        fmt = 'csv' if copy_format == 'auto' else copy_format
        if fmt not in {'csv', 'binary'}:
            raise ValueError(
                f"Unsupported copy_format {copy_format!r}; expected 'csv' or 'binary'"
            )
        self._copy_format = fmt
        self._source_schema = source_schema
        self._grant = grant_table_privileges
        self._lock_timeout = lock_timeout
        self._statement_timeout = statement_timeout
        self._schema_contract = schema_contract
        self._log = _logger if log is None else log
        self._pg: PostgresHook | None = None
        self._conn: Any = None
        self._cur: _Cur | None = None
        self._ld: _Load | None = None
        self._schema: pa.Schema | None = None
        self._target_schema: pa.Schema | None = None
        self._cols: list[str] = []
        self._pg_cols: _Map = {}
        self._pg_lower: list[str] = []
        self._dest: Identifier | None = None
        self._copy_cm: Any = None
        self._copy_obj: Any = None
        self._binary_fast = False
        self._encoders: list[Callable[[Any], bytes]] = []
        self._rows = 0
        self._bytes = 0
        self._started = False
        self._finalized = False
        self._aborted = False
        self._closed = False

    def _open(self) -> None:
        pg = _resolve_pg_hook(self._pg_hook)
        self._pg = pg
        self._conn = pg.get_conn()
        self._cur = self._conn.cursor()
        _timeouts(self._cur, self._lock_timeout, self._statement_timeout)
        s, t = cmn.parse_pg_table(self._target_table)
        tgt = cmn.quote_pg_table(s, t)
        self._ld = _Load(
            self._cur,
            s,
            t,
            tgt,
            self._strategy,
            self._table_creation,
            self._lock_timeout,
            self._grant,
        )

    def _resolve_cols(self, inc_schema: pa.Schema, pg_cols: _Map) -> list[str]:
        if self._cols_opt is not None:
            missing = [c for c in self._cols_opt if c not in pg_cols]
            if missing:
                ld = self._ld
                table = f'{ld.s}.{ld.t}' if ld is not None else self._target_table
                raise ValueError(
                    f'Target table {table} missing requested columns: {missing}'
                )
            return list(self._cols_opt)
        return [f.name for f in inc_schema if f.name in pg_cols]

    def _start_from_schema(self, arrow_schema: pa.Schema) -> None:
        self._open()
        assert self._cur is not None  # noqa: S101
        assert self._ld is not None  # noqa: S101
        ld = self._ld
        cur = self._cur
        tc_src = (
            self._table_creation.source_schema
            if isinstance(self._table_creation, modes.CreateTable)
            else None
        )
        inc_schema = (
            _with_source_columns(arrow_schema, tc_src) if tc_src else arrow_schema
        )
        if self._schema_contract is not None:
            env = _ContractEnv(
                op=_OP[type(self._strategy)],
                fmt='arrow',
                t0=time.monotonic(),
                mb=None,
                s=ld.s,
                t=ld.t,
                eff_src=self._source_schema or tc_src,
                overrides=_merged_type_overrides(
                    self._table_creation, self._schema_contract
                ),
                contract=self._schema_contract,
                source_schema=self._source_schema,
            )
            exists = _table_exists(cur, ld.s, ld.t)
            pg_cols, dcols, _ = _contract_prepare(
                cur, ld, env, inc_schema, exists=exists
            )
            if self._cols_opt is not None:
                dcols = self._resolve_cols(inc_schema, pg_cols)
        else:
            pg_cols = _ensure_table(ld, inc_schema)
            _validate_load_schema(inc_schema, pg_cols, self._strategy, ld.s, ld.t)
            dcols = self._resolve_cols(inc_schema, pg_cols)
        self._schema = arrow_schema
        self._target_schema = inc_schema
        self._pg_cols = pg_cols
        self._cols = dcols
        self._pg_lower = [pg_cols[c].lower() for c in dcols]
        if isinstance(self._strategy, modes.LoadReaderSafeReplace):
            _acquire_snapshot_writer_lock(cur, ld.s, ld.t, self._strategy)
            dest = _prepare_snap_dest(ld, dcols)
        else:
            dest = _prepare_dest(ld, pg_cols)
        self._dest = dest
        self._started = True
        self._open_copy()

    def _open_copy(self) -> None:
        assert self._cur is not None  # noqa: S101
        assert self._dest is not None  # noqa: S101
        cur = self._cur
        csql = _copy_from_stdin_sql(self._dest, self._cols, self._copy_format)
        self._copy_cm = cur.copy(csql)
        self._copy_obj = self._copy_cm.__enter__()
        if self._copy_format == 'csv':
            return
        if _can_use_fast_binary(self._cols, self._pg_cols):
            self._binary_fast = True
            encoders = _binary_encoder_map()
            self._encoders = [encoders[t] for t in self._pg_lower]
            self._copy_obj.write(_PGCOPY_HEADER)
            self._bytes += len(_PGCOPY_HEADER)
            return
        pg_types = [_psycopg_type_name(t) for t in self._pg_lower]
        set_types = getattr(self._copy_obj, 'set_types', None)
        if callable(set_types):
            set_types(pg_types)

    def _write_csv_batch(self, batch: pa.RecordBatch) -> None:
        pa, pacsv = _pa(), _pacsv()
        arrs = [
            _normalize_arrow_column(
                _batch_col(batch, c, self._target_schema), self._pg_cols[c]
            )
            for c in self._cols
        ]
        buf = io.BytesIO()
        opts = pacsv.WriteOptions(include_header=False)
        pacsv.write_csv(
            pa.record_batch(arrs, names=self._cols), buf, write_options=opts
        )
        pl = buf.getvalue()
        self._copy_obj.write(pl)
        self._bytes += len(pl)

    def _write_binary_batch(self, batch: pa.RecordBatch) -> None:
        if self._binary_fast:
            payload = _encode_fast_batch(
                batch,
                self._cols,
                self._encoders,
                self._target_schema,
            )
            self._copy_obj.write(payload)
            self._bytes += len(payload)
            return
        _, nb = _write_general_rows(
            self._copy_obj,
            batch,
            self._cols,
            self._pg_lower,
            self._target_schema,
        )
        self._bytes += nb

    def _reconcile(self, batch: pa.RecordBatch) -> pa.RecordBatch:
        arrow = _arrow_transport()
        assert self._schema is not None  # noqa: S101
        active = self._schema
        pt = _pt()
        if any(pt.is_null(field.type) for field in active):
            active, batch = _adopt_null_arrow_schema(active, batch, active.names)
        drift_error = arrow.ArrowSchemaDriftError
        try:
            rb = arrow.reconcile_arrow_batch(batch, active)
        except drift_error as exc:
            raise drift_error(str(exc)) from exc
        self._schema = rb.schema
        return rb

    def _write_one_batch(self, batch: pa.RecordBatch) -> int:
        if not self._started:
            start_schema = (
                self._initial_schema
                if self._initial_schema is not None and len(self._initial_schema) > 0
                else batch.schema
            )
            self._start_from_schema(start_schema)
        rb = self._reconcile(batch)
        if self._copy_format == 'binary':
            self._write_binary_batch(rb)
        else:
            self._write_csv_batch(rb)
        self._rows += rb.num_rows
        return rb.num_rows

    def write_batch(self, batch: pa.RecordBatch) -> int:
        if self._closed or self._aborted or self._finalized:
            raise RuntimeError('Cannot write to a closed, aborted, or finalized writer')
        if batch.num_rows == 0:
            return 0
        try:
            written = self._write_one_batch(batch)
        except BaseException as exc:
            self.abort(exc)
            raise
        return written

    def _empty_schema(self) -> pa.Schema:
        pa = _pa()
        if self._initial_schema is not None:
            return self._initial_schema
        if self._source_schema:
            names = list(self._source_schema)
        elif self._cols_opt:
            names = list(self._cols_opt)
        else:
            names = []
        return pa.schema([pa.field(c, pa.string()) for c in names])

    def _finalize_empty(self) -> None:
        self._open()
        assert self._ld is not None  # noqa: S101
        ld = self._ld
        inc_schema = self._empty_schema()
        if self._schema_contract is not None:
            env = _ContractEnv(
                op=_OP[type(self._strategy)],
                fmt='arrow',
                t0=time.monotonic(),
                mb=None,
                s=ld.s,
                t=ld.t,
                eff_src=self._source_schema,
                overrides=_merged_type_overrides(
                    self._table_creation, self._schema_contract
                ),
                contract=self._schema_contract,
                source_schema=self._source_schema,
            )
            _contract_handle_empty(ld, env, inc_schema)
        elif isinstance(self._strategy, modes.LoadReaderSafeReplace):
            _load_empty_snapshot(
                ld,
                inc_schema,
                self._strategy,
                'arrow',
                self._source_schema,
            )
        else:
            _load_empty(ld, inc_schema)
        _commit_conn(self._conn)
        self._finalized = True

    def _exit_copy(self, exc: BaseException | None, *, suppress: bool) -> None:
        cm = self._copy_cm
        self._copy_cm = None
        self._copy_obj = None
        if cm is None:
            return
        args: tuple[object, object, object] = (
            (None, None, None) if exc is None else (type(exc), exc, exc.__traceback__)
        )
        if not suppress:
            cm.__exit__(*args)
            return
        try:
            cm.__exit__(*args)
        except Exception as close_exc:  # noqa: BLE001
            self._log.warning('COPY close during abort failed: %s', close_exc)

    def finalize(self) -> None:
        if self._finalized or self._aborted:
            return
        try:
            if not self._started:
                self._finalize_empty()
                return
            if self._binary_fast and self._copy_obj is not None:
                self._copy_obj.write(_PGCOPY_TRAILER)
                self._bytes += len(_PGCOPY_TRAILER)
            self._exit_copy(None, suppress=False)
            _guard_empty_destructive(self._rows, self._strategy)
            assert self._ld is not None  # noqa: S101
            assert self._dest is not None  # noqa: S101
            ld = self._ld
            if isinstance(self._strategy, modes.LoadReaderSafeReplace):
                _snapshot_replace_swap(ld, self._dest, self._cols, self._rows)
                _grant_if_requested(ld)
            else:
                _finalize(ld, self._dest, self._pg_cols, self._cols)
            _commit_conn(self._conn)
            self._finalized = True
        except BaseException as exc:
            self.abort(exc)
            raise

    def abort(self, error: BaseException | None = None) -> None:
        if self._aborted:
            return
        self._aborted = True
        cancel_err = (
            error
            if error is not None
            else RuntimeError('PostgreSQL COPY aborted before finalization')
        )
        self._exit_copy(cancel_err, suppress=True)
        _rollback_conn(self._conn)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._copy_cm is not None:
            self._exit_copy(
                RuntimeError('PostgreSQL COPY closed before finalization'),
                suppress=True,
            )
        if not self._finalized and not self._aborted:
            _quiet_call(
                lambda: _rollback_conn(self._conn),
                'PostgresArrowCopyWriter rollback failed',
            )
        if self._cur is not None:
            _quiet_call(
                getattr(self._cur, 'close', None),
                'PostgresArrowCopyWriter cursor close failed',
            )
            self._cur = None
        if self._conn is not None:
            _quiet_call(
                getattr(self._conn, 'close', None),
                'PostgresArrowCopyWriter connection close failed',
            )
            self._conn = None


__all__ = [
    'ArrowCopyFormat',
    'ExportResult',
    'PostgresArrowCopyWriter',
    'export_postgres_to_gcs',
    'is_adbc_postgresql_available',
    'is_adbc_schema_supported',
    'load_arrow_to_postgres',
    'load_gcs_to_postgres',
]
