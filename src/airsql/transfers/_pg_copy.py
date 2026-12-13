"""Streaming PostgreSQL <-> GCS engine powered by psycopg3 COPY and PyArrow."""

from __future__ import annotations

import csv
import datetime
import hashlib
import io
import json
import logging
import tempfile
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import IO, TYPE_CHECKING, Any, assert_never

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg.sql import SQL, Identifier, Literal
from pyarrow import types as pt

from airsql import modes
from airsql.enums import PostgresExportFormat
from airsql.transfers import _common as cmn

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
    from typing import LiteralString

    from psycopg import Copy, Cursor, sql

    type _Cur = Cursor[Any]
    type _Map = Mapping[str, str]
    type _Seq = Sequence[str]
    type _Strat = modes.LoadStrategy
    type _TC = modes.TableCreation
    type _Eng = modes.ExportEngine
    type _Sum = modes.OperationSummary
    type _Gcs = tuple[GCSHook, str, str, str, bool]

_logger, _RW, _CHUNK = logging.getLogger(__name__), cmn.raw_sql, 4 * 1024 * 1024
_IS = 'int2,int4,int8,smallint,integer,bigint,serial,bigserial,smallserial'
_INT_PG = frozenset(_IS.split(','))
_FLOAT_PG = frozenset([
    'float4',
    'float8',
    'real',
    'double precision',
    'numeric',
    'decimal',
])
_BOOL_PG, _TEXT_PG = (
    frozenset({'bool', 'boolean'}),
    frozenset(['uuid', 'inet', 'cidr', 'macaddr']),
)
_MIME = {'csv': 'text/csv', 'jsonl': 'application/x-ndjson'}
_NESTED = (pa.StructType, pa.ListType, pa.LargeListType, pa.MapType)
_OPS = 'LoadAppend:append,LoadReplace:replace,LoadDeleteInsert:delete_insert,LoadUpsert:upsert,LoadPartitionSwap:partition_swap'
_OP: dict[str, str] = {a: b for p in _OPS.split(',') for a, _, b in (p.partition(':'),)}
_AP = 'is_int64:BIGINT,is_uint32:BIGINT,is_uint64:BIGINT,is_integer:INTEGER,is_floating:DOUBLE PRECISION,is_decimal:NUMERIC,is_boolean:BOOLEAN,is_date:DATE,is_time:TIME,is_binary:BYTEA,is_large_binary:BYTEA'
_ARROW_PG = tuple(
    (getattr(pt, k), v) for k, _, v in (x.partition(':') for x in _AP.split(','))
)
_PQ_SUB = 'SELECT cns.nspname, c.relname FROM pg_inherits JOIN pg_class c ON c.oid=inhrelid JOIN pg_namespace cns ON cns.oid=c.relnamespace JOIN pg_class p ON p.oid=inhparent JOIN pg_namespace pns ON pns.oid=p.relnamespace WHERE pns.nspname=%s AND p.relname=%s AND c.relname=%s'


@dataclass(frozen=True, slots=True)
class ExportResult:
    gcs_uri: str
    object_name: str
    export_format: str
    schema_filename: str | None
    summary: _Sum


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


def _exec(cur: _Cur, tmpl: LiteralString, *args: sql.Composable) -> None:
    cur.execute(SQL(tmpl).format(*args) if args else tmpl)


def _hooks(
    pg_h: PostgresHook | str, gcs_h: GCSHook | str
) -> tuple[PostgresHook, GCSHook]:
    pg = PostgresHook(postgres_conn_id=pg_h) if isinstance(pg_h, str) else pg_h
    gcs = GCSHook(gcp_conn_id=gcs_h) if isinstance(gcs_h, str) else gcs_h
    return pg, gcs


@contextmanager
def _open_gcs(
    h: GCSHook, b: str, o: str, m: str, mime: str = '', *, vt: bool = False
) -> Generator[IO[bytes]]:
    gc = getattr(h, 'get_conn', None)
    if (
        not vt
        and callable(gc)
        and isinstance(s := gc().bucket(b).blob(o).open(m), io.IOBase)
    ):
        with s:
            yield s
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
            h.upload(bucket_name=b, object_name=o, filename=tmp.name, mime_type=mime)


def _timeouts(cur: _Cur, lto: int | str | None, sto: int | str | None) -> None:
    if sto is not None:
        cur.execute("SELECT set_config('statement_timeout', %s, true)", (str(sto),))
    if lto is not None:
        cur.execute("SELECT set_config('lock_timeout', %s, true)", (str(lto),))


def _temp_name(prefix: str, base: str, salt: str = '') -> str:
    h = hashlib.sha1(
        f'{time.time_ns()}:{salt}'.encode(), usedforsecurity=False
    ).hexdigest()[:12]
    ml = max(1, cmn.POSTGRES_IDENTIFIER_MAX_LENGTH - len(prefix) - len(h) - 2)
    return f'{prefix}_{base[:ml]}_{h}'


def _pg_col_type(
    col: str, t: pa.DataType | None, ct: modes.CreateTable, dflt: str = 'TEXT'
) -> str:
    if col in ct.type_overrides:
        return ct.type_overrides[col]
    if (bq := ct.source_schema.get(col, '').upper()) in cmn.BQ_TO_PG_TYPE_MAP:
        return cmn.BQ_TO_PG_TYPE_MAP[bq]
    if t is None:
        return dflt
    if pt.is_timestamp(t):
        return 'TIMESTAMPTZ' if t.tz else 'TIMESTAMP'
    return (
        'JSONB'
        if isinstance(t, _NESTED)
        else next((p for f, p in _ARROW_PG if f(t)), 'TEXT')
    )


def _create_tbl(ld: _Load, inc: pa.Schema, ct: modes.CreateTable) -> None:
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
                _exec(ld.cur, qa, ld.tgt, Identifier(f.name), _RW(pt_))
                cols[f.name] = pt_.lower()
    return cols


def _map_py(arr: pa.Array[Any], fn: Callable[[Any], str]) -> pa.Array[Any]:
    vals = [None if v is None else fn(v) for v in arr.to_pylist()]
    return pa.array(vals, type=pa.string())


def _cast_int64(arr: pa.Array[Any]) -> pa.Array[Any]:
    t = arr.type
    if pt.is_integer(t):
        return arr
    if pt.is_floating(t):
        isn = pc.call_function('is_nan', [arr])
        return pc.cast(
            pc.call_function('if_else', [isn, None, arr]), pa.int64(), safe=False
        )
    if pt.is_string(t) or pt.is_large_string(t):
        try:
            return pc.cast(arr, pa.int64())
        except pa.ArrowInvalid:
            return pc.cast(pc.cast(arr, pa.float64()), pa.int64(), safe=False)
    return arr


def _cast_str(arr: pa.Array[Any], pg_lower: str) -> pa.Array[Any]:
    if pg_lower in _INT_PG:
        return _cast_int64(arr)
    if pg_lower in _FLOAT_PG:
        return pc.cast(arr, pa.float64())
    if pg_lower not in _BOOL_PG:
        return arr
    return pc.cast(pc.call_function('utf8_lower', [arr]), pa.bool_())


def _normalize_arrow_column(arr: pa.Array[Any], pg_type: str) -> pa.Array[Any]:
    t, pg_lower = arr.type, pg_type.lower()
    if isinstance(t, _NESTED):
        return _map_py(arr, json.dumps)
    if pt.is_binary(t) or pt.is_large_binary(t):
        return _map_py(arr, lambda v: f'\\x{v.hex()}')
    if pt.is_string(t) or pt.is_large_string(t):
        return _cast_str(arr, pg_lower)
    return _cast_int64(arr) if pg_lower in _INT_PG else arr


def _rows_to_batch(rows: list[dict[str, Any]]) -> pa.RecordBatch:
    keys = list(dict.fromkeys(k for r in rows for k in r))
    return pa.RecordBatch.from_pydict({k: [r.get(k) for r in rows] for k in keys})


def _jsonl_batches(stream: IO[bytes], bsz: int) -> Iterator[pa.RecordBatch]:
    rows, j = [], json.dumps
    for line in stream:
        if s := line.strip():
            d = json.loads(s)
            rows.append({
                k: j(v) if isinstance(v, (dict, list)) else v for k, v in d.items()
            })
            if len(rows) >= bsz:
                yield _rows_to_batch(rows)
                rows = []
    if rows:
        yield _rows_to_batch(rows)


def _arrow_batches(
    stream: IO[bytes], fmt: str, bsz: int
) -> tuple[pa.Schema, Iterator[pa.RecordBatch]]:
    if fmt == 'parquet':
        pf = pq.ParquetFile(stream)
        return pf.schema_arrow, pf.iter_batches(batch_size=bsz)
    if fmt == 'csv':
        if not (hdr := stream.readline()):
            return pa.schema([]), iter(())
        cols = next(csv.reader([hdr.decode('utf-8-sig')]))
        stream.seek(0)
        opts = pacsv.ConvertOptions(column_types={c: pa.string() for c in cols})
        r = pacsv.open_csv(stream, convert_options=opts)
        return r.schema, r
    gen = _jsonl_batches(stream, bsz)
    if (first := next(gen, None)) is None:
        return pa.schema([]), iter(())
    return first.schema, (b for it in ([first], gen) for b in it)


def _inspect_schema(
    hook: GCSHook, bkt: str, objs: _Seq, fmt: str, bsz: int
) -> tuple[pa.Schema, bool]:
    for obj in objs:
        with _open_gcs(hook, bkt, obj, 'rb') as stream:
            if fmt == 'csv':
                if not (hdr := stream.readline()):
                    continue
                cols = next(csv.reader([hdr.decode('utf-8-sig')]))
                return pa.schema([(h, pa.string()) for h in cols]), bool(stream.read(1))
            schema, it = _arrow_batches(stream, fmt, bsz)
            first = next(it, None)
            hr = bool(first is not None and first.num_rows > 0)
            if hr or len(schema) > 0:
                return schema, hr
    return pa.schema([]), False


def _rc(cur: _Cur, fb: int) -> int:
    rc = getattr(cur, 'rowcount', -1)
    return rc if isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0 else fb


def _copy_csv_fast(
    cur: _Cur, dest: Identifier, stream: IO[bytes], pg_cols: _Map
) -> tuple[list[str], int, int] | None:
    if not (hdr := stream.readline()):
        return [], 0, 0
    headers = next(csv.reader([hdr.decode('utf-8-sig')]))
    if not headers or any(c not in pg_cols for c in headers):
        return None
    cs = SQL(', ').join(Identifier(c) for c in headers)
    csql = SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER true)').format(dest, cs)
    nl, nb = 0, len(hdr)
    with cur.copy(csql) as copy:
        copy.write(hdr)
        while chunk := stream.read(_CHUNK):
            nb, nl = nb + len(chunk), nl + chunk.count(b'\n')
            copy.write(chunk)
    return headers, _rc(cur, nl), nb


def _write_batches(
    cur: _Cur,
    dest: Identifier,
    cols: list[str],
    batches: Iterator[pa.RecordBatch],
    pg_cols: _Map,
) -> tuple[int, int]:
    cs = SQL(', ').join(Identifier(c) for c in cols)
    csql = SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER false)').format(dest, cs)
    rows, nb, opts = 0, 0, pacsv.WriteOptions(include_header=False)
    with cur.copy(csql) as copy:
        for batch in batches:
            if batch.num_rows == 0:
                continue
            arrs = [_normalize_arrow_column(batch.column(c), pg_cols[c]) for c in cols]
            buf = io.BytesIO()
            pacsv.write_csv(pa.record_batch(arrs, names=cols), buf, write_options=opts)
            pl = buf.getvalue()
            nb, rows = nb + len(pl), rows + batch.num_rows
            copy.write(pl)
    return rows, nb


def _stream_obj(
    cur: _Cur, dest: Identifier, g: _Gcs, pg_cols: _Map, bsz: int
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
        schema, batches = _arrow_batches(stream, fmt, bsz)
        if not (cols := [n for n in schema.names if n in pg_cols]):
            return [], 0, 0
        rows, nb = _write_batches(cur, dest, cols, batches, pg_cols)
    return cols, rows, nb


def _upsert_action(dcols: _Seq, strat: modes.LoadUpsert) -> sql.Composable:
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
    if missing := [c for c in strat.conflict_columns if c not in dcols]:
        raise ValueError(f'Conflict columns not found in source data: {missing}')
    cs = SQL(', ').join(Identifier(c) for c in dcols)
    cfs = SQL(', ').join(Identifier(c) for c in strat.conflict_columns)
    q = 'INSERT INTO {} AS target ({}) SELECT {} FROM (SELECT DISTINCT ON ({}) {}, _airsql_seq FROM {} ORDER BY {}, _airsql_seq DESC) AS _src ON CONFLICT ({}) DO {}'
    _exec(
        ld.cur, q, ld.tgt, cs, cs, cfs, cs, stg, cfs, cfs, _upsert_action(dcols, strat)
    )


def _part_bounds(val: object, pg_t: str) -> tuple[str, str, str]:
    v, td = val, datetime.timedelta
    if isinstance(v, str) and pg_t in {'DATE', 'TIMESTAMP', 'TIMESTAMPTZ'}:
        v = (
            datetime.date.fromisoformat(v[:10])
            if pg_t == 'DATE'
            else datetime.datetime.fromisoformat(v)
        )
    if isinstance(v, datetime.datetime):
        dt = td(days=1) if v.time() == datetime.time.min else td(microseconds=1)
        return v.isoformat(sep=' '), (v + dt).isoformat(sep=' '), pg_t
    if isinstance(v, datetime.date):
        return v.isoformat(), (v + td(days=1)).isoformat(), pg_t
    if isinstance(v, int) and not isinstance(v, bool):
        return str(v), str(v + 1), pg_t
    raise ValueError(f'Unsupported partition key type {type(v).__name__!r}')


def _swap_parts(
    ld: _Load, stg: Identifier, st: modes.LoadPartitionSwap, pg_cols: _Map
) -> None:
    if st.column not in pg_cols:
        raise ValueError(f"Partition column '{st.column}' not found in table")
    par, pcol, cur = ld.tgt, Identifier(st.column), ld.cur
    cur.execute(
        SQL('SELECT DISTINCT {c} FROM {s} WHERE {c} IS NOT NULL ORDER BY {c}').format(
            c=pcol, s=stg
        )
    )
    if not (keys := [row[0] for row in cur.fetchall()]):
        raise ValueError(f"No values found in partition column '{st.column}'")
    pg_t = (st.pg_type or pg_cols[st.column] or 'DATE').upper()
    tr = str.maketrans({' ': '_', '-': '', ':': '', '+': '', '.': ''})
    qa = 'ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}::{}) TO ({}::{})'
    qc = 'CREATE TABLE {} (LIKE {} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)'
    qi = SQL('INSERT INTO {} SELECT * FROM {} WHERE {} = %s')
    for key in keys:
        s0, s1, ct = _part_bounds(key, pg_t)
        pn = f'{ld.t}_{s0.translate(tr)}'[: cmn.POSTGRES_IDENTIFIER_MAX_LENGTH]
        un = cmn.quote_pg_table(ld.s, _temp_name('_swap', pn, s0))
        pid = cmn.quote_pg_table(ld.s, pn)
        _exec(cur, qc, un, par)
        cur.execute(qi.format(un, stg, pcol), (key,))
        _timeouts(cur, ld.lto, None)
        cur.execute(_PQ_SUB, (ld.s, ld.t, pn))
        if (ex := cur.fetchone()) is not None:
            ex_id = cmn.quote_pg_table(str(ex[0]), str(ex[1]))
            _exec(cur, 'ALTER TABLE {} DETACH PARTITION {}', par, ex_id)
            _exec(cur, 'DROP TABLE IF EXISTS {}', ex_id)
        _exec(cur, 'ALTER TABLE {} RENAME TO {}', un, Identifier(pn))
        rct = _RW(ct)
        _exec(cur, qa, par, pid, Literal(s0), rct, Literal(s1), rct)


def _prepare_dest(ld: _Load, pg_cols: _Map) -> Identifier:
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


def load_gcs_to_postgres(
    pg_hook: PostgresHook | str,
    gcs_hook: GCSHook | str,
    target_table: str,
    bucket_name: str,
    object_name: str,
    strategy: _Strat,
    table_creation: _TC,
    batch_size: int = 50_000,
    grant_table_privileges: bool = False,
    lock_timeout: int | str | None = None,
    statement_timeout: int | str | None = None,
    dry_run: bool = False,
    log: cmn.LoggerLike | None = None,
) -> _Sum:
    """Stream Parquet, CSV, or JSONL files from GCS into PostgreSQL via COPY."""
    lg: cmn.LoggerLike = log or _logger
    t0, op, fmt = (
        time.monotonic(),
        _OP[type(strategy).__name__],
        cmn.detect_file_format(object_name),
    )
    if dry_run:
        return modes.OperationSummary(op, 0, 0, 0, 0.0, None, fmt, dry_run=True)
    pg, gcs = _hooks(pg_hook, gcs_hook)
    objs = cmn.resolve_gcs_objects(gcs, bucket_name, object_name)
    s, t = cmn.parse_pg_table(target_table)
    tgt = cmn.quote_pg_table(s, t)
    inc, has_rows = _inspect_schema(gcs, bucket_name, objs, fmt, batch_size)
    mb = cmn.get_total_gcs_size_mb(gcs, bucket_name, objs)
    st, tc, lto, gp = strategy, table_creation, lock_timeout, grant_table_privileges
    with pg.get_conn() as conn, conn.cursor() as cur:
        _timeouts(cur, lock_timeout, statement_timeout)
        ld = _Load(cur, s, t, tgt, st, tc, lto, gp)
        if not has_rows:
            _load_empty(ld, inc)
            lg.info('Source GCS objects are empty; 0 rows loaded.')
            return _sm(op, fmt, t0, mb=mb)
        pg_cols, rows, nb, dcols = _ensure_table(ld, inc), 0, 0, []
        dest = _prepare_dest(ld, pg_cols)
        for obj in objs:
            c, r, b = _stream_obj(
                cur, dest, (gcs, bucket_name, obj, fmt, False), pg_cols, batch_size
            )
            rows, nb, dcols = rows + r, nb + b, dcols or c
        _finalize(ld, dest, pg_cols, dcols)
    summary = _sm(op, fmt, t0, rows, nb, mb)
    lg.info(summary.to_log_summary())
    return summary


def _copy_out_sql(
    src: str, specs: Sequence[cmn.PgColumnSpec], eng: _Eng, fmt: str
) -> sql.Composed:
    if fmt == PostgresExportFormat.JSONL.value:
        inner = SQL('SELECT row_to_json(_t) FROM ({}) AS _t').format(_RW(src))
        return SQL('COPY ({}) TO STDOUT').format(inner)
    cast_s, proj = SQL('CAST({c} AS TEXT) AS {c}'), []
    for s in specs:
        id_s = Identifier(s.name)
        proj.append(
            cast_s.format(c=id_s)
            if (s.typname.lower() in _TEXT_PG or s.typtype == 'e')
            else id_s
        )
    cs = SQL(', ').join(proj) if proj else SQL('*')
    sel = SQL('SELECT {} FROM ({}) AS _airsql_src').format(cs, _RW(src))
    o = eng if isinstance(eng, modes.CopyStream) else modes.CopyStream()
    tmpl = 'COPY ({}) TO STDOUT WITH (FORMAT CSV, HEADER {}, DELIMITER {}, QUOTE {}, ESCAPE {}, NULL {})'
    args = (Literal(o.delimiter), Literal(o.quote), Literal(o.escape), Literal(o.null))
    return SQL(tmpl).format(sel, SQL('true' if o.include_header else 'false'), *args)


def _flush_shard(d: _Gcs, nm: str, hdr: bytes, body: bytes) -> int:
    hook, bkt, _, fmt, vt = d
    with _open_gcs(hook, bkt, nm, 'wb', _MIME[fmt], vt=vt) as w:
        if hdr:
            w.write(hdr)
        w.write(body)
    return len(hdr) + len(body)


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
    copy: Copy, d: _Gcs, limit: int, *, has_hdr: bool
) -> tuple[str, int, int]:
    hook, bkt, obj, fmt, _ = d
    px = PurePosixPath(obj)
    root, sfx = f'{px.with_suffix("")}-{uuid.uuid4().hex[:12]}', px.suffix or f'.{fmt}'
    is_csv = fmt == PostgresExportFormat.CSV.value
    up: list[str] = []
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
                tb += _flush_shard(d, nm, hdr, part)
                nl, idx = nl + part.count(b'\n'), idx + 1
                up.append(nm)
        if buf or not up:
            nm = f'{root}-{idx:05d}{sfx}'
            tb += _flush_shard(d, nm, hdr, bytes(buf))
            up.append(nm)
            if buf:
                nl += buf.count(b'\n') + (0 if buf.endswith(b'\n') else 1)
    except Exception:
        if up:
            cmn.cleanup_gcs_prefix(hook, bkt, up)
        raise
    return f'{root}-*{sfx}', nl, tb


def _copy_unsharded(copy: Copy, d: _Gcs, *, has_hdr: bool) -> tuple[str, int, int]:
    hook, bkt, obj, fmt, vt = d
    tb, nl = 0, 0
    try:
        with _open_gcs(hook, bkt, obj, 'wb', _MIME[fmt], vt=vt) as w:
            while chunk := copy.read():
                if raw := bytes(chunk):
                    tb, nl = tb + len(raw), nl + raw.count(b'\n')
                    w.write(raw)
    except Exception:
        cmn.cleanup_gcs_prefix(hook, bkt, [obj])
        raise
    return obj, max(0, nl - (1 if has_hdr and nl else 0)), tb


def _prep_export(
    pg: PostgresHook,
    gcs: GCSHook,
    spec: modes.SourceSpec,
    bkt: str,
    eng: _Eng,
    sf: str | None,
    ov: _Map | None,
) -> tuple[sql.Composed, bool, bool]:
    fmt = eng.fmt.value.lower()
    if isinstance(spec, modes.TableSource):
        src = cmn.build_pg_source_sql(None, spec.table, spec.where)
    else:
        src = spec.sql
    specs = cmn.inspect_pg_columns(pg, src)
    csql = _copy_out_sql(src, specs, eng, fmt)
    vtmp = eng.via_temp_file if isinstance(eng, modes.CopyStream) else False
    jm = fmt == PostgresExportFormat.JSONL.value
    hhdr = not jm and (
        eng.include_header if isinstance(eng, modes.CopyStream) else True
    )
    if sf:
        sd = cmn.build_bq_schema(specs, schema_overrides=ov, json_mode=jm)
        raw = json.dumps(sd, indent=2).encode('utf-8')
        gcs.upload(
            bucket_name=bkt, object_name=sf, data=raw, mime_type='application/json'
        )
    return csql, vtmp, hhdr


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
    csql, vtmp, hhdr = _prep_export(pg, gcs, source, bkt, engine, sf, ov)
    dest: _Gcs = (gcs, bkt, object_name, fmt, vtmp)
    with pg.get_conn() as conn, conn.cursor() as cur, cur.copy(csql) as copy:
        if sh is not None:
            fobj, nl, tb = _copy_sharded(
                copy, dest, int(sh * 1024 * 1024), has_hdr=hhdr
            )
        else:
            fobj, nl, tb = _copy_unsharded(copy, dest, has_hdr=hhdr)
        rows = _rc(cur, nl)
    s = _sm('export', fmt, t0, rows, tb, tb / (1024 * 1024))
    lg.info(s.to_log_summary())
    return ExportResult(f'gs://{bkt}/{fobj}', fobj, fmt, sf, s)


__all__ = ['ExportResult', 'export_postgres_to_gcs', 'load_gcs_to_postgres']
