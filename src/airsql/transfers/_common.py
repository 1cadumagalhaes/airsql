"""Shared metadata, GCS, SQL quoting, and format helpers for transfers."""

from __future__ import annotations

import fnmatch
import importlib
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset
from airflow.sdk.exceptions import AirflowException
from google.cloud import bigquery
from google.cloud.exceptions import GoogleCloudError
from psycopg import Error as PsycopgError
from psycopg import sql

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from typing import LiteralString

    from airflow.sdk import Context


class LoggerLike(Protocol):
    def info(self, msg: str, /, *args: object) -> object: ...
    def warning(self, msg: str, /, *args: object) -> object: ...


_logger, _BQ_3, _BQ_2 = logging.getLogger(__name__), 3, 2
SUPPORTED_FORMATS = frozenset({'parquet', 'csv', 'jsonl'})
JSON_COLUMN_TYPES = frozenset({'JSON', 'JSONB'})
POSTGRES_IDENTIFIER_MAX_LENGTH = 63
_S1 = 'INT64:BIGINT,INTEGER:BIGINT,FLOAT:DOUBLE PRECISION,FLOAT64:DOUBLE PRECISION,NUMERIC:NUMERIC,BIGNUMERIC:NUMERIC,BOOLEAN:BOOLEAN,BOOL:BOOLEAN,STRING:TEXT,BYTES:BYTEA,DATE:DATE,DATETIME:TIMESTAMP,TIME:TIME,TIMESTAMP:TIMESTAMPTZ,JSON:JSONB'
_S2 = 'int2:INTEGER,smallint:INTEGER,int4:INTEGER,integer:INTEGER,int8:BIGINT,bigint:BIGINT,float4:FLOAT64,real:FLOAT64,float8:FLOAT64,double precision:FLOAT64,numeric:NUMERIC,decimal:NUMERIC,bool:BOOLEAN,boolean:BOOLEAN,timestamptz:TIMESTAMP,timestamp:DATETIME,date:DATE,time:TIME,timetz:TIME,json:JSON,jsonb:JSON,bytea:BYTES,text:STRING,varchar:STRING,bpchar:STRING,char:STRING,character:STRING,character varying:STRING,uuid:STRING,inet:STRING,cidr:STRING,macaddr:STRING'


def _kv(s: str) -> dict[str, str]:
    return {a: b for p in s.split(',') for a, _, b in (p.partition(':'),)}


BQ_TO_PG_TYPE_MAP, PG_TO_BQ_TYPE_MAP = _kv(_S1), _kv(_S2)


@dataclass(frozen=True, slots=True)
class PgColumnSpec:
    name: str
    oid: int
    typname: str
    elem_typname: str | None = None
    typtype: str = 'b'


def raw_sql(fragment: str) -> sql.SQL:
    return sql.SQL(cast('LiteralString', fragment))


def parse_pg_table(name: str) -> tuple[str, str]:
    s, dot, t = name.partition('.')
    return (s, t) if dot else ('public', name)


def quote_pg_table(schema: str | None, table: str) -> sql.Identifier:
    return sql.Identifier(schema, table) if schema else sql.Identifier(table)


def quote_bq_table(table: str) -> sql.SQL:
    if '`' in table or ';' in table:
        raise ValueError(f'Invalid BigQuery table identifier: {table!r}')
    return raw_sql(f'`{table}`')


def table_asset(dialect: Literal['postgres', 'bigquery'], table: str) -> Asset:
    return Asset(f'airsql://{dialect}/{table}')


def detect_file_format(filename: str) -> str:
    if (ext := Path(filename).suffix.lower().lstrip('.')) in SUPPORTED_FORMATS:
        return ext
    raise ValueError(f"Unsupported format '{filename}'")


def validate_source(
    tbl: str | None,
    sq: str | None,
    wh: str | None,
    pg: tuple[float | None, int, str] | None = None,
) -> None:
    if bool(tbl) == bool(sq):
        raise ValueError('sql and source table are mutually exclusive')
    if wh and sq:
        raise ValueError('where clause cannot be used with sql parameter')
    if pg is not None:
        sh, bsz, fmt = pg
        if min(bsz, sh if sh is not None else 1) <= 0:
            raise ValueError('shard_size_mb and batch_size must be greater than zero')
        if fmt not in {'csv', 'jsonl'}:
            raise ValueError(
                f"PostgreSQL COPY supports CSV and JSONL only, got '{fmt}'"
            )


def build_pg_source_sql(sql_q: str | None, tbl: str | None, w: str | None) -> str:
    if tbl:
        q = sql.SQL('SELECT * FROM {}').format(quote_pg_table(*parse_pg_table(tbl)))
        s = q.as_string(None)
        return f'{s} WHERE {w}' if w else s
    if sql_q is None:
        raise ValueError('Either sql or source_table must be provided')
    if not w:
        return sql_q
    return (
        sql
        .SQL('SELECT * FROM ({}) AS _w WHERE {}')
        .format(raw_sql(sql_q), raw_sql(w))
        .as_string(None)
    )


def split_bq_table(table: str, default_project: str) -> tuple[str, str, str]:
    p = table.split('.')
    if len(p) not in {_BQ_2, _BQ_3}:
        raise ValueError(f"Invalid BigQuery table '{table}'")
    return (p[0], p[1], p[2]) if len(p) == _BQ_3 else (default_project, p[0], p[1])


def ensure_bq_dataset(
    cid: str, tbl: str, loc: str, empty: tuple[str, Mapping[str, Any]] | None = None
) -> BigQueryHook:
    hook = BigQueryHook(gcp_conn_id=cid, use_legacy_sql=False)
    p, d, t = split_bq_table(tbl, hook.project_id)
    ds, cli = bigquery.Dataset(f'{p}.{d}'), hook.get_client(project_id=p, location=loc)
    ds.location = loc
    cli.create_dataset(ds, exists_ok=True)
    if empty is not None:
        src, c = empty
        specs = inspect_pg_columns(PostgresHook(c['postgres_conn_id']), src)
        ov, jm = c['schema_overrides'], c['export_format'] == 'jsonl'
        sd = build_bq_schema(specs, schema_overrides=ov, json_mode=jm)
        fr = bigquery.SchemaField.from_api_repr
        bt = bigquery.Table(f'{p}.{d}.{t}', schema=[fr(f) for f in sd])
        if pb := c['partition_by']:
            tp = bigquery.TimePartitioning(type_=c['partition_type'], field=pb)
            bt.time_partitioning = tp
        if cf := c['cluster_fields']:
            bt.clustering_fields = list(cf)
        cli.create_table(bt, exists_ok=True)
    return hook


def inspect_pg_columns(pg: PostgresHook, src_sql: str) -> list[PgColumnSpec]:
    pq = sql.SQL('SELECT * FROM ({}) AS _p LIMIT 0').format(raw_sql(src_sql))
    tq = "SELECT t.oid,t.typname,COALESCE(e.typname,CASE WHEN t.typelem<>0 THEN LTRIM(t.typname,'_') END),COALESCE(t.typtype,'b') FROM pg_type t LEFT JOIN pg_type e ON e.oid=t.typelem AND t.typelem<>0 WHERE t.oid=ANY(%s)"
    with pg.get_conn() as conn, conn.cursor() as cur:
        cur.execute('SET LOCAL statement_timeout = 30000')
        cur.execute(pq)
        if not (desc := list(cur.description or ())):
            return []
        cur.execute(tq, ([int(c[1]) for c in desc],))
        rows = cur.fetchall()
    tm = {int(r[0]): (str(r[1]), str(r[2]) if r[2] else None, str(r[3])) for r in rows}
    df = ('text', None, 'b')
    return [PgColumnSpec(str(c[0]), int(c[1]), *tm.get(int(c[1]), df)) for c in desc]


def build_bq_schema(
    specs: Sequence[PgColumnSpec],
    *,
    schema_overrides: Mapping[str, str] | None = None,
    json_mode: bool = False,
) -> list[dict[str, str]]:
    ov = {k: v.upper() for k, v in (schema_overrides or {}).items()}
    mg, out = PG_TO_BQ_TYPE_MAP.get, []
    for s in specs:
        el, nm = s.elem_typname, s.name
        df = 'JSON' if (el and json_mode) else mg((el or s.typname).lower(), 'STRING')
        m = 'REPEATED' if (el and not json_mode and nm not in ov) else 'NULLABLE'
        out.append({'name': nm, 'type': ov.get(nm, df), 'mode': m})
    return out


def inspect_bigquery_schema(
    bq: BigQueryHook | str, *, table: str | None = None, sql_query: str | None = None
) -> tuple[dict[str, str], set[str]]:
    hook = BigQueryHook(gcp_conn_id=bq) if isinstance(bq, str) else bq
    cli, sch = hook.get_client(), ()
    if sql_query:
        cfg = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
        sch = cli.query(sql_query, job_config=cfg).schema or ()
    elif table:
        p, d, t = split_bq_table(table, hook.project_id)
        sch = cli.get_table(cli.dataset(d, project=p).table(t)).schema or ()
    smap = {f.name: f.field_type.upper() for f in sch}
    return smap, {k for k, v in smap.items() if v in JSON_COLUMN_TYPES}


def resolve_gcs_objects(hook: GCSHook, bucket: str, obj: str) -> list[str]:
    if '*' not in obj:
        return [obj]
    listed = hook.list(bucket_name=bucket, prefix=obj.split('*', 1)[0]) or []
    if not (matched := sorted(fnmatch.filter(listed, obj))):
        raise FileNotFoundError(f'No objects matched gs://{bucket}/{obj}')
    return matched


def get_total_gcs_size_mb(hook: GCSHook, bkt: str, objs: Sequence[str]) -> float:
    tot, gsz, gcn = 0, getattr(hook, 'get_size', None), getattr(hook, 'get_conn', None)
    for o in objs:
        sz: object = gsz(bucket_name=bkt, object_name=o) if callable(gsz) else None
        if not isinstance(sz, int | float) or isinstance(sz, bool):
            b = gcn().bucket(bkt).get_blob(o) if callable(gcn) else None
            sz = getattr(b, 'size', 0) if b is not None else 0
        if isinstance(sz, int | float) and not isinstance(sz, bool):
            tot += int(sz)
    return tot / (1024 * 1024)


def cleanup_gcs_prefix(
    gcs: GCSHook | str,
    bkt: str,
    pats: str | Iterable[str | None],
    log: LoggerLike | None = None,
) -> None:
    hook = GCSHook(gcp_conn_id=gcs) if isinstance(gcs, str) else gcs
    lg: LoggerLike = log or _logger
    ps = [pats] if isinstance(pats, str) else pats
    for pat in dict.fromkeys(p for p in ps if p):
        try:
            for o in resolve_gcs_objects(hook, bkt, pat):
                lg.info('Cleaning up GCS object: gs://%s/%s', bkt, o)
                hook.delete(bucket_name=bkt, object_name=o)
        except FileNotFoundError:
            continue
        except (GoogleCloudError, AirflowException, OSError, PsycopgError) as exc:
            lg.warning('Failed to clean up gs://%s/%s: %s', bkt, pat, exc)


def run_source_sensor(
    d: str, ctx: Context, tid: str, cid: str, src: str, chk: str | None = None
) -> None:
    q = chk or sql.SQL('SELECT 1 FROM ({}) AS _q LIMIT 1').format(
        raw_sql(src)
    ).as_string(None)
    is_b = d == 'bigquery'
    mod, nm = (
        ('bigquery' if is_b else 'postgres'),
        ('BigQuerySqlSensor' if is_b else 'PostgresSqlSensor'),
    )
    cls = getattr(importlib.import_module(f'airsql.sensors.{mod}'), nm)
    kw = {'retries': 1, 'poke_interval': 30, 'timeout': 300}
    cls(task_id=f'{tid}_source_check', conn_id=cid, sql=q, **kw).execute(ctx)
