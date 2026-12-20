"""Shared metadata, GCS, SQL quoting, and format helpers for transfers."""

from __future__ import annotations

import fnmatch
import importlib
import logging
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

from airflow.sdk import Asset
from airflow.sdk.exceptions import AirflowException

from airsql._extras import optional_exception_types, require_attr, require_module
from airsql.table import build_asset_uri
from airsql.transfers._predicates import lookback_where

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence
    from types import ModuleType
    from typing import LiteralString

    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.providers.google.cloud.hooks.gcs import GCSHook
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.sdk import Context
    from psycopg import sql
else:
    BigQueryHook: Any = None
    GCSHook: Any = None
    PostgresHook: Any = None


class LoggerLike(Protocol):
    def info(self, msg: str, /, *args: object) -> object: ...
    def warning(self, msg: str, /, *args: object) -> object: ...


_logger, _BQ_3, _BQ_2 = logging.getLogger(__name__), 3, 2
SUPPORTED_FORMATS = frozenset({'parquet', 'csv', 'jsonl'})
JSON_COLUMN_TYPES = frozenset({'JSON', 'JSONB'})
POSTGRES_IDENTIFIER_MAX_LENGTH = 63
_BQ_TABLE_RE = re.compile(
    r'^[A-Za-z0-9_][A-Za-z0-9_-]*(?:\.[A-Za-z0-9_][A-Za-z0-9_-]*){1,2}$'
)
_SAFE_SEG_RE = re.compile(r'[^A-Za-z0-9._-]+')

BQ_TO_PG_TYPE_MAP: dict[str, str] = {
    'INT64': 'BIGINT',
    'INTEGER': 'BIGINT',
    'FLOAT': 'DOUBLE PRECISION',
    'FLOAT64': 'DOUBLE PRECISION',
    'NUMERIC': 'NUMERIC',
    'BIGNUMERIC': 'NUMERIC',
    'BOOLEAN': 'BOOLEAN',
    'BOOL': 'BOOLEAN',
    'STRING': 'TEXT',
    'BYTES': 'BYTEA',
    'DATE': 'DATE',
    'DATETIME': 'TIMESTAMP',
    'TIME': 'TIME',
    'TIMESTAMP': 'TIMESTAMPTZ',
    'JSON': 'JSONB',
}

PG_TO_BQ_TYPE_MAP: dict[str, str] = {
    'int2': 'INTEGER',
    'smallint': 'INTEGER',
    'int4': 'INTEGER',
    'integer': 'INTEGER',
    'int8': 'INTEGER',
    'bigint': 'INTEGER',
    'float4': 'FLOAT64',
    'real': 'FLOAT64',
    'float8': 'FLOAT64',
    'double precision': 'FLOAT64',
    'numeric': 'NUMERIC',
    'decimal': 'NUMERIC',
    'bool': 'BOOLEAN',
    'boolean': 'BOOLEAN',
    'timestamptz': 'TIMESTAMP',
    'timestamp': 'TIMESTAMP',
    'date': 'DATE',
    'time': 'TIME',
    'timetz': 'TIME',
    'json': 'JSON',
    'jsonb': 'JSON',
    'bytea': 'BYTES',
    'text': 'STRING',
    'varchar': 'STRING',
    'bpchar': 'STRING',
    'char': 'STRING',
    'character': 'STRING',
    'character varying': 'STRING',
    'uuid': 'STRING',
    'inet': 'STRING',
    'cidr': 'STRING',
    'macaddr': 'STRING',
}

_NORM_PG_TO_BQ: dict[str, str] = {
    'timestamp': 'TIMESTAMP',
    'numeric': 'FLOAT64',
    'decimal': 'FLOAT64',
    'json': 'STRING',
    'jsonb': 'STRING',
}


@dataclass(frozen=True, slots=True)
class PgColumnSpec:
    name: str
    oid: int
    typname: str
    elem_typname: str | None = None
    typtype: str = 'b'


def _pg_sql() -> ModuleType:
    return require_module(
        'psycopg.sql',
        extra='postgres',
        package='psycopg',
        feature='PostgreSQL transfers',
    )


def _bq_mod() -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature='BigQuery transfers',
    )


def get_bigquery_hook_cls() -> Callable[..., Any]:
    """Return the BigQuery hook class, honoring module-level overrides."""
    if BigQueryHook is not None:
        return BigQueryHook
    return require_attr(
        'airflow.providers.google.cloud.hooks.bigquery',
        'BigQueryHook',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQuery transfers',
    )


def get_gcs_hook_cls() -> Callable[..., Any]:
    """Return the GCS hook class, honoring module-level overrides."""
    if GCSHook is not None:
        return GCSHook
    return require_attr(
        'airflow.providers.google.cloud.hooks.gcs',
        'GCSHook',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='GCS transfers',
    )


def get_postgres_hook_cls() -> Callable[..., Any]:
    """Return the Postgres hook class, honoring module-level overrides."""
    if PostgresHook is not None:
        return PostgresHook
    return require_attr(
        'airflow.providers.postgres.hooks.postgres',
        'PostgresHook',
        extra='postgres',
        package='apache-airflow-providers-postgres',
        feature='PostgreSQL transfers',
    )


def _cleanup_errors() -> tuple[type[BaseException], ...]:
    """Collect optional-provider exception types that cleanup must tolerate."""
    return (
        AirflowException,
        OSError,
        *optional_exception_types(
            ('google.cloud.exceptions', 'GoogleCloudError'),
            ('psycopg', 'Error'),
        ),
    )


def raw_sql(fragment: str) -> sql.SQL:
    return _pg_sql().SQL(cast('LiteralString', fragment))


def parse_pg_table(name: str) -> tuple[str, str]:
    s, dot, t = name.partition('.')
    return (s, t) if dot else ('public', name)


def quote_pg_table(schema: str | None, table: str) -> sql.Identifier:
    pg_sql = _pg_sql()
    return pg_sql.Identifier(schema, table) if schema else pg_sql.Identifier(table)


def quote_bq_table(table: str) -> sql.SQL:
    if not isinstance(table, str) or '--' in table or not _BQ_TABLE_RE.fullmatch(table):
        raise ValueError(f'Invalid BigQuery table identifier: {table!r}')
    return raw_sql(f'`{table}`')


def table_asset(
    dialect: Literal['postgres', 'bigquery'],
    conn_id: str,
    table: str,
    *,
    project: str | None = None,
) -> Asset:
    return Asset(build_asset_uri(dialect, conn_id, table, project=project))


def gcs_asset(bucket: str, object_name: str) -> Asset:
    return Asset(f'gs://{bucket}/{object_name}')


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
        q = (
            _pg_sql()
            .SQL('SELECT * FROM {}')
            .format(quote_pg_table(*parse_pg_table(tbl)))
        )
        s = q.as_string(None)
        return f'{s} WHERE {w}' if w else s
    if sql_q is None:
        raise ValueError('Either sql or source_table must be provided')
    if not w:
        return sql_q
    return (
        _pg_sql()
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
    bq = _bq_mod()
    hook = get_bigquery_hook_cls()(gcp_conn_id=cid, use_legacy_sql=False)
    p, d, t = split_bq_table(tbl, hook.project_id)
    ds, cli = bq.Dataset(f'{p}.{d}'), hook.get_client(project_id=p, location=loc)
    ds.location = loc
    cli.create_dataset(ds, exists_ok=True)
    if empty is not None:
        src, c = empty
        pg_cls = get_postgres_hook_cls()
        specs = inspect_pg_columns(pg_cls(c['postgres_conn_id']), src)
        ov, jm = c['schema_overrides'], c['export_format'] == 'jsonl'
        nt = bool(c.get('normalize_types', False))
        sd = build_bq_schema(
            specs, schema_overrides=ov, json_mode=jm, normalize_types=nt
        )
        fr = bq.SchemaField.from_api_repr
        bt = bq.Table(f'{p}.{d}.{t}', schema=[fr(f) for f in sd])
        if pb := c['partition_by']:
            tp = bq.TimePartitioning(type_=c['partition_type'], field=pb)
            bt.time_partitioning = tp
        if cf := c['cluster_fields']:
            bt.clustering_fields = list(cf)
        cli.create_table(bt, exists_ok=True)
    return hook


def inspect_pg_columns(pg: PostgresHook, src_sql: str) -> list[PgColumnSpec]:
    pq = _pg_sql().SQL('SELECT * FROM ({}) AS _p LIMIT 0').format(raw_sql(src_sql))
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
    normalize_types: bool = False,
) -> list[dict[str, str]]:
    ov = {k: v.upper() for k, v in (schema_overrides or {}).items()}
    mg, out = PG_TO_BQ_TYPE_MAP.get, []
    for s in specs:
        el, nm = s.elem_typname, s.name
        pg_t = (el or s.typname).lower()
        if el and json_mode:
            df = 'JSON'
        elif normalize_types and pg_t in _NORM_PG_TO_BQ:
            df = _NORM_PG_TO_BQ[pg_t]
        else:
            df = mg(pg_t, 'STRING')
        m = 'REPEATED' if (el and not json_mode and nm not in ov) else 'NULLABLE'
        out.append({'name': nm, 'type': ov.get(nm, df), 'mode': m})
    return out


def resolve_bq_location(
    gcp_conn_id: str, explicit_location: str | None = None
) -> str | None:
    if explicit_location is not None:
        return explicit_location
    hook_cls = get_bigquery_hook_cls()
    try:
        return hook_cls(gcp_conn_id=gcp_conn_id, use_legacy_sql=False).location
    except (AirflowException, RuntimeError, OSError, LookupError, ValueError):
        return None


def inspect_bigquery_schema(
    bq: BigQueryHook | str,
    *,
    table: str | None = None,
    sql_query: str | None = None,
    location: str | None = None,
) -> tuple[dict[str, str], set[str]]:
    hook = (
        get_bigquery_hook_cls()(
            gcp_conn_id=bq,
            use_legacy_sql=False,
            **({'location': location} if location is not None else {}),
        )
        if isinstance(bq, str)
        else bq
    )
    loc = location or getattr(hook, 'location', None)
    cli = hook.get_client(project_id=hook.project_id, location=loc)
    sch: Iterable[Any] = ()
    if sql_query:
        cfg = _bq_mod().QueryJobConfig(
            dry_run=True, use_query_cache=False, use_legacy_sql=False
        )
        sch = cli.query(sql_query, job_config=cfg, location=loc).schema or ()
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
    hook = get_gcs_hook_cls()(gcp_conn_id=gcs) if isinstance(gcs, str) else gcs
    lg: LoggerLike = log or _logger
    ps = [pats] if isinstance(pats, str) else pats
    for pat in dict.fromkeys(p for p in ps if p):
        try:
            for o in resolve_gcs_objects(hook, bkt, pat):
                lg.info('Cleaning up GCS object: gs://%s/%s', bkt, o)
                hook.delete(bucket_name=bkt, object_name=o)
        except FileNotFoundError:
            continue
        except _cleanup_errors() as exc:
            lg.warning('Failed to clean up gs://%s/%s: %s', bkt, pat, exc)


def sanitize_gcs_segment(value: object, fallback: str) -> str:
    if value is None:
        return fallback
    raw = str(value).strip()
    if not raw:
        return fallback
    cleaned = _SAFE_SEG_RE.sub('_', raw).replace('--', '_').strip('.')
    return cleaned or fallback


def _ctx_lookup(merged: Mapping[str, Any], key: str, *sources: object) -> object:
    if (val := merged.get(key)) is not None:
        return val
    for src in sources:
        if src is not None and (attr := getattr(src, key, None)) is not None:
            return attr
    return None


def build_attempt_temp_path(
    prefix: str,
    op_dag_id: str | None,
    op_task_id: str,
    context: Mapping[str, Any],
    ext: str,
    *,
    item_index: int | None = None,
) -> str:
    ti = context.get('ti') or context.get('task_instance')
    dag = context.get('dag')
    dag_run = context.get('dag_run')
    dag_id = sanitize_gcs_segment(
        _ctx_lookup(context, 'dag_id', ti, dag) or op_dag_id, 'default_dag'
    )
    task_id = sanitize_gcs_segment(
        _ctx_lookup(context, 'task_id', ti) or op_task_id, 'default_task'
    )
    run_id = sanitize_gcs_segment(
        _ctx_lookup(context, 'run_id', ti, dag_run) or context.get('ts_nodash'),
        'no_run',
    )
    map_index = sanitize_gcs_segment(_ctx_lookup(context, 'map_index', ti), '-1')
    try_number = sanitize_gcs_segment(_ctx_lookup(context, 'try_number', ti), '1')
    nonce = uuid.uuid4().hex[:8]
    base = (
        f'{prefix}/{dag_id}/{task_id}/{run_id}/map_{map_index}/try_{try_number}/'
        f'run_{nonce}'
    )
    if item_index is not None:
        return f'{base}/item_{item_index:03d}/data.{ext}'
    return f'{base}/data.{ext}'


def gcs_object_exists(hook: GCSHook, bkt: str, obj: str) -> bool:
    if callable(exists_fn := getattr(hook, 'exists', None)):
        return bool(exists_fn(bucket_name=bkt, object_name=obj))
    return obj in (hook.list(bucket_name=bkt, prefix=obj) or [])


def snapshot_gcs_objects(hook: GCSHook, bkt: str, pattern: str) -> dict[str, object]:
    if '*' in pattern:
        listed = hook.list(bucket_name=bkt, prefix=pattern.split('*', 1)[0]) or []
        matched = sorted(fnmatch.filter(listed, pattern))
    elif gcs_object_exists(hook, bkt, pattern):
        matched = [pattern]
    else:
        matched = []
    gcn = getattr(hook, 'get_conn', None)
    snap: dict[str, object] = {}
    for obj in matched:
        blob = gcn().bucket(bkt).get_blob(obj) if callable(gcn) else None
        snap[obj] = getattr(blob, 'generation', None) if blob is not None else None
    return snap


def _delete_owned_object(
    hook: GCSHook, bkt: str, name: str, gen: object, lg: LoggerLike
) -> None:
    if gen is None:
        lg.warning(
            'Skipping cleanup of gs://%s/%s: missing generation precondition',
            bkt,
            name,
        )
        return
    gcn = getattr(hook, 'get_conn', None)
    client = gcn() if callable(gcn) else None
    bucket_fn = getattr(client, 'bucket', None) if client is not None else None
    bucket_obj = bucket_fn(bkt) if callable(bucket_fn) else None
    blob_fn = getattr(bucket_obj, 'blob', None) if bucket_obj is not None else None
    blob = blob_fn(name) if callable(blob_fn) else None
    del_fn = getattr(blob, 'delete', None) if blob is not None else None
    if not callable(del_fn):
        lg.warning(
            'Skipping cleanup of gs://%s/%s: generation-matched delete unavailable',
            bkt,
            name,
        )
        return
    lg.info('Cleaning up GCS object: gs://%s/%s', bkt, name)
    del_fn(if_generation_match=gen)


def cleanup_gcs_owned(
    gcs: GCSHook | str,
    bkt: str,
    owned: Mapping[str, object],
    log: LoggerLike | None = None,
) -> None:
    if not owned:
        return
    hook = get_gcs_hook_cls()(gcp_conn_id=gcs) if isinstance(gcs, str) else gcs
    lg: LoggerLike = log or _logger
    for name, gen in owned.items():
        try:
            _delete_owned_object(hook, bkt, name, gen, lg)
        except optional_exception_types(
            ('google.api_core.exceptions', 'NotFound'),
            ('google.api_core.exceptions', 'PreconditionFailed'),
        ) as exc:
            lg.warning(
                'Skipping cleanup of gs://%s/%s (missing or generation mismatch): %s',
                bkt,
                name,
                exc,
            )
        except _cleanup_errors() as exc:
            lg.warning('Failed to clean up gs://%s/%s: %s', bkt, name, exc)


def owned_gcs_objects(
    pre: Mapping[str, object], post: Mapping[str, object]
) -> dict[str, object]:
    return {name: gen for name, gen in post.items() if name not in pre}


def run_source_sensor(
    d: str,
    ctx: Context,
    tid: str,
    cid: str,
    src: str,
    chk: str | None = None,
    *,
    maximum_bytes_billed: int | None = None,
    location: str | None = None,
) -> None:
    q = chk or f'SELECT 1 FROM ({src}) AS _q LIMIT 1'  # noqa: S608
    is_b = d == 'bigquery'
    mod, nm = (
        ('bigquery' if is_b else 'postgres'),
        ('BigQuerySqlSensor' if is_b else 'PostgresSqlSensor'),
    )
    cls = getattr(importlib.import_module(f'airsql.sensors.{mod}'), nm)
    kw: dict[str, Any] = {'retries': 1, 'poke_interval': 30, 'timeout': 300}
    if is_b and maximum_bytes_billed is not None:
        kw['maximum_bytes_billed'] = maximum_bytes_billed
    if is_b and location is not None:
        kw['location'] = location
    cls(task_id=f'{tid}_source_check', conn_id=cid, sql=q, **kw).execute(ctx)


__all__ = [
    'BQ_TO_PG_TYPE_MAP',
    'JSON_COLUMN_TYPES',
    'PG_TO_BQ_TYPE_MAP',
    'POSTGRES_IDENTIFIER_MAX_LENGTH',
    'SUPPORTED_FORMATS',
    'LoggerLike',
    'PgColumnSpec',
    'build_attempt_temp_path',
    'build_bq_schema',
    'build_pg_source_sql',
    'cleanup_gcs_owned',
    'cleanup_gcs_prefix',
    'detect_file_format',
    'ensure_bq_dataset',
    'gcs_asset',
    'gcs_object_exists',
    'get_bigquery_hook_cls',
    'get_gcs_hook_cls',
    'get_postgres_hook_cls',
    'get_total_gcs_size_mb',
    'inspect_bigquery_schema',
    'inspect_pg_columns',
    'lookback_where',
    'owned_gcs_objects',
    'parse_pg_table',
    'quote_bq_table',
    'quote_pg_table',
    'raw_sql',
    'resolve_bq_location',
    'resolve_gcs_objects',
    'run_source_sensor',
    'sanitize_gcs_segment',
    'snapshot_gcs_objects',
    'split_bq_table',
    'table_asset',
    'validate_source',
]
