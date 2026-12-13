"""BigQuery backend with server-side query jobs, dry-run, and native MERGE."""

import re
import string
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Literal, assert_never
from uuid import uuid4

from google.api_core.exceptions import NotFound
from google.cloud import bigquery as bq

from airsql import backends as _bk
from airsql import modes

if TYPE_CHECKING:
    import pandas as pd
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

    from airsql.table import Table

_TMO = 600
_LOC = 'us-central1'
_IDENT_RE = re.compile(r'^[A-Za-z0-9_.\-]+$')
_NOT_MATCHED = string.Template('WHEN NOT MATCHED THEN INSERT ($cols) VALUES ($vals)')
_MATCHED = string.Template('WHEN MATCHED$cond THEN UPDATE SET $assignments')


def _q(name: str) -> str:
    if not _IDENT_RE.fullmatch(name):
        raise ValueError(f'Unsafe BigQuery identifier: {name!r}')
    return f'`{name}`'


def _qp(params: Mapping[str, Any] | None) -> list[bq.ScalarQueryParameter]:
    if not params:
        return []
    tm, sqp = (
        ((bool, 'BOOL'), (int, 'INT64'), (float, 'FLOAT64')),
        bq.ScalarQueryParameter,
    )
    return [
        sqp(k, next((t for c, t in tm if isinstance(v, c)), 'STRING'), v)
        for k, v in params.items()
    ]


def _qcfg(
    qp: list[bq.ScalarQueryParameter] | None = None, *, dry: bool = False
) -> bq.QueryJobConfig:
    return bq.QueryJobConfig(
        use_legacy_sql=False,
        dry_run=dry,
        use_query_cache=not dry,
        query_parameters=qp or [],
    )


def _jkw(t: 'Table', disp: str) -> dict[str, Any]:
    pt = t.partition_type.value if t.partition_type else bq.TimePartitioningType.DAY
    tp = bq.TimePartitioning(field=t.partition_by, type_=pt) if t.partition_by else None
    return {
        'write_disposition': disp,
        'create_disposition': 'CREATE_IF_NEEDED',
        'time_partitioning': tp,
        'clustering_fields': t.cluster_by or None,
    }


def _sum(
    op: str,
    t0: float,
    fmt: str,
    rows: int = 0,
    ld: int = 0,
    *,
    dry: bool = False,
    nb: int | None = None,
) -> modes.OperationSummary:
    dur = time.monotonic() - t0
    return modes.OperationSummary(op, rows, ld, 0, dur, None, fmt, (), (), dry, nb)


def _merge_sql(
    tid: str,
    src: str,
    ins: list[str],
    conf: tuple[str, ...],
    upd: list[str],
    wx: str | None,
) -> str:
    on = ' AND '.join(f'target.{_q(c)} = source.{_q(c)}' for c in conf)
    lines = [f'MERGE {_q(tid)} AS target', f'USING {src} AS source', f'ON {on}']
    if upd:
        cond = f' AND ({wx})' if wx else ''
        assigns = ', '.join(f'{_q(c)} = source.{_q(c)}' for c in upd)
        lines.append(_MATCHED.substitute(cond=cond, assignments=assigns))
    cs, vs = ', '.join(_q(c) for c in ins), ', '.join(f'source.{_q(c)}' for c in ins)
    return '\n'.join([*lines, _NOT_MATCHED.substitute(cols=cs, vals=vs)])


class BigQueryBackend:
    """BigQuery backend executing server-side SQL and DataFrame load jobs."""

    dialect: Literal['postgres', 'bigquery'] = 'bigquery'

    def __init__(self, conn_id: str) -> None:
        self.conn_id = conn_id

    def _get_hook(self) -> 'BigQueryHook':
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook  # noqa: PLC0415

        return BigQueryHook(gcp_conn_id=self.conn_id, use_legacy_sql=False)

    def _ctx(self, target: 'Table') -> tuple[bq.Client, str, str]:
        hk = self._get_hook()
        cl = hk.get_client(project_id=target.project or hk.project_id)
        return (
            cl,
            target.bigquery_table_id(default_project=cl.project),
            target.location or hk.location or _LOC,
        )

    def read_dataframe(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> 'pd.DataFrame':
        hk = self._get_hook()
        job = hk.get_client(project_id=hk.project_id).query(
            sql, job_config=_qcfg(_qp(params))
        )
        return _bk.normalize_dataframe_dtypes(job.result(timeout=_TMO).to_dataframe())

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
    ) -> modes.OperationSummary:
        t0, hk = time.monotonic(), self._get_hook()
        job = hk.get_client(project_id=hk.project_id).query(
            sql, job_config=_qcfg(_qp(params), dry=dry_run)
        )
        if not dry_run:
            job.result(timeout=_TMO)
        return _sum('ddl', t0, 'sql', dry=dry_run, nb=job.total_bytes_processed)

    def drop_table(self, target: 'Table') -> None:
        cl, tid, _ = self._ctx(target)
        cl.delete_table(tid, not_found_ok=True)

    def get_table_schema(self, target: 'Table') -> dict[str, str]:
        cl, tid, _ = self._ctx(target)
        try:
            return {f.name: f.field_type for f in cl.get_table(tid).schema}
        except NotFound:
            return {}

    def execute_sql_to_table(
        self,
        sql: str,
        target: 'Table',
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> modes.OperationSummary:
        _ = timestamp_column
        if isinstance(mode, modes.ExecuteDDL):
            return self.execute_ddl(sql, dry_run=dry_run, params=params)
        t0, op, qp = time.monotonic(), type(mode).__name__.lower(), _qp(params)
        cl, tid, loc = self._ctx(target)
        if dry_run:
            job = cl.query(sql, job_config=_qcfg(qp, dry=True), location=loc)
            return _sum(op, t0, 'sql', dry=True, nb=job.total_bytes_processed)
        if isinstance(mode, modes.Merge):
            pr = cl.query(sql, job_config=_qcfg(qp, dry=True), location=loc)
            sc = [f.name for f in pr.schema] if pr.schema else []
            nb = self._merge(cl, target, tid, mode, loc, f'({sql})', sc, qp)
        else:
            kw = _jkw(target, self._disp(cl, tid, mode, loc))
            cfg = bq.QueryJobConfig(
                destination=tid, use_legacy_sql=False, query_parameters=qp, **kw
            )
            fn = lambda: cl.query(sql, job_config=cfg, location=loc)  # noqa: E731
            nb = self._with_ds(cl, tid, loc, fn).total_bytes_processed
        return _sum(op, t0, 'sql', nb=nb)

    def write_dataframe(
        self,
        df: 'pd.DataFrame',
        target: 'Table',
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
    ) -> modes.OperationSummary:
        if isinstance(mode, modes.ExecuteDDL):
            raise TypeError('ExecuteDDL mode is not supported for write_dataframe')
        t0, op = time.monotonic(), type(mode).__name__.lower()
        if dry_run:
            return _sum(op, t0, 'dataframe', len(df), dry=True)
        prep = _bk.apply_automatic_timestamps(self, df, target, timestamp_column)
        cl, tid, loc = self._ctx(target)
        if isinstance(mode, modes.Merge):
            tmp, cols = f'{tid}_tmp_{uuid4().hex[:12]}', [str(c) for c in prep.columns]
            try:
                self._load_df(cl, prep, target, tmp, 'WRITE_TRUNCATE', loc)
                self._merge(cl, target, tid, mode, loc, _q(tmp), cols)
            finally:
                cl.delete_table(tmp, not_found_ok=True)
        else:
            self._load_df(cl, prep, target, tid, self._disp(cl, tid, mode, loc), loc)
        return _sum(op, t0, 'dataframe', len(prep), len(prep))

    def _disp(self, cl: bq.Client, tid: str, mode: modes.WriteMode, loc: str) -> str:
        if isinstance(mode, (modes.Append, modes.FailIfExists)):
            return 'WRITE_APPEND' if isinstance(mode, modes.Append) else 'WRITE_EMPTY'
        if isinstance(mode, modes.Replace):
            if mode.truncate and self._exists(cl, tid):
                self._trunc(cl, tid, loc)
                return 'WRITE_APPEND'
            return 'WRITE_TRUNCATE'
        if isinstance(mode, (modes.Merge, modes.ExecuteDDL)):
            raise TypeError(f'{type(mode).__name__} does not use write_disposition')
        assert_never(mode)

    def _with_ds[JobT: (bq.QueryJob, bq.LoadJob)](
        self, cl: bq.Client, tid: str, loc: str, fn: Callable[[], JobT]
    ) -> JobT:
        try:
            job = fn()
            job.result(timeout=_TMO)
        except NotFound:
            parts = tid.split('.')
            ds = bq.Dataset('.'.join(parts[:2]) if len(parts) == 3 else parts[0])  # noqa: PLR2004
            ds.location = loc
            cl.create_dataset(ds, exists_ok=True)
            job = fn()
            job.result(timeout=_TMO)
        return job

    def _load_df(
        self,
        cl: bq.Client,
        df: 'pd.DataFrame',
        target: 'Table',
        tid: str,
        disp: str,
        loc: str,
    ) -> None:
        sf = target.schema_fields
        schema = [bq.SchemaField(f['name'], f['type']) for f in sf] if sf else None
        cfg = bq.LoadJobConfig(schema=schema, **_jkw(target, disp))
        ld = cl.load_table_from_dataframe
        self._with_ds(cl, tid, loc, lambda: ld(df, tid, job_config=cfg, location=loc))

    def _merge(
        self,
        cl: bq.Client,
        target: 'Table',
        tid: str,
        mode: modes.Merge,
        loc: str,
        src: str,
        scols: list[str],
        qp: list[bq.ScalarQueryParameter] | None = None,
    ) -> int | None:
        if mode.pre_truncate and self._exists(cl, tid):
            self._trunc(cl, tid, loc)
        schema = self.get_table_schema(target)
        t_cols = list(schema)
        ins = (
            [c for c in scols if c in schema] if schema and scols else (scols or t_cols)
        )
        src_u = ins if qp is not None else scols
        upd = _bk.resolve_update_columns(
            src_u, t_cols, mode.conflict_columns, mode.update_columns
        )
        stmt = _merge_sql(tid, src, ins, mode.conflict_columns, upd, mode.update_where)
        job = cl.query(stmt, job_config=_qcfg(qp), location=loc)
        job.result(timeout=_TMO)
        return job.total_bytes_processed

    def _exists(self, cl: bq.Client, tid: str) -> bool:
        try:
            cl.get_table(tid)
        except NotFound:
            return False
        return True

    def _trunc(self, cl: bq.Client, tid: str, loc: str) -> None:
        cl.query(f'TRUNCATE TABLE {_q(tid)}', job_config=_qcfg(), location=loc).result(
            timeout=_TMO
        )


__all__ = ['BigQueryBackend']
