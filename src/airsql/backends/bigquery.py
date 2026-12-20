"""BigQuery backend with server-side query jobs, dry-run, and native MERGE."""

from __future__ import annotations

import datetime
import decimal
import logging
import re
import string
import time
from typing import TYPE_CHECKING, Any, Literal, assert_never
from uuid import uuid4

from airsql import backends as _bk
from airsql import modes
from airsql._extras import require_attr, require_module

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence
    from types import ModuleType

    import pandas as pd
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from google.cloud import bigquery as bq

    from airsql.table import Table

_TMO = 600
_LOC = 'us-central1'
_logger = logging.getLogger(__name__)
_IDENT_RE = re.compile(r'^[A-Za-z0-9_.\-]+$')
_NOT_MATCHED = string.Template('WHEN NOT MATCHED THEN INSERT ($cols) VALUES ($vals)')
_MATCHED = string.Template('WHEN MATCHED$cond THEN UPDATE SET $assignments')
_SELECT_ALL = string.Template('SELECT * FROM $src')
_DELETE_INSERT_TX = string.Template(
    'BEGIN TRANSACTION;\n'
    'DELETE FROM $tid WHERE $where;\n'
    'INSERT INTO $tid $src;\n'
    'COMMIT TRANSACTION;'
)
_PRE_TRUNCATE_MERGE_TX = string.Template(
    'BEGIN TRANSACTION;\nDELETE FROM $tid WHERE TRUE;\n$merge;\nCOMMIT TRANSACTION;'
)


def _bq() -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature='BigQueryBackend',
    )


def _bq_exceptions() -> tuple[type[Exception], type[Exception]]:
    mod = require_module(
        'google.api_core.exceptions',
        extra='bigquery',
        package='google-api-core',
        feature='BigQueryBackend',
    )
    return mod.Conflict, mod.NotFound


_BQ_TYPES: tuple[tuple[type, str], ...] = (
    (bool, 'BOOL'),
    (int, 'INT64'),
    (float, 'FLOAT64'),
    (decimal.Decimal, 'NUMERIC'),
    (bytes, 'BYTES'),
    (datetime.datetime, 'TIMESTAMP'),
    (datetime.date, 'DATE'),
)


def _q(name: str) -> str:
    if not _IDENT_RE.fullmatch(name):
        raise ValueError(f'Unsafe BigQuery identifier: {name!r}')
    return f'`{name}`'


def _bq_type(val: object) -> str:
    return next((t for c, t in _BQ_TYPES if isinstance(val, c)), 'STRING')


def _pd_to_bq_type(series: pd.Series) -> str:
    pd = require_module('pandas', extra='dataframe', feature='BigQueryBackend')

    dt = series.dtype
    if pd.api.types.is_bool_dtype(dt):
        return 'BOOL'
    if pd.api.types.is_integer_dtype(dt):
        return 'INT64'
    if pd.api.types.is_float_dtype(dt):
        return 'FLOAT64'
    if pd.api.types.is_datetime64_any_dtype(dt):
        return 'TIMESTAMP' if getattr(dt, 'tz', None) is not None else 'DATETIME'
    if pd.api.types.is_object_dtype(dt):
        first = next((v for v in series if v is not None), None)
        if isinstance(first, datetime.date) and not isinstance(
            first, datetime.datetime
        ):
            return 'DATE'
    return 'STRING'


def _df_schema_fields(df: pd.DataFrame, target: Table) -> list[bq.SchemaField]:
    mod = _bq()
    if target.schema_fields:
        return [mod.SchemaField.from_api_repr(f) for f in target.schema_fields]
    return [mod.SchemaField(str(c), _pd_to_bq_type(df[c])) for c in df.columns]


def _qp(
    params: Mapping[str, Any] | None,
) -> list[bq.ScalarQueryParameter | bq.ArrayQueryParameter]:
    if not params:
        return []
    mod = _bq()
    out: list[bq.ScalarQueryParameter | bq.ArrayQueryParameter] = []
    for k, v in params.items():
        if isinstance(v, (list, tuple)):
            first = next((item for item in v if item is not None), None)
            elem_type = _bq_type(first) if first is not None else 'STRING'
            out.append(mod.ArrayQueryParameter(k, elem_type, list(v)))
        else:
            out.append(mod.ScalarQueryParameter(k, _bq_type(v), v))
    return out


def _jkw(t: Table, disp: str) -> dict[str, Any]:
    mod = _bq()
    pt = t.partition_type.value if t.partition_type else mod.TimePartitioningType.DAY
    tp = (
        mod.TimePartitioning(field=t.partition_by, type_=pt) if t.partition_by else None
    )
    return {
        'write_disposition': disp,
        'create_disposition': 'CREATE_IF_NEEDED',
        'time_partitioning': tp,
        'clustering_fields': t.cluster_by or None,
    }


def _job_metrics(job: bq.QueryJob | bq.LoadJob) -> tuple[int | None, int | None]:
    nb = getattr(job, 'total_bytes_processed', None)
    dml = getattr(job, 'num_dml_affected_rows', None)
    if dml is not None:
        _logger.info('BigQuery job affected %d DML rows', dml)
    else:
        _logger.debug('BigQuery job did not report num_dml_affected_rows')
    return nb, dml


def _sum(
    op: str,
    t0: float,
    fmt: str,
    rows: int = 0,
    ld: int = 0,
    *,
    dry: bool = False,
    nb: int | None = None,
    warnings: tuple[str, ...] = (),
) -> modes.OperationSummary:
    dur = time.monotonic() - t0
    return modes.OperationSummary(
        op, rows, ld, 0, dur, None, fmt, (), warnings, dry, nb
    )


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

    def __init__(
        self,
        conn_id: str,
        *,
        location: str | None = None,
        job_timeout_ms: int | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | None = None,
        maximum_bytes_billed: int | None = None,
    ) -> None:
        self.conn_id = conn_id
        self.location = location
        self.job_timeout_ms = job_timeout_ms
        self.priority = priority
        self.maximum_bytes_billed = maximum_bytes_billed

    def _qcfg(
        self,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter] | None = None,
        *,
        dry: bool = False,
        destination: str | None = None,
        jkw: Mapping[str, Any] | None = None,
    ) -> bq.QueryJobConfig:
        kw: dict[str, Any] = {
            'use_legacy_sql': False,
            'dry_run': dry,
            'use_query_cache': not dry,
            'query_parameters': list(qp) if qp else [],
        }
        if destination is not None:
            kw['destination'] = destination
        if jkw:
            kw.update(jkw)
        if self.job_timeout_ms is not None:
            kw['job_timeout_ms'] = self.job_timeout_ms
        if self.priority is not None:
            kw['priority'] = self.priority
        if self.maximum_bytes_billed is not None:
            kw['maximum_bytes_billed'] = self.maximum_bytes_billed
        mod = _bq()
        return mod.QueryJobConfig(**kw)

    def _get_hook(self) -> BigQueryHook:
        hook_cls = require_attr(
            'airflow.providers.google.cloud.hooks.bigquery',
            'BigQueryHook',
            extra='bigquery',
            package='apache-airflow-providers-google',
            feature='BigQueryBackend',
        )

        if self.location is not None:
            return hook_cls(
                gcp_conn_id=self.conn_id,
                use_legacy_sql=False,
                location=self.location,
            )
        return hook_cls(gcp_conn_id=self.conn_id, use_legacy_sql=False)

    def _read_ctx(
        self,
        target: Table | None = None,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> tuple[bq.Client, str]:
        hk = self._get_hook()
        loc = (
            (target.location if target is not None else None)
            or location
            or self.location
            or hk.location
            or _LOC
        )
        proj = (
            (target.project if target is not None else None) or project or hk.project_id
        )
        cl = hk.get_client(project_id=proj, location=loc)
        return cl, loc

    def _ctx(self, target: Table) -> tuple[bq.Client, str, str]:
        cl, loc = self._read_ctx(target)
        return cl, target.bigquery_table_id(default_project=cl.project), loc

    def read_dataframe(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> pd.DataFrame:
        _ = _bq()
        _ = require_module(
            'pandas', extra='dataframe', feature='BigQueryBackend.read_dataframe'
        )
        _ = require_module(
            'pyarrow', extra='dataframe', feature='BigQueryBackend.read_dataframe'
        )
        _ = require_module(
            'db_dtypes',
            extra='bigquery',
            package='db-dtypes',
            feature='BigQueryBackend.read_dataframe',
        )
        cl, loc = self._read_ctx()
        job = cl.query(sql, job_config=self._qcfg(_qp(params)), location=loc)
        return _bk.normalize_dataframe_dtypes(job.result(timeout=_TMO).to_dataframe())

    def read_records(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        as_dict: bool = True,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        cl, loc = self._read_ctx()
        job = cl.query(sql, job_config=self._qcfg(_qp(params)), location=loc)
        res = job.result(timeout=_TMO)
        rows = list(res)
        if not rows:
            return []
        if not as_dict:
            return [tuple(r.values() if hasattr(r, 'values') else r) for r in rows]
        schema = getattr(res, 'schema', None) or getattr(job, 'schema', None) or []
        cols = [f.name for f in schema]
        return [
            dict(r.items())
            if hasattr(r, 'items')
            else (
                dict(zip(cols, r, strict=False))
                if cols
                else {str(i): v for i, v in enumerate(r)}
            )
            for r in rows
        ]

    def read_scalar(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> object:
        cl, loc = self._read_ctx()
        job = cl.query(sql, job_config=self._qcfg(_qp(params)), location=loc)
        res = job.result(timeout=_TMO)
        first = next(iter(res), None)
        if first is None:
            return None
        vals = tuple(first.values()) if hasattr(first, 'values') else tuple(first)
        return vals[0] if vals else None

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
        location: str | None = None,
        project: str | None = None,
    ) -> modes.OperationSummary:
        t0 = time.monotonic()
        cl, loc = self._read_ctx(location=location, project=project)
        job = cl.query(
            sql, job_config=self._qcfg(_qp(params), dry=dry_run), location=loc
        )
        if not dry_run:
            job.result(timeout=_TMO)
        nb, dml = _job_metrics(job)
        rows = dml or 0
        return _sum('ddl', t0, 'sql', rows, rows, dry=dry_run, nb=nb)

    def drop_table(self, target: Table) -> None:
        cl, tid, _ = self._ctx(target)
        cl.delete_table(tid, not_found_ok=True)

    def table_exists(self, table: Table) -> bool:
        cl, tid, _ = self._ctx(table)
        return self._exists(cl, tid)

    def get_table_schema(self, target: Table) -> dict[str, str]:
        cl, tid, _ = self._ctx(target)
        _, schema = self._inspect_table(cl, tid)
        return schema

    @staticmethod
    def _inspect_table(cl: bq.Client, tid: str) -> tuple[bool, dict[str, str]]:
        _, not_found = _bq_exceptions()
        try:
            tbl = cl.get_table(tid)
        except not_found:
            return False, {}
        return True, {f.name: f.field_type for f in tbl.schema}

    def execute_sql_to_table(
        self,
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: Mapping[str, Any] | None = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> modes.OperationSummary:
        _ = timestamp_column
        if isinstance(mode, modes.ExecuteDDL):
            return self.execute_ddl(
                sql,
                dry_run=dry_run,
                params=params,
                location=target.location,
                project=target.project,
            )
        t0, op, qp = time.monotonic(), type(mode).__name__.lower(), _qp(params)
        cl, tid, loc = self._ctx(target)
        if dry_run:
            job = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
            return _sum(op, t0, 'sql', dry=True, nb=job.total_bytes_processed)
        if isinstance(mode, modes.Merge):
            pr = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
            sc = [f.name for f in pr.schema] if pr.schema else []
            nb, dml = self._merge(cl, target, tid, mode, loc, f'({sql})', sc, qp)
        else:
            nb, dml = self._exec_sql_write(
                (cl, tid, loc), sql, target, mode, qp, on_table_created
            )
        warnings: tuple[str, ...] = ()
        if dml is None:
            rows = 0
            warnings = (
                'BigQuery job did not report num_dml_affected_rows; '
                'affected row count is unreported (0).',
            )
        else:
            rows = dml
        return _sum(op, t0, 'sql', rows, rows, nb=nb, warnings=warnings)

    def write_dataframe(
        self,
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> modes.OperationSummary:
        if isinstance(mode, modes.ExecuteDDL):
            raise TypeError('ExecuteDDL mode is not supported for write_dataframe')
        t0, op = time.monotonic(), type(mode).__name__.lower()
        if dry_run:
            return _sum(op, t0, 'dataframe', len(df), dry=True)
        _ = _bq()
        _ = require_module(
            'pandas', extra='dataframe', feature='BigQueryBackend.write_dataframe'
        )
        orig_cols = [str(c) for c in df.columns]
        if not orig_cols:
            raise ValueError('Source DataFrame has no columns')
        ctx = self._ctx(target)
        existed, schema = self._inspect_table(ctx[0], ctx[1])
        if isinstance(mode, modes.FailIfExists) and existed:
            raise ValueError(f'Table {target} already exists')
        if not isinstance(mode, modes.FailIfExists) and not (
            isinstance(mode, modes.Replace) and not mode.truncate
        ):
            _bk.validate_matched_columns(
                orig_cols, list(schema), is_empty=df.empty, target_label=target
            )
        prep = _bk.apply_automatic_timestamps(
            self, df, target, timestamp_column, schema=schema
        )
        nb, dml, is_dml_query = self._exec_write_df(
            ctx,
            prep,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
        )
        warnings: tuple[str, ...] = ()
        if is_dml_query and dml is None:
            ld = 0
            warnings = (
                'BigQuery DML job did not report num_dml_affected_rows; '
                'rows_loaded is unreported (0).',
            )
        else:
            ld = dml if dml is not None else 0
        return _sum(op, t0, 'dataframe', len(prep), ld, nb=nb, warnings=warnings)

    def _exec_write_df(
        self,
        ctx: tuple[bq.Client, str, str],
        prep: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        existed: bool,
        on_table_created: Callable[[], None] | None,
    ) -> tuple[int | None, int | None, bool]:
        cl, tid, loc = ctx
        if isinstance(mode, modes.Merge):
            cols = [str(c) for c in prep.columns]

            def _run_merge(tmp: str) -> tuple[int | None, int | None]:
                if mode.pre_truncate and len(prep) == 0:
                    raise ValueError(
                        'Refusing to pre_truncate target with 0 rows in source DataFrame'
                    )
                return self._merge(cl, target, tid, mode, loc, _q(tmp), cols)

            nb, dml = self._with_staged_df(cl, prep, target, tid, loc, _run_merge)
            return nb, dml, True
        claim_schema = (
            _df_schema_fields(prep, target)
            if not existed
            and (isinstance(mode, modes.FailIfExists) or on_table_created is not None)
            and (target.schema_fields or target.partition_by or target.cluster_by)
            else None
        )
        claimed_tbl, exists_now = self._claim_if_needed(
            ctx,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
            schema=claim_schema,
        )
        if claimed_tbl is None and isinstance(mode, modes.DeleteInsert) and exists_now:
            nb, dml = self._with_staged_df(
                cl,
                prep,
                target,
                tid,
                loc,
                lambda tmp: self._delete_insert_tx(
                    cl, tid, mode.where, _SELECT_ALL.substitute(src=_q(tmp)), loc
                ),
            )
            return nb, dml, True
        disp = self._disp(mode)
        try:
            job = self._load_df(cl, prep, target, tid, disp, loc)
        except Exception:
            self._cleanup_claimed_shell(cl, tid, claimed_tbl)
            raise
        self._notify_if_created(cl, tid, claimed_tbl, on_table_created)
        nb, _ = _job_metrics(job)
        out_rows = getattr(job, 'output_rows', None)
        dml = (
            out_rows
            if isinstance(out_rows, int) and not isinstance(out_rows, bool)
            else len(prep)
        )
        return nb, dml, False

    def _with_staged_df[R](
        self,
        cl: bq.Client,
        df: pd.DataFrame,
        target: Table,
        tid: str,
        loc: str,
        fn: Callable[[str], R],
    ) -> R:
        tmp = f'{tid}_tmp_{uuid4().hex[:12]}'
        try:
            self._load_df(cl, df, target, tmp, 'WRITE_TRUNCATE', loc)
            return fn(tmp)
        finally:
            cl.delete_table(tmp, not_found_ok=True)

    def _delete_insert_tx(
        self,
        cl: bq.Client,
        tid: str,
        where: str,
        source_sql: str,
        loc: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter] | None = None,
    ) -> tuple[int | None, int | None]:
        stmt = _DELETE_INSERT_TX.substitute(tid=_q(tid), where=where, src=source_sql)
        job = cl.query(stmt, job_config=self._qcfg(qp), location=loc)
        job.result(timeout=_TMO)
        return _job_metrics(job)

    @staticmethod
    def _disp(mode: modes.WriteMode) -> str:
        if isinstance(mode, (modes.Append, modes.DeleteInsert)):
            return 'WRITE_APPEND'
        if isinstance(mode, modes.FailIfExists):
            return 'WRITE_EMPTY'
        if isinstance(mode, modes.Replace):
            return 'WRITE_TRUNCATE'
        if isinstance(mode, (modes.Merge, modes.ExecuteDDL)):
            raise TypeError(f'{type(mode).__name__} does not use write_disposition')
        assert_never(mode)

    @staticmethod
    def _ensure_ds(cl: bq.Client, tid: str, loc: str) -> None:
        mod = _bq()
        parts = tid.split('.')
        ds = mod.Dataset('.'.join(parts[:2]) if len(parts) == 3 else parts[0])  # noqa: PLR2004
        ds.location = loc
        cl.create_dataset(ds, exists_ok=True)

    def _sql_claim_schema(
        self,
        cl: bq.Client,
        sql: str,
        target: Table,
        loc: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
    ) -> list[bq.SchemaField] | None:
        mod = _bq()
        if target.schema_fields:
            return [mod.SchemaField.from_api_repr(f) for f in target.schema_fields]
        if not target.partition_by and not target.cluster_by:
            return None
        dry = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
        return list(dry.schema) if dry.schema else None

    def _exec_sql_write(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        on_table_created: Callable[[], None] | None,
    ) -> tuple[int | None, int | None]:
        cl, tid, loc = ctx
        check_exists = (
            isinstance(mode, (modes.FailIfExists, modes.DeleteInsert))
            or on_table_created is not None
        )
        existed = self._exists(cl, tid) if check_exists else False
        if isinstance(mode, modes.FailIfExists) and existed:
            raise ValueError(f'Table {target} already exists')
        need_schema = not existed and (
            isinstance(mode, modes.FailIfExists) or on_table_created is not None
        )
        claim_schema = (
            self._sql_claim_schema(cl, sql, target, loc, qp) if need_schema else None
        )
        claimed_tbl, exists_now = self._claim_if_needed(
            ctx,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
            schema=claim_schema,
        )
        if claimed_tbl is None and isinstance(mode, modes.DeleteInsert) and exists_now:
            return self._delete_insert_tx(
                cl, tid, mode.where, sql.strip().rstrip(';'), loc, qp
            )
        metrics = self._query_to_table(
            ctx, sql, target, self._disp(mode), qp, claimed_tbl=claimed_tbl
        )
        self._notify_if_created(cl, tid, claimed_tbl, on_table_created)
        return metrics

    def _claim_table(
        self,
        cl: bq.Client,
        target: Table,
        tid: str,
        loc: str,
        *,
        schema: Sequence[bq.SchemaField] | None = None,
    ) -> bq.Table | None:
        mod = _bq()
        conflict, not_found = _bq_exceptions()
        table_obj = mod.Table(tid, schema=list(schema) if schema else None)
        if target.partition_by:
            pt = (
                target.partition_type.value
                if target.partition_type
                else mod.TimePartitioningType.DAY
            )
            table_obj.time_partitioning = mod.TimePartitioning(
                field=target.partition_by, type_=pt
            )
        if target.cluster_by:
            table_obj.clustering_fields = list(target.cluster_by)
        try:
            return cl.create_table(table_obj, exists_ok=False)
        except not_found:
            self._ensure_ds(cl, tid, loc)
            try:
                return cl.create_table(table_obj, exists_ok=False)
            except conflict:
                return None
        except conflict:
            return None

    def _claim_if_needed(
        self,
        ctx: tuple[bq.Client, str, str],
        target: Table,
        mode: modes.WriteMode,
        *,
        existed: bool,
        on_table_created: Callable[[], None] | None,
        schema: Sequence[bq.SchemaField] | None = None,
    ) -> tuple[bq.Table | None, bool]:
        if isinstance(mode, modes.FailIfExists):
            if existed:
                raise ValueError(f'Table {target} already exists')
            claimed_tbl = self._claim_table(
                ctx[0], target, ctx[1], ctx[2], schema=schema
            )
            if claimed_tbl is None:
                raise ValueError(f'Table {target} already exists')
            return claimed_tbl, False
        if existed or on_table_created is None:
            return None, existed
        claimed_tbl = self._claim_table(ctx[0], target, ctx[1], ctx[2], schema=schema)
        if claimed_tbl is not None:
            return claimed_tbl, False
        return None, True

    @staticmethod
    def _was_replaced_since_claim(
        cl: bq.Client, tid: str, claimed_tbl: bq.Table
    ) -> bool:
        _, not_found = _bq_exceptions()
        try:
            cur_tbl = cl.get_table(tid)
        except not_found:
            return True
        return cur_tbl.created != claimed_tbl.created

    @staticmethod
    def _cleanup_claimed_shell(
        cl: bq.Client, tid: str, claimed_tbl: bq.Table | None
    ) -> None:
        if claimed_tbl is None:
            return
        _, not_found = _bq_exceptions()
        try:
            cur_tbl = cl.get_table(tid)
        except not_found:
            return
        if cur_tbl.created == claimed_tbl.created and (cur_tbl.num_rows or 0) == 0:
            cl.delete_table(tid, not_found_ok=True)

    def _notify_if_created(
        self,
        cl: bq.Client,
        tid: str,
        claimed_tbl: bq.Table | None,
        on_table_created: Callable[[], None] | None,
    ) -> None:
        if (
            claimed_tbl is not None
            and on_table_created is not None
            and not self._was_replaced_since_claim(cl, tid, claimed_tbl)
        ):
            on_table_created()

    def _query_to_table(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        disp: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        *,
        claimed_tbl: bq.Table | None,
    ) -> tuple[int | None, int | None]:
        cl, tid, loc = ctx
        cfg = self._qcfg(qp, destination=tid, jkw=_jkw(target, disp))
        try:
            job = self._with_ds(
                cl, tid, loc, lambda: cl.query(sql, job_config=cfg, location=loc)
            )
        except Exception:
            self._cleanup_claimed_shell(cl, tid, claimed_tbl)
            raise
        return _job_metrics(job)

    def _with_ds[JobT: (bq.QueryJob, bq.LoadJob)](
        self, cl: bq.Client, tid: str, loc: str, fn: Callable[[], JobT]
    ) -> JobT:
        _, not_found = _bq_exceptions()
        try:
            job = fn()
            job.result(timeout=_TMO)
        except not_found:
            self._ensure_ds(cl, tid, loc)
            job = fn()
            job.result(timeout=_TMO)
        return job

    def _load_df(
        self,
        cl: bq.Client,
        df: pd.DataFrame,
        target: Table,
        tid: str,
        disp: str,
        loc: str,
    ) -> bq.LoadJob:
        mod = _bq()
        sf = target.schema_fields
        schema = [mod.SchemaField.from_api_repr(f) for f in sf] if sf else None
        cfg = mod.LoadJobConfig(schema=schema, **_jkw(target, disp))
        ld = cl.load_table_from_dataframe
        return self._with_ds(
            cl, tid, loc, lambda: ld(df, tid, job_config=cfg, location=loc)
        )

    def _merge(
        self,
        cl: bq.Client,
        target: Table,
        tid: str,
        mode: modes.Merge,
        loc: str,
        src: str,
        scols: list[str],
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter] | None = None,
    ) -> tuple[int | None, int | None]:
        if not mode.conflict_columns:
            raise ValueError('conflict_columns must not be empty')
        schema = self.get_table_schema(target)
        t_cols = list(schema)
        ins = (
            [c for c in scols if c in schema] if schema and scols else (scols or t_cols)
        )
        if not ins:
            raise ValueError('No insertable columns resolved for MERGE')
        src_u = ins if qp is not None else scols
        upd = _bk.resolve_update_columns(
            src_u, t_cols, mode.conflict_columns, mode.update_columns
        )
        stmt = _merge_sql(tid, src, ins, mode.conflict_columns, upd, mode.update_where)
        if mode.pre_truncate and self._exists(cl, tid):
            stmt = _PRE_TRUNCATE_MERGE_TX.substitute(tid=_q(tid), merge=stmt)
        job = cl.query(stmt, job_config=self._qcfg(qp), location=loc)
        job.result(timeout=_TMO)
        return _job_metrics(job)

    def _exists(self, cl: bq.Client, tid: str) -> bool:
        _, not_found = _bq_exceptions()
        try:
            cl.get_table(tid)
        except not_found:
            return False
        return True


__all__ = ['BigQueryBackend']
