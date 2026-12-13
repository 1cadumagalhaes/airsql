"""PostgreSQL backend powered by psycopg v3 and PyArrow CSV COPY streaming."""

import io
import json
import time
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, LiteralString, assert_never, cast
from uuid import uuid4

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pacsv
from psycopg.sql import SQL, Composable, Composed, Identifier

from airsql import backends as _bk
from airsql import modes

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg import Cursor

    from airsql.table import Table

_PG_T = (
    (pd.api.types.is_bool_dtype, 'BOOLEAN'),
    (pd.api.types.is_integer_dtype, 'BIGINT'),
    (pd.api.types.is_float_dtype, 'DOUBLE PRECISION'),
)


def _lit(q: str) -> LiteralString:
    return cast('LiteralString', q)


def _ident(t: 'Table') -> Identifier:
    return Identifier(*t.split_postgres_name())


def _jc(tmpl: LiteralString, cols: Sequence[str]) -> Composed:
    return SQL(', ').join(SQL(tmpl).format(c=Identifier(col)) for col in cols)


def _cdef(name: str, pg_t: str) -> Composed:
    return SQL('{} {}').format(Identifier(name), SQL(_lit(pg_t)))


def _sum(
    op: str, t0: float, fmt: str, rows: int = 0, ld: int = 0, *, dry: bool = False
) -> modes.OperationSummary:
    return modes.OperationSummary(
        op, rows, ld, 0, time.monotonic() - t0, None, fmt, (), (), dry
    )


def _serialize(df: pd.DataFrame) -> pd.DataFrame:
    out = df
    for col in out.columns:
        if (
            out[col].dtype == object
            and out[col].map(lambda v: isinstance(v, (dict, list))).any()
        ):
            out = df.copy() if out is df else out
            out[col] = out[col].map(
                lambda v: json.dumps(v) if isinstance(v, (dict, list)) else v
            )
    return out


def _pg_type(s: pd.Series) -> str:
    dt = s.dtype
    if pd.api.types.is_datetime64_any_dtype(dt):
        return 'TIMESTAMPTZ' if getattr(dt, 'tz', None) is not None else 'TIMESTAMP'
    return next((t for p, t in _PG_T if p(dt)), 'TEXT')


def _part(t: 'Table') -> Composable:
    pt = str(t.postgres_partition_type or 'RANGE').upper()
    if pt not in {'RANGE', 'LIST', 'HASH'}:
        raise ValueError(f'Unsupported PostgreSQL partition type: {pt}')
    raw_by, pe = t.postgres_partition_by or '', t.postgres_partition_expression
    expr: Composable = (
        SQL(_lit(pe))
        if pe
        else _jc('{c}', [p.strip() for p in raw_by.split(',') if p.strip()])
    )
    return SQL('PARTITION BY {} ({})').format(SQL(_lit(pt)), expr)


def _copy_df(
    cur: 'Cursor[Any]', df: pd.DataFrame, tid: Identifier, cols: list[str]
) -> int:
    if df.empty or not cols:
        return 0
    buf = io.BytesIO()
    pacsv.write_csv(
        pa.Table.from_pandas(df[cols], preserve_index=False),
        buf,
        write_options=pacsv.WriteOptions(include_header=False),
    )
    with cur.copy(
        SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER false)').format(
            tid, _jc('{c}', cols)
        )
    ) as cp:
        cp.write(buf.getvalue())
    return len(df)


def _upsert(
    tid: Identifier,
    sid: Identifier,
    ins: list[str],
    conf: tuple[str, ...],
    upd: list[str],
    wx: str | None,
) -> Composed:
    ins_s = 'INSERT INTO {t} AS target ({cols}) SELECT {cols} FROM {s} ON CONFLICT ({c}) DO '
    head = SQL(ins_s).format(t=tid, s=sid, cols=_jc('{c}', ins), c=_jc('{c}', conf))
    if not upd:
        return head + SQL('NOTHING')
    w: Composable = SQL('({t}) IS DISTINCT FROM ({e})').format(
        t=_jc('target.{c}', upd), e=_jc('EXCLUDED.{c}', upd)
    )
    if wx:
        w = SQL('({b}) AND ({x})').format(b=w, x=SQL(_lit(wx)))
    return head + SQL('UPDATE SET {s} WHERE {w}').format(
        s=_jc('{c} = EXCLUDED.{c}', upd), w=w
    )


class PostgresBackend:
    """PostgreSQL backend using psycopg v3 and Arrow CSV COPY."""

    dialect: Literal['postgres', 'bigquery'] = 'postgres'

    def __init__(self, conn_id: str) -> None:
        self.conn_id = conn_id

    def _get_hook(self) -> 'PostgresHook':
        from airflow.providers.postgres.hooks.postgres import PostgresHook  # noqa: PLC0415

        return PostgresHook(postgres_conn_id=self.conn_id)

    @contextmanager
    def _cur(self, *, commit: bool = False) -> Generator['Cursor[Any]']:
        with self._get_hook().get_conn() as conn, conn.cursor() as cur:
            yield cur
            if commit:
                conn.commit()

    def read_dataframe(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> pd.DataFrame:
        with self._cur() as cur:
            cur.execute(_lit(sql), dict(params) if params else None)
            if not cur.description:
                return pd.DataFrame()
            cols, rows = [d.name for d in cur.description], cur.fetchall()
        return _bk.normalize_dataframe_dtypes(pd.DataFrame(rows, columns=cols))

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
    ) -> modes.OperationSummary:
        t0 = time.monotonic()
        if not dry_run:
            with self._cur(commit=True) as cur:
                cur.execute(_lit(sql), dict(params) if params else None)
        return _sum('ddl', t0, 'sql', dry=dry_run)

    def drop_table(self, target: 'Table') -> None:
        with self._cur(commit=True) as cur:
            cur.execute(SQL('DROP TABLE IF EXISTS {}').format(_ident(target)))

    def get_table_schema(self, target: 'Table') -> dict[str, str]:
        with self._cur() as cur:
            return self._schema(cur, target)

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
        t0, qp, op = (
            time.monotonic(),
            dict(params) if params else None,
            type(mode).__name__.lower(),
        )
        with self._cur(commit=not dry_run) as cur:
            if dry_run:
                cur.execute(SQL('EXPLAIN {}').format(SQL(_lit(sql))), qp)
                return _sum(op, t0, 'sql', dry=True)
            rows = self._run_sql(cur, sql, target, mode, qp)
        return _sum(op, t0, 'sql', rows, rows)

    def write_dataframe(
        self,
        df: pd.DataFrame,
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
            return _sum(op, t0, 'csv', len(df), dry=True)
        prep = _serialize(
            _bk.apply_automatic_timestamps(self, df, target, timestamp_column)
        )
        with self._cur(commit=True) as cur:
            loaded = self._run_df(cur, prep, target, mode)
        return _sum(op, t0, 'csv', len(prep), loaded)

    def _prep(
        self,
        cur: 'Cursor[Any]',
        target: 'Table',
        tid: Identifier,
        mode: modes.WriteMode,
    ) -> bool:
        if isinstance(mode, modes.Append):
            return self._exists(cur, target)
        if isinstance(mode, modes.FailIfExists):
            if self._exists(cur, target):
                raise ValueError(f'Table {target} already exists')
            return False
        if isinstance(mode, modes.Replace):
            if mode.truncate:
                if self._exists(cur, target):
                    cur.execute(SQL('TRUNCATE TABLE {} RESTART IDENTITY').format(tid))
                    return True
                return False
            s = (
                'DROP TABLE IF EXISTS {} CASCADE'
                if target.postgres_partition_by
                else 'DROP TABLE IF EXISTS {}'
            )
            cur.execute(SQL(_lit(s)).format(tid))
            return False
        if isinstance(mode, (modes.Merge, modes.ExecuteDDL)):
            raise TypeError(f'{type(mode).__name__} cannot be prepared')
        assert_never(mode)

    def _run_sql(
        self,
        cur: 'Cursor[Any]',
        sql: str,
        target: 'Table',
        mode: modes.WriteMode,
        qp: dict[str, Any] | None,
    ) -> int:
        tid, raw = _ident(target), SQL(_lit(sql))
        if isinstance(mode, modes.Merge):
            cur.execute(SQL('SELECT * FROM ({}) AS _src WHERE false').format(raw), qp)
            cols = [d.name for d in (cur.description or ())]
            return self._exec_merge(
                cur, target, Identifier('_src'), cols, mode, raw=raw, qp=qp
            )
        if self._prep(cur, target, tid, mode):
            cur.execute(
                SQL('INSERT INTO {} SELECT * FROM ({}) AS _src').format(tid, raw), qp
            )
        else:
            self._create_sql(cur, target, tid, raw, qp)
        return max(cur.rowcount or 0, 0)

    def _run_df(
        self,
        cur: 'Cursor[Any]',
        df: pd.DataFrame,
        target: 'Table',
        mode: modes.WriteMode,
    ) -> int:
        tid = _ident(target)
        if isinstance(mode, modes.Merge):
            stg = Identifier(f'_airsql_stg_{uuid4().hex[:8]}')
            return self._exec_merge(
                cur, target, stg, [str(c) for c in df.columns], mode, df=df
            )
        if not self._prep(cur, target, tid, mode):
            self._create_df(cur, df, target, tid)
        return _copy_df(cur, df, tid, [str(c) for c in df.columns])

    def _create_tbl(
        self, cur: 'Cursor[Any]', tid: Identifier, defs: Composed, target: 'Table'
    ) -> None:
        q = (
            SQL('CREATE TABLE {} ({}) {}').format(tid, defs, _part(target))
            if target.postgres_partition_by
            else SQL('CREATE TABLE {} ({})').format(tid, defs)
        )
        cur.execute(q)

    def _create_sql(
        self,
        cur: 'Cursor[Any]',
        target: 'Table',
        tid: Identifier,
        raw: SQL,
        qp: dict[str, Any] | None,
    ) -> None:
        if not target.postgres_partition_by:
            cur.execute(SQL('CREATE TABLE {} AS {}').format(tid, raw), qp)
            return
        cur.execute(
            SQL(
                'CREATE TEMP TABLE _airsql_probe ON COMMIT DROP AS SELECT * FROM ({}) AS _src WHERE false'
            ).format(raw),
            qp,
        )
        cur.execute(
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = '_airsql_probe' AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum"
        )
        self._create_tbl(
            cur, tid, SQL(', ').join(_cdef(n, t) for n, t in cur.fetchall()), target
        )
        cur.execute(
            SQL('INSERT INTO {} SELECT * FROM ({}) AS _src').format(tid, raw), qp
        )

    def _create_df(
        self, cur: 'Cursor[Any]', df: pd.DataFrame, target: 'Table', tid: Identifier
    ) -> None:
        defs = [_cdef(str(c), _pg_type(df[c])) for c in df.columns]
        if target.postgres_partition_by:
            pcol = target.postgres_partition_by.split(',')[0].strip()
            if (
                pcol
                and pcol not in df.columns
                and not target.postgres_partition_expression
            ):
                pt = (
                    'TIMESTAMP'
                    if (target.postgres_partition_type or 'RANGE') == 'RANGE'
                    else 'TEXT'
                )
                defs.append(_cdef(pcol, pt))
        self._create_tbl(cur, tid, SQL(', ').join(defs), target)

    def _merge_cols(
        self,
        cur: 'Cursor[Any]',
        target: 'Table',
        scols: list[str],
        mode: modes.Merge,
        *,
        is_df: bool,
    ) -> tuple[list[str], list[str]]:
        schema = self._schema(cur, target)
        t_cols = list(schema)
        ins = (
            [c for c in scols if c in schema] if scols and schema else (scols or t_cols)
        )
        upd = _bk.resolve_update_columns(
            scols if is_df else ins, t_cols, mode.conflict_columns, mode.update_columns
        )
        return ins, upd

    def _exec_merge(
        self,
        cur: 'Cursor[Any]',
        target: 'Table',
        sid: Identifier,
        scols: list[str],
        mode: modes.Merge,
        *,
        raw: SQL | None = None,
        qp: dict[str, Any] | None = None,
        df: pd.DataFrame | None = None,
    ) -> int:
        tid = _ident(target)
        if mode.pre_truncate:
            cur.execute(SQL('TRUNCATE TABLE {} RESTART IDENTITY').format(tid))
        ins, upd = self._merge_cols(cur, target, scols, mode, is_df=df is not None)
        copied = 0
        if df is not None:
            tmp = 'CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP'
            cur.execute(SQL(tmp).format(sid, tid))
            copied = _copy_df(cur, df, sid, ins)
            if copied == 0:
                return 0
        up_sql = _upsert(tid, sid, ins, mode.conflict_columns, upd, mode.update_where)
        stmt = (
            (SQL('WITH _src AS ({}) ').format(raw) + up_sql)
            if raw is not None
            else up_sql
        )
        cur.execute(stmt, qp)
        rc = cur.rowcount
        if df is not None:
            return rc if rc is not None and rc >= 0 else copied
        return max(rc or 0, 0)

    def _exists(self, cur: 'Cursor[Any]', target: 'Table') -> bool:
        cur.execute(
            'SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s)',
            target.split_postgres_name(),
        )
        row = cur.fetchone()
        return bool(row and row[0])

    def _schema(self, cur: 'Cursor[Any]', target: 'Table') -> dict[str, str]:
        cur.execute(
            'SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position',
            target.split_postgres_name(),
        )
        return {str(r[0]): str(r[1]) for r in cur.fetchall()}


__all__ = ['PostgresBackend']
