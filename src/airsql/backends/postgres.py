"""PostgreSQL backend powered by psycopg v3 and PyArrow CSV COPY streaming."""

from __future__ import annotations

import io
import json
import re
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, LiteralString, assert_never, cast
from uuid import uuid4

from airsql import backends as _bk
from airsql import modes
from airsql._extras import require_attr, require_module

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Mapping, Sequence
    from types import ModuleType

    import pandas as pd
    import pyarrow as pa  # noqa: F401
    import pyarrow.csv as pacsv  # noqa: F401
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg import Connection, Cursor
    from psycopg.sql import SQL, Composable, Composed, Identifier

    from airsql.table import Table

_DOLLAR_TAG_RE = re.compile(r'\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$')


def _skip_quoted(sql: str, i: int, quote: str, *, escape_backslash: bool) -> int:
    n = len(sql)
    i += 1
    while i < n:
        ch = sql[i]
        if escape_backslash and ch == '\\':
            i += 2
            continue
        if ch == quote:
            if i + 1 < n and sql[i + 1] == quote:
                i += 2
                continue
            return i + 1
        i += 1
    return n


def _skip_block_comment(sql: str, i: int) -> int:
    n, depth = len(sql), 1
    i += 2
    while i < n and depth > 0:
        if sql[i : i + 2] == '/*':
            depth += 1
            i += 2
        elif sql[i : i + 2] == '*/':
            depth -= 1
            i += 2
        else:
            i += 1
    return i


def _skip_dollar_quote(sql: str, i: int) -> int | None:
    m = _DOLLAR_TAG_RE.match(sql, i)
    if m is None:
        return None
    tag = m.group(0)
    end = sql.find(tag, m.end())
    return len(sql) if end == -1 else end + len(tag)


def _skip_trivia(sql: str, i: int) -> int | None:
    if sql[i].isspace():
        return i + 1
    if sql[i : i + 2] == '--':
        nl = sql.find('\n', i + 2)
        return len(sql) if nl == -1 else nl + 1
    if sql[i : i + 2] == '/*':
        return _skip_block_comment(sql, i)
    return None


def _skip_literal(sql: str, i: int) -> int | None:
    ch = sql[i]
    if (
        ch in {'e', 'E'}
        and i + 1 < len(sql)
        and sql[i + 1] == "'"
        and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == '_'))
    ):
        return _skip_quoted(sql, i + 1, "'", escape_backslash=True)
    if ch in {"'", '"'}:
        return _skip_quoted(sql, i, ch, escape_backslash=False)
    if ch == '$':
        return _skip_dollar_quote(sql, i)
    return None


def _validate_single_statement(sql: str) -> str:
    i, n, semi_pos, last_code_end = 0, len(sql), -1, 0
    while i < n:
        nxt = _skip_trivia(sql, i)
        if nxt is not None:
            i = nxt
            continue
        if semi_pos != -1:
            raise ValueError('Multi-statement SQL is not allowed')
        if sql[i] == ';':
            semi_pos = i
            i += 1
            continue
        lit = _skip_literal(sql, i)
        i = lit if lit is not None else i + 1
        last_code_end = i
    return sql[:last_code_end].strip()


def _lit(q: str) -> LiteralString:
    return cast('LiteralString', q)


def is_session_temp(t: Table) -> bool:
    """Return True when the table is a session-scoped PostgreSQL TEMP TABLE."""
    return t.temporary and t.temporary_mode == 'session'


def _pg_sql() -> ModuleType:
    return require_module(
        'psycopg.sql',
        extra='postgres',
        package='psycopg',
        feature='PostgresBackend',
    )


def _ident(t: Table) -> Identifier:
    pg_sql = _pg_sql()
    s, n = t.effective_postgres_name()
    return pg_sql.Identifier(n) if s is None else pg_sql.Identifier(s, n)


def _ensure_temp_schema(cur: Cursor[Any], target: Table) -> None:
    if target.temporary and target.temp_schema and target.temporary_mode == 'schema':
        pg_sql = _pg_sql()
        cur.execute(
            pg_sql.SQL('CREATE SCHEMA IF NOT EXISTS {}').format(
                pg_sql.Identifier(target.temp_schema)
            )
        )


def _jc(tmpl: LiteralString, cols: Sequence[str]) -> Composed:
    pg_sql = _pg_sql()
    return pg_sql.SQL(', ').join(
        pg_sql.SQL(tmpl).format(c=pg_sql.Identifier(col)) for col in cols
    )


def _cdef(name: str, pg_t: str) -> Composed:
    pg_sql = _pg_sql()
    return pg_sql.SQL('{} {}').format(pg_sql.Identifier(name), pg_sql.SQL(_lit(pg_t)))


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
    pd = require_module('pandas', extra='dataframe', feature='PostgresBackend')
    pg_types = (
        (pd.api.types.is_bool_dtype, 'BOOLEAN'),
        (pd.api.types.is_integer_dtype, 'BIGINT'),
        (pd.api.types.is_float_dtype, 'DOUBLE PRECISION'),
    )
    dt = s.dtype
    if pd.api.types.is_datetime64_any_dtype(dt):
        return 'TIMESTAMPTZ' if getattr(dt, 'tz', None) is not None else 'TIMESTAMP'
    return next((t for p, t in pg_types if p(dt)), 'TEXT')


def _part(t: Table) -> Composable:
    pg_sql = _pg_sql()
    pt = str(t.postgres_partition_type or 'RANGE').upper()
    if pt not in {'RANGE', 'LIST', 'HASH'}:
        raise ValueError(f'Unsupported PostgreSQL partition type: {pt}')
    raw_by, pe = t.postgres_partition_by or '', t.postgres_partition_expression
    expr: Composable = (
        pg_sql.SQL(_lit(pe))
        if pe
        else _jc('{c}', [p.strip() for p in raw_by.split(',') if p.strip()])
    )
    return pg_sql.SQL('PARTITION BY {} ({})').format(pg_sql.SQL(_lit(pt)), expr)


def _copy_df(
    cur: Cursor[Any], df: pd.DataFrame, tid: Identifier, cols: list[str]
) -> int:
    if df.empty or not cols:
        return 0
    pa = require_module(
        'pyarrow', extra='dataframe', package='pyarrow', feature='PostgresBackend'
    )
    pacsv = require_module(
        'pyarrow.csv', extra='dataframe', package='pyarrow', feature='PostgresBackend'
    )
    pg_sql = _pg_sql()
    buf = io.BytesIO()
    pacsv.write_csv(
        pa.Table.from_pandas(df[cols], preserve_index=False),
        buf,
        write_options=pacsv.WriteOptions(include_header=False),
    )
    with cur.copy(
        pg_sql.SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER false)').format(
            tid, _jc('{c}', cols)
        )
    ) as cp:
        cp.write(buf.getvalue())
    rc = cur.rowcount
    return (
        rc if isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0 else len(df)
    )


def _upsert(
    tid: Identifier,
    sid: Identifier,
    ins: list[str],
    conf: tuple[str, ...],
    upd: list[str],
    wx: str | None,
) -> Composed:
    pg_sql = _pg_sql()
    ins_s = 'INSERT INTO {t} AS target ({cols}) SELECT {cols} FROM {s} ON CONFLICT ({c}) DO '
    head = pg_sql.SQL(ins_s).format(
        t=tid, s=sid, cols=_jc('{c}', ins), c=_jc('{c}', conf)
    )
    if not upd:
        return head + pg_sql.SQL('NOTHING')
    w: Composable = pg_sql.SQL('({t}) IS DISTINCT FROM ({e})').format(
        t=_jc('target.{c}', upd), e=_jc('EXCLUDED.{c}', upd)
    )
    if wx:
        w = pg_sql.SQL('({b}) AND ({x})').format(b=w, x=pg_sql.SQL(_lit(wx)))
    return head + pg_sql.SQL('UPDATE SET {s} WHERE {w}').format(
        s=_jc('{c} = EXCLUDED.{c}', upd), w=w
    )


class PostgresBackend:
    """PostgreSQL backend using psycopg v3 and Arrow CSV COPY."""

    dialect: Literal['postgres', 'bigquery'] = 'postgres'

    def __init__(
        self,
        conn_id: str,
        *,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
    ) -> None:
        self.conn_id = conn_id
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self._session_conn: Any | None = None
        self._pending_on_created: list[Callable[[], None]] = []

    def _get_hook(self) -> PostgresHook:
        hook_cls = require_attr(
            'airflow.providers.postgres.hooks.postgres',
            'PostgresHook',
            extra='postgres',
            package='apache-airflow-providers-postgres',
            feature='PostgresBackend',
        )
        return hook_cls(postgres_conn_id=self.conn_id)

    @contextmanager
    def session(self) -> Generator[Any]:
        """Pin multiple operations to one PostgreSQL connection and transaction.

        A ``PostgresBackend`` instance holding an active session stores the
        connection on ``self`` and must not be shared across concurrent threads.
        """
        if self._session_conn is not None:
            yield self._session_conn
            return
        with self._get_hook().get_conn() as conn:
            self._session_conn = conn
            self._pending_on_created.clear()
            cbs: list[Callable[[], None]] = []
            try:
                yield conn
                conn.commit()
                cbs = self._pending_on_created[:]
                self._pending_on_created.clear()
            except Exception:
                rollback = getattr(conn, 'rollback', None)
                if callable(rollback):
                    rollback()
                raise
            finally:
                self._pending_on_created.clear()
                self._session_conn = None
        for cb in cbs:
            cb()

    def _apply_timeouts(self, cur: Cursor[Any]) -> None:
        if self.lock_timeout is not None:
            cur.execute(
                "SELECT set_config('lock_timeout', %s, true)",
                (str(self.lock_timeout),),
            )
        if self.statement_timeout is not None:
            cur.execute(
                "SELECT set_config('statement_timeout', %s, true)",
                (str(self.statement_timeout),),
            )

    @contextmanager
    def _session_cur(
        self, conn: Connection[Any], *, commit: bool
    ) -> Generator[Cursor[Any]]:
        with conn.cursor() as cur:
            self._apply_timeouts(cur)
            if not commit:
                yield cur
                return
            sp = f'_airsql_sp_{uuid4().hex[:8]}'
            cur.execute(_lit(f'SAVEPOINT {sp}'))
            try:
                yield cur
            except Exception:
                cur.execute(_lit(f'ROLLBACK TO SAVEPOINT {sp}'))
                cur.execute(_lit(f'RELEASE SAVEPOINT {sp}'))
                raise
            cur.execute(_lit(f'RELEASE SAVEPOINT {sp}'))

    @contextmanager
    def _cur(self, *, commit: bool = False) -> Generator[Cursor[Any]]:
        if self._session_conn is not None:
            with self._session_cur(
                cast('Connection[Any]', self._session_conn), commit=commit
            ) as cur:
                yield cur
            return
        with self._get_hook().get_conn() as conn, conn.cursor() as cur:
            self._apply_timeouts(cur)
            try:
                yield cur
            except Exception:
                rollback = getattr(conn, 'rollback', None)
                if callable(rollback):
                    rollback()
                raise
            if commit:
                conn.commit()
            else:
                rollback = getattr(conn, 'rollback', None)
                if callable(rollback):
                    rollback()

    @contextmanager
    def _rollback_cur(self) -> Generator[Cursor[Any]]:
        conn = self._get_hook().get_conn()
        try:
            with conn.cursor() as cur:
                self._apply_timeouts(cur)
                yield cur
        finally:
            rollback = getattr(conn, 'rollback', None)
            if callable(rollback):
                rollback()
            close = getattr(conn, 'close', None)
            if callable(close):
                close()

    def read_dataframe(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> pd.DataFrame:
        pd = require_module(
            'pandas', extra='dataframe', feature='PostgresBackend.read_dataframe'
        )
        _ = require_module(
            'pyarrow', extra='dataframe', feature='PostgresBackend.read_dataframe'
        )
        with self._cur() as cur:
            cur.execute(_lit(sql), dict(params) if params else None)
            if not cur.description:
                return pd.DataFrame()
            cols, rows = [d.name for d in cur.description], cur.fetchall()
        return _bk.normalize_dataframe_dtypes(pd.DataFrame(rows, columns=cols))

    def read_records(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        as_dict: bool = True,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        with self._cur() as cur:
            cur.execute(_lit(sql), dict(params) if params else None)
            if not cur.description:
                return []
            rows = cur.fetchall()
            if not as_dict:
                return [tuple(r) for r in rows]
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, r, strict=True)) for r in rows]

    def read_scalar(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> object:
        with self._cur() as cur:
            cur.execute(_lit(sql), dict(params) if params else None)
            if not cur.description:
                return None
            row = cur.fetchone()
            return row[0] if row else None

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
    ) -> modes.OperationSummary:
        t0, rows = time.monotonic(), 0
        if not dry_run:
            normalized = sql.strip().rstrip(';').rstrip()
            with self._cur(commit=True) as cur:
                cur.execute(_lit(normalized), dict(params) if params else None)
                rc = cur.rowcount
                rows = (
                    rc
                    if isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0
                    else 0
                )
        return _sum('ddl', t0, 'sql', rows, rows, dry=dry_run)

    def drop_table(self, target: Table) -> None:
        pg_sql = _pg_sql()
        with self._cur(commit=True) as cur:
            if is_session_temp(target):
                tid = self._resolve_existing_ident(cur, target)
                if tid is None:
                    return
            else:
                tid = _ident(target)
            cur.execute(pg_sql.SQL('DROP TABLE IF EXISTS {}').format(tid))

    def table_exists(self, table: Table) -> bool:
        with self._cur() as cur:
            return self._exists(cur, table)

    def get_table_schema(self, target: Table) -> dict[str, str]:
        with self._cur() as cur:
            return self._schema(cur, target)

    def _notify_created(self, on_table_created: Callable[[], None] | None) -> None:
        if on_table_created is None:
            return
        if self._session_conn is not None:
            self._pending_on_created.append(on_table_created)
        else:
            on_table_created()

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
            return self.execute_ddl(sql, dry_run=dry_run, params=params)
        t0, qp, op = (
            time.monotonic(),
            dict(params) if params else None,
            type(mode).__name__.lower(),
        )
        if dry_run:
            normalized = _validate_single_statement(sql)
            pg_sql = _pg_sql()
            with self._rollback_cur() as cur:
                cur.execute('SET LOCAL TRANSACTION READ ONLY')
                cur.execute(
                    pg_sql.SQL('EXPLAIN {}').format(pg_sql.SQL(_lit(normalized))), qp
                )
                return _sum(op, t0, 'sql', dry=True)
        created_in_tx = False
        with self._cur(commit=True) as cur:
            rows, created_in_tx = self._run_sql(cur, sql, target, mode, qp)
        if created_in_tx:
            self._notify_created(on_table_created)
        return _sum(op, t0, 'sql', rows, rows)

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
            return _sum(op, t0, 'csv', len(df), dry=True)
        _ = require_module(
            'pandas', extra='dataframe', feature='PostgresBackend.write_dataframe'
        )
        _ = require_module(
            'pyarrow', extra='dataframe', feature='PostgresBackend.write_dataframe'
        )
        orig_cols = [str(c) for c in df.columns]
        if not orig_cols:
            raise ValueError('Source DataFrame has no columns')
        created_in_tx = False
        with self._cur(commit=True) as cur:
            loaded, rows_in, created_in_tx = self._run_df(
                cur,
                df,
                target,
                mode,
                orig_cols=orig_cols,
                timestamp_column=timestamp_column,
            )
        if created_in_tx:
            self._notify_created(on_table_created)
        return _sum(op, t0, 'csv', rows_in, loaded)

    def _prep_replace(
        self, cur: Cursor[Any], target: Table, *, truncate: bool
    ) -> Identifier | None:
        pg_sql = _pg_sql()
        existing = self._resolve_existing_ident(cur, target)
        if truncate:
            if existing is not None:
                cur.execute(
                    pg_sql.SQL('TRUNCATE TABLE {} RESTART IDENTITY').format(existing)
                )
            return existing
        if existing is not None:
            cur.execute(pg_sql.SQL('DROP TABLE IF EXISTS {}').format(existing))
        elif not is_session_temp(target):
            cur.execute(pg_sql.SQL('DROP TABLE IF EXISTS {}').format(_ident(target)))
        return None

    def _prep(
        self,
        cur: Cursor[Any],
        target: Table,
        mode: modes.WriteMode,
        qp: dict[str, Any] | None = None,
    ) -> Identifier | None:
        if isinstance(mode, modes.Append):
            return self._resolve_existing_ident(cur, target)
        if isinstance(mode, modes.FailIfExists):
            if self._exists(cur, target):
                raise ValueError(f'Table {target} already exists')
            return None
        if isinstance(mode, modes.Replace):
            return self._prep_replace(cur, target, truncate=mode.truncate)
        if isinstance(mode, modes.DeleteInsert):
            existing = self._resolve_existing_ident(cur, target)
            if existing is not None:
                pg_sql = _pg_sql()
                cur.execute(
                    pg_sql.SQL('DELETE FROM {} WHERE {}').format(
                        existing, pg_sql.SQL(_lit(mode.where))
                    ),
                    qp,
                )
            return existing
        if isinstance(mode, (modes.Merge, modes.ExecuteDDL)):
            raise TypeError(f'{type(mode).__name__} cannot be prepared')
        assert_never(mode)

    def _run_sql(
        self,
        cur: Cursor[Any],
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        qp: dict[str, Any] | None,
    ) -> tuple[int, bool]:
        pg_sql = _pg_sql()
        normalized = _validate_single_statement(sql)
        tid, raw = _ident(target), pg_sql.SQL(_lit(normalized))
        if isinstance(mode, modes.Merge):
            cur.execute(
                pg_sql.SQL('SELECT * FROM ({}) AS _src WHERE false').format(raw), qp
            )
            cols = [d.name for d in (cur.description or ())]
            return (
                self._exec_merge(
                    cur, target, pg_sql.Identifier('_src'), cols, mode, raw=raw, qp=qp
                ),
                False,
            )
        write_tid = self._prep(cur, target, mode, qp)
        created_in_tx = write_tid is None
        if write_tid is not None:
            # Probe the source projection so the append can name its columns: a
            # positional `SELECT *` insert breaks when the query emits fewer or
            # differently ordered columns than the target (e.g. a serial id or a
            # column default the query does not produce).
            cur.execute(
                pg_sql.SQL('SELECT * FROM ({}) AS _src WHERE false').format(raw), qp
            )
            src_cols = [str(d.name) for d in (cur.description or ())]
            cols = (
                _bk.validate_matched_columns(
                    src_cols, list(self._schema(cur, target)), target_label=target
                )
                if src_cols
                else []
            )
            ins = (
                pg_sql.SQL('INSERT INTO {} ({}) SELECT {} FROM ({}) AS _src').format(
                    write_tid, _jc('{c}', cols), _jc('{c}', cols), raw
                )
                if cols
                else pg_sql.SQL('INSERT INTO {} SELECT * FROM ({}) AS _src').format(
                    write_tid, raw
                )
            )
            cur.execute(ins, qp)
        else:
            self._create_sql(cur, target, tid, raw, qp)
        return max(cur.rowcount or 0, 0), created_in_tx

    def _exec_df_merge(
        self,
        cur: Cursor[Any],
        df: pd.DataFrame,
        target: Table,
        mode: modes.Merge,
        orig_cols: list[str],
        timestamp_column: str | None,
    ) -> tuple[int, int]:
        if (
            is_session_temp(target)
            and self._resolve_existing_ident(cur, target) is None
        ):
            raise ValueError(f'Session temporary table {target} does not exist')
        schema = self._schema(cur, target)
        _bk.validate_matched_columns(
            orig_cols, list(schema), is_empty=df.empty, target_label=target
        )
        prep = _serialize(
            _bk.apply_automatic_timestamps(
                self, df, target, timestamp_column, schema=schema
            )
        )
        pg_sql = _pg_sql()
        stg = pg_sql.Identifier(f'_airsql_stg_{uuid4().hex[:8]}')
        loaded = self._exec_merge(
            cur, target, stg, [str(c) for c in prep.columns], mode, df=prep
        )
        return loaded, len(prep)

    def _run_df(
        self,
        cur: Cursor[Any],
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        orig_cols: list[str],
        timestamp_column: str | None = None,
    ) -> tuple[int, int, bool]:
        if isinstance(mode, modes.Merge):
            loaded, rows_in = self._exec_df_merge(
                cur, df, target, mode, orig_cols, timestamp_column
            )
            return loaded, rows_in, False
        needs_match = not isinstance(mode, modes.FailIfExists) and not (
            isinstance(mode, modes.Replace) and not mode.truncate
        )
        schema = self._schema(cur, target) if needs_match else None
        if schema is not None:
            _bk.validate_matched_columns(
                orig_cols, list(schema), is_empty=df.empty, target_label=target
            )
        prep = _serialize(
            _bk.apply_automatic_timestamps(
                self, df, target, timestamp_column, schema=schema
            )
        )
        scols = [str(c) for c in prep.columns]
        cols = (
            _bk.validate_matched_columns(
                scols, list(schema), is_empty=prep.empty, target_label=target
            )
            if schema is not None
            else scols
        )
        write_tid = self._prep(cur, target, mode)
        created_in_tx = write_tid is None
        if write_tid is None:
            tid = _ident(target)
            self._create_df(cur, prep, target, tid)
            write_tid = self._created_target_ident(cur, target, tid)
            cols = scols
        loaded = _copy_df(cur, prep, write_tid, cols)
        if (
            len(prep) > 0
            and loaded == 0
            and isinstance(mode, (modes.Replace, modes.DeleteInsert))
        ):
            raise ValueError(
                f'Refusing to commit {type(mode).__name__}: '
                f'0 of {len(prep)} source rows loaded into {target}'
            )
        return loaded, len(prep), created_in_tx

    def _create_tbl(
        self,
        cur: Cursor[Any],
        tid: Identifier,
        defs: Composed,
        target: Table,
    ) -> None:
        pg_sql = _pg_sql()
        _ensure_temp_schema(cur, target)
        kw = (
            pg_sql.SQL('CREATE TEMP TABLE')
            if is_session_temp(target)
            else pg_sql.SQL('CREATE TABLE')
        )
        q = (
            pg_sql.SQL('{} {} ({}) {}').format(kw, tid, defs, _part(target))
            if target.postgres_partition_by
            else pg_sql.SQL('{} {} ({})').format(kw, tid, defs)
        )
        cur.execute(q)

    def _create_sql(
        self,
        cur: Cursor[Any],
        target: Table,
        tid: Identifier,
        raw: SQL,
        qp: dict[str, Any] | None,
    ) -> None:
        pg_sql = _pg_sql()
        if not target.postgres_partition_by:
            _ensure_temp_schema(cur, target)
            kw = (
                pg_sql.SQL('CREATE TEMP TABLE')
                if is_session_temp(target)
                else pg_sql.SQL('CREATE TABLE')
            )
            cur.execute(pg_sql.SQL('{} {} AS {}').format(kw, tid, raw), qp)
            return
        probe_name = f'_airsql_probe_{uuid4().hex[:8]}'
        cur.execute(
            pg_sql.SQL(
                'CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT * FROM ({}) AS _src WHERE false'
            ).format(pg_sql.Identifier(probe_name), raw),
            qp,
        )
        cur.execute(
            'SELECT a.attname, format_type(a.atttypid, a.atttypmod) '
            'FROM pg_attribute a '
            'WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped '
            'ORDER BY a.attnum',
            (f'pg_temp.{probe_name}',),
        )
        self._create_tbl(
            cur,
            tid,
            pg_sql.SQL(', ').join(_cdef(n, t) for n, t in cur.fetchall()),
            target,
        )
        ins_tid = self._created_target_ident(cur, target, tid)
        cur.execute(
            pg_sql.SQL('INSERT INTO {} SELECT * FROM ({}) AS _src').format(
                ins_tid, raw
            ),
            qp,
        )

    def _create_df(
        self,
        cur: Cursor[Any],
        df: pd.DataFrame,
        target: Table,
        tid: Identifier,
    ) -> None:
        pg_sql = _pg_sql()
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
        self._create_tbl(cur, tid, pg_sql.SQL(', ').join(defs), target)

    def _merge_cols(
        self,
        cur: Cursor[Any],
        target: Table,
        scols: list[str],
        mode: modes.Merge,
        *,
        is_df: bool,
        df_empty: bool = False,
    ) -> tuple[list[str], list[str]]:
        t_cols = list(self._schema(cur, target))
        if is_df or scols:
            return _bk.validate_merge_columns(
                scols,
                t_cols,
                mode.conflict_columns,
                mode.update_columns,
                is_empty=df_empty,
                target_label=target,
            )
        if not mode.conflict_columns:
            raise ValueError('conflict_columns must not be empty')
        ins = t_cols
        upd = _bk.resolve_update_columns(
            ins, t_cols, mode.conflict_columns, mode.update_columns
        )
        return ins, upd

    def _exec_merge(
        self,
        cur: Cursor[Any],
        target: Table,
        sid: Identifier,
        scols: list[str],
        mode: modes.Merge,
        *,
        raw: SQL | None = None,
        qp: dict[str, Any] | None = None,
        df: pd.DataFrame | None = None,
    ) -> int:
        pg_sql = _pg_sql()
        if is_session_temp(target):
            tid = self._resolve_existing_ident(cur, target)
            if tid is None:
                raise ValueError(f'Session temporary table {target} does not exist')
        else:
            tid = _ident(target)
        ins, upd = self._merge_cols(
            cur,
            target,
            scols,
            mode,
            is_df=df is not None,
            df_empty=df.empty if df is not None else False,
        )
        copied = 0
        if df is not None:
            tmp = 'CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP'
            cur.execute(pg_sql.SQL(tmp).format(sid, tid))
            copied = _copy_df(cur, df, sid, ins)
        if df is not None and copied == 0:
            if mode.pre_truncate:
                raise ValueError(
                    'Refusing to pre_truncate target with 0 rows in source DataFrame'
                )
            return 0
        if mode.pre_truncate:
            cur.execute(pg_sql.SQL('TRUNCATE TABLE {} RESTART IDENTITY').format(tid))
        up_sql = _upsert(tid, sid, ins, mode.conflict_columns, upd, mode.update_where)
        stmt = (
            (pg_sql.SQL('WITH _src AS ({}) ').format(raw) + up_sql)
            if raw is not None
            else up_sql
        )
        cur.execute(stmt, qp)
        rc = cur.rowcount
        if df is not None:
            affected = rc if rc is not None and rc >= 0 else copied
            if mode.pre_truncate and copied > 0 and affected == 0:
                raise ValueError(
                    f'Refusing to commit Merge(pre_truncate=True): '
                    f'0 of {copied} staged rows affected {target}'
                )
            return affected
        return max(rc or 0, 0)

    def _session_temp_schema(self, cur: Cursor[Any], table_name: str) -> str | None:
        cur.execute(
            'SELECT table_schema FROM information_schema.tables '
            'WHERE table_schema = (SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema()) '
            'AND table_name = %s',
            (table_name,),
        )
        row = cur.fetchone()
        if not row or not row[0]:
            return None
        return row[0] if isinstance(row[0], str) else 'pg_temp'

    def _resolve_existing_ident(
        self, cur: Cursor[Any], target: Table
    ) -> Identifier | None:
        if is_session_temp(target):
            _, table_name = target.effective_postgres_name()
            temp_schema = self._session_temp_schema(cur, table_name)
            return (
                _pg_sql().Identifier(temp_schema, table_name) if temp_schema else None
            )
        return _ident(target) if self._exists(cur, target) else None

    def _created_target_ident(
        self, cur: Cursor[Any], target: Table, fallback: Identifier
    ) -> Identifier:
        if not is_session_temp(target):
            return fallback
        _, table_name = target.effective_postgres_name()
        temp_schema = self._session_temp_schema(cur, table_name)
        return _pg_sql().Identifier(temp_schema or 'pg_temp', table_name)

    def _exists(self, cur: Cursor[Any], target: Table) -> bool:
        if is_session_temp(target):
            _, table_name = target.effective_postgres_name()
            return self._session_temp_schema(cur, table_name) is not None
        schema_name, table_name = target.effective_postgres_name()
        cur.execute(
            'SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s)',
            (schema_name, table_name),
        )
        row = cur.fetchone()
        return bool(row and row[0])

    def _schema(self, cur: Cursor[Any], target: Table) -> dict[str, str]:
        schema_name, table_name = target.effective_postgres_name()
        if schema_name is None:
            cur.execute(
                'SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = (SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema()) AND table_name = %s ORDER BY ordinal_position',
                (table_name,),
            )
        else:
            cur.execute(
                'SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position',
                (schema_name, table_name),
            )
        return {str(r[0]): str(r[1]) for r in cur.fetchall()}


__all__ = ['PostgresBackend', 'is_session_temp']
