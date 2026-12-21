"""PostgreSQL backend powered by psycopg v3 and PyArrow CSV COPY streaming."""

from __future__ import annotations

import io
import json
import logging
import re
import time
from contextlib import contextmanager
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    LiteralString,
    assert_never,
    cast,
    overload,
)
from uuid import uuid4

from airsql import backends as _bk
from airsql import modes
from airsql._dataframe import (
    DataFrameType,
    polars_from_rows,
    require_polars,
    supports_hook_get_df_polars,
    validate_df_type,
)
from airsql._extras import require_attr, require_module
from airsql.scd2 import (
    SCD2DuplicateKeyError,
    SCD2LateArrivalError,
    SCD2ValidationError,
    build_postgres_scd2_statements,
    resolve_scd2_columns,
)
from airsql.schema import (
    ColumnSpec,
    SchemaContractError,
    SchemaSpec,
    column_spec_to_postgres_ddl,
    evaluate_schema_contract,
    parse_postgres_type,
    schema_from_dataframe,
    schema_from_postgres_columns,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Mapping, Sequence
    from types import ModuleType

    import pandas as pd
    import pyarrow as pa  # noqa: F401
    import pyarrow.csv as pacsv  # noqa: F401
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg import Connection, Cursor
    from psycopg.sql import SQL, Composable, Composed, Identifier

    from airsql.planner.alloydb_fdw import ForeignTableMetadata
    from airsql.planner.capabilities import ConnectorCapabilities, EngineKind
    from airsql.scd2 import PostgresSCD2Statements, ResolvedSCD2Plan
    from airsql.schema import SchemaContract, SchemaDiff
    from airsql.table import Table

_DOLLAR_TAG_RE = re.compile(r'\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$')
_FDW_SECRET_OPTION_KEY_RE = re.compile(
    r'(?:password|secret|token|key|credential|dsn|private)',
    re.IGNORECASE,
)
_logger = logging.getLogger(__name__)
_SNAPSHOT_LOCK_NS = 0x4153514C
_SNAPSHOT_RELKINDS = frozenset({'r', 'p'})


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
    op: str,
    t0: float,
    fmt: str,
    rows: int = 0,
    ld: int = 0,
    *,
    dry: bool = False,
    errors: tuple[str, ...] = (),
    warnings: tuple[str, ...] = (),
) -> modes.OperationSummary:
    return modes.OperationSummary(
        op, rows, ld, 0, time.monotonic() - t0, None, fmt, errors, warnings, dry
    )


def _projection_exprs(diff: SchemaDiff) -> tuple[list[str], list[Composable]]:
    pg_sql = _pg_sql()
    cols = [*diff.matched_columns, *(col.name for col in diff.columns_to_add)]
    exprs: list[Composable] = []
    for name in cols:
        cast_col = diff.cast_columns.get(name)
        if cast_col is None:
            exprs.append(pg_sql.Identifier(name))
            continue
        pg_type = cast_col.raw_type.strip() or column_spec_to_postgres_ddl(cast_col)
        exprs.append(
            pg_sql.SQL('CAST({c} AS {t}) AS {c}').format(
                c=pg_sql.Identifier(name), t=pg_sql.SQL(_lit(pg_type))
            )
        )
    return cols, exprs


def _project_query(
    raw: SQL, diff: SchemaDiff, *, alias: str
) -> tuple[list[str], Composed]:
    pg_sql = _pg_sql()
    cols, exprs = _projection_exprs(diff)
    query = pg_sql.SQL('SELECT {} FROM ({}) AS {}').format(
        pg_sql.SQL(', ').join(exprs), raw, pg_sql.Identifier(alias)
    )
    return cols, query


def _filter_scd2_target_spec(tgt_spec: SchemaSpec, mode: modes.SCD2) -> SchemaSpec:
    excluded = {mode.valid_from_column, mode.valid_to_column}
    if mode.is_current_column is not None:
        excluded.add(mode.is_current_column)
    return SchemaSpec(
        columns=tuple(c for c in tgt_spec.columns if c.name not in excluded),
        dialect=tgt_spec.dialect,
    )


def _project_scd2_query(
    raw: SQL,
    diff: SchemaDiff,
    src_spec: SchemaSpec,
    mode: modes.SCD2,
    *,
    alias: str,
) -> Composed:
    pg_sql = _pg_sql()
    cols, exprs = _projection_exprs(diff)
    included = set(cols)
    src_names = {col.name for col in src_spec.columns}
    control_cols: list[str] = []
    if mode.effective_at_column is not None:
        control_cols.append(mode.effective_at_column)
    if mode.deduplicate_order_by is not None:
        control_cols.extend(mode.deduplicate_order_by)
    for name in dict.fromkeys(control_cols):
        if name in src_names and name not in included:
            exprs.append(pg_sql.Identifier(name))
            included.add(name)
    return pg_sql.SQL('SELECT {} FROM ({}) AS {}').format(
        pg_sql.SQL(', ').join(exprs), raw, pg_sql.Identifier(alias)
    )


def _count_query(cur: Cursor[Any], stmt: Composed) -> int:
    cur.execute(stmt)
    row = cur.fetchone()
    return int(row[0]) if row and row[0] is not None else 0


def _probe_scd2_raw_meta(
    cur: Cursor[Any], raw_ident: Identifier, raw_name: str
) -> tuple[list[str], dict[str, str]]:
    pg_sql = _pg_sql()
    cur.execute(
        'SELECT a.attname, format_type(a.atttypid, a.atttypmod) '
        'FROM pg_attribute a '
        'WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped '
        'ORDER BY a.attnum',
        (f'pg_temp.{raw_name}',),
    )
    raw_meta = [(str(n), str(t)) for n, t in cur.fetchall()]
    if not raw_meta:
        cur.execute(pg_sql.SQL('SELECT * FROM {} WHERE false').format(raw_ident))
        raw_meta = [(str(d.name), 'TEXT') for d in (cur.description or ())]
    return [n for n, _ in raw_meta], dict(raw_meta)


def _validate_scd2_source(
    cur: Cursor[Any],
    stmts: PostgresSCD2Statements,
    plan: ResolvedSCD2Plan,
) -> None:
    null_keys = _count_query(cur, stmts.check_null_keys)
    if null_keys > 0:
        raise SCD2ValidationError(
            f'SCD2 source contains {null_keys} row(s) with NULL business key(s) '
            f'in {plan.business_keys}'
        )
    if (
        stmts.check_null_effective_at is not None
        and _count_query(cur, stmts.check_null_effective_at) > 0
    ):
        raise SCD2ValidationError(
            'SCD2 source contains NULL value(s) in effective_at_column '
            f'{plan.effective_at_column!r}'
        )
    if (
        stmts.check_open_bound is not None
        and _count_query(cur, stmts.check_open_bound) > 0
    ):
        raise SCD2ValidationError(
            'SCD2 source contains effective_at value(s) >= open_valid_to '
            f'({plan.open_valid_to_iso})'
        )
    if stmts.check_duplicate_keys is not None:
        dup_groups = _count_query(cur, stmts.check_duplicate_keys)
        if dup_groups > 0:
            raise SCD2DuplicateKeyError(
                f'SCD2 source contains duplicate business keys across {dup_groups} '
                f'key group(s) on {plan.business_keys}'
            )


def _run_scd2_incremental(
    cur: Cursor[Any], target: Table, stmts: PostgresSCD2Statements
) -> int:
    if (
        stmts.lock_target is None
        or stmts.create_actions is None
        or stmts.close_superseded is None
        or stmts.insert_versions is None
    ):
        raise SCD2ValidationError('SCD2 incremental statements were not generated')
    cur.execute(stmts.lock_target)
    if stmts.check_late_arrival is not None:
        late = _count_query(cur, stmts.check_late_arrival)
        if late > 0:
            raise SCD2LateArrivalError(
                f'SCD2 source contains {late} late-arriving or conflicting '
                f'row(s) for {target}'
            )
    elif stmts.delete_late_arrival is not None:
        cur.execute(stmts.delete_late_arrival)
    cur.execute(stmts.create_actions)
    cur.execute(stmts.close_superseded)
    closed = max(cur.rowcount or 0, 0)
    cur.execute(stmts.insert_versions)
    inserted = max(cur.rowcount or 0, 0)
    return closed + inserted


def _probe_catalog_meta(
    cur: Cursor[Any], count: int
) -> list[tuple[int | None, int | None, int, int]]:
    pgresult = getattr(cur, 'pgresult', None)
    if pgresult is None:
        return [(None, None, 0, 0) for _ in range(count)]
    return [
        (
            int(pgresult.ftype(i)),
            int(pgresult.fmod(i)),
            int(pgresult.ftable(i)),
            int(pgresult.ftablecol(i)),
        )
        for i in range(count)
    ]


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


_PG_TIMEOUT_RE = re.compile(
    r'^\s*(\d+(?:\.\d+)?)\s*(ms|s|min|h|d)?\s*$',
    re.IGNORECASE,
)
_PG_TIMEOUT_UNIT_MS: dict[str | None, int] = {
    None: 1,
    'ms': 1,
    's': 1000,
    'min': 60_000,
    'h': 3_600_000,
    'd': 86_400_000,
}


def _parse_pg_timeout_ms(value: int | str | None) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    match = _PG_TIMEOUT_RE.match(value)
    if match is None:
        return None
    unit = match.group(2).lower() if match.group(2) else None
    ms = int(float(match.group(1)) * _PG_TIMEOUT_UNIT_MS[unit])
    return ms if ms > 0 else None


def _snapshot_target_meta(cur: Cursor[Any], target: Table) -> tuple[int, str]:
    schema_name, table_name = target.effective_postgres_name()
    if schema_name is None:
        cur.execute(
            'SELECT c.oid, c.relkind FROM pg_class c '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            'WHERE n.oid = pg_my_temp_schema() AND c.relname = %s',
            (table_name,),
        )
    else:
        cur.execute(
            'SELECT c.oid, c.relkind FROM pg_class c '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            'WHERE n.nspname = %s AND c.relname = %s',
            (schema_name, table_name),
        )
    row = cur.fetchone()
    if not row:
        raise ValueError(f'Table {target} does not exist')
    relkind = str(row[1])
    if relkind not in _SNAPSHOT_RELKINDS:
        raise ValueError(
            f'Target {target} must be a regular or partitioned table '
            f'(got relkind={row[1]!r})'
        )
    return int(row[0]), relkind


def _snapshot_target_oid(cur: Cursor[Any], target: Table) -> int:
    oid, _ = _snapshot_target_meta(cur, target)
    return oid


def _acquire_snapshot_lock(cur: Cursor[Any], target: Table, mode: modes.Replace) -> int:
    oid = _snapshot_target_oid(cur, target)
    lock_key = (_SNAPSHOT_LOCK_NS << 32) | (oid & 0xFFFFFFFF)
    if mode.writer_lock == 'serialize':
        cur.execute('SELECT pg_advisory_xact_lock(%s)', (lock_key,))
        return oid
    cur.execute('SELECT pg_try_advisory_xact_lock(%s)', (lock_key,))
    row = cur.fetchone()
    if not (row and row[0]):
        raise modes.ConcurrentSnapshotReplaceError(
            f'Concurrent snapshot replace already running on {target}'
        )
    return oid


def _snapshot_table(
    cur: Cursor[Any], existing: Identifier, cols: Sequence[str]
) -> Identifier:
    pg_sql = _pg_sql()
    snap = pg_sql.Identifier(f'_airsql_snap_{uuid4().hex[:12]}')
    cs = pg_sql.SQL(', ').join(pg_sql.Identifier(c) for c in cols)
    cur.execute(
        pg_sql.SQL(
            'CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT {} FROM {} WITH NO DATA'
        ).format(snap, cs, existing)
    )
    return snap


def _snapshot_swap(
    cur: Cursor[Any],
    existing: Identifier,
    snap: Identifier,
    cols: Sequence[str],
    staged: int,
    *,
    allow_empty: bool,
) -> int:
    if staged == 0 and not allow_empty:
        raise ValueError('Empty snapshot rejected because allow_empty_snapshot=False')
    pg_sql = _pg_sql()
    cur.execute(pg_sql.SQL('DELETE FROM {}').format(existing))
    cur.execute(
        pg_sql.SQL('INSERT INTO {} ({}) SELECT {} FROM {}').format(
            existing, _jc('{c}', cols), _jc('{c}', cols), snap
        )
    )
    inserted = max(cur.rowcount or 0, 0)
    if staged > 0 and inserted == 0:
        raise ValueError(
            'Preflight detected data rows, but 0 rows were inserted into target; '
            'aborting reader-safe replace'
        )
    return inserted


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

    dialect: Literal['postgres', 'bigquery', 'trino', 'duckdb'] = 'postgres'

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

    @property
    def in_session(self) -> bool:
        """Return True while backend.session() holds a pinned connection."""
        return self._session_conn is not None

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
    def _rolled_back_savepoint(self) -> Generator[Cursor[Any]]:
        with self._cur(commit=False) as cur:
            sp = f'_airsql_dry_{uuid4().hex[:8]}'
            cur.execute(_lit(f'SAVEPOINT {sp}'))
            try:
                yield cur
            finally:
                cur.execute(_lit(f'ROLLBACK TO SAVEPOINT {sp}'))
                cur.execute(_lit(f'RELEASE SAVEPOINT {sp}'))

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

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: Literal['pandas'] = 'pandas',
    ) -> pd.DataFrame: ...

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: Literal['polars'],
    ) -> Any: ...  # noqa: ANN401

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: DataFrameType = 'pandas',
    ) -> Any: ...  # noqa: ANN401

    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: DataFrameType = 'pandas',
    ) -> Any:
        validated_df_type = validate_df_type(df_type)
        if validated_df_type == 'polars':
            return self._read_polars_dataframe(sql, params=params)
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

    def _read_polars_dataframe(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> Any:  # noqa: ANN401
        pl = require_polars(feature='PostgresBackend.read_dataframe')
        if (
            self._session_conn is None
            and self.lock_timeout is None
            and self.statement_timeout is None
            and not params
        ):
            hook = self._get_hook()
            if supports_hook_get_df_polars(hook):
                return hook.get_df(sql, parameters=None, df_type='polars')
        with self._cur() as cur:
            cur.execute(_lit(sql), dict(params) if params else None)
            if not cur.description:
                return pl.DataFrame()
            cols, rows = [d.name for d in cur.description], cur.fetchall()
        return polars_from_rows(rows, cols, feature='PostgresBackend.read_dataframe')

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

    def truncate_table(self, target: Table, *, restart_identity: bool = True) -> None:
        """Truncate a regular, schema-scoped, or session-scoped temp table."""
        pg_sql = _pg_sql()
        with self._cur(commit=True) as cur:
            if is_session_temp(target):
                tid = self._resolve_existing_ident(cur, target)
                if tid is None:
                    raise ValueError(f'Session temporary table {target} does not exist')
            else:
                tid = _ident(target)
            stmt = (
                pg_sql.SQL('TRUNCATE TABLE {} RESTART IDENTITY')
                if restart_identity
                else pg_sql.SQL('TRUNCATE TABLE {}')
            )
            cur.execute(stmt.format(tid))

    def table_exists(self, table: Table) -> bool:
        with self._cur() as cur:
            return self._exists(cur, table)

    def get_table_schema(self, target: Table) -> dict[str, str]:
        with self._cur() as cur:
            return self._schema(cur, target)

    def get_table_schema_spec(self, target: Table) -> SchemaSpec:
        with self._cur() as cur:
            return self._schema_spec(cur, target)

    def is_foreign_table(self, target: Table) -> bool:
        """Return True when ``target`` is a PostgreSQL/AlloyDB foreign table."""
        if is_session_temp(target):
            return False
        schema_name, table_name = target.effective_postgres_name()
        with self._cur() as cur:
            cur.execute(
                'SELECT EXISTS ('
                'SELECT 1 FROM pg_class c '
                'JOIN pg_namespace n ON n.oid = c.relnamespace '
                "WHERE n.nspname = %s AND c.relname = %s AND c.relkind = 'f'"
                ')',
                (schema_name, table_name),
            )
            row = cur.fetchone()
            return bool(row and row[0])

    def get_foreign_table_metadata(self, target: Table) -> ForeignTableMetadata | None:
        """Introspect foreign table catalog metadata without touching credentials."""
        if is_session_temp(target):
            return None
        schema_name, table_name = target.effective_postgres_name()
        with self._cur() as cur:
            cur.execute(
                'SELECT n.nspname, c.relname, s.srvname, w.fdwname, ft.ftoptions '
                'FROM pg_foreign_table ft '
                'JOIN pg_class c ON c.oid = ft.ftrelid '
                'JOIN pg_namespace n ON n.oid = c.relnamespace '
                'JOIN pg_foreign_server s ON s.oid = ft.ftserver '
                'JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw '
                "WHERE n.nspname = %s AND c.relname = %s AND c.relkind = 'f'",
                (schema_name, table_name),
            )
            row = cur.fetchone()
        if row is None:
            return None
        from airsql.planner.alloydb_fdw import ForeignTableMetadata  # noqa: PLC0415
        from airsql.planner.capabilities import (  # noqa: PLC0415
            RelationKind,
            redact_secrets,
        )

        nspname, relname, srvname, fdwname, ftoptions = row
        options: dict[str, str] = {}
        for entry in ftoptions or ():
            text = str(entry)
            if '=' not in text:
                continue
            key, value = text.split('=', 1)
            options[key] = (
                '[REDACTED]'
                if _FDW_SECRET_OPTION_KEY_RE.search(key) is not None
                else redact_secrets(value)
            )
        remote_table = options.get('table') or options.get('table_name')
        if remote_table is not None and options.get('schema_name'):
            remote_table = f'{options["schema_name"]}.{remote_table}'
        if not remote_table:
            remote_table = f'{nspname}.{relname}'
        return ForeignTableMetadata(
            foreign_table_name=f'{nspname}.{relname}',
            server_name=str(srvname),
            extension=str(fdwname),
            remote_table=remote_table,
            remote_relation_kind=RelationKind.MANAGED_TABLE,
            read_only=True,
            options=options,
            schema=str(nspname),
        )

    def list_installed_fdw_extensions(self) -> tuple[str, ...]:
        """List installed foreign data wrappers ordered by name."""
        with self._cur() as cur:
            cur.execute('SELECT fdwname FROM pg_foreign_data_wrapper ORDER BY fdwname')
            return tuple(str(row[0]) for row in cur.fetchall())

    def describe_foreign_table_capabilities(
        self,
        target: Table,
        *,
        engine: EngineKind | str = 'alloydb',
        region: str | None = None,
    ) -> ConnectorCapabilities:
        """Build read-only foreign-table connector capabilities without I/O."""
        from airsql.planner.capabilities import (  # noqa: PLC0415
            ConnectorCapabilities,
            EngineKind,
            RelationKind,
        )

        resolved_engine = (
            engine if isinstance(engine, EngineKind) else EngineKind(engine)
        )
        return ConnectorCapabilities(
            conn_id=target.conn_id,
            engine=resolved_engine,
            relation_kind=RelationKind.FOREIGN_TABLE,
            read_only=True,
            region=region,
        )

    def _notify_created(self, on_table_created: Callable[[], None] | None) -> None:
        if on_table_created is None:
            return
        if self._session_conn is not None:
            self._pending_on_created.append(on_table_created)
        else:
            on_table_created()

    def capture_target_snapshot(self, target: Table) -> dict[str, Any]:
        """Capture lightweight existence, OID, and relkind for a target table."""
        with self._cur(commit=False) as cur:
            if not self._exists(cur, target):
                return {'exists': False, 'oid': None, 'relkind': None}
            oid, relkind = _snapshot_target_meta(cur, target)
            return {'exists': True, 'oid': oid, 'relkind': relkind}

    def acquire_replace_lock(self, target: Table, mode: modes.Replace) -> int:
        """Acquire the snapshot replacement advisory lock inside an active session."""
        if not self.in_session:
            _logger.warning(
                'acquire_replace_lock called outside PostgresBackend.session(); '
                'transaction-scoped advisory lock will not persist across calls.'
            )
        with self._cur(commit=True) as cur:
            return _acquire_snapshot_lock(cur, target, mode)

    def _prepare_staged_candidate_query(
        self,
        cur: Cursor[Any],
        raw: SQL,
        candidate: Table,
        *,
        target: Table,
        qp: dict[str, Any] | None,
        contract: SchemaContract | None,
        project_to_target: bool = True,
    ) -> tuple[Composable, list[str], tuple[str, ...]]:
        pg_sql = _pg_sql()
        if not self._exists(cur, target):
            create_raw = (
                self._contract_create_raw(cur, raw, candidate, contract, qp)
                if contract is not None
                else raw
            )
            return create_raw, [], ()
        if not project_to_target and contract is None:
            return raw, [], ()
        if contract is not None:
            tgt_spec = self._schema_spec(cur, target)
            if tgt_spec.columns:
                src_spec = self._probe_sql_schema(cur, raw, qp)
                diff = evaluate_schema_contract(
                    src_spec, tgt_spec, contract, allow_target_ddl=False
                )
                if not diff.is_compatible or diff.columns_to_add:
                    raise SchemaContractError(diff, str(target))
                cols, proj_query = _project_query(raw, diff, alias='_src_raw')
                if not cols:
                    raise ValueError(f'No source columns match target table {target}')
                return proj_query, cols, diff.warnings
        schema = self._schema(cur, target)
        cur.execute(
            pg_sql.SQL('SELECT * FROM ({}) AS _src WHERE false').format(raw),
            qp,
        )
        src_cols = [str(d.name) for d in (cur.description or ())]
        cols = (
            _bk.validate_matched_columns(src_cols, list(schema), target_label=target)
            if src_cols
            else []
        )
        if not cols:
            raise ValueError(f'No source columns match target table {target}')
        proj_query = pg_sql.SQL('SELECT {} FROM ({}) AS _src').format(
            _jc('{c}', cols), raw
        )
        return proj_query, cols, ()

    def materialize_staged_candidate(
        self,
        sql: str,
        candidate: Table,
        *,
        target: Table,
        mode: modes.Replace,
        params: Mapping[str, Any] | None = None,
        schema_contract: SchemaContract | None = None,
        project_to_target: bool = True,
    ) -> tuple[int, list[str], tuple[str, ...]]:
        """Materialize a single-statement query into an isolated candidate table."""
        _ = mode
        normalized = _validate_single_statement(sql)
        qp = dict(params) if params else None
        contract = (
            schema_contract if schema_contract is not None else target.schema_contract
        )
        pg_sql = _pg_sql()
        raw = pg_sql.SQL(_lit(normalized))
        with self._cur(commit=True) as cur:
            if not is_session_temp(candidate) and not (
                candidate.temporary
                and candidate.temp_schema
                and candidate.temporary_mode == 'schema'
            ):
                cand_schema, _ = candidate.effective_postgres_name()
                tgt_schema, _ = target.effective_postgres_name()
                if cand_schema is not None and cand_schema != tgt_schema:
                    cur.execute(
                        pg_sql.SQL('CREATE SCHEMA IF NOT EXISTS {}').format(
                            pg_sql.Identifier(cand_schema)
                        )
                    )
            query, cols, warnings = self._prepare_staged_candidate_query(
                cur,
                raw,
                candidate,
                target=target,
                qp=qp,
                contract=contract,
                project_to_target=project_to_target,
            )
            self._create_sql(cur, candidate, _ident(candidate), query, qp)
            staged_rows = max(cur.rowcount or 0, 0)
        return staged_rows, cols, warnings

    def _apply_check_timeouts(
        self,
        cur: Cursor[Any],
        *,
        timeout_seconds: float | None,
        lock_timeout: int | str | None,
        statement_timeout: int | str | None,
    ) -> None:
        if lock_timeout is not None:
            cur.execute(
                "SELECT set_config('lock_timeout', %s, true)",
                (str(lock_timeout),),
            )
        if timeout_seconds is None and statement_timeout is None:
            return
        candidates: list[tuple[int, str]] = []
        for raw_val in (self.statement_timeout, statement_timeout):
            parsed = _parse_pg_timeout_ms(raw_val)
            if parsed is not None:
                candidates.append((parsed, str(raw_val)))
        if timeout_seconds is not None:
            tmo_ms = max(1, int(timeout_seconds * 1000))
            candidates.append((tmo_ms, str(tmo_ms)))
        if candidates:
            _, chosen = min(candidates, key=lambda item: item[0])
            cur.execute(
                "SELECT set_config('statement_timeout', %s, true)",
                (chosen,),
            )
        elif statement_timeout is not None:
            cur.execute(
                "SELECT set_config('statement_timeout', %s, true)",
                (str(statement_timeout),),
            )

    def run_staged_check(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        timeout_seconds: float | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
    ) -> list[tuple[Any, ...]]:
        """Execute a read-only staged validation check query."""
        normalized = _validate_single_statement(sql)
        qp = dict(params) if params else None
        with self._cur(commit=False) as cur:
            if not self.in_session:
                self._apply_check_timeouts(
                    cur,
                    timeout_seconds=timeout_seconds,
                    lock_timeout=lock_timeout,
                    statement_timeout=statement_timeout,
                )
                cur.execute(_lit(normalized), qp)
                if not cur.description:
                    return []
                return [tuple(r) for r in cur.fetchall()]
            sp = f'_airsql_chk_{uuid4().hex[:8]}'
            cur.execute(_lit(f'SAVEPOINT {sp}'))
            try:
                self._apply_check_timeouts(
                    cur,
                    timeout_seconds=timeout_seconds,
                    lock_timeout=lock_timeout,
                    statement_timeout=statement_timeout,
                )
                cur.execute(_lit(normalized), qp)
                if not cur.description:
                    return []
                return [tuple(r) for r in cur.fetchall()]
            finally:
                cur.execute(_lit(f'ROLLBACK TO SAVEPOINT {sp}'))
                cur.execute(_lit(f'RELEASE SAVEPOINT {sp}'))

    def _promote_in_place(
        self,
        candidate: Table,
        target: Table,
        *,
        mode: modes.Replace,
        cols: Sequence[str],
        staged_rows: int,
        expected_oid: int | None,
    ) -> int:
        pg_sql = _pg_sql()
        with self._cur(commit=True) as cur:
            _acquire_snapshot_lock(cur, target, mode)
            if (
                expected_oid is not None
                and _snapshot_target_oid(cur, target) != expected_oid
            ):
                raise modes.ConcurrentSnapshotReplaceError(
                    f'Target {target} OID changed concurrently during staged validation'
                )
            existing = self._resolve_existing_ident(cur, target)
            if existing is None:
                raise ValueError(f'Table {target} does not exist')
            cand_ident = self._resolve_existing_ident(cur, candidate)
            if cand_ident is None:
                raise ValueError(f'Staged candidate table {candidate} does not exist')
            if not cols:
                raise ValueError(f'No source columns match target table {target}')
            if mode.truncate and not mode.reader_safe:
                cur.execute(
                    pg_sql.SQL('TRUNCATE TABLE {} RESTART IDENTITY').format(existing)
                )
                cur.execute(
                    pg_sql.SQL('INSERT INTO {} ({}) SELECT {} FROM {}').format(
                        existing, _jc('{c}', cols), _jc('{c}', cols), cand_ident
                    )
                )
                return max(cur.rowcount or 0, 0)
            return _snapshot_swap(
                cur,
                existing,
                cand_ident,
                cols,
                staged_rows,
                allow_empty=mode.allow_empty_snapshot,
            )

    def _promote_swap(
        self,
        candidate: Table,
        target: Table,
        *,
        mode: modes.Replace,
        staged_rows: int,
        expected_oid: int | None,
    ) -> int:
        if mode.reader_safe or mode.truncate or is_session_temp(candidate):
            raise ValueError(
                'Swap promotion requires non-session candidate with '
                'Replace(truncate=False, reader_safe=False)'
            )
        if is_session_temp(target):
            raise ValueError(
                'Swap promotion cannot target a session-scoped temporary table'
            )
        pg_sql = _pg_sql()
        cand_schema, cand_rel = candidate.effective_postgres_name()
        tgt_schema, tgt_rel = target.effective_postgres_name()
        if cand_schema is None or tgt_schema is None:
            raise ValueError('Swap promotion requires schema-qualified tables')
        with self._cur(commit=True) as cur:
            target_exists = self._exists(cur, target)
            if target_exists:
                _acquire_snapshot_lock(cur, target, mode)
                if (
                    expected_oid is not None
                    and _snapshot_target_oid(cur, target) != expected_oid
                ):
                    raise modes.ConcurrentSnapshotReplaceError(
                        f'Target {target} OID changed concurrently during staged validation'
                    )
            elif expected_oid is not None:
                raise modes.ConcurrentSnapshotReplaceError(
                    f'Target {target} was dropped concurrently during staged validation'
                )
            if cand_schema != tgt_schema:
                cur.execute(
                    pg_sql.SQL('ALTER TABLE {} SET SCHEMA {}').format(
                        pg_sql.Identifier(cand_schema, cand_rel),
                        pg_sql.Identifier(tgt_schema),
                    )
                )
            cand_in_tgt = pg_sql.Identifier(tgt_schema, cand_rel)
            if target_exists:
                backup_name = f'_airsql_bak_{uuid4().hex[:12]}'
                cur.execute(
                    pg_sql.SQL('ALTER TABLE {} RENAME TO {}').format(
                        pg_sql.Identifier(tgt_schema, tgt_rel),
                        pg_sql.Identifier(backup_name),
                    )
                )
                cur.execute(
                    pg_sql.SQL('ALTER TABLE {} RENAME TO {}').format(
                        cand_in_tgt,
                        pg_sql.Identifier(tgt_rel),
                    )
                )
                cur.execute(
                    pg_sql.SQL('DROP TABLE {}').format(
                        pg_sql.Identifier(tgt_schema, backup_name)
                    )
                )
            else:
                cur.execute(
                    pg_sql.SQL('ALTER TABLE {} RENAME TO {}').format(
                        cand_in_tgt,
                        pg_sql.Identifier(tgt_rel),
                    )
                )
        return staged_rows

    def _promote_create(
        self,
        candidate: Table,
        target: Table,
        *,
        mode: modes.Replace,
        staged_rows: int,
    ) -> int:
        if mode.reader_safe:
            raise ValueError('Create promotion is not supported for reader_safe=True')
        pg_sql = _pg_sql()
        with self._cur(commit=True) as cur:
            if self._exists(cur, target):
                raise modes.ConcurrentSnapshotReplaceError(
                    f'Target {target} was created concurrently during staged validation'
                )
            cand_ident = self._resolve_existing_ident(cur, candidate)
            if cand_ident is None:
                raise ValueError(f'Staged candidate table {candidate} does not exist')
            select_cand = pg_sql.SQL('SELECT * FROM {}').format(cand_ident)
            self._create_sql(cur, target, _ident(target), select_cand, None)
        return staged_rows

    def promote_staged_candidate(
        self,
        candidate: Table,
        target: Table,
        *,
        mode: modes.Replace,
        strategy: Literal['in_place', 'swap', 'create'],
        cols: Sequence[str],
        staged_rows: int,
        expected_oid: int | None = None,
    ) -> int:
        """Promote a validated staged candidate table into the target table."""
        if staged_rows == 0 and not mode.allow_empty_snapshot:
            raise ValueError(
                'Empty snapshot rejected because allow_empty_snapshot=False'
            )
        if strategy == 'in_place':
            return self._promote_in_place(
                candidate,
                target,
                mode=mode,
                cols=cols,
                staged_rows=staged_rows,
                expected_oid=expected_oid,
            )
        if strategy == 'swap':
            return self._promote_swap(
                candidate,
                target,
                mode=mode,
                staged_rows=staged_rows,
                expected_oid=expected_oid,
            )
        if strategy == 'create':
            return self._promote_create(
                candidate,
                target,
                mode=mode,
                staged_rows=staged_rows,
            )
        raise ValueError(f'Unsupported promotion strategy: {strategy!r}')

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
        schema_contract: SchemaContract | None = None,
    ) -> modes.OperationSummary:
        _ = timestamp_column
        if isinstance(mode, modes.ExecuteDDL):
            return self.execute_ddl(sql, dry_run=dry_run, params=params)
        contract = (
            schema_contract if schema_contract is not None else target.schema_contract
        )
        t0, qp, op = (
            time.monotonic(),
            dict(params) if params else None,
            type(mode).__name__.lower(),
        )
        if dry_run:
            normalized = _validate_single_statement(sql)
            reader_safe = isinstance(mode, modes.Replace) and mode.reader_safe
            if contract is None:
                pg_sql = _pg_sql()
                if reader_safe and is_session_temp(target) and self.in_session:
                    with self._rolled_back_savepoint() as cur:
                        _snapshot_target_oid(cur, target)
                        cur.execute(
                            pg_sql.SQL('EXPLAIN {}').format(
                                pg_sql.SQL(_lit(normalized))
                            ),
                            qp,
                        )
                        return _sum(op, t0, 'sql', dry=True)
                with self._rollback_cur() as cur:
                    cur.execute('SET LOCAL TRANSACTION READ ONLY')
                    if reader_safe:
                        _snapshot_target_oid(cur, target)
                    cur.execute(
                        pg_sql.SQL('EXPLAIN {}').format(pg_sql.SQL(_lit(normalized))),
                        qp,
                    )
                    return _sum(op, t0, 'sql', dry=True)
            errors, warnings = self._dry_run_sql_contract(
                target,
                contract,
                normalized,
                qp,
                allow_target_ddl=not reader_safe,
                require_existing=reader_safe,
                mode=mode,
            )
            return _sum(op, t0, 'sql', dry=True, errors=errors, warnings=warnings)
        if is_session_temp(target) and not self.in_session:
            _logger.warning(
                'Writing to PostgreSQL session-scoped TEMP table %s outside '
                'backend.session(); session TEMP tables require backend.session() '
                'to stay visible across operations.',
                target,
            )
        created_in_tx = False
        warnings: tuple[str, ...] = ()
        with self._cur(commit=True) as cur:
            if isinstance(mode, modes.Replace) and mode.reader_safe:
                normalized = _validate_single_statement(sql)
                rows = self._run_sql_reader_safe(
                    cur, normalized, target, mode, qp, contract
                )
            elif contract is None:
                rows, created_in_tx = self._run_sql(cur, sql, target, mode, qp)
            else:
                normalized = _validate_single_statement(sql)
                rows, created_in_tx, warnings = self._run_sql_contract(
                    cur, normalized, target, mode, qp, contract
                )
        if created_in_tx:
            self._notify_created(on_table_created)
        return _sum(op, t0, 'sql', rows, rows, warnings=warnings)

    def write_dataframe(
        self,
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        on_table_created: Callable[[], None] | None = None,
        schema_contract: SchemaContract | None = None,
    ) -> modes.OperationSummary:
        if isinstance(mode, modes.ExecuteDDL):
            raise TypeError('ExecuteDDL mode is not supported for write_dataframe')
        if isinstance(mode, modes.SCD2):
            raise TypeError(
                'SCD2 mode is not supported for write_dataframe; '
                'use SQL execution (execute_sql_to_table)'
            )
        contract = (
            schema_contract if schema_contract is not None else target.schema_contract
        )
        t0, op = time.monotonic(), type(mode).__name__.lower()
        reader_safe = isinstance(mode, modes.Replace) and mode.reader_safe
        if dry_run:
            if contract is None:
                if reader_safe:
                    with self._cur(commit=False) as cur:
                        _snapshot_target_oid(cur, target)
                return _sum(op, t0, 'csv', len(df), dry=True)
            errors, warnings = self._dry_run_df_contract(
                df,
                target,
                contract,
                timestamp_column=timestamp_column,
                allow_target_ddl=not reader_safe,
                require_existing=reader_safe,
            )
            return _sum(
                op,
                t0,
                'csv',
                len(df),
                dry=True,
                errors=errors,
                warnings=warnings,
            )
        if is_session_temp(target) and not self.in_session:
            _logger.warning(
                'Writing to PostgreSQL session-scoped TEMP table %s outside '
                'backend.session(); session TEMP tables require backend.session() '
                'to stay visible across operations.',
                target,
            )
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
        warnings: tuple[str, ...] = ()
        with self._cur(commit=True) as cur:
            if contract is None:
                loaded, rows_in, created_in_tx = self._run_df(
                    cur,
                    df,
                    target,
                    mode,
                    orig_cols=orig_cols,
                    timestamp_column=timestamp_column,
                )
            else:
                loaded, rows_in, created_in_tx, warnings = self._run_df_contract(
                    cur,
                    df,
                    target,
                    mode,
                    timestamp_column=timestamp_column,
                    contract=contract,
                )
        if created_in_tx:
            self._notify_created(on_table_created)
        return _sum(op, t0, 'csv', rows_in, loaded, warnings=warnings)

    def _dry_sql_diff(
        self,
        cur: Cursor[Any],
        target: Table,
        raw: SQL,
        qp: dict[str, Any] | None,
        contract: SchemaContract,
        *,
        allow_target_ddl: bool = True,
        require_existing: bool = False,
        mode: modes.WriteMode | None = None,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        pg_sql = _pg_sql()
        cur.execute(pg_sql.SQL('EXPLAIN {}').format(raw), qp)
        src_spec = self._probe_sql_schema(cur, raw, qp)
        if require_existing:
            _snapshot_target_oid(cur, target)
        elif not self._exists(cur, target):
            return (), ()
        tgt_spec = self._schema_spec(cur, target)
        if not tgt_spec.columns:
            return (), ()
        if isinstance(mode, modes.SCD2):
            tgt_spec = _filter_scd2_target_spec(tgt_spec, mode)
        diff = evaluate_schema_contract(
            src_spec,
            tgt_spec,
            contract,
            allow_target_ddl=allow_target_ddl,
        )
        return diff.errors, diff.warnings

    def _dry_run_sql_contract(
        self,
        target: Table,
        contract: SchemaContract,
        normalized: str,
        qp: dict[str, Any] | None,
        *,
        allow_target_ddl: bool = True,
        require_existing: bool = False,
        mode: modes.WriteMode | None = None,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        raw = _pg_sql().SQL(_lit(normalized))
        if is_session_temp(target) and self.in_session:
            with self._rolled_back_savepoint() as cur:
                return self._dry_sql_diff(
                    cur,
                    target,
                    raw,
                    qp,
                    contract,
                    allow_target_ddl=allow_target_ddl,
                    require_existing=require_existing,
                    mode=mode,
                )
        with self._rollback_cur() as cur:
            cur.execute('SET LOCAL TRANSACTION READ ONLY')
            return self._dry_sql_diff(
                cur,
                target,
                raw,
                qp,
                contract,
                allow_target_ddl=allow_target_ddl,
                require_existing=require_existing,
                mode=mode,
            )

    def _dry_run_df_contract(
        self,
        df: pd.DataFrame,
        target: Table,
        contract: SchemaContract,
        *,
        timestamp_column: str | None = None,
        allow_target_ddl: bool = True,
        require_existing: bool = False,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        with self._cur(commit=False) as cur:
            if require_existing:
                _snapshot_target_oid(cur, target)
            elif not self._exists(cur, target):
                return (), ()
            tgt_spec = self._schema_spec(cur, target)
            if not tgt_spec.columns:
                return (), ()
            tgt_schema = {col.name: col.raw_type for col in tgt_spec.columns}
            prep = _bk.apply_automatic_timestamps(
                self, df, target, timestamp_column, schema=tgt_schema
            )
            src_spec = schema_from_dataframe(
                prep, dialect='postgres', type_overrides=contract.type_overrides or None
            )
            diff = evaluate_schema_contract(
                src_spec,
                tgt_spec,
                contract,
                allow_target_ddl=allow_target_ddl,
            )
            return diff.errors, diff.warnings

    def _evolve_target_columns(
        self,
        cur: Cursor[Any],
        existing: Identifier,
        diff: SchemaDiff,
        mode: modes.WriteMode,
        contract: SchemaContract,
    ) -> None:
        if not diff.columns_to_add:
            return
        if isinstance(mode, modes.Replace) and (mode.reader_safe or not mode.truncate):
            return
        pg_sql = _pg_sql()
        for col in diff.columns_to_add:
            ddl = column_spec_to_postgres_ddl(
                col, type_overrides=contract.type_overrides
            )
            cur.execute(
                pg_sql.SQL('ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}').format(
                    existing, pg_sql.Identifier(col.name), pg_sql.SQL(_lit(ddl))
                )
            )

    def _insert_projected(
        self,
        cur: Cursor[Any],
        tid: Identifier,
        diff: SchemaDiff,
        raw: SQL,
        qp: dict[str, Any] | None,
    ) -> int:
        pg_sql = _pg_sql()
        cols, exprs = _projection_exprs(diff)
        if not cols:
            raise ValueError('No source columns match target table columns')
        cur.execute(
            pg_sql.SQL('INSERT INTO {} ({}) SELECT {} FROM ({}) AS _src').format(
                tid,
                _jc('{c}', cols),
                pg_sql.SQL(', ').join(exprs),
                raw,
            ),
            qp,
        )
        return max(cur.rowcount or 0, 0)

    def _contract_create_raw(
        self,
        cur: Cursor[Any],
        raw: Composable,
        target: Table,
        contract: SchemaContract,
        qp: dict[str, Any] | None,
    ) -> Composable:
        if not contract.type_overrides or target.postgres_partition_by:
            return raw
        src_spec = self._probe_sql_schema(cur, raw, qp)
        if not src_spec.columns:
            return raw
        pg_sql = _pg_sql()
        exprs: list[Composable] = []
        for col in src_spec.columns:
            override = contract.type_overrides.get(col.name)
            if override:
                exprs.append(
                    pg_sql.SQL('CAST({c} AS {t}) AS {c}').format(
                        c=pg_sql.Identifier(col.name),
                        t=pg_sql.SQL(_lit(override.strip())),
                    )
                )
            else:
                exprs.append(pg_sql.Identifier(col.name))
        return pg_sql.SQL('SELECT {} FROM ({}) AS _src_raw').format(
            pg_sql.SQL(', ').join(exprs), raw
        )

    def _run_sql_existing_contract(
        self,
        cur: Cursor[Any],
        normalized: str,
        raw: SQL,
        target: Table,
        mode: modes.WriteMode,
        existing: Identifier,
        qp: dict[str, Any] | None,
        contract: SchemaContract,
    ) -> tuple[int, bool, tuple[str, ...]]:
        pg_sql = _pg_sql()
        tgt_spec = self._schema_spec(cur, target)
        if not tgt_spec.columns:
            rows, created = self._run_sql(cur, normalized, target, mode, qp)
            return rows, created, ()
        src_spec = self._probe_sql_schema(cur, raw, qp)
        eval_tgt_spec = (
            _filter_scd2_target_spec(tgt_spec, mode)
            if isinstance(mode, modes.SCD2)
            else tgt_spec
        )
        diff = evaluate_schema_contract(
            src_spec, eval_tgt_spec, contract, allow_target_ddl=True
        )
        if not diff.is_compatible:
            raise SchemaContractError(diff, str(target))
        warnings = diff.warnings
        self._evolve_target_columns(cur, existing, diff, mode, contract)
        if isinstance(mode, modes.SCD2):
            proj_query = _project_scd2_query(
                raw, diff, src_spec, mode, alias='_src_raw'
            )
            rows, created = self._exec_scd2(cur, target, proj_query, mode, qp)
            return rows, created, warnings
        if isinstance(mode, modes.Merge):
            cols, proj_query = _project_query(raw, diff, alias='_src_raw')
            merged = self._exec_merge(
                cur,
                target,
                pg_sql.Identifier('_src'),
                cols,
                mode,
                raw=proj_query,
                qp=qp,
            )
            return merged, False, warnings
        write_tid = self._prep(cur, target, mode, qp)
        if write_tid is not None:
            rows = self._insert_projected(cur, write_tid, diff, raw, qp)
            return rows, False, warnings
        _, proj_raw = _project_query(raw, diff, alias='_src_raw')
        create_raw = self._contract_create_raw(cur, proj_raw, target, contract, qp)
        self._create_sql(cur, target, _ident(target), create_raw, qp)
        return max(cur.rowcount or 0, 0), True, warnings

    def _run_sql_contract(
        self,
        cur: Cursor[Any],
        normalized: str,
        target: Table,
        mode: modes.WriteMode,
        qp: dict[str, Any] | None,
        contract: SchemaContract,
    ) -> tuple[int, bool, tuple[str, ...]]:
        pg_sql = _pg_sql()
        raw = pg_sql.SQL(_lit(normalized))
        existing = self._resolve_existing_ident(cur, target)
        if isinstance(mode, modes.FailIfExists) and existing is not None:
            raise ValueError(f'Table {target} already exists')
        if existing is not None:
            return self._run_sql_existing_contract(
                cur, normalized, raw, target, mode, existing, qp, contract
            )
        if isinstance(mode, modes.SCD2):
            create_raw = self._contract_create_raw(cur, raw, target, contract, qp)
            rows, created = self._exec_scd2(cur, target, create_raw, mode, qp)
            return rows, created, ()
        if isinstance(mode, modes.Merge):
            cur.execute(
                pg_sql.SQL('SELECT * FROM ({}) AS _src WHERE false').format(raw), qp
            )
            cols = [str(d.name) for d in (cur.description or ())]
            merged = self._exec_merge(
                cur,
                target,
                pg_sql.Identifier('_src'),
                cols,
                mode,
                raw=raw,
                qp=qp,
            )
            return merged, False, ()
        self._prep(cur, target, mode, qp)
        create_raw = self._contract_create_raw(cur, raw, target, contract, qp)
        self._create_sql(cur, target, _ident(target), create_raw, qp)
        return max(cur.rowcount or 0, 0), True, ()

    def _run_df_contract(
        self,
        cur: Cursor[Any],
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        timestamp_column: str | None,
        contract: SchemaContract,
    ) -> tuple[int, int, bool, tuple[str, ...]]:
        if isinstance(mode, modes.Replace) and mode.reader_safe:
            loaded, rows_in, warnings = self._run_df_reader_safe(
                cur, df, target, mode, timestamp_column, contract
            )
            return loaded, rows_in, False, warnings
        existing = self._resolve_existing_ident(cur, target)
        if isinstance(mode, modes.FailIfExists) and existing is not None:
            raise ValueError(f'Table {target} already exists')
        if existing is not None:
            return self._run_df_existing_contract(
                cur, df, target, mode, existing, timestamp_column, contract
            )
        return self._run_df_fresh_contract(
            cur, df, target, mode, timestamp_column, contract
        )

    def _run_df_fresh_contract(
        self,
        cur: Cursor[Any],
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        timestamp_column: str | None,
        contract: SchemaContract,
    ) -> tuple[int, int, bool, tuple[str, ...]]:
        needs_match = not isinstance(mode, modes.FailIfExists) and not (
            isinstance(mode, modes.Replace) and not mode.truncate
        )
        schema_for_ts: dict[str, str] | None = {} if needs_match else None
        timed = _bk.apply_automatic_timestamps(
            self, df, target, timestamp_column, schema=schema_for_ts
        )
        prep = _serialize(timed)
        scols = [str(c) for c in prep.columns]
        if isinstance(mode, modes.Merge):
            if is_session_temp(target):
                raise ValueError(f'Session temporary table {target} does not exist')
            schema = self._schema(cur, target)
            orig_cols = [str(c) for c in df.columns]
            _bk.validate_matched_columns(
                orig_cols, list(schema), is_empty=df.empty, target_label=target
            )
            pg_sql = _pg_sql()
            stg = pg_sql.Identifier(f'_airsql_stg_{uuid4().hex[:8]}')
            loaded = self._exec_merge(cur, target, stg, scols, mode, df=prep)
            return loaded, len(prep), False, ()
        _ = self._prep(cur, target, mode)
        tid = _ident(target)
        self._create_df(
            cur, prep, target, tid, type_overrides=contract.type_overrides or None
        )
        write_tid = self._created_target_ident(cur, target, tid)
        loaded = _copy_df(cur, prep, write_tid, scols)
        if (
            len(prep) > 0
            and loaded == 0
            and isinstance(mode, (modes.Replace, modes.DeleteInsert))
        ):
            raise ValueError(
                f'Refusing to commit {type(mode).__name__}: '
                f'0 of {len(prep)} source rows loaded into {target}'
            )
        return loaded, len(prep), True, ()

    def _run_df_existing_contract(
        self,
        cur: Cursor[Any],
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        existing: Identifier,
        timestamp_column: str | None,
        contract: SchemaContract,
    ) -> tuple[int, int, bool, tuple[str, ...]]:
        tgt_spec = self._schema_spec(cur, target)
        orig_cols = [str(c) for c in df.columns]
        if not tgt_spec.columns:
            loaded, rows_in, created = self._run_df(
                cur,
                df,
                target,
                mode,
                orig_cols=orig_cols,
                timestamp_column=timestamp_column,
            )
            return loaded, rows_in, created, ()
        tgt_schema = {col.name: col.raw_type for col in tgt_spec.columns}
        _bk.validate_matched_columns(
            orig_cols,
            list(tgt_schema),
            is_empty=df.empty,
            target_label=target,
        )
        timed = _bk.apply_automatic_timestamps(
            self, df, target, timestamp_column, schema=tgt_schema
        )
        src_spec = schema_from_dataframe(
            timed,
            dialect='postgres',
            type_overrides=contract.type_overrides or None,
        )
        prep = _serialize(timed)
        diff = evaluate_schema_contract(
            src_spec, tgt_spec, contract, allow_target_ddl=True
        )
        if not diff.is_compatible:
            raise SchemaContractError(diff, str(target))
        self._evolve_target_columns(cur, existing, diff, mode, contract)
        cols = [*diff.matched_columns, *(c.name for c in diff.columns_to_add)]
        if isinstance(mode, modes.Merge):
            stg = _pg_sql().Identifier(f'_airsql_stg_{uuid4().hex[:8]}')
            loaded = self._exec_merge(cur, target, stg, cols, mode, df=prep)
            return loaded, len(prep), False, diff.warnings
        write_tid = self._prep(cur, target, mode)
        created = write_tid is None
        if write_tid is None:
            tid = _ident(target)
            create_df = prep[cols] if cols else prep
            self._create_df(
                cur,
                create_df,
                target,
                tid,
                type_overrides=contract.type_overrides or None,
            )
            write_tid = self._created_target_ident(cur, target, tid)
            copy_cols = cols or [str(c) for c in create_df.columns]
        else:
            copy_cols = cols
        loaded = _copy_df(cur, prep, write_tid, copy_cols)
        if (
            len(prep) > 0
            and loaded == 0
            and isinstance(mode, (modes.Replace, modes.DeleteInsert))
        ):
            raise ValueError(
                f'Refusing to commit {type(mode).__name__}: '
                f'0 of {len(prep)} source rows loaded into {target}'
            )
        return loaded, len(prep), created, diff.warnings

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
            if mode.reader_safe:
                raise ValueError('reader_safe replace does not prepare target DDL')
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
        if isinstance(mode, (modes.Merge, modes.ExecuteDDL, modes.SCD2)):
            raise TypeError(f'{type(mode).__name__} cannot be prepared')
        assert_never(mode)

    def _run_sql_reader_safe(
        self,
        cur: Cursor[Any],
        normalized: str,
        target: Table,
        mode: modes.Replace,
        qp: dict[str, Any] | None,
        contract: SchemaContract | None,
    ) -> int:
        existing = self._resolve_existing_ident(cur, target)
        if existing is None:
            raise ValueError(f'Table {target} does not exist')
        _acquire_snapshot_lock(cur, target, mode)
        raw = _pg_sql().SQL(_lit(normalized))
        if contract is not None:
            tgt_spec = self._schema_spec(cur, target)
            src_spec = self._probe_sql_schema(cur, raw, qp)
            diff = evaluate_schema_contract(
                src_spec, tgt_spec, contract, allow_target_ddl=False
            )
            if not diff.is_compatible or diff.columns_to_add:
                raise SchemaContractError(diff, str(target))
            cols, _ = _projection_exprs(diff)
            if not cols:
                raise ValueError(f'No source columns match target table {target}')
            snap = _snapshot_table(cur, existing, cols)
            staged = self._insert_projected(cur, snap, diff, raw, qp)
        else:
            schema = self._schema(cur, target)
            cur.execute(
                _pg_sql().SQL('SELECT * FROM ({}) AS _src WHERE false').format(raw),
                qp,
            )
            src_cols = [str(d.name) for d in (cur.description or ())]
            cols = (
                _bk.validate_matched_columns(
                    src_cols, list(schema), target_label=target
                )
                if src_cols
                else []
            )
            if not cols:
                raise ValueError(f'No source columns match target table {target}')
            snap = _snapshot_table(cur, existing, cols)
            pg_sql = _pg_sql()
            cur.execute(
                pg_sql.SQL('INSERT INTO {} ({}) SELECT {} FROM ({}) AS _src').format(
                    snap, _jc('{c}', cols), _jc('{c}', cols), raw
                ),
                qp,
            )
            staged = max(cur.rowcount or 0, 0)
        return _snapshot_swap(
            cur, existing, snap, cols, staged, allow_empty=mode.allow_empty_snapshot
        )

    def _run_df_reader_safe(
        self,
        cur: Cursor[Any],
        df: pd.DataFrame,
        target: Table,
        mode: modes.Replace,
        timestamp_column: str | None,
        contract: SchemaContract | None,
    ) -> tuple[int, int, tuple[str, ...]]:
        existing = self._resolve_existing_ident(cur, target)
        if existing is None:
            raise ValueError(f'Table {target} does not exist')
        _acquire_snapshot_lock(cur, target, mode)
        warnings: tuple[str, ...] = ()
        if contract is not None:
            tgt_spec = self._schema_spec(cur, target)
            tgt_schema = {col.name: col.raw_type for col in tgt_spec.columns}
            timed = _bk.apply_automatic_timestamps(
                self, df, target, timestamp_column, schema=tgt_schema
            )
            src_spec = schema_from_dataframe(
                timed,
                dialect='postgres',
                type_overrides=contract.type_overrides or None,
            )
            diff = evaluate_schema_contract(
                src_spec, tgt_spec, contract, allow_target_ddl=False
            )
            if not diff.is_compatible or diff.columns_to_add:
                raise SchemaContractError(diff, str(target))
            cols = list(diff.matched_columns)
            warnings = diff.warnings
            prep = _serialize(timed)
        else:
            schema = self._schema(cur, target)
            timed = _bk.apply_automatic_timestamps(
                self, df, target, timestamp_column, schema=schema
            )
            prep = _serialize(timed)
            scols = [str(c) for c in prep.columns]
            cols = _bk.validate_matched_columns(
                scols, list(schema), is_empty=prep.empty, target_label=target
            )
        if not cols:
            raise ValueError(f'No source columns match target table {target}')
        snap = _snapshot_table(cur, existing, cols)
        staged = _copy_df(cur, prep, snap, cols)
        inserted = _snapshot_swap(
            cur, existing, snap, cols, staged, allow_empty=mode.allow_empty_snapshot
        )
        return inserted, len(prep), warnings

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
        if isinstance(mode, modes.SCD2):
            return self._exec_scd2(cur, target, raw, mode, qp)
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
        if isinstance(mode, modes.Replace) and mode.reader_safe:
            loaded, rows_in, _ = self._run_df_reader_safe(
                cur, df, target, mode, timestamp_column, None
            )
            return loaded, rows_in, False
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
        raw: Composable,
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
        *,
        type_overrides: Mapping[str, str] | None = None,
    ) -> None:
        pg_sql = _pg_sql()
        defs = []
        for c in df.columns:
            name = str(c)
            override = (type_overrides or {}).get(name)
            pg_t = (
                override.strip() if override and override.strip() else _pg_type(df[c])
            )
            defs.append(_cdef(name, pg_t))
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

    def _exec_scd2(
        self,
        cur: Cursor[Any],
        target: Table,
        raw: Composable,
        mode: modes.SCD2,
        qp: dict[str, Any] | None,
    ) -> tuple[int, bool]:
        pg_sql = _pg_sql()
        tag = uuid4().hex[:8]
        raw_name = f'_airsql_scd2_raw_{tag}'
        raw_ident = pg_sql.Identifier(raw_name)
        stg_ident = pg_sql.Identifier(f'_airsql_scd2_stg_{tag}')
        act_ident = pg_sql.Identifier(f'_airsql_scd2_act_{tag}')

        cur.execute(
            pg_sql.SQL(
                'CREATE TEMP TABLE {raw} ON COMMIT DROP AS '
                'SELECT * FROM ({src}) AS _airsql_src'
            ).format(raw=raw_ident, src=raw),
            qp,
        )
        source_cols, raw_col_types = _probe_scd2_raw_meta(cur, raw_ident, raw_name)
        existing = self._resolve_existing_ident(cur, target)
        target_cols = list(self._schema(cur, target)) if existing is not None else None
        target_ident = existing if existing is not None else _ident(target)

        plan = resolve_scd2_columns(mode, source_cols, target_cols)
        stmts = build_postgres_scd2_statements(
            plan,
            target_ident,
            raw_ident,
            stg_ident,
            act_ident,
            source_sql=raw,
            raw_col_types=raw_col_types,
        )
        _validate_scd2_source(cur, stmts, plan)
        cur.execute(stmts.create_stage)

        if existing is not None:
            return _run_scd2_incremental(cur, target, stmts), False

        defs = pg_sql.SQL(', ').join(
            _cdef(name, pg_t) for name, pg_t in stmts.create_target_col_defs
        )
        self._create_tbl(cur, _ident(target), defs, target)
        write_tid = self._created_target_ident(cur, target, _ident(target))
        if write_tid != target_ident:
            stmts = build_postgres_scd2_statements(
                plan,
                write_tid,
                raw_ident,
                stg_ident,
                act_ident,
                source_sql=raw,
                raw_col_types=raw_col_types,
            )
        if stmts.initial_insert is None:
            raise SCD2ValidationError('SCD2 initial load statement was not generated')
        cur.execute(stmts.initial_insert)
        return max(cur.rowcount or 0, 0), True

    def _exec_merge(
        self,
        cur: Cursor[Any],
        target: Table,
        sid: Identifier,
        scols: list[str],
        mode: modes.Merge,
        *,
        raw: Composable | None = None,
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

    def _schema_spec(self, cur: Cursor[Any], target: Table) -> SchemaSpec:
        schema_name, table_name = target.effective_postgres_name()
        query = (
            'SELECT a.attname, format_type(a.atttypid, a.atttypmod), '
            "NOT a.attnotnull, (a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> ''), "
            'pg_get_expr(d.adbin, d.adrelid) '
            'FROM pg_attribute a '
            'JOIN pg_class c ON c.oid = a.attrelid '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            'LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid '
            'AND d.adnum = a.attnum '
            'WHERE c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped AND '
        )
        if schema_name is None:
            cur.execute(
                query + 'n.oid = pg_my_temp_schema() ORDER BY a.attnum', (table_name,)
            )
        else:
            cur.execute(
                query + 'n.nspname = %s ORDER BY a.attnum',
                (table_name, schema_name),
            )
        rows = cur.fetchall()
        if not rows:
            return SchemaSpec(columns=(), dialect='postgres')
        return schema_from_postgres_columns(rows)

    def _probe_type_names(
        self,
        cur: Cursor[Any],
        desc: Sequence[Any],
        meta: Sequence[tuple[int | None, int | None, int, int]],
    ) -> list[str]:
        fallback = [getattr(col, 'type_display', None) or 'unknown' for col in desc]
        oids = [m[0] for m in meta]
        mods = [m[1] for m in meta]
        if not oids or any(oid is None for oid in oids):
            return fallback
        cur.execute(
            'SELECT format_type(t.oid, t.typmod) '
            'FROM unnest(%s::oid[], %s::int4[]) WITH ORDINALITY AS t(oid, typmod, ord) '
            'ORDER BY t.ord',
            (oids, mods),
        )
        rows = cur.fetchall()
        if len(rows) != len(desc):
            return fallback
        return [str(row[0]) for row in rows]

    def _probe_nullability(
        self,
        cur: Cursor[Any],
        meta: Sequence[tuple[int | None, int | None, int, int]],
    ) -> list[bool | None]:
        pairs = [(m[2], m[3]) for m in meta if m[2] and m[3]]
        if not pairs:
            return [None for _ in meta]
        cur.execute(
            'SELECT t.relid, t.attnum, NOT a.attnotnull '
            'FROM unnest(%s::oid[], %s::int4[]) AS t(relid, attnum) '
            'JOIN pg_attribute a '
            'ON a.attrelid = t.relid AND a.attnum = t.attnum',
            ([p[0] for p in pairs], [p[1] for p in pairs]),
        )
        found = {(int(row[0]), int(row[1])): bool(row[2]) for row in cur.fetchall()}
        return [
            found.get((int(m[2]), int(m[3]))) if m[2] and m[3] else None for m in meta
        ]

    def _probe_sql_schema(
        self,
        cur: Cursor[Any],
        raw: Composable,
        qp: dict[str, Any] | None,
    ) -> SchemaSpec:
        pg_sql = _pg_sql()
        cur.execute(
            pg_sql.SQL('SELECT * FROM ({}) AS _src WHERE false').format(raw), qp
        )
        desc = list(cur.description or ())
        if not desc:
            return SchemaSpec(columns=(), dialect='postgres')
        meta = _probe_catalog_meta(cur, len(desc))
        names = [str(col.name) for col in desc]
        raw_types = self._probe_type_names(cur, desc, meta)
        nullables = self._probe_nullability(cur, meta)
        columns: list[ColumnSpec] = []
        for i, name in enumerate(names):
            raw_type = raw_types[i]
            canonical, precision, scale, max_length, element_type = parse_postgres_type(
                raw_type
            )
            columns.append(
                ColumnSpec(
                    name=name,
                    raw_type=raw_type,
                    canonical_type=canonical,
                    nullable=nullables[i],
                    has_default=False,
                    default_expression=None,
                    precision=precision,
                    scale=scale,
                    max_length=max_length,
                    element_type=element_type,
                    ordinal=i,
                )
            )
        return SchemaSpec(columns=tuple(columns), dialect='postgres')


__all__ = ['PostgresBackend', 'is_session_temp']
