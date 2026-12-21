"""Optional Trino execution backend powered by airflow-providers-trino."""

from __future__ import annotations

import inspect
import math
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, overload

from airsql import modes
from airsql._dataframe import (
    DataFrameType,
    polars_from_rows,
    require_polars,
    supports_hook_get_df_polars,
    validate_df_type,
)
from airsql._extras import optional_exception_types, require_attr, require_module

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Mapping, Sequence

    import pandas as pd

    from airsql.modes import WriteMode
    from airsql.table import Table

__all__ = [
    'TRINO_SUPPORTED_WRITE_MODE_KINDS',
    'TRINO_UNSUPPORTED_WRITE_MODE_KINDS',
    'TrinoBackend',
    'format_trino_table_ref',
    'quote_trino_identifier',
    'validate_trino_write_mode',
]

TRINO_SUPPORTED_WRITE_MODE_KINDS: frozenset[str] = frozenset({
    'append',
    'replace',
    'replace_truncate',
    'fail_if_exists',
    'delete_insert',
    'execute_ddl',
})
TRINO_UNSUPPORTED_WRITE_MODE_KINDS: frozenset[str] = frozenset({
    'reader_safe_replace',
    'merge',
    'partition_swap',
    'scd2',
})

_MIN_PRINTABLE_ASCII = 0x20
_ASCII_DEL = 0x7F
_ALLOWED_WHERE_CONTROL_CHARS = frozenset({'\t', '\n', '\r'})
_MAX_TABLE_PARTS = 3
_TWO_TABLE_PARTS = 2
_DF_INSERT_BATCH_SIZE = 1000


def validate_trino_write_mode(mode: WriteMode) -> str:
    """Validate an AirSQL write mode for TrinoBackend and return its mode kind."""
    match mode:
        case modes.Append():
            return 'append'
        case modes.Replace(reader_safe=True):
            raise ValueError(
                "Write mode 'reader_safe_replace' is not supported by TrinoBackend "
                '(atomic reader-safe table swap is not implemented for Trino)'
            )
        case modes.Replace(truncate=True):
            return 'replace_truncate'
        case modes.Replace(truncate=False):
            return 'replace'
        case modes.FailIfExists():
            return 'fail_if_exists'
        case modes.DeleteInsert():
            return 'delete_insert'
        case modes.ExecuteDDL():
            return 'execute_ddl'
        case modes.Merge():
            raise ValueError("Write mode 'merge' is not supported by TrinoBackend")
        case modes.SCD2():
            raise ValueError(
                "Write mode 'scd2' is not supported by TrinoBackend; "
                'declarative SCD Type 2 materialization requires native '
                'transactional warehouse execution on PostgresBackend or BigQueryBackend'
            )
        case _:
            raise ValueError(f'Unsupported write mode for TrinoBackend: {mode!r}')


def quote_trino_identifier(ident: str) -> str:
    """Validate and double-quote a single Trino SQL identifier."""
    if not ident or not ident.strip():
        raise ValueError('Trino identifier must not be empty')
    if '\x00' in ident or any(
        ord(ch) < _MIN_PRINTABLE_ASCII or ord(ch) == _ASCII_DEL for ch in ident
    ):
        raise ValueError(
            f'Control characters are not allowed in Trino identifier: {ident!r}'
        )
    escaped = ident.replace('"', '""')
    return f'"{escaped}"'


def _split_trino_table_parts(
    target: Table,
    *,
    default_catalog: str | None = None,
    default_schema: str | None = None,
) -> tuple[str | None, str | None, str]:
    raw_name = target.table_name
    if not raw_name or not raw_name.strip():
        raise ValueError(f'Invalid Trino table name: {raw_name!r}')
    parts = raw_name.split('.')
    if len(parts) > _MAX_TABLE_PARTS or any(not p or not p.strip() for p in parts):
        raise ValueError(f'Invalid Trino table name: {raw_name!r}')
    if len(parts) == _MAX_TABLE_PARTS:
        return parts[0], parts[1], parts[2]
    if len(parts) == _TWO_TABLE_PARTS:
        return default_catalog, parts[0], parts[1]
    return default_catalog, default_schema, parts[0]


def format_trino_table_ref(
    target: Table,
    *,
    default_catalog: str | None = None,
    default_schema: str | None = None,
) -> str:
    """Format a Table into a quoted Trino catalog.schema.table reference."""
    catalog, schema, table = _split_trino_table_parts(
        target,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )
    quoted_parts = [
        quote_trino_identifier(part)
        for part in (catalog, schema, table)
        if part is not None
    ]
    return '.'.join(quoted_parts)


def _scan_quoted(sql: str, idx: int, quote: str) -> tuple[int, bool]:
    n = len(sql)
    idx += 1
    while idx < n:
        if sql[idx] == quote:
            if idx + 1 < n and sql[idx + 1] == quote:
                idx += 2
                continue
            return idx + 1, True
        idx += 1
    return n, False


def _skip_quoted(sql: str, idx: int, quote: str) -> int:
    nxt, _ = _scan_quoted(sql, idx, quote)
    return nxt


def _skip_block_comment(sql: str, idx: int) -> int:
    n, depth = len(sql), 1
    idx += 2
    while idx < n and depth > 0:
        if sql[idx : idx + 2] == '/*':
            depth += 1
            idx += 2
        elif sql[idx : idx + 2] == '*/':
            depth -= 1
            idx += 2
        else:
            idx += 1
    return idx


def _skip_trivia(sql: str, idx: int) -> int | None:
    if sql[idx].isspace():
        return idx + 1
    if sql[idx : idx + 2] == '--':
        nl = sql.find('\n', idx + 2)
        return len(sql) if nl == -1 else nl + 1
    if sql[idx : idx + 2] == '/*':
        return _skip_block_comment(sql, idx)
    return None


def _validate_single_statement(sql: str) -> str:
    """Strip trailing semicolon and reject empty or multi-statement SQL."""
    idx, n, semi_pos, last_code_end = 0, len(sql), -1, 0
    while idx < n:
        nxt = _skip_trivia(sql, idx)
        if nxt is not None:
            idx = nxt
            continue
        if semi_pos != -1:
            raise ValueError('Multi-statement SQL is not allowed')
        if sql[idx] == ';':
            semi_pos = idx
            idx += 1
            continue
        if sql[idx] in {"'", '"'}:
            idx = _skip_quoted(sql, idx, sql[idx])
        else:
            idx += 1
        last_code_end = idx
    stripped = sql[:last_code_end].strip()
    if not stripped:
        raise ValueError('SQL statement must not be empty')
    return stripped


def _update_paren_depth(ch: str, depth: int) -> int:
    if ch == '(':
        return depth + 1
    if ch == ')':
        if depth <= 0:
            raise ValueError('Unbalanced parentheses in DeleteInsert.where')
        return depth - 1
    return depth


def _validate_where_syntax(where: str) -> None:
    idx, n, depth, has_code = 0, len(where), 0, False
    while idx < n:
        nxt = _skip_trivia(where, idx)
        if nxt is not None:
            idx = nxt
            continue
        ch = where[idx]
        if ch == ';':
            raise ValueError('Semicolons are not allowed in DeleteInsert.where')
        if ch in {"'", '"'}:
            idx, closed = _scan_quoted(where, idx, ch)
            if not closed:
                raise ValueError('Unclosed quote in DeleteInsert.where')
        else:
            depth = _update_paren_depth(ch, depth)
            idx += 1
        has_code = True
    if depth != 0:
        raise ValueError('Unbalanced parentheses in DeleteInsert.where')
    if not has_code:
        raise ValueError('DeleteInsert.where must not be empty')


def _validate_where_predicate(where: str) -> str:
    stripped = where.strip()
    if not stripped:
        raise ValueError('DeleteInsert.where must not be empty')
    if any(
        (ord(ch) < _MIN_PRINTABLE_ASCII and ch not in _ALLOWED_WHERE_CONTROL_CHARS)
        or ord(ch) == _ASCII_DEL
        for ch in where
    ):
        raise ValueError('Control characters are not allowed in DeleteInsert.where')
    _validate_where_syntax(stripped)
    return stripped


def _col_name(desc_item: object) -> str:
    name = getattr(desc_item, 'name', None)
    if isinstance(name, str):
        return name
    if isinstance(desc_item, (tuple, list)) and desc_item:
        return str(desc_item[0])
    return str(desc_item)


def _exec_cursor(
    cur: Any,  # noqa: ANN401
    sql: str,
    params: Mapping[str, Any] | None = None,
) -> None:
    if params:
        cur.execute(sql, list(params.values()))
    else:
        cur.execute(sql)


def _extract_rowcount(cur: Any) -> int:  # noqa: ANN401
    rc = getattr(cur, 'rowcount', None)
    if isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0:
        return rc
    return 0


def _is_missing_table_error(exc: BaseException) -> bool:
    error_name = str(getattr(exc, 'error_name', '') or '').upper()
    if error_name in {'TABLE_NOT_FOUND', 'SCHEMA_NOT_FOUND', 'CATALOG_NOT_FOUND'}:
        return True
    msg = str(exc).lower()
    return (
        'does not exist' in msg
        or 'table_not_found' in msg
        or 'schema_not_found' in msg
        or 'catalog_not_found' in msg
    )


def _pd_to_trino_type(series: pd.Series) -> str:
    pd = require_module('pandas', extra='dataframe', feature='TrinoBackend')
    dt = series.dtype
    if pd.api.types.is_bool_dtype(dt):
        return 'BOOLEAN'
    if pd.api.types.is_integer_dtype(dt):
        return 'BIGINT'
    if pd.api.types.is_float_dtype(dt):
        return 'DOUBLE'
    if pd.api.types.is_datetime64_any_dtype(dt):
        if getattr(dt, 'tz', None) is not None:
            return 'TIMESTAMP(6) WITH TIME ZONE'
        return 'TIMESTAMP(6)'
    return 'VARCHAR'


def _normalize_cell(value: object, *, is_na: Callable[[object], object]) -> object:
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if bool(is_na(value)):
        return None
    return value


def _notify_created(cb: Callable[[], None] | None) -> None:
    if cb is not None:
        cb()


class TrinoBackend:
    """Optional Trino execution backend using airflow-providers-trino lazily."""

    dialect: Literal['postgres', 'bigquery', 'trino', 'duckdb'] = 'trino'

    def __init__(
        self,
        conn_id: str,
        *,
        catalog: str | None = None,
        schema: str | None = None,
    ) -> None:
        self.conn_id = conn_id
        self.catalog = catalog
        self.schema = schema

    def _get_hook(self) -> Any:  # noqa: ANN401
        hook_cls = require_attr(
            'airflow.providers.trino.hooks.trino',
            'TrinoHook',
            extra='trino',
            package='apache-airflow-providers-trino',
            feature='TrinoBackend',
        )
        hook_kwargs: dict[str, Any] = {'trino_conn_id': self.conn_id}
        if self.catalog is not None:
            hook_kwargs['catalog'] = self.catalog
        if self.schema is not None:
            hook_kwargs['schema'] = self.schema
        try:
            sig = inspect.signature(hook_cls)
        except (TypeError, ValueError):
            return hook_cls(**hook_kwargs)
        accepts_kwargs = any(
            param.kind == inspect.Parameter.VAR_KEYWORD
            for param in sig.parameters.values()
        )
        if not accepts_kwargs:
            hook_kwargs = {
                key: val for key, val in hook_kwargs.items() if key in sig.parameters
            }
        return hook_cls(**hook_kwargs)

    @contextmanager
    def _cursor(self) -> Generator[Any]:
        conn = self._get_hook().get_conn()
        cur = conn.cursor()
        try:
            yield cur
        finally:
            close_cur = getattr(cur, 'close', None)
            if callable(close_cur):
                close_cur()
            close_conn = getattr(conn, 'close', None)
            if callable(close_conn):
                close_conn()

    def _execute_statement(
        self,
        sql: str,
        params: Mapping[str, Any] | None = None,
    ) -> int:
        with self._cursor() as cur:
            _exec_cursor(cur, sql, params)
            return _extract_rowcount(cur)

    def read_records(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        as_dict: bool = True,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        """Execute a single SQL query and return rows as dicts or tuples."""
        stmt = _validate_single_statement(sql)
        with self._cursor() as cur:
            _exec_cursor(cur, stmt, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return []
            rows = cur.fetchall()
            if not as_dict:
                return [tuple(row) for row in rows]
            cols = [_col_name(item) for item in desc]
            return [dict(zip(cols, row, strict=True)) for row in rows]

    def read_scalar(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
    ) -> object:
        """Execute a single SQL query and return the first column of the first row."""
        stmt = _validate_single_statement(sql)
        with self._cursor() as cur:
            _exec_cursor(cur, stmt, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return None
            row = cur.fetchone()
            return row[0] if row else None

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
        """Execute a single SQL query and return results as a DataFrame."""
        validated = validate_df_type(df_type)
        if validated == 'polars':
            return self._read_polars_dataframe(sql, params=params)
        pd = require_module(
            'pandas', extra='dataframe', feature='TrinoBackend.read_dataframe'
        )
        stmt = _validate_single_statement(sql)
        with self._cursor() as cur:
            _exec_cursor(cur, stmt, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return pd.DataFrame()
            cols = [_col_name(item) for item in desc]
            rows = cur.fetchall()
        return pd.DataFrame(rows, columns=cols)

    def _read_polars_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
    ) -> Any:  # noqa: ANN401
        pl = require_polars(feature='TrinoBackend.read_dataframe')
        stmt = _validate_single_statement(sql)
        hook = self._get_hook()
        if supports_hook_get_df_polars(hook):
            return hook.get_df(
                stmt,
                parameters=list(params.values()) if params else None,
                df_type='polars',
            )
        with self._cursor() as cur:
            _exec_cursor(cur, stmt, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return pl.DataFrame()
            cols = [_col_name(item) for item in desc]
            rows = cur.fetchall()
        return polars_from_rows(rows, cols, feature='TrinoBackend.read_dataframe')

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
    ) -> modes.OperationSummary:
        """Execute a single DDL statement or validate without running on dry_run."""
        stmt = _validate_single_statement(sql)
        t0 = time.monotonic()
        rows = 0
        if not dry_run:
            rows = self._execute_statement(stmt, params)
        return modes.OperationSummary(
            operation_type='ddl',
            rows_extracted=rows,
            rows_loaded=rows,
            duration_seconds=time.monotonic() - t0,
            format_used='sql',
            dry_run=dry_run,
        )

    def execute_sql_to_table(
        self,
        sql: str,
        target: Table,
        mode: WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: Mapping[str, Any] | None = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> modes.OperationSummary:
        """Materialize a SQL query into a Trino table using the requested WriteMode."""
        _ = timestamp_column
        t0 = time.monotonic()
        mode_kind = validate_trino_write_mode(mode)
        validated_where = (
            _validate_where_predicate(mode.where)
            if isinstance(mode, modes.DeleteInsert)
            else None
        )
        ref = format_trino_table_ref(
            target, default_catalog=self.catalog, default_schema=self.schema
        )
        stmt = _validate_single_statement(sql)

        if mode_kind == 'execute_ddl':
            return self.execute_ddl(stmt, dry_run=dry_run, params=params)
        if dry_run:
            self._execute_statement(f'EXPLAIN (TYPE VALIDATE) {stmt}', params)
            return modes.OperationSummary(
                operation_type=mode_kind,
                duration_seconds=time.monotonic() - t0,
                format_used='sql',
                dry_run=True,
            )

        rows = self._run_sql_write(
            mode_kind=mode_kind,
            validated_where=validated_where,
            ref=ref,
            stmt=stmt,
            target=target,
            params=params,
            on_table_created=on_table_created,
        )
        return modes.OperationSummary(
            operation_type=mode_kind,
            rows_extracted=rows,
            rows_loaded=rows,
            duration_seconds=time.monotonic() - t0,
            format_used='sql',
            dry_run=False,
        )

    def _run_sql_write(
        self,
        *,
        mode_kind: str,
        validated_where: str | None = None,
        ref: str,
        stmt: str,
        target: Table,
        params: Mapping[str, Any] | None,
        on_table_created: Callable[[], None] | None,
    ) -> int:
        if mode_kind == 'replace':
            self._execute_statement(f'DROP TABLE IF EXISTS {ref}')
            rows = self._execute_statement(f'CREATE TABLE {ref} AS {stmt}', params)
            _notify_created(on_table_created)
            return rows

        exists = self.table_exists(target)
        if mode_kind == 'fail_if_exists' and exists:
            raise ValueError(f'Table {ref} already exists')
        if not exists:
            rows = self._execute_statement(f'CREATE TABLE {ref} AS {stmt}', params)
            _notify_created(on_table_created)
            return rows

        if mode_kind == 'replace_truncate':
            self._execute_statement(f'TRUNCATE TABLE {ref}')
        elif mode_kind == 'delete_insert':
            if not validated_where:
                raise ValueError('DeleteInsert.where must not be empty')
            self._execute_statement(
                f'DELETE FROM {ref} WHERE {validated_where}'  # noqa: S608
            )
        return self._execute_statement(f'INSERT INTO {ref} {stmt}', params)

    def write_dataframe(
        self,
        df: pd.DataFrame,
        target: Table,
        mode: WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> modes.OperationSummary:
        """Write a pandas DataFrame into a Trino table via parameterized INSERT."""
        _ = timestamp_column
        t0 = time.monotonic()
        mode_kind = validate_trino_write_mode(mode)
        if mode_kind == 'execute_ddl':
            raise ValueError(
                "Write mode 'execute_ddl' is not valid for write_dataframe"
            )
        validated_where = (
            _validate_where_predicate(mode.where)
            if isinstance(mode, modes.DeleteInsert)
            else None
        )
        ref = format_trino_table_ref(
            target, default_catalog=self.catalog, default_schema=self.schema
        )
        pd = require_module(
            'pandas', extra='dataframe', feature='TrinoBackend.write_dataframe'
        )

        row_count = len(df)
        if dry_run:
            return modes.OperationSummary(
                operation_type=mode_kind,
                rows_extracted=row_count,
                rows_loaded=0,
                duration_seconds=time.monotonic() - t0,
                format_used='dataframe',
                dry_run=True,
            )

        self._prepare_df_target(
            df=df,
            target=target,
            ref=ref,
            mode_kind=mode_kind,
            validated_where=validated_where,
            on_table_created=on_table_created,
        )
        if row_count > 0:
            self._insert_dataframe_rows(df=df, ref=ref, is_na=pd.isna)

        return modes.OperationSummary(
            operation_type=mode_kind,
            rows_extracted=row_count,
            rows_loaded=row_count,
            duration_seconds=time.monotonic() - t0,
            format_used='dataframe',
            dry_run=False,
        )

    def _prepare_df_target(
        self,
        *,
        df: pd.DataFrame,
        target: Table,
        ref: str,
        mode_kind: str,
        validated_where: str | None = None,
        on_table_created: Callable[[], None] | None,
    ) -> None:
        if mode_kind == 'replace':
            self._execute_statement(f'DROP TABLE IF EXISTS {ref}')
            exists = False
        else:
            exists = self.table_exists(target)

        if mode_kind == 'fail_if_exists' and exists:
            raise ValueError(f'Table {ref} already exists')

        if not exists:
            if len(df.columns) == 0:
                raise ValueError(
                    'Cannot create Trino table from a DataFrame with no columns'
                )
            col_defs = ', '.join(
                f'{quote_trino_identifier(str(col))} {_pd_to_trino_type(df[col])}'
                for col in df.columns
            )
            self._execute_statement(f'CREATE TABLE {ref} ({col_defs})')
            _notify_created(on_table_created)
            return

        if mode_kind == 'replace_truncate':
            self._execute_statement(f'TRUNCATE TABLE {ref}')
        elif mode_kind == 'delete_insert':
            if not validated_where:
                raise ValueError('DeleteInsert.where must not be empty')
            self._execute_statement(
                f'DELETE FROM {ref} WHERE {validated_where}'  # noqa: S608
            )

    def _insert_dataframe_rows(
        self,
        *,
        df: pd.DataFrame,
        ref: str,
        is_na: Callable[[object], object],
    ) -> None:
        cols_sql = ', '.join(quote_trino_identifier(str(col)) for col in df.columns)
        placeholders = ', '.join('?' for _ in df.columns)
        insert_sql = f'INSERT INTO {ref} ({cols_sql}) VALUES ({placeholders})'  # noqa: S608
        rows = [
            tuple(_normalize_cell(val, is_na=is_na) for val in row)
            for row in df.itertuples(index=False, name=None)
        ]
        with self._cursor() as cur:
            for offset in range(0, len(rows), _DF_INSERT_BATCH_SIZE):
                batch: Sequence[tuple[object, ...]] = rows[
                    offset : offset + _DF_INSERT_BATCH_SIZE
                ]
                cur.executemany(insert_sql, batch)

    def drop_table(self, target: Table) -> None:
        """Drop a Trino table if it exists."""
        ref = format_trino_table_ref(
            target, default_catalog=self.catalog, default_schema=self.schema
        )
        self._execute_statement(f'DROP TABLE IF EXISTS {ref}')

    def table_exists(self, table: Table) -> bool:
        """Return True if the target Trino table exists."""
        catalog, schema, table_name = _split_trino_table_parts(
            table, default_catalog=self.catalog, default_schema=self.schema
        )
        trino_excs = optional_exception_types(
            ('trino.exceptions', 'TrinoUserError'),
            ('trino.exceptions', 'TrinoQueryError'),
        )
        caught = (*trino_excs, RuntimeError, LookupError, ValueError)
        try:
            with self._cursor() as cur:
                if schema is not None:
                    info_ref = (
                        f'{quote_trino_identifier(catalog)}."information_schema"."tables"'
                        if catalog is not None
                        else '"information_schema"."tables"'
                    )
                    cur.execute(
                        f'SELECT 1 FROM {info_ref} '  # noqa: S608
                        'WHERE table_schema = ? AND table_name = ? LIMIT 1',
                        [schema, table_name],
                    )
                    return cur.fetchone() is not None
                ref = format_trino_table_ref(
                    table, default_catalog=self.catalog, default_schema=self.schema
                )
                cur.execute(f'SELECT 1 FROM {ref} WHERE 1 = 0')  # noqa: S608
                return True
        except caught as exc:
            if _is_missing_table_error(exc):
                return False
            raise

    def get_table_schema(self, target: Table) -> dict[str, str]:
        """Return an ordered mapping of column name to Trino type for target."""
        ref = format_trino_table_ref(
            target, default_catalog=self.catalog, default_schema=self.schema
        )
        with self._cursor() as cur:
            cur.execute(f'DESCRIBE {ref}')
            rows = cur.fetchall()
        return {str(row[0]): str(row[1]) for row in rows if len(row) >= 2}  # noqa: PLR2004
