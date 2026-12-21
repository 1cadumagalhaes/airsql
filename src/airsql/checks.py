"""Reusable data quality rules and file-check exports for AirSQL (#49, #71).

This module performs zero eager imports of ``datafusion``, ``pyarrow``, or
``pandas`` and never calls ``BaseHook.get_connection`` during dialect resolution.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from zoneinfo import ZoneInfo

from airsql._file_checks import (
    DATAFUSION_OS_HEADROOM_MAX_MIB,
    DATAFUSION_OS_HEADROOM_MIN_MIB,
    DEFAULT_DATAFUSION_MAX_SPILL_MB,
    DEFAULT_DATAFUSION_MEMORY_LIMIT_MB,
    DEFAULT_DATAFUSION_THREADS,
    DEFAULT_SPILL_POLL_INTERVAL_SECONDS,
    BulkMaterializationError,
    FileCheckExecutionStats,
    FileCheckPolicy,
    FileCheckSource,
    SpillCapExceeded,
    SpillCapExceededError,
    SpillDirectoryGuard,
    detect_available_os_memory_mb,
    measure_directory_usage,
    validate_approved_path,
    validate_datafusion_os_headroom,
)
from airsql.table import Table

__all__ = [
    'DATAFUSION_OS_HEADROOM_MAX_MIB',
    'DATAFUSION_OS_HEADROOM_MIN_MIB',
    'DEFAULT_DATAFUSION_MAX_SPILL_MB',
    'DEFAULT_DATAFUSION_MEMORY_LIMIT_MB',
    'DEFAULT_DATAFUSION_THREADS',
    'DEFAULT_SPILL_POLL_INTERVAL_SECONDS',
    'BulkMaterializationError',
    'CheckDialect',
    'FileCheckExecutionStats',
    'FileCheckPolicy',
    'FileCheckSource',
    'FreshnessRule',
    'NotNullRule',
    'QualityRule',
    'SpillCapExceeded',
    'SpillCapExceededError',
    'SpillDirectoryGuard',
    'UniqueRule',
    'detect_available_os_memory_mb',
    'freshness',
    'measure_directory_usage',
    'not_null',
    'resolve_check_dialect',
    'unique',
    'validate_approved_path',
    'validate_datafusion_os_headroom',
]

type CheckDialect = Literal['postgres', 'bigquery']

_SUPPORTED_DIALECTS = frozenset({'postgres', 'bigquery'})
_IDENT_SEGMENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
_PROJECT_SEGMENT_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_-]*$')
_MAX_TABLE_PARTS = 3
_BACKTICK_PAIR_COUNT = 2
_FORBIDDEN_SQL_TOKENS = (';', '--', '/*', '*/')
_US_PER_SECOND = 1_000_000
_SECONDS_PER_DAY = 86_400


def _validate_column_name(name: str) -> str:
    if not isinstance(name, str):
        raise ValueError(  # noqa: TRY004 - contract mandates ValueError for non-str
            f'Column name must be a string, got {type(name).__name__}'
        )
    if not name or not name.strip() or name != name.strip():
        raise ValueError(f'Invalid column name: {name!r}')
    if any(ch in name for ch in ('"', "'", '`', ';')):
        raise ValueError(f'Unsafe character in column name: {name!r}')
    if '--' in name or '/*' in name or '*/' in name:
        raise ValueError(f'SQL comment token rejected in column name: {name!r}')
    segments = name.split('.')
    if any(not _IDENT_SEGMENT_RE.fullmatch(segment) for segment in segments):
        raise ValueError(f'Invalid SQL identifier or struct path: {name!r}')
    return name


def _quote_ident(name: str, dialect: CheckDialect) -> str:
    validated = _validate_column_name(name)
    quote = '"' if dialect == 'postgres' else '`'
    return '.'.join(f'{quote}{segment}{quote}' for segment in validated.split('.'))


def _validate_where(where: str | None) -> str | None:
    if where is None:
        return None
    if not isinstance(where, str):
        raise ValueError(  # noqa: TRY004 - consistent validation error contract
            f'where clause must be a string, got {type(where).__name__}'
        )
    stripped = where.strip()
    if not stripped:
        raise ValueError('where clause must not be empty or whitespace-only')
    for token in _FORBIDDEN_SQL_TOKENS:
        if token in stripped:
            raise ValueError(f'Forbidden SQL token {token!r} in where clause')
    return stripped


def _unwrap_table_backticks(raw: str) -> tuple[str, bool]:
    if not isinstance(raw, str):
        raise ValueError(  # noqa: TRY004 - contract mandates ValueError for non-str
            f'Invalid SQL table reference: {raw!r}'
        )
    stripped = raw.strip()
    if not stripped or raw != stripped:
        raise ValueError(f'Invalid SQL table reference: {raw!r}')
    if any(tok in stripped for tok in _FORBIDDEN_SQL_TOKENS):
        raise ValueError(f'Invalid SQL table reference: {raw!r}')
    if '`' not in stripped:
        return stripped, False
    if (
        stripped.startswith('`')
        and stripped.endswith('`')
        and stripped.count('`') == _BACKTICK_PAIR_COUNT
    ):
        return stripped[1:-1], True
    raise ValueError(f'Invalid SQL table reference: {raw!r}')


def _validate_table_identifier(raw: str) -> tuple[tuple[str, ...], bool]:
    inner, was_backticked = _unwrap_table_backticks(raw)
    parts = inner.split('.')
    if not (1 <= len(parts) <= _MAX_TABLE_PARTS) or any(not p for p in parts):
        raise ValueError(f'Invalid SQL table reference: {raw!r}')
    if len(parts) == _MAX_TABLE_PARTS:
        valid = bool(_PROJECT_SEGMENT_RE.fullmatch(parts[0])) and all(
            _IDENT_SEGMENT_RE.fullmatch(p) for p in parts[1:]
        )
    else:
        valid = all(_IDENT_SEGMENT_RE.fullmatch(p) for p in parts)
    if not valid:
        raise ValueError(f'Invalid SQL table reference: {raw!r}')
    return tuple(parts), was_backticked


def _validate_table_arg(table: Table | str) -> None:
    if isinstance(table, Table):
        _, was_backticked = _validate_table_identifier(table.table_name)
        if was_backticked:
            raise ValueError(f'Invalid SQL table reference: {table.table_name!r}')
        if table.project is not None and (
            any(tok in table.project for tok in _FORBIDDEN_SQL_TOKENS)
            or not _PROJECT_SEGMENT_RE.fullmatch(table.project)
        ):
            raise ValueError(f'Invalid SQL table reference: {table.project!r}')
        if table.temp_schema is not None and not _IDENT_SEGMENT_RE.fullmatch(
            table.temp_schema
        ):
            raise ValueError(f'Invalid SQL table reference: {table.temp_schema!r}')
        return
    if isinstance(table, str):
        _validate_table_identifier(table)
        return
    raise TypeError(f'Expected Table or str, got {type(table).__name__}')


def _format_table_str(raw: str, dialect: CheckDialect) -> str:
    parts, was_backticked = _validate_table_identifier(raw)
    has_hyphen_project = len(parts) == _MAX_TABLE_PARTS and '-' in parts[0]
    joined = '.'.join(parts)
    if dialect == 'postgres':
        if was_backticked or has_hyphen_project:
            raise ValueError(f'Invalid SQL table reference: {raw!r}')
        return joined
    if was_backticked or has_hyphen_project:
        return f'`{joined}`'
    return joined


def _format_table_ref(table: Table | str, dialect: CheckDialect) -> str:
    if isinstance(table, Table):
        if dialect == 'bigquery':
            bq_id = table.bigquery_table_id()
            parts, was_backticked = _validate_table_identifier(bq_id)
            if was_backticked:
                raise ValueError(f'Invalid SQL table reference: {bq_id!r}')
            return f'`{".".join(parts)}`'
        return _format_table_str(str(table), dialect)
    if isinstance(table, str):
        return _format_table_str(table, dialect)
    raise TypeError(f'Expected Table or str, got {type(table).__name__}')


def resolve_check_dialect(
    dialect: str | None,
    table: Table | str | None,
    *,
    fallback_dialect: str | None = None,
) -> CheckDialect:
    """Resolve check SQL dialect without performing connection lookups."""
    if dialect is not None:
        normalized = dialect.lower() if isinstance(dialect, str) else ''
        if normalized in _SUPPORTED_DIALECTS:
            return cast('CheckDialect', normalized)
        raise ValueError(
            f'Unsupported check dialect {dialect!r}; expected postgres or bigquery'
        )
    if isinstance(table, Table) and table.db_type in _SUPPORTED_DIALECTS:
        return cast('CheckDialect', table.db_type)
    if fallback_dialect is not None:
        fb = fallback_dialect.lower() if isinstance(fallback_dialect, str) else ''
        if fb in _SUPPORTED_DIALECTS:
            return cast('CheckDialect', fb)
    return 'postgres'


def _normalize_columns(columns: str | Sequence[str]) -> tuple[str, ...]:
    if isinstance(columns, str):
        return (columns,)
    if isinstance(columns, Sequence) and not isinstance(columns, (bytes, bytearray)):
        return tuple(columns)
    raise TypeError(
        f'columns must be a column name or sequence of names, '
        f'got {type(columns).__name__}'
    )


def _validate_columns_tuple(columns: tuple[str, ...]) -> tuple[str, ...]:
    if not columns:
        raise ValueError('columns must contain at least one column name')
    return tuple(_validate_column_name(col) for col in columns)


def _validate_timezone(column_timezone: str | None) -> str | None:
    if column_timezone is None:
        return None
    if not isinstance(column_timezone, str):
        raise ValueError(  # noqa: TRY004 - consistent validation error contract
            f'column_timezone must be a string, got {type(column_timezone).__name__}'
        )
    if (
        not column_timezone
        or not column_timezone.strip()
        or column_timezone != column_timezone.strip()
    ):
        raise ValueError(f'Invalid column_timezone: {column_timezone!r}')
    if "'" in column_timezone or ';' in column_timezone:
        raise ValueError(f'Unsafe character in column_timezone: {column_timezone!r}')
    try:
        ZoneInfo(column_timezone)
    except (KeyError, ValueError) as exc:
        raise ValueError(f'Unknown timezone {column_timezone!r}') from exc
    return column_timezone


def _validate_reference_time(reference_time: datetime | None) -> datetime | None:
    if reference_time is None:
        return None
    if not isinstance(reference_time, datetime):
        raise ValueError(  # noqa: TRY004 - consistent validation error contract
            f'reference_time must be a datetime, got {type(reference_time).__name__}'
        )
    if reference_time.tzinfo is None or reference_time.utcoffset() is None:
        raise ValueError('reference_time must be timezone-aware')
    return reference_time.astimezone(UTC)


def _format_freshness_expressions(
    *,
    qcol: str,
    dialect: CheckDialect,
    max_age: timedelta,
    reference_time: datetime | None,
    column_timezone: str | None,
) -> tuple[str, str]:
    total_us = (
        max_age.days * _SECONDS_PER_DAY + max_age.seconds
    ) * _US_PER_SECOND + max_age.microseconds
    if dialect == 'postgres':
        ts_expr = (
            qcol
            if column_timezone is None
            else f"({qcol} AT TIME ZONE '{column_timezone}')"
        )
        ref_expr = (
            'CURRENT_TIMESTAMP'
            if reference_time is None
            else f"CAST('{reference_time.isoformat()}' AS TIMESTAMPTZ)"
        )
        if total_us % _US_PER_SECOND == 0:
            cutoff = f"({ref_expr} - INTERVAL '{total_us // _US_PER_SECOND} seconds')"
        else:
            cutoff = f"({ref_expr} - ({total_us} * INTERVAL '1 microsecond'))"
        return ts_expr, cutoff

    ts_expr = (
        qcol if column_timezone is None else f"TIMESTAMP({qcol}, '{column_timezone}')"
    )
    ref_expr = (
        'CURRENT_TIMESTAMP()'
        if reference_time is None
        else f"TIMESTAMP('{reference_time.isoformat()}')"
    )
    if total_us % _US_PER_SECOND == 0:
        cutoff = (
            f'TIMESTAMP_SUB({ref_expr}, INTERVAL {total_us // _US_PER_SECOND} SECOND)'
        )
    else:
        cutoff = f'TIMESTAMP_SUB({ref_expr}, INTERVAL {total_us} MICROSECOND)'
    return ts_expr, cutoff


@dataclass(frozen=True, slots=True)
class QualityRule:
    """Base dataclass for SQL-compiling data quality rules."""

    table: Table | str
    dialect: CheckDialect | None = field(default=None, kw_only=True)

    def _effective_dialect(self, dialect: CheckDialect | None) -> CheckDialect:
        return resolve_check_dialect(
            dialect if dialect is not None else self.dialect,
            self.table,
        )

    def to_sql(self, dialect: CheckDialect | None = None) -> str:
        """Render the rule as a single boolean-returning SQL query."""
        _ = dialect
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class NotNullRule(QualityRule):
    """Assert that none of ``columns`` contain NULL values."""

    columns: tuple[str, ...]
    where: str | None = None
    allow_empty: bool = False

    def __post_init__(self) -> None:
        if self.dialect is not None:
            resolve_check_dialect(self.dialect, None)
        _validate_table_arg(self.table)
        object.__setattr__(
            self, 'columns', _validate_columns_tuple(tuple(self.columns))
        )
        object.__setattr__(self, 'where', _validate_where(self.where))

    def to_sql(self, dialect: CheckDialect | None = None) -> str:
        """Render the not-null check query for the resolved dialect."""
        eff_dialect = self._effective_dialect(dialect)
        tbl = _format_table_ref(self.table, eff_dialect)
        quoted_cols = [_quote_ident(col, eff_dialect) for col in self.columns]
        null_pred = ' OR '.join(f'{qcol} IS NULL' for qcol in quoted_cols)
        where_sql = f' WHERE {self.where}' if self.where else ''
        if self.allow_empty:
            return (
                f'SELECT COALESCE(SUM(CASE WHEN {null_pred} THEN 1 ELSE 0 END), 0) = 0 '  # noqa: S608 - identifiers and where validated above
                f'AS passed FROM {tbl}{where_sql}'
            )
        return (
            f'SELECT COUNT(*) > 0 AND '  # noqa: S608 - identifiers and where validated above
            f'COALESCE(SUM(CASE WHEN {null_pred} THEN 1 ELSE 0 END), 0) = 0 '
            f'AS passed FROM {tbl}{where_sql}'
        )


@dataclass(frozen=True, slots=True)
class UniqueRule(QualityRule):
    """Assert that ``columns`` contain no duplicate key combinations."""

    columns: tuple[str, ...]
    where: str | None = None
    allow_empty: bool = False
    allow_nulls: bool = False

    def __post_init__(self) -> None:
        if self.dialect is not None:
            resolve_check_dialect(self.dialect, None)
        _validate_table_arg(self.table)
        object.__setattr__(
            self, 'columns', _validate_columns_tuple(tuple(self.columns))
        )
        object.__setattr__(self, 'where', _validate_where(self.where))

    def to_sql(self, dialect: CheckDialect | None = None) -> str:
        """Render the uniqueness check query for the resolved dialect."""
        eff_dialect = self._effective_dialect(dialect)
        tbl = _format_table_ref(self.table, eff_dialect)
        quoted_cols = [_quote_ident(col, eff_dialect) for col in self.columns]
        cols_sql = ', '.join(quoted_cols)
        not_null_pred = ' AND '.join(f'{qcol} IS NOT NULL' for qcol in quoted_cols)
        any_null_pred = ' OR '.join(f'{qcol} IS NULL' for qcol in quoted_cols)
        where_sql = f' WHERE {self.where}' if self.where else ''
        empty_clause = (
            '(SELECT COUNT(*) FROM _airsql_src) > 0 AND '
            if not self.allow_empty
            else ''
        )
        null_clause = (
            f'(SELECT COUNT(*) FROM _airsql_src WHERE {any_null_pred}) = 0 AND '  # noqa: S608 - identifiers validated above
            if not self.allow_nulls
            else ''
        )
        clauses = f'{empty_clause}{null_clause}'
        return (
            f'WITH _airsql_src AS (\n'  # noqa: S608 - identifiers and where validated above
            f'    SELECT {cols_sql} FROM {tbl}{where_sql}\n'
            f'),\n'
            f'_airsql_dups AS (\n'
            f'    SELECT 1 AS _dup FROM _airsql_src\n'
            f'    WHERE {not_null_pred}\n'
            f'    GROUP BY {cols_sql}\n'
            f'    HAVING COUNT(*) > 1\n'
            f')\n'
            f'SELECT {clauses}(SELECT COUNT(*) FROM _airsql_dups) = 0 AS passed'
        )


@dataclass(frozen=True, slots=True)
class FreshnessRule(QualityRule):
    """Assert that ``MAX(timestamp_column)`` is within ``max_age``."""

    timestamp_column: str
    max_age: timedelta
    where: str | None = None
    reference_time: datetime | None = None
    allow_empty: bool = False
    allow_nulls: bool = False
    column_timezone: str | None = None

    def __post_init__(self) -> None:
        if self.dialect is not None:
            resolve_check_dialect(self.dialect, None)
        _validate_table_arg(self.table)
        object.__setattr__(
            self,
            'timestamp_column',
            _validate_column_name(self.timestamp_column),
        )
        if not isinstance(self.max_age, timedelta) or self.max_age <= timedelta(0):
            raise ValueError(
                f'max_age must be a positive timedelta, got {self.max_age!r}'
            )
        object.__setattr__(self, 'where', _validate_where(self.where))
        object.__setattr__(
            self,
            'reference_time',
            _validate_reference_time(self.reference_time),
        )
        object.__setattr__(
            self,
            'column_timezone',
            _validate_timezone(self.column_timezone),
        )

    def to_sql(self, dialect: CheckDialect | None = None) -> str:
        """Render the freshness check query for the resolved dialect."""
        eff_dialect = self._effective_dialect(dialect)
        tbl = _format_table_ref(self.table, eff_dialect)
        qcol = _quote_ident(self.timestamp_column, eff_dialect)
        where_sql = f' WHERE {self.where}' if self.where else ''
        ts_expr, cutoff = _format_freshness_expressions(
            qcol=qcol,
            dialect=eff_dialect,
            max_age=self.max_age,
            reference_time=self.reference_time,
            column_timezone=self.column_timezone,
        )
        fresh_cond = f'COALESCE(MAX(_ts) >= {cutoff}, FALSE)'
        no_nulls_cond = 'COALESCE(SUM(CASE WHEN _ts IS NULL THEN 1 ELSE 0 END), 0) = 0'
        if not self.allow_empty and not self.allow_nulls:
            expr = f'COUNT(*) > 0 AND {no_nulls_cond} AND {fresh_cond}'
        elif not self.allow_empty and self.allow_nulls:
            expr = f'COUNT(*) > 0 AND {fresh_cond}'
        elif self.allow_empty and not self.allow_nulls:
            expr = f'COUNT(*) = 0 OR ({no_nulls_cond} AND {fresh_cond})'
        else:
            expr = f'COUNT(*) = 0 OR {fresh_cond}'
        return (
            f'WITH _airsql_fresh AS ('  # noqa: S608 - identifiers, timezone, and where validated above
            f'SELECT {ts_expr} AS _ts FROM {tbl}{where_sql}'
            f') SELECT {expr} AS passed FROM _airsql_fresh'
        )


def not_null(
    table: Table | str,
    columns: str | Sequence[str],
    *,
    where: str | None = None,
    allow_empty: bool = False,
    dialect: CheckDialect | None = None,
) -> NotNullRule:
    """Create a :class:`NotNullRule` for one or more columns."""
    return NotNullRule(
        table=table,
        columns=_normalize_columns(columns),
        where=where,
        allow_empty=allow_empty,
        dialect=dialect,
    )


def unique(
    table: Table | str,
    columns: str | Sequence[str],
    *,
    where: str | None = None,
    allow_empty: bool = False,
    allow_nulls: bool = False,
    dialect: CheckDialect | None = None,
) -> UniqueRule:
    """Create a :class:`UniqueRule` for one or more columns."""
    return UniqueRule(
        table=table,
        columns=_normalize_columns(columns),
        where=where,
        allow_empty=allow_empty,
        allow_nulls=allow_nulls,
        dialect=dialect,
    )


def freshness(  # noqa: PLR0913 - public factory mirrors FreshnessRule fields
    table: Table | str,
    timestamp_column: str,
    max_age: timedelta,
    *,
    where: str | None = None,
    reference_time: datetime | None = None,
    allow_empty: bool = False,
    allow_nulls: bool = False,
    column_timezone: str | None = None,
    dialect: CheckDialect | None = None,
) -> FreshnessRule:
    """Create a :class:`FreshnessRule` asserting recent timestamps."""
    return FreshnessRule(
        table=table,
        timestamp_column=timestamp_column,
        max_age=max_age,
        where=where,
        reference_time=reference_time,
        allow_empty=allow_empty,
        allow_nulls=allow_nulls,
        column_timezone=column_timezone,
        dialect=dialect,
    )
