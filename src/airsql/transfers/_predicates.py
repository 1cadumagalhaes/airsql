"""Pure SQL predicate builders without provider imports.

Note on trust boundary:
    Raw SQL fragment parameters on transfer operators (`where`, `delete_where`,
    `update_where`) are trusted DAG-authored SQL inputs. In contrast,
    :func:`lookback_where` validates column identifiers and restricts date or
    timestamp bounds to ISO-8601 literals or an explicit allowlist of canonical
    Airflow date/timestamp macros.
"""

from __future__ import annotations

import datetime
import re
from typing import Literal

_IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$')
_JINJA_RE = re.compile(r'\{\{.*?\}\}')
_ALLOWED_DATE_MACROS = (
    r'ds|prev_ds|next_ds|yesterday_ds|tomorrow_ds'
    r'|ds_nodash|prev_ds_nodash|next_ds_nodash'
)
_ALLOWED_TS_MACROS = r'ts|ts_nodash|logical_date|data_interval_start|data_interval_end'
_ALLOWED_MACRO_RE = re.compile(
    rf'^\s*(?:{_ALLOWED_DATE_MACROS}|{_ALLOWED_TS_MACROS}'
    rf'|macros\.ds_add\(\s*ds\s*,\s*[+-]?\d+\s*\))\s*$'
)
_TS_JINJA_RE = re.compile(rf'\b(?:{_ALLOWED_TS_MACROS})\b')
_SAFE_TPL_REM_RE = re.compile(r'^[T0-9:\-+Z.\s]*$')
_FORBIDDEN_DATE_CHARS = frozenset({"'", '"', '`', ';', '\n', '\r'})


def _quote_col(column: str, dialect: Literal['postgres', 'bigquery']) -> str:
    if not _IDENT_RE.fullmatch(column):
        raise ValueError(f'Invalid column identifier: {column!r}')
    q = '"' if dialect == 'postgres' else '`'
    return '.'.join(f'{q}{p}{q}' for p in column.split('.'))


def _validate_date_expr(value: str, name: str) -> str:
    if not isinstance(value, str) or not (stripped := value.strip()):
        raise ValueError(f'{name} must be a non-empty string')
    if (
        any(ch in stripped for ch in _FORBIDDEN_DATE_CHARS)
        or '--' in stripped
        or '/*' in stripped
    ):
        raise ValueError(f'Invalid {name}: {value!r}')
    if '{{' in stripped or '}}' in stripped:
        matches = _JINJA_RE.findall(stripped)
        rem = _JINJA_RE.sub('', stripped)
        if (
            len(matches) != 1
            or '{' in rem
            or '}' in rem
            or not _SAFE_TPL_REM_RE.fullmatch(rem)
            or not _ALLOWED_MACRO_RE.fullmatch(matches[0][2:-2])
        ):
            raise ValueError(f'Invalid template for {name}: {value!r}')
        return stripped
    try:
        datetime.datetime.fromisoformat(stripped)
    except ValueError as exc:
        raise ValueError(f'Invalid ISO date/timestamp for {name}: {value!r}') from exc
    return stripped


def _is_date_only(value: str) -> bool:
    if '{{' in value:
        rem = _JINJA_RE.sub('', value)
        return 'T' not in rem and ':' not in rem and not _TS_JINJA_RE.search(value)
    return 'T' not in value and ' ' not in value and ':' not in value


def _pg_literal(val: str) -> str:
    return f"DATE '{val}'" if _is_date_only(val) else f"'{val}'"


def _bq_literal(val: str) -> str:
    return f"DATE('{val}')" if _is_date_only(val) else f"TIMESTAMP('{val}')"


def _lookback_lower(
    col: str, days: int, end: str | None, dialect: Literal['postgres', 'bigquery']
) -> str:
    if dialect == 'postgres':
        if end is None:
            return f"{col} >= (CURRENT_DATE - INTERVAL '{days} days')"
        base = f"DATE '{end}'" if _is_date_only(end) else f"TIMESTAMP '{end}'"
        return f"{col} >= ({base} - INTERVAL '{days} days')"
    if end is None:
        return f'{col} >= DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)'
    if _is_date_only(end):
        return f"{col} >= DATE_SUB(DATE('{end}'), INTERVAL {days} DAY)"
    return f"{col} >= TIMESTAMP_SUB(TIMESTAMP('{end}'), INTERVAL {days} DAY)"


def _validate_lookback_args(
    lookback_days: int | None,
    start_date: str | None,
    end_date: str | None,
) -> tuple[str | None, str | None]:
    if lookback_days is not None and (
        isinstance(lookback_days, bool)
        or not isinstance(lookback_days, int)
        or lookback_days <= 0
    ):
        raise ValueError('lookback_days must be a positive integer')
    if lookback_days is not None and start_date is not None:
        raise ValueError('lookback_days and start_date are mutually exclusive')
    if lookback_days is None and start_date is None and end_date is None:
        raise ValueError(
            'At least one of lookback_days, start_date, or end_date must be provided'
        )
    s = (
        _validate_date_expr(start_date, 'start_date')
        if start_date is not None
        else None
    )
    e = _validate_date_expr(end_date, 'end_date') if end_date is not None else None
    return s, e


def lookback_where(
    column: str,
    *,
    lookback_days: int | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    dialect: Literal['postgres', 'bigquery'] = 'postgres',
) -> str:
    """Build a SQL WHERE predicate for incremental lookback or date-window filtering.

    Column identifiers are strictly validated and ``start_date``/``end_date``
    accept only ISO-8601 literals or canonical Airflow date/timestamp macros.
    Raw SQL fragment arguments elsewhere in AirSQL (``where``, ``delete_where``,
    ``update_where``) remain trusted DAG-authored SQL inputs.
    """
    if dialect not in {'postgres', 'bigquery'}:
        raise ValueError(f'Unsupported dialect: {dialect!r}')
    col = _quote_col(column, dialect)
    s, e = _validate_lookback_args(lookback_days, start_date, end_date)
    preds: list[str] = []
    if lookback_days is not None:
        preds.append(_lookback_lower(col, lookback_days, e, dialect))
    lit = _pg_literal if dialect == 'postgres' else _bq_literal
    if s is not None:
        preds.append(f'{col} >= {lit(s)}')
    if e is not None:
        preds.append(f'{col} <= {lit(e)}')
    return ' AND '.join(preds)


__all__ = ['lookback_where']
