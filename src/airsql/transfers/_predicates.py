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
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from airsql.cursors import CursorRecord, CursorSpec, CursorStore, CursorWindow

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
_FORBIDDEN_LITERAL_CHARS = frozenset({"'", '"', '`', ';', '\n', '\r', '\x00'})
_MIN_PRINTABLE_ASCII = 32
_ASCII_DEL = 127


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


def _format_string_literal(value: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or any(ch in _FORBIDDEN_LITERAL_CHARS for ch in value)
        or any(ord(ch) < _MIN_PRINTABLE_ASCII or ord(ch) == _ASCII_DEL for ch in value)
        or '--' in value
        or '/*' in value
    ):
        raise ValueError(f'Invalid string cursor literal: {value!r}')
    return f"'{value}'"


def _format_cursor_literal(
    value: Any,  # noqa: ANN401
    value_type: str,
    dialect: Literal['postgres', 'bigquery'],
) -> str:
    if value_type == 'date':
        if not isinstance(value, str):
            raise ValueError(f'Invalid date cursor literal: {value!r}')
        return f"DATE '{value}'" if dialect == 'postgres' else f"DATE('{value}')"
    if value_type == 'timestamp':
        if not isinstance(value, str):
            raise ValueError(f'Invalid timestamp cursor literal: {value!r}')
        return f"'{value}'" if dialect == 'postgres' else f"TIMESTAMP('{value}')"
    if value_type == 'int':
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f'Invalid int cursor literal: {value!r}')
        return str(value)
    if value_type == 'string':
        return _format_string_literal(value)
    raise ValueError(f'Unsupported cursor value_type: {value_type!r}')


def _format_tie_literal(value: str | int) -> str:
    if isinstance(value, bool):
        raise TypeError('tie_value must not be a bool')
    if isinstance(value, int):
        return str(value)
    return _format_string_literal(value)


def _validate_cursor_lookback_days(
    lookback_days: int,
    value_type: str,
    *,
    is_strict: bool,
) -> None:
    if (
        isinstance(lookback_days, bool)
        or not isinstance(lookback_days, int)
        or lookback_days <= 0
    ):
        raise ValueError('lookback_days must be a positive integer')
    if value_type not in {'date', 'timestamp'}:
        raise ValueError(
            f'lookback_days is only supported for date/timestamp cursors, '
            f'got {value_type!r}'
        )
    if is_strict:
        raise ValueError('lookback_days cannot be combined with strict tie_policy')


def _split_end_date(end_date: str | None) -> tuple[str | None, str | None, str | None]:
    if end_date is None:
        return None, None, None
    validated = _validate_date_expr(end_date, 'end_date')
    if '{{' in validated:
        return validated, None, validated
    return validated, validated, None


def _resolve_window_cursor(
    cursor: CursorWindow,
    *,
    lookback_days: int | None,
    validated_end: str | None,
    concrete_end: str | None,
    jinja_end: str | None,
    tie_column: str | None,
    tie_value: str | int | None,
    inclusive: bool,
) -> tuple[CursorWindow, str | None]:
    import dataclasses  # noqa: PLC0415

    if lookback_days is not None:
        raise ValueError(
            'lookback_days cannot be combined with a pre-resolved CursorWindow'
        )
    if tie_column is not None or tie_value is not None or not inclusive:
        raise ValueError(
            'tie_column, tie_value, and inclusive=False cannot be combined '
            'with a pre-resolved CursorWindow'
        )
    if validated_end is not None and cursor.upper_bound is not None:
        raise ValueError('end_date conflicts with CursorWindow.upper_bound')
    if concrete_end is not None:
        from airsql.cursors import (  # noqa: PLC0415
            CursorConfigurationError,
            compare_cursor_values,
            normalize_cursor_value,
        )

        norm_end = normalize_cursor_value(concrete_end, cursor.value_type)
        if (
            cursor.lower_bound is not None
            and compare_cursor_values(norm_end, cursor.lower_bound, cursor.value_type)
            < 0
        ):
            raise CursorConfigurationError(
                f'Cursor upper_bound ({norm_end!r}) precedes lower_bound ({cursor.lower_bound!r})'
            )
        return dataclasses.replace(cursor, upper_bound=norm_end), None
    return cursor, jinja_end


def _resolve_spec_cursor(
    cursor: CursorSpec,
    *,
    lookback_days: int | None,
    concrete_end: str | None,
    jinja_end: str | None,
    store: CursorStore | None,
    tie_column: str | None,
    tie_value: str | int | None,
    inclusive: bool,
) -> tuple[CursorWindow, str | None]:
    import dataclasses  # noqa: PLC0415
    import datetime as _dt  # noqa: PLC0415

    from airsql.cursors import (  # noqa: PLC0415
        AirflowVariableCursorStore,
        resolve_cursor_window,
    )

    if tie_column is not None or tie_value is not None or not inclusive:
        raise ValueError(
            'tie_column, tie_value, and inclusive=False are configured on '
            'CursorSpec directly'
        )
    eff_spec = cursor
    if lookback_days is not None:
        _validate_cursor_lookback_days(
            lookback_days,
            eff_spec.value_type,
            is_strict=eff_spec.tie_policy == 'strict',
        )
        if eff_spec.lookback is not None:
            raise ValueError('lookback_days conflicts with CursorSpec.lookback')
        eff_spec = dataclasses.replace(
            eff_spec, lookback=_dt.timedelta(days=lookback_days)
        )
    eff_store = store if store is not None else AirflowVariableCursorStore()
    record = eff_store.get(eff_spec.name)
    window = resolve_cursor_window(eff_spec, record, upper_bound=concrete_end)
    return window, jinja_end


def _resolve_record_cursor(
    cursor: CursorRecord,
    *,
    lookback_days: int | None,
    concrete_end: str | None,
    jinja_end: str | None,
    tie_column: str | None,
    tie_value: str | int | None,
    inclusive: bool,
) -> tuple[CursorWindow, str | None]:
    import dataclasses  # noqa: PLC0415
    import datetime as _dt  # noqa: PLC0415

    from airsql.cursors import CursorSpec, resolve_cursor_window  # noqa: PLC0415

    eff_tie_col = tie_column if tie_column is not None else cursor.tie_column
    eff_tie_val = tie_value if tie_value is not None else cursor.tie_value
    if eff_tie_col is not None and not inclusive:
        raise ValueError('inclusive=False cannot be combined with tie_column')
    is_strict = eff_tie_col is None and not inclusive
    eff_lookback = None
    if lookback_days is not None:
        _validate_cursor_lookback_days(
            lookback_days, cursor.value_type, is_strict=is_strict
        )
        eff_lookback = _dt.timedelta(days=lookback_days)
    tie_policy: Literal['inclusive', 'strict', 'composite'] = (
        'composite'
        if eff_tie_col is not None
        else ('strict' if is_strict else 'inclusive')
    )
    temp_spec = CursorSpec(
        name=cursor.name,
        column=cursor.column,
        owner=cursor.owner,
        value_type=cursor.value_type,
        lookback=eff_lookback,
        tie_policy=tie_policy,
        tie_column=eff_tie_col,
    )
    eff_record = dataclasses.replace(
        cursor, tie_column=eff_tie_col, tie_value=eff_tie_val
    )
    window = resolve_cursor_window(temp_spec, eff_record, upper_bound=concrete_end)
    return window, jinja_end


def _resolve_cursor_for_predicate(
    column: str,
    *,
    cursor: CursorWindow | CursorRecord | CursorSpec,
    lookback_days: int | None,
    end_date: str | None,
    store: CursorStore | None,
    tie_column: str | None,
    tie_value: str | int | None,
    inclusive: bool,
) -> tuple[CursorWindow, str | None]:
    from airsql.cursors import (  # noqa: PLC0415
        CursorRecord,
        CursorSpec,
        CursorWindow,
    )

    if cursor.column != column:
        raise ValueError(
            f'Column {column!r} does not match cursor column {cursor.column!r}'
        )
    validated_end, concrete_end, jinja_end = _split_end_date(end_date)
    if isinstance(cursor, CursorWindow):
        return _resolve_window_cursor(
            cursor,
            lookback_days=lookback_days,
            validated_end=validated_end,
            concrete_end=concrete_end,
            jinja_end=jinja_end,
            tie_column=tie_column,
            tie_value=tie_value,
            inclusive=inclusive,
        )
    if isinstance(cursor, CursorSpec):
        return _resolve_spec_cursor(
            cursor,
            lookback_days=lookback_days,
            concrete_end=concrete_end,
            jinja_end=jinja_end,
            store=store,
            tie_column=tie_column,
            tie_value=tie_value,
            inclusive=inclusive,
        )
    if isinstance(cursor, CursorRecord):
        return _resolve_record_cursor(
            cursor,
            lookback_days=lookback_days,
            concrete_end=concrete_end,
            jinja_end=jinja_end,
            tie_column=tie_column,
            tie_value=tie_value,
            inclusive=inclusive,
        )
    raise ValueError(f'Unsupported cursor object: {type(cursor).__name__}')


def _render_cursor_window_where(
    window: CursorWindow,
    jinja_end: str | None,
    dialect: Literal['postgres', 'bigquery'],
) -> str:
    col = _quote_col(window.column, dialect)
    preds: list[str] = []
    if window.lower_bound is not None:
        lower_lit = _format_cursor_literal(
            window.lower_bound, window.value_type, dialect
        )
        if (
            window.tie_policy == 'composite'
            and window.previous_tie_value is not None
            and window.tie_column is not None
            and not window.is_backfill
            and not window.lookback_applied
            and not window.is_initial
            and not window.is_duplicate_retry
        ):
            tie_col = _quote_col(window.tie_column, dialect)
            tie_lit = _format_tie_literal(window.previous_tie_value)
            preds.append(
                f'({col} > {lower_lit} OR ({col} = {lower_lit} AND {tie_col} > {tie_lit}))'
            )
        else:
            op = '>=' if window.lower_inclusive else '>'
            preds.append(f'{col} {op} {lower_lit}')
    if window.upper_bound is not None:
        upper_lit = _format_cursor_literal(
            window.upper_bound, window.value_type, dialect
        )
        op = '<=' if window.upper_inclusive else '<'
        preds.append(f'{col} {op} {upper_lit}')
    elif jinja_end is not None:
        lit = _pg_literal if dialect == 'postgres' else _bq_literal
        op = '<=' if window.upper_inclusive else '<'
        preds.append(f'{col} {op} {lit(jinja_end)}')
    return ' AND '.join(preds) if preds else '1 = 1'


def lookback_where(
    column: str,
    *,
    lookback_days: int | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    dialect: Literal['postgres', 'bigquery'] = 'postgres',
    cursor: CursorWindow | CursorRecord | CursorSpec | None = None,
    store: CursorStore | None = None,
    tie_column: str | None = None,
    tie_value: str | int | None = None,
    inclusive: bool = True,
) -> str:
    """Build a SQL WHERE predicate for incremental lookback or date-window filtering.

    Column identifiers are strictly validated and ``start_date``/``end_date``
    accept only ISO-8601 literals or canonical Airflow date/timestamp macros.
    When ``cursor`` is supplied, bounds are resolved from durable cursor state
    without eagerly importing provider or Airflow modules.
    Raw SQL fragment arguments elsewhere in AirSQL (``where``, ``delete_where``,
    ``update_where``) remain trusted DAG-authored SQL inputs.
    """
    if dialect not in {'postgres', 'bigquery'}:
        raise ValueError(f'Unsupported dialect: {dialect!r}')
    if cursor is None:
        if (
            store is not None
            or tie_column is not None
            or tie_value is not None
            or inclusive is not True
        ):
            raise ValueError(
                'store, tie_column, tie_value, and inclusive require cursor'
            )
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

    if start_date is not None:
        raise ValueError('cursor and start_date are mutually exclusive')
    _quote_col(column, dialect)
    window, jinja_end = _resolve_cursor_for_predicate(
        column,
        cursor=cursor,
        lookback_days=lookback_days,
        end_date=end_date,
        store=store,
        tie_column=tie_column,
        tie_value=tie_value,
        inclusive=inclusive,
    )
    return _render_cursor_window_where(window, jinja_end, dialect)


__all__ = ['lookback_where']
