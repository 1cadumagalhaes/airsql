"""Schema contracts, type normalization, and schema extraction helpers."""

from __future__ import annotations

import datetime
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from airsql._extras import require_module

if TYPE_CHECKING:
    import pandas as pd
    import pyarrow as pa

type Dialect = Literal['postgres', 'bigquery']
type NewColumnPolicy = Literal['fail', 'ignore', 'evolve']
type MissingColumnPolicy = Literal[
    'fail', 'allow_defaulted', 'allow_nullable', 'ignore'
]
type ChangedColumnPolicy = Literal['fail', 'safe_cast']
type NullabilityPolicy = Literal['strict', 'allow_widening', 'ignore']
type PrecisionPolicy = Literal['strict', 'allow_widening', 'ignore']
type Severity = Literal['info', 'warning', 'error']


class CanonicalType(StrEnum):
    """Normalized column types shared across PostgreSQL and BigQuery."""

    BOOLEAN = 'boolean'
    INT16 = 'int16'
    INT32 = 'int32'
    INT64 = 'int64'
    FLOAT32 = 'float32'
    FLOAT64 = 'float64'
    DECIMAL = 'decimal'
    BIGDECIMAL = 'bigdecimal'
    STRING = 'string'
    BYTES = 'bytes'
    DATE = 'date'
    TIME = 'time'
    TIMETZ = 'timetz'
    TIMESTAMP = 'timestamp'
    TIMESTAMPTZ = 'timestamptz'
    JSON = 'json'
    STRUCT = 'struct'
    ARRAY = 'array'
    NULL = 'null'
    UNKNOWN = 'unknown'


class ChangeKind(StrEnum):
    """Kinds of schema contract changes."""

    NEW_COLUMN = 'new_column'
    OMITTED_DEFAULTED_COLUMN = 'omitted_defaulted_column'
    MISSING_NULLABLE_COLUMN = 'missing_nullable_column'
    MISSING_REQUIRED_COLUMN = 'missing_required_column'
    TYPE_SAFE_CAST = 'type_safe_cast'
    TYPE_INCOMPATIBLE = 'type_incompatible'
    NULLABILITY_WIDENED = 'nullability_widened'
    NULLABILITY_NARROWED = 'nullability_narrowed'
    PRECISION_WIDENED = 'precision_widened'
    PRECISION_NARROWED = 'precision_narrowed'
    COLUMN_REORDERED = 'column_reordered'


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    """Normalized description of a single table column."""

    name: str
    raw_type: str
    canonical_type: CanonicalType
    nullable: bool | None = True
    has_default: bool = False
    default_expression: str | None = None
    precision: int | None = None
    scale: int | None = None
    max_length: int | None = None
    element_type: CanonicalType | None = None
    ordinal: int = 0
    untyped_text: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'name': self.name,
            'raw_type': self.raw_type,
            'canonical_type': self.canonical_type.value,
            'nullable': self.nullable,
            'has_default': self.has_default,
            'default_expression': self.default_expression,
            'precision': self.precision,
            'scale': self.scale,
            'max_length': self.max_length,
            'element_type': (
                self.element_type.value if self.element_type is not None else None
            ),
            'ordinal': self.ordinal,
            'untyped_text': self.untyped_text,
        }


@dataclass(frozen=True, slots=True)
class SchemaSpec:
    """Normalized schema for a table or query result."""

    columns: tuple[ColumnSpec, ...]
    dialect: Dialect | None = None

    @property
    def by_name(self) -> dict[str, ColumnSpec]:
        """Map column names to their specification."""
        return {column.name: column for column in self.columns}

    @property
    def names(self) -> tuple[str, ...]:
        """Column names in ordinal order."""
        return tuple(column.name for column in self.columns)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'columns': [column.to_dict() for column in self.columns],
            'dialect': self.dialect,
        }


@dataclass(frozen=True, slots=True)
class SchemaChange:
    """Single detected schema difference."""

    column: str
    kind: ChangeKind
    severity: Severity
    message: str
    source_type: str | None = None
    target_type: str | None = None
    action: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'column': self.column,
            'kind': self.kind.value,
            'severity': self.severity,
            'message': self.message,
            'source_type': self.source_type,
            'target_type': self.target_type,
            'action': self.action,
        }


def _format_change(change: SchemaChange) -> str:
    if change.column:
        return f'{change.column}: {change.message}'
    return change.message


@dataclass(frozen=True, slots=True)
class SchemaDiff:
    """Result of evaluating a schema contract."""

    changes: tuple[SchemaChange, ...]
    matched_columns: tuple[str, ...]
    columns_to_add: tuple[ColumnSpec, ...]
    ignored_source_columns: tuple[str, ...]
    omitted_defaulted_columns: tuple[str, ...]
    cast_columns: Mapping[str, ColumnSpec]
    reordered: bool = False

    @property
    def is_compatible(self) -> bool:
        """Return True when no error-severity changes were detected."""
        return not any(change.severity == 'error' for change in self.changes)

    @property
    def errors(self) -> tuple[str, ...]:
        """Formatted error messages."""
        return tuple(
            _format_change(change)
            for change in self.changes
            if change.severity == 'error'
        )

    @property
    def warnings(self) -> tuple[str, ...]:
        """Formatted warning and informational messages."""
        return tuple(
            _format_change(change)
            for change in self.changes
            if change.severity in {'warning', 'info'}
        )

    @property
    def has_differences(self) -> bool:
        """Return True when any differences were detected."""
        return bool(self.changes)

    def format_report(self) -> str:
        """Render a human-readable report for all detected changes."""
        if not self.changes:
            return 'Schema contract satisfied: no differences.'
        status = 'compatible' if self.is_compatible else 'incompatible'
        lines = [f'Schema {status}: {len(self.changes)} change(s)']
        for change in self.changes:
            prefix = f'{change.column}: ' if change.column else ''
            lines.append(
                f'[{change.severity}] {change.kind.value}: {prefix}{change.message}'
            )
        return '\n'.join(lines)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'changes': [change.to_dict() for change in self.changes],
            'matched_columns': list(self.matched_columns),
            'columns_to_add': [column.to_dict() for column in self.columns_to_add],
            'ignored_source_columns': list(self.ignored_source_columns),
            'omitted_defaulted_columns': list(self.omitted_defaulted_columns),
            'cast_columns': {
                name: column.to_dict() for name, column in self.cast_columns.items()
            },
            'reordered': self.reordered,
        }


class SchemaContract(BaseModel):
    """Policy configuration for comparing source and target schemas."""

    model_config = ConfigDict(extra='forbid', frozen=True)

    new_columns: NewColumnPolicy = 'ignore'
    missing_columns: MissingColumnPolicy = 'allow_defaulted'
    changed_columns: ChangedColumnPolicy = 'safe_cast'
    nullability: NullabilityPolicy = 'allow_widening'
    precision: PrecisionPolicy = 'allow_widening'
    allow_column_reordering: bool = True
    type_overrides: dict[str, str] = Field(default_factory=dict)
    safe_casts: tuple[tuple[str, str], ...] = ()

    @classmethod
    def strict(cls, **kw: Any) -> SchemaContract:  # noqa: ANN401
        """Return a strict contract that fails on new, changed, or widened schema."""
        defaults: dict[str, Any] = {
            'new_columns': 'fail',
            'missing_columns': 'allow_defaulted',
            'changed_columns': 'fail',
            'nullability': 'strict',
            'precision': 'strict',
        }
        return cls(**{**defaults, **kw})

    @classmethod
    def compatible(cls, **kw: Any) -> SchemaContract:  # noqa: ANN401
        """Return a contract using the compatible defaults."""
        return cls(**kw)

    @classmethod
    def evolve(cls, **kw: Any) -> SchemaContract:  # noqa: ANN401
        """Return a contract that permits adding new source columns."""
        defaults: dict[str, Any] = {'new_columns': 'evolve'}
        return cls(**{**defaults, **kw})

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return self.model_dump(mode='json')


class SchemaContractError(ValueError):
    """Raised when a schema contract finds error-level differences."""

    def __init__(self, diff: SchemaDiff, target: str) -> None:
        self.diff = diff
        self.target = target
        lines = [
            f"Schema contract violated for target '{target}':",
            *(f'  - {message}' for message in diff.errors),
        ]
        super().__init__('\n'.join(lines))


# ---------------------------------------------------------------------------
# Type parsing
# ---------------------------------------------------------------------------

_PG_SIMPLE_TYPES: dict[str, CanonicalType] = {
    'bool': CanonicalType.BOOLEAN,
    'boolean': CanonicalType.BOOLEAN,
    'int2': CanonicalType.INT16,
    'smallint': CanonicalType.INT16,
    'smallserial': CanonicalType.INT16,
    'int4': CanonicalType.INT32,
    'integer': CanonicalType.INT32,
    'int': CanonicalType.INT32,
    'serial': CanonicalType.INT32,
    'serial4': CanonicalType.INT32,
    'int8': CanonicalType.INT64,
    'bigint': CanonicalType.INT64,
    'bigserial': CanonicalType.INT64,
    'serial8': CanonicalType.INT64,
    'float4': CanonicalType.FLOAT32,
    'real': CanonicalType.FLOAT32,
    'float8': CanonicalType.FLOAT64,
    'float': CanonicalType.FLOAT64,
    'double': CanonicalType.FLOAT64,
    'double precision': CanonicalType.FLOAT64,
    'text': CanonicalType.STRING,
    'uuid': CanonicalType.STRING,
    'inet': CanonicalType.STRING,
    'cidr': CanonicalType.STRING,
    'macaddr': CanonicalType.STRING,
    'macaddr8': CanonicalType.STRING,
    'name': CanonicalType.STRING,
    'citext': CanonicalType.STRING,
    'character varying': CanonicalType.STRING,
    'varchar': CanonicalType.STRING,
    'character': CanonicalType.STRING,
    'char': CanonicalType.STRING,
    'bpchar': CanonicalType.STRING,
    'bytea': CanonicalType.BYTES,
    'json': CanonicalType.JSON,
    'jsonb': CanonicalType.JSON,
    'date': CanonicalType.DATE,
    'time': CanonicalType.TIME,
    'time without time zone': CanonicalType.TIME,
    'timetz': CanonicalType.TIMETZ,
    'time with time zone': CanonicalType.TIMETZ,
    'timestamp': CanonicalType.TIMESTAMP,
    'timestamp without time zone': CanonicalType.TIMESTAMP,
    'timestamptz': CanonicalType.TIMESTAMPTZ,
    'timestamp with time zone': CanonicalType.TIMESTAMPTZ,
    'record': CanonicalType.STRUCT,
}
_PG_NUMERIC_TYPES = frozenset({'numeric', 'decimal'})
_PG_LENGTH_TYPES = frozenset({
    'character varying',
    'varchar',
    'character',
    'char',
    'bpchar',
})
_PG_TYPE_ARGS_RE = re.compile(r'^([^()]+?)\s*\(([^()]*)\)$')
_ARG_PAIR_LEN = 2
_RICH_PG_ROW_LEN = 5
_PG_NULLABLE_ROW_LEN = 3
_PG_DEFAULT_ROW_LEN = 4
_PG_TIME_ZONE_RE = re.compile(
    r'^(timestamp|time)(?:\s*\((\d+)\))?\s+(with|without)\s+time\s+zone$'
)
_PG_ARRAY_SUFFIX_RE = re.compile(r'\[\s*\]\s*$')

_BQ_DEFAULTS: dict[str, tuple[CanonicalType, int, int]] = {
    'NUMERIC': (CanonicalType.DECIMAL, 38, 9),
    'DECIMAL': (CanonicalType.DECIMAL, 38, 9),
    'BIGNUMERIC': (CanonicalType.BIGDECIMAL, 76, 38),
    'BIGDECIMAL': (CanonicalType.BIGDECIMAL, 76, 38),
}
_BQ_SIMPLE_TYPES: dict[str, CanonicalType] = {
    'INT64': CanonicalType.INT64,
    'INTEGER': CanonicalType.INT64,
    'INT': CanonicalType.INT64,
    'FLOAT64': CanonicalType.FLOAT64,
    'FLOAT': CanonicalType.FLOAT64,
    'BOOL': CanonicalType.BOOLEAN,
    'BOOLEAN': CanonicalType.BOOLEAN,
    'DATETIME': CanonicalType.TIMESTAMP,
    'TIMESTAMP': CanonicalType.TIMESTAMPTZ,
    'DATE': CanonicalType.DATE,
    'TIME': CanonicalType.TIME,
    'JSON': CanonicalType.JSON,
    'RECORD': CanonicalType.STRUCT,
    'STRUCT': CanonicalType.STRUCT,
}
_BQ_TYPE_ARGS_RE = re.compile(r'^([A-Za-z0-9_]+)\s*\(([^()]*)\)$')

_EMPTY_TYPE: tuple[CanonicalType, None, None, None, None] = (
    CanonicalType.UNKNOWN,
    None,
    None,
    None,
    None,
)


def _parse_int_args(args: str) -> list[int]:
    parts = [part.strip() for part in args.split(',') if part.strip()]
    out: list[int] = []
    for part in parts:
        try:
            out.append(int(part))
        except ValueError:
            return []
    return out


def _pg_scalar_type(
    type_str: str,
) -> tuple[CanonicalType, int | None, int | None, int | None]:
    match = _PG_TIME_ZONE_RE.match(type_str)
    if match:
        base, _, zone = match.groups()
        if base == 'time':
            canonical = CanonicalType.TIMETZ if zone == 'with' else CanonicalType.TIME
        else:
            canonical = (
                CanonicalType.TIMESTAMPTZ if zone == 'with' else CanonicalType.TIMESTAMP
            )
        return (canonical, None, None, None)

    args_match = _PG_TYPE_ARGS_RE.match(type_str)
    if args_match:
        base = args_match.group(1).strip()
        args = _parse_int_args(args_match.group(2))
    else:
        base, args = type_str, []

    if base in _PG_NUMERIC_TYPES:
        if len(args) >= _ARG_PAIR_LEN:
            return (CanonicalType.DECIMAL, args[0], args[1], None)
        if len(args) == 1:
            return (CanonicalType.DECIMAL, args[0], 0, None)
        return (CanonicalType.DECIMAL, None, None, None)
    if base in _PG_LENGTH_TYPES:
        return (CanonicalType.STRING, None, None, args[0] if args else None)
    canonical = _PG_SIMPLE_TYPES.get(base, CanonicalType.UNKNOWN)
    return (canonical, None, None, None)


def parse_postgres_type(
    type_str: str,
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    """Parse a PostgreSQL type name or formatted type string."""
    normalized = ' '.join(str(type_str).strip().lower().split())
    if not normalized:
        return _EMPTY_TYPE

    if _PG_ARRAY_SUFFIX_RE.search(normalized):
        inner = _PG_ARRAY_SUFFIX_RE.sub('', normalized).strip()
        element = parse_postgres_type(inner)[0] if inner else CanonicalType.UNKNOWN
        return (CanonicalType.ARRAY, None, None, None, element)

    if normalized.startswith('_') and len(normalized) > 1:
        element, _, _, _ = _pg_scalar_type(normalized[1:])
        if element is not CanonicalType.UNKNOWN:
            return (CanonicalType.ARRAY, None, None, None, element)

    canonical, precision, scale, max_length = _pg_scalar_type(normalized)
    return (canonical, precision, scale, max_length, None)


def _bq_scalar_type(
    upper: str,
    *,
    precision: int | None,
    scale: int | None,
    max_length: int | None,
) -> tuple[CanonicalType, int | None, int | None, int | None]:
    if upper.startswith(('STRUCT<', 'RECORD<')):
        return (CanonicalType.STRUCT, None, None, None)

    args_match = _BQ_TYPE_ARGS_RE.match(upper)
    base = args_match.group(1) if args_match else upper
    args = _parse_int_args(args_match.group(2)) if args_match else []

    if base in _BQ_DEFAULTS:
        canonical, default_p, default_s = _BQ_DEFAULTS[base]
        default_p = args[0] if args else default_p
        default_s = (args[1] if len(args) > 1 else 0) if args else default_s
        return (
            canonical,
            precision if precision is not None else default_p,
            scale if scale is not None else default_s,
            None,
        )
    if base in {'STRING', 'BYTES'}:
        default_ml = args[0] if args else None
        canonical = CanonicalType.STRING if base == 'STRING' else CanonicalType.BYTES
        return (
            canonical,
            None,
            None,
            max_length if max_length is not None else default_ml,
        )
    return (_BQ_SIMPLE_TYPES.get(base, CanonicalType.UNKNOWN), None, None, None)


def _bq_array_element(type_str: str) -> CanonicalType:
    stripped = type_str.strip()
    if stripped.upper().startswith('ARRAY<') and stripped.endswith('>'):
        inner = stripped[len('ARRAY<') : -1].strip()
        return parse_bigquery_type(inner)[0]
    return CanonicalType.UNKNOWN


def parse_bigquery_type(
    type_str: str,
    *,
    mode: str = 'NULLABLE',
    precision: int | None = None,
    scale: int | None = None,
    max_length: int | None = None,
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    """Parse a BigQuery type string and mode into canonical type metadata."""
    stripped = str(type_str).strip()
    if not stripped:
        return _EMPTY_TYPE
    upper = stripped.upper()

    if upper.startswith('ARRAY<') and stripped.endswith('>'):
        return (
            CanonicalType.ARRAY,
            None,
            None,
            None,
            _bq_array_element(stripped),
        )
    if str(mode).upper() == 'REPEATED':
        element = parse_bigquery_type(
            stripped,
            precision=precision,
            scale=scale,
            max_length=max_length,
        )[0]
        return (CanonicalType.ARRAY, None, None, None, element)

    canonical, parsed_p, parsed_s, parsed_ml = _bq_scalar_type(
        upper,
        precision=precision,
        scale=scale,
        max_length=max_length,
    )
    return (canonical, parsed_p, parsed_s, parsed_ml, None)


# ---------------------------------------------------------------------------
# Schema extraction
# ---------------------------------------------------------------------------


def _coerce_nullable(value: Any) -> bool:  # noqa: ANN401
    if isinstance(value, bool):
        return value
    if value is None:
        return True
    return str(value).strip().lower() not in {'no', 'false', 'n', '0'}


def _coerce_bool(value: Any) -> bool:  # noqa: ANN401
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() not in {'', 'f', 'false', 'no', '0', 'n'}


def _postgres_row_values(
    row: tuple[Any, ...],
) -> tuple[str, str, bool, bool, str | None]:
    name = str(row[0])
    raw_type = str(row[1])
    if len(row) >= _RICH_PG_ROW_LEN:
        nullable = _coerce_nullable(row[2])
        has_default = _coerce_bool(row[3])
        default_expr = None if row[4] is None else str(row[4])
        return name, raw_type, nullable, has_default, default_expr
    nullable = _coerce_nullable(row[2]) if len(row) >= _PG_NULLABLE_ROW_LEN else True
    has_default = _coerce_bool(row[3]) if len(row) >= _PG_DEFAULT_ROW_LEN else False
    return name, raw_type, nullable, has_default, None


def schema_from_postgres_columns(
    rows: Sequence[tuple[Any, ...]],
) -> SchemaSpec:
    """Build a schema specification from pg_attribute-like rows."""
    columns: list[ColumnSpec] = []
    for ordinal, row in enumerate(rows):
        name, raw_type, nullable, has_default, default_expr = _postgres_row_values(row)
        canonical, precision, scale, max_length, element_type = parse_postgres_type(
            raw_type
        )
        columns.append(
            ColumnSpec(
                name=name,
                raw_type=raw_type,
                canonical_type=canonical,
                nullable=nullable,
                has_default=has_default,
                default_expression=default_expr,
                precision=precision,
                scale=scale,
                max_length=max_length,
                element_type=element_type,
                ordinal=ordinal,
            )
        )
    return SchemaSpec(columns=tuple(columns), dialect='postgres')


def _field_value(field: Any, *keys: str) -> Any:  # noqa: ANN401
    if isinstance(field, Mapping):
        for key in keys:
            if key in field and field[key] is not None:
                return field[key]
        return None
    for key in keys:
        value = getattr(field, key, None)
        if value is not None:
            return value
    return None


def _bq_field_nullable(mode_value: Any, *, from_query: bool) -> bool | None:  # noqa: ANN401
    mode = str(mode_value or 'NULLABLE').upper()
    if mode in {'REQUIRED', 'REPEATED'}:
        return False
    if mode == 'NULLABLE':
        return None if from_query else True
    return True


def schema_from_bigquery_fields(
    fields: Sequence[Any],
    *,
    from_query: bool = False,
) -> SchemaSpec:
    """Build a schema specification from BigQuery SchemaField objects or dicts."""
    columns: list[ColumnSpec] = []
    for ordinal, field in enumerate(fields):
        name = str(_field_value(field, 'name') or '')
        field_type = (
            _field_value(field, 'field_type', 'type') or CanonicalType.UNKNOWN.value
        )
        mode_value = _field_value(field, 'mode')
        default_expr = _field_value(
            field,
            'default_value_expression',
            'defaultValueExpression',
        )
        precision = _field_value(field, 'precision')
        scale = _field_value(field, 'scale')
        max_length = _field_value(field, 'max_length', 'maxLength')
        raw_type = str(field_type)
        canonical, parsed_p, parsed_s, parsed_ml, element_type = parse_bigquery_type(
            raw_type,
            mode=str(mode_value or 'NULLABLE'),
            precision=int(precision) if precision is not None else None,
            scale=int(scale) if scale is not None else None,
            max_length=int(max_length) if max_length is not None else None,
        )
        columns.append(
            ColumnSpec(
                name=name,
                raw_type=raw_type,
                canonical_type=canonical,
                nullable=_bq_field_nullable(mode_value, from_query=from_query),
                has_default=bool(default_expr),
                default_expression=str(default_expr) if default_expr else None,
                precision=parsed_p,
                scale=parsed_s,
                max_length=parsed_ml,
                element_type=element_type,
                ordinal=ordinal,
            )
        )
    return SchemaSpec(columns=tuple(columns), dialect='bigquery')


def _canonical_from_label(type_str: str) -> CanonicalType | None:
    lowered = str(type_str).strip().lower()
    for canonical in CanonicalType:
        if lowered in {canonical.value.lower(), canonical.name.lower()}:
            return canonical
    return None


def _parse_for_dialect(
    type_str: str,
    dialect: Dialect | None,
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    if dialect == 'bigquery':
        parsed = parse_bigquery_type(type_str)
        fallback = parse_postgres_type(type_str)
    else:
        parsed = parse_postgres_type(type_str)
        fallback = parse_bigquery_type(type_str)
    if parsed[0] is not CanonicalType.UNKNOWN:
        return parsed
    if fallback[0] is not CanonicalType.UNKNOWN:
        return fallback
    canonical = _canonical_from_label(type_str)
    if canonical is not None:
        return (canonical, None, None, None, None)
    return parsed


_PANDAS_EXT_DTYPES: dict[str, CanonicalType] = {
    'Int8': CanonicalType.INT16,
    'Int16': CanonicalType.INT16,
    'Int32': CanonicalType.INT32,
    'Int64': CanonicalType.INT64,
    'UInt8': CanonicalType.INT16,
    'UInt16': CanonicalType.INT32,
    'UInt32': CanonicalType.INT64,
    'UInt64': CanonicalType.DECIMAL,
    'Float32': CanonicalType.FLOAT32,
    'Float64': CanonicalType.FLOAT64,
    'boolean': CanonicalType.BOOLEAN,
    'string': CanonicalType.STRING,
}

_ARROW_SIMPLE_PREDICATES: tuple[tuple[str, CanonicalType], ...] = (
    ('is_boolean', CanonicalType.BOOLEAN),
    ('is_int8', CanonicalType.INT16),
    ('is_int16', CanonicalType.INT16),
    ('is_int32', CanonicalType.INT32),
    ('is_int64', CanonicalType.INT64),
    ('is_uint8', CanonicalType.INT16),
    ('is_uint16', CanonicalType.INT32),
    ('is_uint32', CanonicalType.INT64),
    ('is_uint64', CanonicalType.DECIMAL),
    ('is_float16', CanonicalType.FLOAT32),
    ('is_float32', CanonicalType.FLOAT32),
    ('is_float64', CanonicalType.FLOAT64),
    ('is_date32', CanonicalType.DATE),
    ('is_date64', CanonicalType.DATE),
    ('is_time32', CanonicalType.TIME),
    ('is_time64', CanonicalType.TIME),
    ('is_string', CanonicalType.STRING),
    ('is_large_string', CanonicalType.STRING),
    ('is_string_view', CanonicalType.STRING),
    ('is_binary', CanonicalType.BYTES),
    ('is_large_binary', CanonicalType.BYTES),
    ('is_binary_view', CanonicalType.BYTES),
    ('is_json', CanonicalType.JSON),
)


def _arrow_simple_type(
    arrow_type: Any,  # noqa: ANN401
    pa: Any,  # noqa: ANN401
) -> CanonicalType:
    for predicate_name, canonical in _ARROW_SIMPLE_PREDICATES:
        predicate = getattr(pa.types, predicate_name, None)
        if predicate is not None and predicate(arrow_type):
            return canonical
    return CanonicalType.UNKNOWN


def _arrow_is_list(arrow_type: Any, pa: Any) -> bool:  # noqa: ANN401
    for name in ('is_list', 'is_large_list', 'is_fixed_size_list'):
        predicate = getattr(pa.types, name, None)
        if predicate is not None and predicate(arrow_type):
            return True
    return False


def _arrow_decimal_or_timestamp(
    arrow_type: Any,  # noqa: ANN401
    pa: Any,  # noqa: ANN401
) -> (
    tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]
    | None
):
    if pa.types.is_decimal(arrow_type):
        is_decimal256 = getattr(pa.types, 'is_decimal256', None)
        canonical = (
            CanonicalType.BIGDECIMAL
            if is_decimal256 is not None and is_decimal256(arrow_type)
            else CanonicalType.DECIMAL
        )
        return (
            canonical,
            int(arrow_type.precision),
            int(arrow_type.scale),
            None,
            None,
        )
    if pa.types.is_timestamp(arrow_type):
        canonical = (
            CanonicalType.TIMESTAMPTZ
            if arrow_type.tz is not None
            else CanonicalType.TIMESTAMP
        )
        return (canonical, None, None, None, None)
    return None


def _arrow_nested_type(
    arrow_type: Any,  # noqa: ANN401
    pa: Any,  # noqa: ANN401
) -> (
    tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]
    | None
):
    if _arrow_is_list(arrow_type, pa):
        element = _infer_arrow_type(arrow_type.value_type, pa)[0]
        return (CanonicalType.ARRAY, None, None, None, element)
    if pa.types.is_struct(arrow_type) or _arrow_is_map(arrow_type, pa):
        return (CanonicalType.STRUCT, None, None, None, None)
    if pa.types.is_null(arrow_type):
        return (CanonicalType.NULL, None, None, None, None)
    if pa.types.is_dictionary(arrow_type):
        return _infer_arrow_type(arrow_type.value_type, pa)
    return None


def _infer_arrow_type(
    arrow_type: Any,  # noqa: ANN401
    pa: Any,  # noqa: ANN401
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    temporal = _arrow_decimal_or_timestamp(arrow_type, pa)
    if temporal is not None:
        return temporal
    nested = _arrow_nested_type(arrow_type, pa)
    if nested is not None:
        return nested
    fixed_binary = getattr(pa.types, 'is_fixed_size_binary', None)
    if fixed_binary is not None and fixed_binary(arrow_type):
        return (
            CanonicalType.BYTES,
            None,
            None,
            int(arrow_type.byte_width),
            None,
        )
    return (_arrow_simple_type(arrow_type, pa), None, None, None, None)


def _arrow_is_map(arrow_type: Any, pa: Any) -> bool:  # noqa: ANN401
    predicate = getattr(pa.types, 'is_map', None)
    return bool(predicate is not None and predicate(arrow_type))


def _decimal_precision_scale(value: Decimal) -> tuple[int, int] | None:
    if not value.is_finite():
        return None
    exponent = value.as_tuple().exponent
    if not isinstance(exponent, int):
        return None
    digits = len(value.as_tuple().digits)
    if exponent >= 0:
        return (digits + exponent, 0)
    scale = -exponent
    int_digits = max(digits + exponent, 0)
    return (int_digits, scale)


def _decimal_from_values(
    values: list[Any],
) -> tuple[
    CanonicalType,
    int | None,
    int | None,
    int | None,
    CanonicalType | None,
]:
    max_int_digits = 0
    max_scale = 0
    found = False
    for value in values:
        if not isinstance(value, Decimal):
            continue
        computed = _decimal_precision_scale(value)
        if computed is None:
            continue
        int_digits, scale = computed
        max_int_digits = max(max_int_digits, int_digits)
        max_scale = max(max_scale, scale)
        found = True
    if not found:
        return (CanonicalType.DECIMAL, None, None, None, None)
    return (
        CanonicalType.DECIMAL,
        max(max_int_digits + max_scale, 1),
        max_scale,
        None,
        None,
    )


_PYTHON_SIMPLE_TYPES: tuple[tuple[type, CanonicalType], ...] = (
    (bytes, CanonicalType.BYTES),
    (int, CanonicalType.INT64),
    (float, CanonicalType.FLOAT64),
    (str, CanonicalType.STRING),
)


def _simple_python_type(
    value: Any,  # noqa: ANN401
) -> CanonicalType:
    if isinstance(value, bool):
        return CanonicalType.BOOLEAN
    if isinstance(value, (dict, list)):
        return CanonicalType.JSON
    if isinstance(value, (bytearray, memoryview)):
        return CanonicalType.BYTES
    for py_type, canonical in _PYTHON_SIMPLE_TYPES:
        if isinstance(value, py_type):
            return canonical
    return CanonicalType.UNKNOWN


def _python_type(
    values: list[Any],
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    first = values[0]
    if isinstance(first, Decimal):
        return _decimal_from_values(values)
    if isinstance(first, datetime.datetime):
        canonical = (
            CanonicalType.TIMESTAMPTZ
            if first.tzinfo is not None
            else CanonicalType.TIMESTAMP
        )
        return (canonical, None, None, None, None)
    if isinstance(first, datetime.date):
        return (CanonicalType.DATE, None, None, None, None)
    if isinstance(first, datetime.time):
        canonical = (
            CanonicalType.TIMETZ if first.tzinfo is not None else CanonicalType.TIME
        )
        return (canonical, None, None, None, None)
    return (_simple_python_type(first), None, None, None, None)


def _infer_object_series(
    series: Any,  # noqa: ANN401
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    non_null = series.dropna()
    if len(non_null) == 0:
        return (CanonicalType.NULL, None, None, None, None)
    return _python_type(non_null.tolist())


def _infer_series_type(
    series: Any,  # noqa: ANN401
    pd: Any,  # noqa: ANN401
    pa: Any,  # noqa: ANN401
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    dtype = series.dtype
    if isinstance(dtype, pd.ArrowDtype):
        return _infer_arrow_type(dtype.pyarrow_dtype, pa)
    if isinstance(dtype, pd.StringDtype):
        return (CanonicalType.STRING, None, None, None, None)
    if isinstance(dtype, pd.BooleanDtype):
        return (CanonicalType.BOOLEAN, None, None, None, None)
    if isinstance(dtype, pd.DatetimeTZDtype):
        return (CanonicalType.TIMESTAMPTZ, None, None, None, None)
    mapped = _PANDAS_EXT_DTYPES.get(str(getattr(dtype, 'name', '')))
    if mapped is not None:
        return (mapped, None, None, None, None)
    return _infer_numpy_series_type(series, pd)


_FLOAT32_MAX_ITEMSIZE = 4
_UINT_ITEM_SIZE_MAP: tuple[tuple[int, CanonicalType], ...] = (
    (1, CanonicalType.INT16),
    (2, CanonicalType.INT32),
    (4, CanonicalType.INT64),
)
_INT_ITEM_SIZE_MAP: tuple[tuple[int, CanonicalType], ...] = (
    (2, CanonicalType.INT16),
    (4, CanonicalType.INT32),
)


def _numpy_dtype_canonical(
    dtype: Any,  # noqa: ANN401
    pd: Any,  # noqa: ANN401
) -> CanonicalType | None:
    if pd.api.types.is_bool_dtype(dtype):
        return CanonicalType.BOOLEAN
    if pd.api.types.is_integer_dtype(dtype):
        return _integer_dtype_type(dtype)
    if pd.api.types.is_float_dtype(dtype):
        itemsize = int(getattr(dtype, 'itemsize', 8))
        return (
            CanonicalType.FLOAT32
            if itemsize <= _FLOAT32_MAX_ITEMSIZE
            else CanonicalType.FLOAT64
        )
    if pd.api.types.is_datetime64_any_dtype(dtype):
        return (
            CanonicalType.TIMESTAMPTZ
            if getattr(dtype, 'tz', None) is not None
            else CanonicalType.TIMESTAMP
        )
    if pd.api.types.is_string_dtype(dtype):
        return CanonicalType.STRING
    return None


def _infer_numpy_series_type(
    series: Any,  # noqa: ANN401
    pd: Any,  # noqa: ANN401
) -> tuple[CanonicalType, int | None, int | None, int | None, CanonicalType | None]:
    dtype = series.dtype
    if pd.api.types.is_object_dtype(dtype):
        return _infer_object_series(series)
    canonical = _numpy_dtype_canonical(dtype, pd)
    return (canonical or CanonicalType.UNKNOWN, None, None, None, None)


def _integer_dtype_type(dtype: Any) -> CanonicalType:  # noqa: ANN401
    kind = str(getattr(dtype, 'kind', 'i'))
    itemsize = int(getattr(dtype, 'itemsize', 8))
    if kind == 'u':
        for limit, canonical in _UINT_ITEM_SIZE_MAP:
            if itemsize <= limit:
                return canonical
        return CanonicalType.DECIMAL
    for limit, canonical in _INT_ITEM_SIZE_MAP:
        if itemsize <= limit:
            return canonical
    return CanonicalType.INT64


def _series_nullable(series: Any, pd: Any, row_count: int) -> bool:  # noqa: ANN401
    if row_count > 0:
        return bool(series.isna().any())
    dtype = series.dtype
    if isinstance(dtype, pd.api.extensions.ExtensionDtype):
        return True
    return not (
        pd.api.types.is_integer_dtype(dtype) or pd.api.types.is_bool_dtype(dtype)
    )


def schema_from_dataframe(
    df: pd.DataFrame,
    *,
    dialect: Dialect | None = None,
    type_overrides: Mapping[str, str] | None = None,
) -> SchemaSpec:
    """Infer a normalized schema specification from a pandas DataFrame."""
    pd_mod: Any = require_module(
        'pandas', extra='dataframe', feature='Schema inspection'
    )
    pa_mod: Any = require_module(
        'pyarrow', extra='dataframe', feature='Schema inspection'
    )
    overrides = type_overrides or {}
    row_count = len(df)
    columns: list[ColumnSpec] = []
    for ordinal, raw_name in enumerate(df.columns):
        name = str(raw_name)
        series = df[raw_name]
        override = overrides.get(name)
        if override is not None:
            raw_type = override
            canonical, precision, scale, max_length, element_type = _parse_for_dialect(
                override, dialect
            )
        else:
            raw_type = str(series.dtype)
            canonical, precision, scale, max_length, element_type = _infer_series_type(
                series, pd_mod, pa_mod
            )
        columns.append(
            ColumnSpec(
                name=name,
                raw_type=raw_type,
                canonical_type=canonical,
                nullable=_series_nullable(series, pd_mod, row_count),
                precision=precision,
                scale=scale,
                max_length=max_length,
                element_type=element_type,
                ordinal=ordinal,
            )
        )
    return SchemaSpec(columns=tuple(columns), dialect=dialect)


def schema_from_arrow(
    arrow_schema: pa.Schema,
    *,
    source_schema: Mapping[str, str] | None = None,
    type_overrides: Mapping[str, str] | None = None,
    csv_untyped: bool = False,
) -> SchemaSpec:
    """Build a schema specification from a PyArrow schema with dialect overlays."""
    pa_mod: Any = require_module(
        'pyarrow', extra='dataframe', feature='Schema inspection'
    )
    sources = source_schema or {}
    overrides = type_overrides or {}
    columns: list[ColumnSpec] = []
    for ordinal, field in enumerate(arrow_schema):
        name = str(field.name)
        untyped = False
        if name in overrides:
            raw_type = overrides[name]
            canonical, precision, scale, max_length, element_type = parse_postgres_type(
                raw_type
            )
        elif name in sources:
            raw_type = sources[name]
            canonical, precision, scale, max_length, element_type = parse_bigquery_type(
                raw_type
            )
        else:
            raw_type = str(field.type)
            canonical, precision, scale, max_length, element_type = _infer_arrow_type(
                field.type, pa_mod
            )
            untyped = csv_untyped
        columns.append(
            ColumnSpec(
                name=name,
                raw_type=raw_type,
                canonical_type=canonical,
                nullable=bool(field.nullable),
                precision=precision,
                scale=scale,
                max_length=max_length,
                element_type=element_type,
                ordinal=ordinal,
                untyped_text=untyped,
            )
        )
    return SchemaSpec(columns=tuple(columns), dialect='postgres')


# ---------------------------------------------------------------------------
# DDL rendering
# ---------------------------------------------------------------------------

_PG_DDL_TYPES: dict[CanonicalType, str] = {
    CanonicalType.BOOLEAN: 'BOOLEAN',
    CanonicalType.INT16: 'SMALLINT',
    CanonicalType.INT32: 'INTEGER',
    CanonicalType.INT64: 'BIGINT',
    CanonicalType.FLOAT32: 'REAL',
    CanonicalType.FLOAT64: 'DOUBLE PRECISION',
    CanonicalType.BYTES: 'BYTEA',
    CanonicalType.DATE: 'DATE',
    CanonicalType.TIME: 'TIME',
    CanonicalType.TIMETZ: 'TIMETZ',
    CanonicalType.TIMESTAMP: 'TIMESTAMP',
    CanonicalType.TIMESTAMPTZ: 'TIMESTAMPTZ',
    CanonicalType.JSON: 'JSONB',
    CanonicalType.STRUCT: 'JSONB',
    CanonicalType.NULL: 'TEXT',
    CanonicalType.UNKNOWN: 'TEXT',
}

_BQ_FIELD_TYPES: dict[CanonicalType, str] = {
    CanonicalType.BOOLEAN: 'BOOL',
    CanonicalType.INT16: 'INT64',
    CanonicalType.INT32: 'INT64',
    CanonicalType.INT64: 'INT64',
    CanonicalType.FLOAT32: 'FLOAT64',
    CanonicalType.FLOAT64: 'FLOAT64',
    CanonicalType.DECIMAL: 'NUMERIC',
    CanonicalType.BIGDECIMAL: 'BIGNUMERIC',
    CanonicalType.STRING: 'STRING',
    CanonicalType.BYTES: 'BYTES',
    CanonicalType.DATE: 'DATE',
    CanonicalType.TIME: 'TIME',
    CanonicalType.TIMETZ: 'TIME',
    CanonicalType.TIMESTAMP: 'DATETIME',
    CanonicalType.TIMESTAMPTZ: 'TIMESTAMP',
    CanonicalType.JSON: 'JSON',
    CanonicalType.STRUCT: 'RECORD',
    CanonicalType.NULL: 'STRING',
    CanonicalType.UNKNOWN: 'STRING',
}


def _format_numeric_ddl(precision: int | None, scale: int | None) -> str:
    if precision is None:
        return 'NUMERIC'
    scale_value = 0 if scale is None else scale
    return f'NUMERIC({precision},{scale_value})'


def _render_pg_type(
    canonical: CanonicalType,
    *,
    precision: int | None,
    scale: int | None,
    max_length: int | None,
    element_type: CanonicalType | None,
) -> str:
    if canonical in {CanonicalType.DECIMAL, CanonicalType.BIGDECIMAL}:
        return _format_numeric_ddl(precision, scale)
    if canonical is CanonicalType.STRING:
        return f'VARCHAR({max_length})' if max_length is not None else 'TEXT'
    if canonical is CanonicalType.ARRAY:
        element = _render_pg_type(
            element_type or CanonicalType.UNKNOWN,
            precision=None,
            scale=None,
            max_length=None,
            element_type=None,
        )
        return f'{element}[]'
    return _PG_DDL_TYPES.get(canonical, 'TEXT')


def column_spec_to_postgres_ddl(
    col: ColumnSpec,
    *,
    type_overrides: Mapping[str, str] | None = None,
) -> str:
    """Render a PostgreSQL type expression for a column specification."""
    if type_overrides and col.name in type_overrides:
        return type_overrides[col.name].strip()
    return _render_pg_type(
        col.canonical_type,
        precision=col.precision,
        scale=col.scale,
        max_length=col.max_length,
        element_type=col.element_type,
    )


def _bq_field_type_from_spec(
    col: ColumnSpec,
    *,
    canonical: CanonicalType,
    precision: int | None,
    scale: int | None,
    max_length: int | None,
    element_type: CanonicalType | None,
    for_evolution: bool = False,
) -> dict[str, Any]:
    if canonical is CanonicalType.ARRAY:
        element = _BQ_FIELD_TYPES.get(element_type or CanonicalType.STRING, 'STRING')
        return {'name': col.name, 'type': element, 'mode': 'REPEATED'}
    mode = 'NULLABLE' if for_evolution or col.nullable is not False else 'REQUIRED'
    field: dict[str, Any] = {
        'name': col.name,
        'type': _BQ_FIELD_TYPES.get(canonical, 'STRING'),
        'mode': mode,
    }
    if (
        canonical in {CanonicalType.DECIMAL, CanonicalType.BIGDECIMAL}
        and precision is not None
    ):
        field['precision'] = precision
        if scale is not None:
            field['scale'] = scale
    elif (
        canonical in {CanonicalType.STRING, CanonicalType.BYTES}
        and max_length is not None
    ):
        field['maxLength'] = max_length
    return field


def column_spec_to_bigquery_field(
    col: ColumnSpec,
    *,
    type_overrides: Mapping[str, str] | None = None,
    for_evolution: bool = False,
) -> dict[str, Any]:
    """Render a BigQuery API field representation for a column specification."""
    if type_overrides and col.name in type_overrides:
        canonical, precision, scale, max_length, element_type = _parse_for_dialect(
            type_overrides[col.name], 'bigquery'
        )
    else:
        canonical = col.canonical_type
        precision, scale = col.precision, col.scale
        max_length, element_type = col.max_length, col.element_type
    return _bq_field_type_from_spec(
        col,
        canonical=canonical,
        precision=precision,
        scale=scale,
        max_length=max_length,
        element_type=element_type,
        for_evolution=for_evolution,
    )


# ---------------------------------------------------------------------------
# Contract evaluation
# ---------------------------------------------------------------------------

_BUILTIN_SAFE_CASTS: dict[CanonicalType, frozenset[CanonicalType]] = {
    CanonicalType.INT16: frozenset({
        CanonicalType.INT32,
        CanonicalType.INT64,
        CanonicalType.FLOAT32,
        CanonicalType.FLOAT64,
        CanonicalType.DECIMAL,
        CanonicalType.BIGDECIMAL,
    }),
    CanonicalType.INT32: frozenset({
        CanonicalType.INT64,
        CanonicalType.FLOAT64,
        CanonicalType.DECIMAL,
        CanonicalType.BIGDECIMAL,
    }),
    CanonicalType.INT64: frozenset({
        CanonicalType.DECIMAL,
        CanonicalType.BIGDECIMAL,
    }),
    CanonicalType.FLOAT32: frozenset({CanonicalType.FLOAT64}),
    CanonicalType.DECIMAL: frozenset({CanonicalType.BIGDECIMAL}),
    CanonicalType.DATE: frozenset({CanonicalType.TIMESTAMP}),
    CanonicalType.JSON: frozenset({CanonicalType.STRING}),
}
_INT_MIN_INT_DIGITS: dict[CanonicalType, int] = {
    CanonicalType.INT16: 5,
    CanonicalType.INT32: 10,
    CanonicalType.INT64: 19,
}


@dataclass(frozen=True, slots=True)
class _EvalContext:
    contract: SchemaContract
    source_dialect: Dialect | None
    target_dialect: Dialect | None


def _apply_type_overrides(
    source: SchemaSpec,
    contract: SchemaContract,
    *,
    target_dialect: Dialect | None,
) -> SchemaSpec:
    if not contract.type_overrides:
        return source
    dialect = source.dialect or target_dialect
    columns: list[ColumnSpec] = []
    for col in source.columns:
        override = contract.type_overrides.get(col.name)
        if override is None:
            columns.append(col)
            continue
        canonical, precision, scale, max_length, element_type = _parse_for_dialect(
            override, dialect
        )
        columns.append(
            replace(
                col,
                raw_type=override,
                canonical_type=canonical,
                precision=precision,
                scale=scale,
                max_length=max_length,
                element_type=element_type,
                untyped_text=False,
            )
        )
    return SchemaSpec(columns=tuple(columns), dialect=source.dialect)


def _reorder_change(
    common_src: list[str],
    common_tgt: list[str],
    contract: SchemaContract,
) -> SchemaChange | None:
    if common_src == common_tgt:
        return None
    severity: Severity = 'info' if contract.allow_column_reordering else 'error'
    return SchemaChange(
        column='',
        kind=ChangeKind.COLUMN_REORDERED,
        severity=severity,
        message=(
            f'Column order differs from target: source {common_src} '
            f'vs target {common_tgt}'
        ),
    )


def _new_column_changes(
    eff_src: SchemaSpec,
    target_by_name: Mapping[str, ColumnSpec],
    contract: SchemaContract,
    *,
    allow_target_ddl: bool,
) -> tuple[list[SchemaChange], list[ColumnSpec], list[str]]:
    changes: list[SchemaChange] = []
    to_add: list[ColumnSpec] = []
    ignored: list[str] = []
    policy = contract.new_columns
    for col in eff_src.columns:
        if col.name in target_by_name:
            continue
        if policy == 'ignore':
            ignored.append(col.name)
            changes.append(
                SchemaChange(
                    column=col.name,
                    kind=ChangeKind.NEW_COLUMN,
                    severity='warning',
                    message=(
                        f"Source column '{col.name}' is not present in target "
                        'and will be ignored'
                    ),
                    source_type=col.raw_type,
                )
            )
        elif policy == 'evolve':
            if allow_target_ddl:
                to_add.append(col)
                changes.append(
                    SchemaChange(
                        column=col.name,
                        kind=ChangeKind.NEW_COLUMN,
                        severity='info',
                        message=(f"Source column '{col.name}' will be added to target"),
                        source_type=col.raw_type,
                        action='add_column',
                    )
                )
            else:
                changes.append(
                    SchemaChange(
                        column=col.name,
                        kind=ChangeKind.NEW_COLUMN,
                        severity='error',
                        message=(
                            f"Source column '{col.name}' requires adding to "
                            'target, but target DDL is forbidden'
                        ),
                        source_type=col.raw_type,
                    )
                )
        else:
            changes.append(
                SchemaChange(
                    column=col.name,
                    kind=ChangeKind.NEW_COLUMN,
                    severity='error',
                    message=f"Source column '{col.name}' is not present in target",
                    source_type=col.raw_type,
                )
            )
    return changes, to_add, ignored


def _missing_target_column_change(
    tcol: ColumnSpec,
    policy: MissingColumnPolicy,
) -> tuple[SchemaChange, bool]:
    name = tcol.name
    if tcol.has_default:
        if policy == 'fail':
            return (
                SchemaChange(
                    column=name,
                    kind=ChangeKind.OMITTED_DEFAULTED_COLUMN,
                    severity='error',
                    message=(
                        f"Target column '{name}' has a default but is missing "
                        'from source'
                    ),
                    target_type=tcol.raw_type,
                ),
                False,
            )
        return (
            SchemaChange(
                column=name,
                kind=ChangeKind.OMITTED_DEFAULTED_COLUMN,
                severity='info',
                message=(
                    f"Target column '{name}' has a default and is omitted "
                    'from source; the default will be used'
                ),
                target_type=tcol.raw_type,
            ),
            True,
        )
    if tcol.nullable is not False:
        severity: Severity = (
            'error' if policy in {'fail', 'allow_defaulted'} else 'warning'
        )
        return (
            SchemaChange(
                column=name,
                kind=ChangeKind.MISSING_NULLABLE_COLUMN,
                severity=severity,
                message=(
                    f"Target nullable column '{name}' is missing from source "
                    f'under missing_columns={policy!r}'
                ),
                target_type=tcol.raw_type,
            ),
            False,
        )
    severity = 'warning' if policy == 'ignore' else 'error'
    return (
        SchemaChange(
            column=name,
            kind=ChangeKind.MISSING_REQUIRED_COLUMN,
            severity=severity,
            message=(
                f"Required target column '{name}' is missing from source; "
                'this would lose required data'
            ),
            target_type=tcol.raw_type,
        ),
        False,
    )


def _missing_column_changes(
    eff_src_by_name: Mapping[str, ColumnSpec],
    target: SchemaSpec,
    contract: SchemaContract,
) -> tuple[list[SchemaChange], list[str]]:
    changes: list[SchemaChange] = []
    omitted: list[str] = []
    for tcol in target.columns:
        if tcol.name in eff_src_by_name:
            continue
        change, is_omitted = _missing_target_column_change(
            tcol, contract.missing_columns
        )
        changes.append(change)
        if is_omitted:
            omitted.append(tcol.name)
    return changes, omitted


def _precision_severity(
    kind: ChangeKind,
    policy: PrecisionPolicy,
) -> Severity:
    if policy == 'strict':
        return 'error'
    if policy == 'allow_widening':
        return 'info' if kind is ChangeKind.PRECISION_WIDENED else 'error'
    return 'info' if kind is ChangeKind.PRECISION_WIDENED else 'warning'


def _precision_change(
    relation: Literal['equal', 'widened', 'narrowed'],
    *,
    column: str,
    message: str,
    source_type: str,
    target_type: str,
    policy: PrecisionPolicy,
) -> list[SchemaChange]:
    if relation == 'equal':
        return []
    kind = (
        ChangeKind.PRECISION_WIDENED
        if relation == 'widened'
        else ChangeKind.PRECISION_NARROWED
    )
    return [
        SchemaChange(
            column=column,
            kind=kind,
            severity=_precision_severity(kind, policy),
            message=message,
            source_type=source_type,
            target_type=target_type,
        )
    ]


def _decimal_relation(
    scol: ColumnSpec,
    tcol: ColumnSpec,
) -> Literal['equal', 'widened', 'narrowed']:
    if tcol.precision is None:
        return 'equal' if scol.precision is None else 'widened'
    if scol.precision is None:
        return 'narrowed'
    source_scale = scol.scale or 0
    target_scale = tcol.scale or 0
    source_int = scol.precision - source_scale
    target_int = tcol.precision - target_scale
    if target_int < source_int or target_scale < source_scale:
        return 'narrowed'
    if target_int == source_int and target_scale == source_scale:
        return 'equal'
    return 'widened'


def _length_relation(
    source_length: int | None,
    target_length: int | None,
) -> Literal['equal', 'widened', 'narrowed']:
    if target_length is None:
        return 'equal' if source_length is None else 'widened'
    if source_length is None:
        return 'narrowed'
    if target_length == source_length:
        return 'equal'
    return 'widened' if target_length > source_length else 'narrowed'


def _format_decimal_bounds(col: ColumnSpec) -> str:
    if col.precision is None:
        return 'unbounded'
    return f'({col.precision},{col.scale or 0})'


def _emit_safe_cast(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    ctx: _EvalContext,
    column: str,
) -> tuple[list[SchemaChange], bool]:
    message = (
        f'Lossless cast from {scol.canonical_type.value} to {tcol.canonical_type.value}'
    )
    allowed = ctx.contract.changed_columns == 'safe_cast'
    change = SchemaChange(
        column=column,
        kind=ChangeKind.TYPE_SAFE_CAST,
        severity='info' if allowed else 'error',
        message=message,
        source_type=scol.raw_type,
        target_type=tcol.raw_type,
        action='cast' if allowed else None,
    )
    return [change], allowed


def _incompatible_change(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    column: str,
) -> SchemaChange:
    return SchemaChange(
        column=column,
        kind=ChangeKind.TYPE_INCOMPATIBLE,
        severity='error',
        message=(
            f'Incompatible type change from {scol.raw_type} '
            f'({scol.canonical_type.value}) to {tcol.raw_type} '
            f'({tcol.canonical_type.value})'
        ),
        source_type=scol.raw_type,
        target_type=tcol.raw_type,
    )


def _int_to_decimal_fits(scol: ColumnSpec, tcol: ColumnSpec) -> bool:
    if tcol.precision is None:
        return True
    min_digits = _INT_MIN_INT_DIGITS[scol.canonical_type]
    target_int = tcol.precision - (tcol.scale or 0)
    return target_int >= min_digits


def _decimal_to_bigdecimal_fits(scol: ColumnSpec, tcol: ColumnSpec) -> bool:
    if tcol.precision is None:
        return True
    if scol.precision is None:
        return False
    source_scale = scol.scale or 0
    target_scale = tcol.scale or 0
    source_int = scol.precision - source_scale
    target_int = tcol.precision - target_scale
    return target_int >= source_int and target_scale >= source_scale


def _precision_overflow_change(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    column: str,
) -> list[SchemaChange]:
    source_desc = (
        f'{scol.canonical_type.value} {_format_decimal_bounds(scol)}'
        if scol.canonical_type in {CanonicalType.DECIMAL, CanonicalType.BIGDECIMAL}
        else scol.canonical_type.value
    )
    return [
        SchemaChange(
            column=column,
            kind=ChangeKind.PRECISION_NARROWED,
            severity='error',
            message=(
                f'Target {tcol.canonical_type.value} precision '
                f'{_format_decimal_bounds(tcol)} cannot hold '
                f'{source_desc}'
            ),
            source_type=scol.raw_type,
            target_type=tcol.raw_type,
        )
    ]


def _precision_sensitive_cast(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    ctx: _EvalContext,
    column: str,
) -> tuple[list[SchemaChange], bool]:
    if ctx.contract.precision == 'ignore':
        return _emit_safe_cast(scol, tcol, ctx, column)
    if scol.canonical_type in _INT_MIN_INT_DIGITS:
        fits = _int_to_decimal_fits(scol, tcol)
    else:
        fits = _decimal_to_bigdecimal_fits(scol, tcol)
    if fits:
        return _emit_safe_cast(scol, tcol, ctx, column)
    return _precision_overflow_change(scol, tcol, column), False


def _token_canonical(token: str, dialect: Dialect | None) -> CanonicalType:
    if dialect == 'bigquery':
        parsed = parse_bigquery_type(token)[0]
        if parsed is not CanonicalType.UNKNOWN:
            return parsed
        return parse_postgres_type(token)[0]
    if dialect == 'postgres':
        parsed = parse_postgres_type(token)[0]
        if parsed is not CanonicalType.UNKNOWN:
            return parsed
        return parse_bigquery_type(token)[0]
    parsed = parse_postgres_type(token)[0]
    if parsed is not CanonicalType.UNKNOWN:
        return parsed
    return parse_bigquery_type(token)[0]


def _token_matches_column(
    token: str,
    col: ColumnSpec,
    dialect: Dialect | None,
) -> bool:
    lowered = str(token).strip().lower()
    if not lowered:
        return False
    canonical = col.canonical_type
    if lowered in {canonical.value.lower(), canonical.name.lower()}:
        return True
    if lowered == col.raw_type.strip().lower():
        return True
    return _token_canonical(lowered, dialect) is canonical


def _matches_explicit_cast(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    ctx: _EvalContext,
) -> bool:
    return any(
        _token_matches_column(src_token, scol, ctx.source_dialect)
        and _token_matches_column(tgt_token, tcol, ctx.target_dialect)
        for src_token, tgt_token in ctx.contract.safe_casts
    )


def _different_canonical_changes(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    ctx: _EvalContext,
    column: str,
) -> tuple[list[SchemaChange], bool]:
    source_type = scol.canonical_type
    target_type = tcol.canonical_type
    builtin_targets = _BUILTIN_SAFE_CASTS.get(source_type, frozenset())
    if target_type in builtin_targets:
        precision_sensitive = (
            source_type in _INT_MIN_INT_DIGITS or source_type is CanonicalType.DECIMAL
        )
        if precision_sensitive:
            return _precision_sensitive_cast(scol, tcol, ctx, column)
        return _emit_safe_cast(scol, tcol, ctx, column)
    if _matches_explicit_cast(scol, tcol, ctx):
        return _emit_safe_cast(scol, tcol, ctx, column)
    return [_incompatible_change(scol, tcol, column)], False


def _element_spec(
    col: ColumnSpec,
    element: CanonicalType,
) -> ColumnSpec:
    return ColumnSpec(
        name=col.name,
        raw_type=element.name,
        canonical_type=element,
        nullable=col.nullable,
    )


def _same_canonical_changes(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    ctx: _EvalContext,
    column: str,
) -> tuple[list[SchemaChange], bool]:
    canonical = scol.canonical_type
    if canonical in {CanonicalType.DECIMAL, CanonicalType.BIGDECIMAL}:
        relation = _decimal_relation(scol, tcol)
        return (
            _precision_change(
                relation,
                column=column,
                message=(
                    f'Decimal bounds changed from '
                    f'{_format_decimal_bounds(scol)} to '
                    f'{_format_decimal_bounds(tcol)}'
                ),
                source_type=scol.raw_type,
                target_type=tcol.raw_type,
                policy=ctx.contract.precision,
            ),
            False,
        )
    if canonical in {CanonicalType.STRING, CanonicalType.BYTES}:
        relation = _length_relation(scol.max_length, tcol.max_length)
        return (
            _precision_change(
                relation,
                column=column,
                message=(
                    f'Maximum length changed from {scol.max_length} '
                    f'to {tcol.max_length}'
                ),
                source_type=scol.raw_type,
                target_type=tcol.raw_type,
                policy=ctx.contract.precision,
            ),
            False,
        )
    if canonical is CanonicalType.ARRAY:
        if scol.element_type is None or tcol.element_type is None:
            return [], False
        source_element = _element_spec(scol, scol.element_type)
        target_element = _element_spec(tcol, tcol.element_type)
        return _type_changes(source_element, target_element, ctx, column)
    return [], False


def _type_changes(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    ctx: _EvalContext,
    column: str,
) -> tuple[list[SchemaChange], bool]:
    if scol.canonical_type is CanonicalType.NULL or scol.untyped_text:
        return [], False
    if scol.canonical_type is tcol.canonical_type:
        return _same_canonical_changes(scol, tcol, ctx, column)
    return _different_canonical_changes(scol, tcol, ctx, column)


def _nullability_changes(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    contract: SchemaContract,
    column: str,
) -> list[SchemaChange]:
    if tcol.nullable is None:
        return []
    policy = contract.nullability
    if tcol.nullable is not False:
        if scol.nullable is False and tcol.nullable is True:
            severity: Severity = 'error' if policy == 'strict' else 'info'
            return [
                SchemaChange(
                    column=column,
                    kind=ChangeKind.NULLABILITY_WIDENED,
                    severity=severity,
                    message='Target column is nullable but source is NOT NULL',
                )
            ]
        return []
    if scol.canonical_type is CanonicalType.NULL or scol.nullable is True:
        severity = 'error' if policy in {'strict', 'allow_widening'} else 'warning'
        return [
            SchemaChange(
                column=column,
                kind=ChangeKind.NULLABILITY_NARROWED,
                severity=severity,
                message=('Source column is nullable but target column is NOT NULL'),
            )
        ]
    if scol.nullable is None:
        severity_map: dict[NullabilityPolicy, Severity] = {
            'strict': 'error',
            'allow_widening': 'warning',
            'ignore': 'info',
        }
        return [
            SchemaChange(
                column=column,
                kind=ChangeKind.NULLABILITY_NARROWED,
                severity=severity_map[policy],
                message=(
                    'Source column nullability is unknown but target column is NOT NULL'
                ),
            )
        ]
    return []


def _matched_column_changes(
    scol: ColumnSpec,
    tcol: ColumnSpec,
    ctx: _EvalContext,
    column: str,
) -> tuple[list[SchemaChange], bool]:
    type_changes, should_cast = _type_changes(scol, tcol, ctx, column)
    null_changes = _nullability_changes(scol, tcol, ctx.contract, column)
    return [*type_changes, *null_changes], should_cast


def evaluate_schema_contract(
    source: SchemaSpec,
    target: SchemaSpec,
    contract: SchemaContract,
    *,
    allow_target_ddl: bool = True,
) -> SchemaDiff:
    """Compare a source schema against a target schema under a contract."""
    eff_src = _apply_type_overrides(source, contract, target_dialect=target.dialect)
    target_by_name = target.by_name
    eff_by_name = eff_src.by_name
    common_src = [name for name in eff_src.names if name in target_by_name]
    common_tgt = [name for name in target.names if name in eff_by_name]
    reordered = common_src != common_tgt

    changes: list[SchemaChange] = []
    reorder = _reorder_change(common_src, common_tgt, contract)
    if reorder is not None:
        changes.append(reorder)

    new_changes, columns_to_add, ignored = _new_column_changes(
        eff_src,
        target_by_name,
        contract,
        allow_target_ddl=allow_target_ddl,
    )
    changes.extend(new_changes)

    missing_changes, omitted = _missing_column_changes(eff_by_name, target, contract)
    changes.extend(missing_changes)

    if target.columns and not common_src:
        changes.append(
            SchemaChange(
                column='',
                kind=ChangeKind.TYPE_INCOMPATIBLE,
                severity='error',
                message='No incoming source columns match any target column',
            )
        )

    ctx = _EvalContext(
        contract=contract,
        source_dialect=eff_src.dialect,
        target_dialect=target.dialect,
    )
    cast_columns: dict[str, ColumnSpec] = {}
    for name in common_src:
        col_changes, should_cast = _matched_column_changes(
            eff_by_name[name], target_by_name[name], ctx, name
        )
        changes.extend(col_changes)
        if should_cast:
            cast_columns[name] = target_by_name[name]

    return SchemaDiff(
        changes=tuple(changes),
        matched_columns=tuple(common_src),
        columns_to_add=tuple(columns_to_add),
        ignored_source_columns=tuple(ignored),
        omitted_defaulted_columns=tuple(omitted),
        cast_columns=cast_columns,
        reordered=reordered,
    )


__all__ = [
    'CanonicalType',
    'ChangeKind',
    'ChangedColumnPolicy',
    'ColumnSpec',
    'Dialect',
    'MissingColumnPolicy',
    'NewColumnPolicy',
    'NullabilityPolicy',
    'PrecisionPolicy',
    'SchemaChange',
    'SchemaContract',
    'SchemaContractError',
    'SchemaDiff',
    'SchemaSpec',
    'Severity',
    'column_spec_to_bigquery_field',
    'column_spec_to_postgres_ddl',
    'evaluate_schema_contract',
    'parse_bigquery_type',
    'parse_postgres_type',
    'schema_from_arrow',
    'schema_from_bigquery_fields',
    'schema_from_dataframe',
    'schema_from_postgres_columns',
]
