"""Fail-closed dialect translation guard for AirSQL cross-dialect SQL.

The guard answers one question: can a statement authored for one dialect be
executed on another without changing its meaning? It never transpiles
speculatively. Every construct whose cross-dialect semantics are unproven is
refused, and each refusal carries a category, a stable code and remediation.

SQLGlot is a lazy dependency. It is only loaded (through
:mod:`airsql.analysis._adapter`) when the authored and execution dialects
differ, so same-dialect native preservation costs nothing and no SQLGlot
expression or exception ever reaches a public AirSQL type.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from airsql.analysis._adapter import (
    iter_scope_selected_sources,
    normalize_dialect,
    parse_predicate_expression,
    parse_single_query,
    table_identifier_from_exp,
)
from airsql.analysis._schema import NormalizedSchemaCatalog
from airsql.analysis.types import (
    AnalysisDialect,
    SQLAnalysisError,
    SQLParseError,
    TableIdentifier,
)
from airsql.planner.capabilities import redact_secrets

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from airsql.analysis.types import SchemaCatalogInput

type _Node = Any
type _TableKey = tuple[str | None, str | None, str]
type _ColumnTypeKey = tuple[_TableKey | None, str]
type _ColumnEntry = tuple[str, frozenset[str]]

_QUERY_MODE = 'query'
_PREDICATE_MODE = 'predicate'
_MAX_DIVERGENCES = 20
_FLOAT_CHARS = frozenset({'.', 'e', 'E'})

_TEXT_TYPES: frozenset[str] = frozenset({
    'text',
    'string',
    'varchar',
    'char',
    'bpchar',
    'citext',
    'nvarchar',
    'nchar',
    'name',
})
_NUMERIC_TYPES: frozenset[str] = frozenset({
    'numeric',
    'decimal',
    'bignumeric',
    'bigdecimal',
    'float',
    'float64',
    'double',
    'real',
})
_TEMPORAL_TYPES: frozenset[str] = frozenset({
    'timestamp',
    'timestamptz',
    'timestamp_tz',
    'timestamp_ltz',
    'timestamp_ntz',
    'datetime',
    'time',
})
_JSON_TYPES: frozenset[str] = frozenset({'json', 'jsonb'})

_DECIMAL_FUNCTIONS: frozenset[str] = frozenset({
    'round',
    'trunc',
    'truncate',
    'ceil',
    'ceiling',
    'floor',
    'pow',
    'power',
    'sqrt',
    'exp',
    'ln',
    'log',
})
_TIMEZONE_FUNCTIONS: frozenset[str] = frozenset({
    'now',
    'clock_timestamp',
    'statement_timestamp',
    'transaction_timestamp',
    'current_timestamp',
    'current_date',
    'current_time',
    'localtime',
    'localtimestamp',
    'date_trunc',
    'timestamp_trunc',
    'datetime_trunc',
    'extract',
    'date_part',
    'timezone',
    'from_utc_timestamp',
    'to_utc_timestamp',
    'to_timestamp',
    'timestamp',
    'timestamptz',
    'datetime',
})
_TEXT_FUNCTIONS: frozenset[str] = frozenset({
    'like',
    'ilike',
    'similar_to',
    'regexp_like',
    'regexp_ilike',
    'regexp_contains',
    'collate',
    'concat',
    'concat_ws',
    'lower',
    'upper',
    'initcap',
    'trim',
    'btrim',
    'ltrim',
    'rtrim',
    'substring',
    'substr',
    'position',
    'strpos',
    'char_length',
    'character_length',
    'length',
    'left',
    'right',
    'replace',
})

_SAFE_NODE_NAMES: frozenset[str] = frozenset({
    'Alias',
    'And',
    'Between',
    'Boolean',
    'CTE',
    'Case',
    'Coalesce',
    'Column',
    'Count',
    'DataType',
    'Distinct',
    'EQ',
    'Except',
    'From',
    'GT',
    'GTE',
    'Group',
    'Having',
    'Identifier',
    'If',
    'In',
    'Intersect',
    'Is',
    'JSONPath',
    'JSONPathFilter',
    'JSONPathKey',
    'JSONPathPart',
    'JSONPathRecursive',
    'JSONPathRoot',
    'JSONPathScript',
    'JSONPathSelector',
    'JSONPathSlice',
    'JSONPathSubscript',
    'JSONPathUnion',
    'JSONPathWildcard',
    'Join',
    'LT',
    'LTE',
    'Limit',
    'Literal',
    'NEQ',
    'Neg',
    'Not',
    'Null',
    'Offset',
    'Or',
    'Order',
    'Parameter',
    'Paren',
    'Placeholder',
    'Select',
    'SetOperation',
    'Star',
    'Subquery',
    'Sum',
    'Table',
    'TableAlias',
    'Tuple',
    'Union',
    'Var',
    'When',
    'Where',
    'With',
})

_EXOTIC_JOIN_TOKENS: tuple[str, ...] = (
    'LATERAL',
    'NATURAL',
    'SEMI',
    'ANTI',
)

_REMEDIATION: dict[str, str] = {
    'integer_division': (
        'cast operands explicitly (for example CAST(a AS DOUBLE)) or use '
        'numeric literals'
    ),
    'decimal_precision': (
        'quantize and round explicitly in the execution dialect instead of '
        'translating numeric math'
    ),
    'timezone': (
        "make the time zone explicit (for example AT TIME ZONE 'UTC') and "
        'avoid session-dependent time functions'
    ),
    'null_ordering': ('add an explicit NULLS FIRST or NULLS LAST to every ORDER BY'),
    'text_comparison': (
        'use binary-safe comparisons or move the comparison into the execution dialect'
    ),
    'cast': (
        'rely on column types instead of casts, or keep the cast inside the '
        'execution dialect'
    ),
    'json': (
        'use a JSON access path supported by both dialects, or extract JSON '
        'before the translation boundary'
    ),
    'unproven_construct': (
        'restrict the statement to the proven construct subset or run it in '
        'its authored dialect'
    ),
    'dialect_syntax': ('remove dialect-specific syntax or rewrite it as portable SQL'),
}


class DialectCategory(StrEnum):
    """Semantic categories in which SQL dialects silently diverge."""

    INTEGER_DIVISION = 'integer_division'
    DECIMAL_PRECISION = 'decimal_precision'
    TIMEZONE = 'timezone'
    NULL_ORDERING = 'null_ordering'
    TEXT_COMPARISON = 'text_comparison'
    CAST = 'cast'
    JSON = 'json'
    UNPROVEN_CONSTRUCT = 'unproven_construct'
    DIALECT_SYNTAX = 'dialect_syntax'


class TranslationStatus(StrEnum):
    """Outcome of a dialect translation guard."""

    PRESERVED_NATIVE = 'preserved_native'
    PROVEN_EQUIVALENT = 'proven_equivalent'
    REFUSED = 'refused'


_SEMANTIC_CATEGORIES: tuple[DialectCategory, ...] = (
    DialectCategory.INTEGER_DIVISION,
    DialectCategory.DECIMAL_PRECISION,
    DialectCategory.TIMEZONE,
    DialectCategory.NULL_ORDERING,
    DialectCategory.TEXT_COMPARISON,
    DialectCategory.CAST,
    DialectCategory.JSON,
)


@dataclass(frozen=True, slots=True, kw_only=True)
class DialectDivergence:
    """One proven or potential semantic divergence between dialects."""

    category: DialectCategory
    code: str
    message: str
    expression_sql: str | None = None
    authored_dialect: AnalysisDialect
    execution_dialect: AnalysisDialect
    remediation: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', redact_secrets(self.code))
        object.__setattr__(self, 'message', redact_secrets(self.message))
        if self.expression_sql is not None:
            object.__setattr__(
                self, 'expression_sql', redact_secrets(self.expression_sql)
            )
        if self.remediation is not None:
            object.__setattr__(self, 'remediation', redact_secrets(self.remediation))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'category': self.category.value,
            'code': self.code,
            'message': self.message,
            'expression_sql': self.expression_sql,
            'authored_dialect': self.authored_dialect,
            'execution_dialect': self.execution_dialect,
            'remediation': self.remediation,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class DialectTranslationPolicy:
    """Policy knobs controlling what a dialect guard accepts."""

    preserve_native: bool = True
    allow_proven_translation: bool = True
    require_explicit_null_ordering: bool = True
    allow_text_equality: bool = True

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'preserve_native': self.preserve_native,
            'allow_proven_translation': self.allow_proven_translation,
            'require_explicit_null_ordering': (self.require_explicit_null_ordering),
            'allow_text_equality': self.allow_text_equality,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class DialectGuardResult:
    """Immutable outcome of a dialect translation guard."""

    authored_dialect: AnalysisDialect
    execution_dialect: AnalysisDialect
    status: TranslationStatus
    original_sql: str
    sql: str | None
    preserved_verbatim: bool
    reason: str
    divergences: tuple[DialectDivergence, ...] = ()
    checked_categories: tuple[DialectCategory, ...] = _SEMANTIC_CATEGORIES

    def __post_init__(self) -> None:
        object.__setattr__(self, 'reason', redact_secrets(self.reason))
        object.__setattr__(self, 'divergences', tuple(self.divergences))
        object.__setattr__(self, 'checked_categories', tuple(self.checked_categories))

    @property
    def is_safe(self) -> bool:
        """Return True when the translation was not refused."""
        return self.status is not TranslationStatus.REFUSED

    def require_safe(self) -> str:
        """Return the executable SQL or raise when the guard refused."""
        if self.status is TranslationStatus.REFUSED or self.sql is None:
            raise UnprovenDialectTranslationError(self)
        return self.sql

    def explain(self) -> str:
        """Return a human-readable, redacted explanation of the outcome."""
        lines = [
            f'dialect guard: {self.authored_dialect} -> '
            f'{self.execution_dialect} ({self.status.value})',
            f'reason: {self.reason}',
            f'checked: {", ".join(category.value for category in self.checked_categories)}',
        ]
        if self.preserved_verbatim:
            lines.append('sql: preserved verbatim')
        for divergence in self.divergences:
            entry = f'- [{divergence.category.value}/{divergence.code}]'
            if divergence.expression_sql:
                entry += f' {divergence.expression_sql}'
            lines.append(entry)
            lines.append(f'  {divergence.message}')
            if divergence.remediation:
                lines.append(f'  remediation: {divergence.remediation}')
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'authored_dialect': self.authored_dialect,
            'execution_dialect': self.execution_dialect,
            'status': self.status.value,
            'original_sql': redact_secrets(self.original_sql),
            'sql': redact_secrets(self.sql) if self.sql is not None else None,
            'preserved_verbatim': self.preserved_verbatim,
            'reason': self.reason,
            'divergences': [item.to_dict() for item in self.divergences],
            'checked_categories': [
                category.value for category in self.checked_categories
            ],
        }


class UnprovenDialectTranslationError(SQLAnalysisError):
    """Raised when a guard refuses a cross-dialect translation."""

    def __init__(
        self,
        result: DialectGuardResult,
        *,
        code: str = 'unproven_dialect_translation',
        diagnostics: tuple[Any, ...] = (),
    ) -> None:
        self.result = result
        self.divergences = result.divergences
        self.sql = result.sql
        cats = ', '.join(sorted({item.category.value for item in result.divergences}))
        suffix = f' ({cats})' if cats else ''
        super().__init__(
            f'Refused {result.authored_dialect} -> '
            f'{result.execution_dialect} translation: '
            f'{len(result.divergences)} divergence(s){suffix}',
            code=code,
            diagnostics=diagnostics,
        )


def guard_dialect_translation(
    sql: str,
    *,
    authored_dialect: str,
    execution_dialect: str,
    policy: DialectTranslationPolicy | None = None,
    schema: SchemaCatalogInput | None = None,
    strict: bool = False,
) -> DialectGuardResult:
    """Guard a complete SQL statement against cross-dialect drift."""
    return _guard(
        sql,
        authored_dialect=authored_dialect,
        execution_dialect=execution_dialect,
        policy=policy,
        schema=schema,
        strict=strict,
        mode=_QUERY_MODE,
    )


def guard_predicate_translation(
    predicate_sql: str,
    *,
    authored_dialect: str,
    execution_dialect: str,
    policy: DialectTranslationPolicy | None = None,
    schema: SchemaCatalogInput | None = None,
    strict: bool = False,
) -> DialectGuardResult:
    """Guard a standalone boolean predicate against cross-dialect drift."""
    return _guard(
        predicate_sql,
        authored_dialect=authored_dialect,
        execution_dialect=execution_dialect,
        policy=policy,
        schema=schema,
        strict=strict,
        mode=_PREDICATE_MODE,
    )


def _guard(
    text: str,
    *,
    authored_dialect: str,
    execution_dialect: str,
    policy: DialectTranslationPolicy | None,
    schema: SchemaCatalogInput | None,
    strict: bool,
    mode: str,
) -> DialectGuardResult:
    authored = normalize_dialect(authored_dialect)
    execution = normalize_dialect(execution_dialect)
    resolved = policy if policy is not None else DialectTranslationPolicy()
    original = _require_sql(text)
    if authored == execution:
        return _guard_native(original, dialect=authored, policy=resolved, mode=mode)
    return _guard_translation(
        original,
        authored=authored,
        execution=execution,
        policy=resolved,
        schema=schema,
        strict=strict,
        mode=mode,
    )


def _require_sql(text: str) -> str:
    if not isinstance(text, str) or not text.strip():
        raise SQLParseError('SQL must be a non-empty string')
    return text


def _guard_native(
    text: str,
    *,
    dialect: AnalysisDialect,
    policy: DialectTranslationPolicy,
    mode: str,
) -> DialectGuardResult:
    if policy.preserve_native:
        return DialectGuardResult(
            authored_dialect=dialect,
            execution_dialect=dialect,
            status=TranslationStatus.PRESERVED_NATIVE,
            original_sql=text,
            sql=text,
            preserved_verbatim=True,
            reason='authored and execution dialects match; SQL preserved verbatim',
        )
    expr, _rt = _parse_input(text, dialect=dialect, mode=mode)
    rendered = _render(expr, dialect)
    if rendered is None:
        raise SQLParseError('Failed to re-render a validated statement')
    return DialectGuardResult(
        authored_dialect=dialect,
        execution_dialect=dialect,
        status=TranslationStatus.PRESERVED_NATIVE,
        original_sql=text,
        sql=rendered,
        preserved_verbatim=False,
        reason='authored and execution dialects match; SQL re-rendered from a parse',
    )


def _guard_translation(
    text: str,
    *,
    authored: AnalysisDialect,
    execution: AnalysisDialect,
    policy: DialectTranslationPolicy,
    schema: SchemaCatalogInput | None,
    strict: bool,
    mode: str,
) -> DialectGuardResult:
    if not policy.allow_proven_translation:
        refusal = _refusal(
            text,
            authored=authored,
            execution=execution,
            divergences=(
                _standalone_divergence(
                    DialectCategory.DIALECT_SYNTAX,
                    'cross_dialect_disabled',
                    'Cross-dialect translation is disabled by policy',
                    authored=authored,
                    execution=execution,
                ),
            ),
            reason='cross-dialect translation is disabled by policy',
        )
        return _finalize(refusal, strict=strict)
    expr, rt = _parse_input(text, dialect=authored, mode=mode)
    ctx = _build_context(
        expr,
        rt,
        authored=authored,
        execution=execution,
        policy=policy,
        schema=schema,
        mode=mode,
        text=text,
    )
    divergences = _collect_divergences(expr, ctx)
    if divergences:
        refusal = _refusal(
            text,
            authored=authored,
            execution=execution,
            divergences=divergences,
            reason=f'{len(divergences)} unproven divergence(s) detected',
        )
        return _finalize(refusal, strict=strict)
    rendered = _render(expr, execution)
    if rendered is None:
        refusal = _refusal(
            text,
            authored=authored,
            execution=execution,
            divergences=(
                _standalone_divergence(
                    DialectCategory.DIALECT_SYNTAX,
                    'render_failed',
                    'The execution dialect could not render the statement',
                    authored=authored,
                    execution=execution,
                ),
            ),
            reason='execution dialect could not render the statement',
        )
        return _finalize(refusal, strict=strict)
    return DialectGuardResult(
        authored_dialect=authored,
        execution_dialect=execution,
        status=TranslationStatus.PROVEN_EQUIVALENT,
        original_sql=text,
        sql=rendered,
        preserved_verbatim=False,
        reason='no divergence in any checked semantic category',
    )


def _refusal(
    text: str,
    *,
    authored: AnalysisDialect,
    execution: AnalysisDialect,
    divergences: tuple[DialectDivergence, ...],
    reason: str,
) -> DialectGuardResult:
    return DialectGuardResult(
        authored_dialect=authored,
        execution_dialect=execution,
        status=TranslationStatus.REFUSED,
        original_sql=text,
        sql=None,
        preserved_verbatim=False,
        divergences=divergences,
        reason=reason,
    )


def _finalize(result: DialectGuardResult, *, strict: bool) -> DialectGuardResult:
    if strict and not result.is_safe:
        raise UnprovenDialectTranslationError(result)
    return result


def _parse_input(
    text: str, *, dialect: AnalysisDialect, mode: str
) -> tuple[_Node, _Node]:
    if mode == _PREDICATE_MODE:
        return parse_predicate_expression(text, dialect=dialect)
    expr, _kind, rt = parse_single_query(text, dialect=dialect)
    return expr, rt


def _render(expr: _Node, dialect: AnalysisDialect) -> str | None:
    try:
        return str(expr.sql(dialect=dialect))
    except Exception:  # noqa: BLE001
        return None


@dataclass(frozen=True, slots=True)
class _NodeGroups:
    """SQLGlot classes grouped by the divergence they signal."""

    integer_division: tuple[type, ...]
    decimal: tuple[type, ...]
    arithmetic: tuple[type, ...]
    timezone: tuple[type, ...]
    ordered: tuple[type, ...]
    text: tuple[type, ...]
    range_comparison: tuple[type, ...]
    equality: tuple[type, ...]
    cast: tuple[type, ...]
    json: tuple[type, ...]
    distinct: tuple[type, ...]
    join: tuple[type, ...]
    lateral: tuple[type, ...]


@dataclass(frozen=True, slots=True)
class _GuardContext:
    """Immutable state shared by every per-node check."""

    rt: _Node
    groups: _NodeGroups
    known: tuple[type, ...]
    authored_dialect: AnalysisDialect
    execution_dialect: AnalysisDialect
    policy: DialectTranslationPolicy
    column_types: Mapping[_ColumnTypeKey, frozenset[str]]
    known_tables: frozenset[_TableKey]
    aliases: Mapping[str, frozenset[_TableKey]]
    explicit_orders: frozenset[int]
    node_column_types: Mapping[int, frozenset[str]]
    has_scope_types: bool


def _exp_types(rt: _Node, *names: str) -> tuple[type, ...]:
    resolved: list[type] = []
    for name in names:
        candidate = getattr(rt.exp, name, None)
        if isinstance(candidate, type):
            resolved.append(candidate)
    return tuple(resolved)


def _node_groups(rt: _Node) -> _NodeGroups:
    return _NodeGroups(
        integer_division=_exp_types(rt, 'Div', 'IntDiv', 'Mod', 'SafeDivide'),
        decimal=_exp_types(
            rt, 'Round', 'Trunc', 'Ceil', 'Floor', 'Pow', 'Sqrt', 'Exp', 'Ln', 'Log'
        ),
        arithmetic=_exp_types(rt, 'Add', 'Sub', 'Mul'),
        timezone=_exp_types(
            rt,
            'AtTimeZone',
            'TimeZone',
            'CurrentTimestamp',
            'CurrentDate',
            'CurrentTime',
            'Localtime',
            'Localtimestamp',
            'DateTrunc',
            'TimestampTrunc',
            'Extract',
            'Interval',
            'DateAdd',
            'DateSub',
            'DateDiff',
            'TsOrDsToDate',
            'StrToTime',
            'TimeToStr',
            'Timestamp',
            'Date',
            'Time',
        ),
        ordered=_exp_types(rt, 'Ordered'),
        text=_exp_types(
            rt,
            'ILike',
            'Like',
            'SimilarTo',
            'RegexpLike',
            'RegexpILike',
            'Collate',
            'DPipe',
            'Concat',
            'ConcatWs',
            'Lower',
            'Upper',
            'Initcap',
            'Trim',
            'Substring',
            'StrPosition',
            'Length',
        ),
        range_comparison=_exp_types(
            rt, 'LT', 'LTE', 'GT', 'GTE', 'Between', 'Ordered', 'Min', 'Max'
        ),
        equality=_exp_types(rt, 'EQ', 'NEQ', 'In'),
        cast=_exp_types(rt, 'Cast', 'TryCast', 'SafeCast'),
        json=_exp_types(
            rt,
            'JSONExtract',
            'JSONExtractScalar',
            'JSONBExtract',
            'JSONBExtractScalar',
            'JSONBContains',
            'JSONPath',
            'ParseJSON',
            'JSONObject',
            'JSONArray',
            'JSONValue',
            'ToJSON',
        ),
        distinct=_exp_types(rt, 'Distinct'),
        join=_exp_types(rt, 'Join'),
        lateral=_exp_types(rt, 'Lateral'),
    )


def _known_node_types(groups: _NodeGroups) -> tuple[type, ...]:
    entries = (
        groups.integer_division,
        groups.decimal,
        groups.arithmetic,
        groups.timezone,
        groups.ordered,
        groups.text,
        groups.range_comparison,
        groups.equality,
        groups.cast,
        groups.json,
        groups.distinct,
        groups.join,
        groups.lateral,
    )
    ordered: dict[type, None] = {}
    for entry in entries:
        for node_type in entry:
            ordered[node_type] = None
    return tuple(ordered)


def _build_context(
    expr: _Node,
    rt: _Node,
    *,
    authored: AnalysisDialect,
    execution: AnalysisDialect,
    policy: DialectTranslationPolicy,
    schema: SchemaCatalogInput | None,
    mode: str,
    text: str,
) -> _GuardContext:
    groups = _node_groups(rt)
    catalog = NormalizedSchemaCatalog.from_input(schema, dialect=authored)
    column_types, known_tables = _type_index(catalog, dialect=authored)
    node_column_types, has_scope_types = _scope_column_types(
        expr, rt, authored=authored, catalog=catalog
    )
    return _GuardContext(
        rt=rt,
        groups=groups,
        known=_known_node_types(groups),
        authored_dialect=authored,
        execution_dialect=execution,
        policy=policy,
        column_types=column_types,
        known_tables=known_tables,
        aliases=_alias_targets(expr, rt, dialect=authored),
        explicit_orders=_explicit_order_ids(
            text, expr=expr, authored=authored, mode=mode, rt=rt
        ),
        node_column_types=node_column_types,
        has_scope_types=has_scope_types,
    )


def _normalize_type(raw: str) -> str:
    text = str(raw).strip().lower()
    for separator in ('(', ' '):
        text = text.split(separator, 1)[0]
    return text


def _part_key(value: str, *, dialect: AnalysisDialect, quoted: bool) -> str:
    if dialect == 'bigquery' or quoted:
        return value
    return value.lower()


def _column_key(name: str, *, dialect: AnalysisDialect, quoted: bool) -> str:
    if dialect == 'bigquery':
        return name.lower()
    return name if quoted else name.lower()


def _add_column_types(
    index: dict[_ColumnTypeKey, frozenset[str]],
    key: _ColumnTypeKey,
    types: frozenset[str],
) -> None:
    index[key] = index.get(key, frozenset()) | types


def _type_index(
    catalog: NormalizedSchemaCatalog,
    *,
    dialect: AnalysisDialect,
) -> tuple[dict[_ColumnTypeKey, frozenset[str]], frozenset[_TableKey]]:
    index: dict[_ColumnTypeKey, frozenset[str]] = {}
    known_tables: set[_TableKey] = set()
    for table in catalog.tables:
        full_key = table.identifier.normalized_key(dialect)
        known_tables.add(full_key)
        unqualified_key: _TableKey = (None, None, full_key[2])
        for name, col_type in table.columns:
            column = _column_key(
                str(name),
                dialect=dialect,
                quoted=name in table.quoted_columns,
            )
            types = frozenset({_normalize_type(col_type)})
            _add_column_types(index, (full_key, column), types)
            if unqualified_key != full_key:
                _add_column_types(index, (unqualified_key, column), types)
            _add_column_types(index, (None, column), types)
    return index, frozenset(known_tables)


def _alias_targets(
    expr: _Node, rt: _Node, *, dialect: AnalysisDialect
) -> dict[str, frozenset[_TableKey]]:
    targets: dict[str, set[_TableKey]] = {}
    for table in expr.find_all(rt.exp.Table):
        try:
            identifier = table_identifier_from_exp(table, dialect=dialect)
        except SQLParseError:
            continue
        full_key = identifier.normalized_key(dialect)
        if not full_key[2]:
            continue
        targets.setdefault(full_key[2], set()).add(full_key)
        alias_name = str(table.alias or '')
        if alias_name:
            alias_expr = table.args.get('alias')
            alias_id = getattr(alias_expr, 'this', None)
            alias_quoted = bool(getattr(alias_id, 'quoted', False))
            alias_key = _part_key(alias_name, dialect=dialect, quoted=alias_quoted)
            if alias_key:
                targets.setdefault(alias_key, set()).add(full_key)
    return {key: frozenset(values) for key, values in targets.items()}


def _other_dialect(dialect: AnalysisDialect) -> AnalysisDialect:
    return 'bigquery' if dialect == 'postgres' else 'postgres'


def _ordering_signature(node: _Node) -> tuple[bool, object]:
    return (bool(node.args.get('desc')), node.args.get('nulls_first'))


def _explicit_order_ids(
    text: str,
    *,
    expr: _Node,
    authored: AnalysisDialect,
    mode: str,
    rt: _Node,
) -> frozenset[int]:
    """Return ids of ORDER BY nodes whose NULLS clause is written explicitly.

    SQLGlot fills ``nulls_first`` with the authored dialect default, so
    explicitness is recovered by parsing the same text with the other
    supported dialect: implicit clauses disagree (the defaults are opposite),
    explicit clauses agree. Any parse failure keeps the clause implicit, which
    is the fail-closed answer.
    """
    ordered_cls = getattr(rt.exp, 'Ordered', None)
    if not isinstance(ordered_cls, type):
        return frozenset()
    authored_nodes = list(expr.find_all(ordered_cls))
    if not authored_nodes:
        return frozenset()
    try:
        other_expr, _rt = _parse_input(
            text, dialect=_other_dialect(authored), mode=mode
        )
    except SQLAnalysisError:
        return frozenset()
    other_nodes = list(other_expr.find_all(ordered_cls))
    if len(other_nodes) != len(authored_nodes):
        return frozenset()
    return frozenset(
        id(node)
        for node, other in zip(authored_nodes, other_nodes, strict=True)
        if _ordering_signature(node) == _ordering_signature(other)
    )


def _function_name(node: _Node) -> str:
    name = getattr(node, 'name', '')
    return str(name).lower() if name else ''


def _isinstance_any(node: _Node, types: tuple[type, ...]) -> bool:
    return bool(types) and isinstance(node, types)


def _is_anonymous_named(node: _Node, ctx: _GuardContext, names: frozenset[str]) -> bool:
    if not isinstance(node, ctx.rt.exp.Anonymous):
        return False
    return _function_name(node) in names


def _lookup_table_column_types(
    table_key: _TableKey,
    column: str,
    ctx: _GuardContext,
) -> frozenset[str]:
    exact = ctx.column_types.get((table_key, column))
    if exact is not None:
        return exact
    if table_key in ctx.known_tables:
        return frozenset()
    unqualified: _TableKey = (None, None, table_key[2])
    return ctx.column_types.get((unqualified, column), frozenset())


def _column_table_key(node: _Node, *, dialect: AnalysisDialect) -> _TableKey | None:
    table_name = str(node.table or '')
    if not table_name:
        return None
    schema_name = str(node.db or '') or None
    catalog_name = str(node.catalog or '') or None
    if catalog_name is not None and schema_name is None:
        return None
    return TableIdentifier(
        name=table_name,
        schema=schema_name,
        catalog=catalog_name,
        quoted_name=bool(getattr(node.args.get('table'), 'quoted', False)),
        quoted_schema=bool(getattr(node.args.get('db'), 'quoted', False)),
        quoted_catalog=bool(getattr(node.args.get('catalog'), 'quoted', False)),
    ).normalized_key(dialect)


def _column_types(node: _Node, ctx: _GuardContext) -> frozenset[str]:
    if ctx.has_scope_types:
        return ctx.node_column_types.get(id(node), frozenset())
    return _global_column_types(node, ctx)


def _global_column_types(node: _Node, ctx: _GuardContext) -> frozenset[str]:
    name = str(node.name or '')
    if not name:
        return frozenset()
    column = _column_key(
        name,
        dialect=ctx.authored_dialect,
        quoted=bool(getattr(node.this, 'quoted', False)),
    )
    table_name = str(node.table or '')
    if not table_name:
        return ctx.column_types.get((None, column), frozenset())
    if node.db or node.catalog:
        full_key = _column_table_key(node, dialect=ctx.authored_dialect)
        if full_key is None:
            return frozenset()
        return _lookup_table_column_types(full_key, column, ctx)
    qualifier = _part_key(
        table_name,
        dialect=ctx.authored_dialect,
        quoted=bool(getattr(node.args.get('table'), 'quoted', False)),
    )
    targets = ctx.aliases.get(qualifier)
    if not targets:
        return frozenset()
    merged: set[str] = set()
    for target in targets:
        merged.update(_lookup_table_column_types(target, column, ctx))
    return frozenset(merged)


@dataclass(frozen=True, slots=True)
class _ScopeTypes:
    """Output columns of one query scope, in projection order."""

    ordered: tuple[_ColumnEntry, ...]
    by_name: Mapping[str, frozenset[str]]


_EMPTY_SCOPE_TYPES = _ScopeTypes(ordered=(), by_name={})

_UNION_CHILD_NAMES: tuple[str, ...] = (
    'Add',
    'Case',
    'Coalesce',
    'If',
    'Max',
    'Min',
    'Mul',
    'Sub',
)
_CLAUSE_REFERENCE_NAMES: tuple[str, ...] = ('Group', 'Having', 'Order')
_CHILD_SCOPE_NAMES: tuple[str, ...] = (
    'cte_scopes',
    'derived_table_scopes',
    'set_operation_scopes',
    'subquery_scopes',
    'udtf_scopes',
    'union_scopes',
)


def _scope_types(ordered: tuple[_ColumnEntry, ...]) -> _ScopeTypes:
    """Build scope output columns with a union index over duplicate names."""
    by_name: dict[str, frozenset[str]] = {}
    for key, types in ordered:
        if key:
            by_name[key] = by_name.get(key, frozenset()) | types
    return _ScopeTypes(ordered=ordered, by_name=by_name)


def _alias_keys(name: str) -> tuple[str, ...]:
    """Return alias lookup keys; aliases match case-insensitively."""
    folded = name.lower()
    return (name,) if folded == name else (name, folded)


def _find_source(
    sources: Mapping[str, _ScopeTypes], qualifier: str
) -> _ScopeTypes | None:
    """Return the selected source bound to a table alias, if any."""
    for key in _alias_keys(qualifier):
        found = sources.get(key)
        if found is not None:
            return found
    return None


def _identifier_key(identifier: _Node, *, dialect: AnalysisDialect) -> str:
    name = str(getattr(identifier, 'this', '') or '')
    if not name:
        return ''
    return _column_key(
        name,
        dialect=dialect,
        quoted=bool(getattr(identifier, 'quoted', False)),
    )


def _column_reference_key(column: _Node, *, dialect: AnalysisDialect) -> str:
    return _column_key(
        str(column.name or ''),
        dialect=dialect,
        quoted=bool(getattr(column.this, 'quoted', False)),
    )


def _source_column_types(
    source: _ScopeTypes, column: _Node, *, dialect: AnalysisDialect
) -> frozenset[str]:
    key = _column_reference_key(column, dialect=dialect)
    return source.by_name.get(key, frozenset())


def _unqualified_types(
    sources: Mapping[str, _ScopeTypes], column: _Node, *, dialect: AnalysisDialect
) -> frozenset[str]:
    key = _column_reference_key(column, dialect=dialect)
    merged: set[str] = set()
    for source in sources.values():
        merged.update(source.by_name.get(key, frozenset()))
    return frozenset(merged)


def _unique_sources(
    sources: Mapping[str, _ScopeTypes],
) -> tuple[_ScopeTypes, ...]:
    seen: set[int] = set()
    unique: list[_ScopeTypes] = []
    for source in sources.values():
        if id(source) in seen:
            continue
        seen.add(id(source))
        unique.append(source)
    return tuple(unique)


def _star_entries(
    sources: Mapping[str, _ScopeTypes],
) -> tuple[_ColumnEntry, ...]:
    entries: list[_ColumnEntry] = []
    for source in _unique_sources(sources):
        entries.extend(source.ordered)
    return tuple(entries)


def _remap_entries(
    ordered: tuple[_ColumnEntry, ...], names: tuple[str, ...]
) -> tuple[_ColumnEntry, ...]:
    limit = min(len(names), len(ordered))
    return tuple((names[index], ordered[index][1]) for index in range(limit))


def _merge_branch_entries(
    branches: list[_ScopeTypes],
) -> tuple[_ColumnEntry, ...]:
    merged = list(branches[0].ordered)
    for branch in branches[1:]:
        merged = [
            (
                name,
                types
                | (
                    branch.ordered[index][1]
                    if index < len(branch.ordered)
                    else frozenset()
                ),
            )
            for index, (name, types) in enumerate(merged)
        ]
    return tuple(merged)


def _declared_column_aliases(
    scope: _Node, rt: _Node, *, dialect: AnalysisDialect
) -> tuple[str, ...]:
    """Return explicitly declared output column aliases for a nested scope."""
    expression = scope.expression
    node = expression if isinstance(expression, rt.exp.Subquery) else expression.parent
    if not isinstance(node, (rt.exp.CTE, rt.exp.Subquery)):
        return ()
    alias = node.args.get('alias')
    columns = getattr(alias, 'columns', None) if alias is not None else None
    if not columns:
        return ()
    keys = (_identifier_key(column, dialect=dialect) for column in columns)
    return tuple(key for key in keys if key)


def _query_node_types(rt: _Node) -> tuple[type, ...]:
    resolved = (getattr(rt.exp, name, None) for name in ('Select', 'SetOperation'))
    return tuple(node_type for node_type in resolved if isinstance(node_type, type))


def _child_scopes(scope: _Node) -> tuple[_Node, ...]:
    children: list[_Node] = []
    for name in _CHILD_SCOPE_NAMES:
        children.extend(getattr(scope, name, ()) or ())
    return tuple(children)


def _is_star_column(column: _Node, rt: _Node) -> bool:
    return isinstance(column.this, rt.exp.Star)


def _is_clause_reference(column: _Node, rt: _Node) -> bool:
    resolved = (getattr(rt.exp, name, None) for name in _CLAUSE_REFERENCE_NAMES)
    return any(
        isinstance(node_type, type) and column.find_ancestor(node_type) is not None
        for node_type in resolved
    )


def _expression_args(
    node: _Node, keys: tuple[str, ...], rt: _Node
) -> tuple[_Node, ...]:
    values = (node.args.get(key) for key in keys)
    return tuple(value for value in values if isinstance(value, rt.exp.Expression))


def _case_value_children(node: _Node, rt: _Node) -> tuple[_Node, ...]:
    values = [node.args.get('default')]
    values.extend(branch.args.get('true') for branch in node.args.get('ifs') or ())
    return tuple(value for value in values if isinstance(value, rt.exp.Expression))


def _union_node_types(rt: _Node) -> tuple[type, ...]:
    resolved = (getattr(rt.exp, name, None) for name in _UNION_CHILD_NAMES)
    return tuple(node_type for node_type in resolved if isinstance(node_type, type))


def _union_children(node: _Node, rt: _Node) -> tuple[_Node, ...]:
    """Return value operands whose types flow into a result expression."""
    if isinstance(node, rt.exp.Case):
        return _case_value_children(node, rt)
    if isinstance(node, rt.exp.If):
        return _expression_args(node, ('true', 'false'), rt)
    if isinstance(node, _union_node_types(rt)):
        return tuple(
            child
            for child in node.iter_expressions()
            if isinstance(child, rt.exp.Expression)
        )
    return ()


def _literal_types(node: _Node) -> frozenset[str]:
    if node.is_string:
        return frozenset({'text'})
    if _looks_float(str(node.this)):
        return frozenset({'numeric'})
    return frozenset()


class _ScopeTypeResolver:
    """Propagate column types bottom-up through nested query scopes."""

    __slots__ = (
        '_authored',
        '_memo',
        '_node_types',
        '_rt',
        '_table_columns',
        '_visiting',
    )

    def __init__(
        self,
        rt: _Node,
        *,
        authored: AnalysisDialect,
        table_columns: Mapping[_TableKey, tuple[_ColumnEntry, ...]],
    ) -> None:
        self._rt = rt
        self._authored = authored
        self._table_columns = table_columns
        self._node_types: dict[int, frozenset[str]] = {}
        self._memo: dict[int, _ScopeTypes] = {}
        self._visiting: set[int] = set()

    @property
    def node_types(self) -> dict[int, frozenset[str]]:
        """Return resolved types for every column node of every scope."""
        return self._node_types

    def resolve(self, scope: _Node) -> _ScopeTypes:
        """Return the output columns of ``scope``, resolving children first."""
        key = id(scope)
        cached = self._memo.get(key)
        if cached is not None:
            return cached
        if key in self._visiting:
            return _EMPTY_SCOPE_TYPES
        self._visiting.add(key)
        try:
            computed = self._compute(scope)
        finally:
            self._visiting.discard(key)
        self._memo[key] = computed
        return computed

    def _compute(self, scope: _Node) -> _ScopeTypes:
        for child in _child_scopes(scope):
            self.resolve(child)
        sources = self._local_sources(scope)
        expression = scope.expression
        if isinstance(expression, self._rt.exp.SetOperation):
            output = self._set_operation_types(scope)
        else:
            self._resolve_scope_columns(expression, sources, parent=scope.parent)
            output = self._projection_types(expression, sources)
        self._resolve_output_references(expression, output)
        return output

    def _set_operation_types(self, scope: _Node) -> _ScopeTypes:
        branches = [self.resolve(child) for child in _child_scopes(scope)]
        if not branches:
            return _EMPTY_SCOPE_TYPES
        return _scope_types(_merge_branch_entries(branches))

    def _local_sources(self, scope: _Node) -> dict[str, _ScopeTypes]:
        sources: dict[str, _ScopeTypes] = {}
        for alias, source_obj in iter_scope_selected_sources(scope, self._rt):
            types = self._source_types(source_obj)
            for key in _alias_keys(str(alias)):
                sources[key] = types
        return sources

    def _source_types(self, source_obj: _Node) -> _ScopeTypes:
        if isinstance(source_obj, self._rt.exp.Table):
            return self._table_types(source_obj)
        if isinstance(source_obj, self._rt.scope_cls):
            return self._scope_source_types(source_obj)
        return _EMPTY_SCOPE_TYPES

    def _scope_source_types(self, scope: _Node) -> _ScopeTypes:
        resolved = self.resolve(scope)
        names = _declared_column_aliases(scope, self._rt, dialect=self._authored)
        if not names:
            return resolved
        return _scope_types(_remap_entries(resolved.ordered, names))

    def _table_types(self, table: _Node) -> _ScopeTypes:
        try:
            identifier = table_identifier_from_exp(table, dialect=self._authored)
        except SQLParseError:
            return _EMPTY_SCOPE_TYPES
        full_key = identifier.normalized_key(self._authored)
        ordered = self._table_columns.get(full_key)
        if ordered is None:
            ordered = self._table_columns.get((None, None, full_key[2]), ())
        return _scope_types(ordered)

    def _owned_columns(self, expression: _Node) -> tuple[_Node, ...]:
        query_types = _query_node_types(self._rt)
        return tuple(
            column
            for column in expression.find_all(self._rt.exp.Column)
            if column.find_ancestor(*query_types) is expression
        )

    def _resolve_scope_columns(
        self,
        expression: _Node,
        sources: Mapping[str, _ScopeTypes],
        *,
        parent: _Node | None,
    ) -> None:
        for column in self._owned_columns(expression):
            if _is_star_column(column, self._rt):
                continue
            resolved = self._resolve_column(column, sources, parent=parent)
            if resolved is not None:
                self._node_types[id(column)] = resolved

    def _resolve_column(
        self,
        column: _Node,
        sources: Mapping[str, _ScopeTypes],
        *,
        parent: _Node | None,
    ) -> frozenset[str] | None:
        qualifier = str(column.table or '')
        if qualifier:
            source = _find_source(sources, qualifier)
            if source is not None:
                return _source_column_types(source, column, dialect=self._authored)
            return self._correlated_types(parent, column)
        local = _unqualified_types(sources, column, dialect=self._authored)
        if local:
            return local
        return self._correlated_types(parent, column) or None

    def _correlated_types(self, parent: _Node | None, column: _Node) -> frozenset[str]:
        qualifier = str(column.table or '')
        scope = parent
        while scope is not None:
            sources = self._local_sources(scope)
            source = _find_source(sources, qualifier) if qualifier else None
            if source is not None:
                return _source_column_types(source, column, dialect=self._authored)
            if not qualifier:
                types = _unqualified_types(sources, column, dialect=self._authored)
                if types:
                    return types
            scope = scope.parent
        return frozenset()

    def _projection_types(
        self, expression: _Node, sources: Mapping[str, _ScopeTypes]
    ) -> _ScopeTypes:
        entries: list[_ColumnEntry] = []
        for projection in expression.expressions:
            entries.extend(self._projection_entries(projection, sources))
        return _scope_types(tuple(entries))

    def _projection_entries(
        self, projection: _Node, sources: Mapping[str, _ScopeTypes]
    ) -> tuple[_ColumnEntry, ...]:
        exp = self._rt.exp
        if isinstance(projection, exp.Star):
            return _star_entries(sources)
        if isinstance(projection, exp.Column) and _is_star_column(projection, self._rt):
            source = _find_source(sources, str(projection.table or ''))
            return () if source is None else source.ordered
        name = self._projection_name(projection)
        if not name:
            return ()
        return ((name, self._infer_types(projection)),)

    def _projection_name(self, projection: _Node) -> str:
        exp = self._rt.exp
        if isinstance(projection, exp.Alias):
            return _identifier_key(projection.args.get('alias'), dialect=self._authored)
        if isinstance(projection, exp.Column):
            return _column_reference_key(projection, dialect=self._authored)
        name = str(getattr(projection, 'alias_or_name', '') or '')
        return _column_key(name, dialect=self._authored, quoted=False) if name else ''

    def _infer_types(self, node: _Node) -> frozenset[str]:
        exp = self._rt.exp
        if isinstance(node, exp.Column):
            return self._node_types.get(id(node), frozenset())
        if isinstance(node, exp.Literal):
            return _literal_types(node)
        if isinstance(node, (exp.Paren, exp.Alias, exp.Neg)):
            return self._infer_types(node.this)
        children = _union_children(node, self._rt)
        return frozenset().union(*(self._infer_types(child) for child in children))

    def _resolve_output_references(
        self, expression: _Node, output: _ScopeTypes
    ) -> None:
        for column in self._owned_columns(expression):
            if id(column) in self._node_types or _is_star_column(column, self._rt):
                continue
            if column.table or not _is_clause_reference(column, self._rt):
                continue
            key = _column_reference_key(column, dialect=self._authored)
            if key in output.by_name:
                self._node_types[id(column)] = output.by_name[key]


def _merge_column_entries(
    groups: Sequence[tuple[_ColumnEntry, ...]],
) -> tuple[_ColumnEntry, ...]:
    merged: dict[str, set[str]] = {}
    for entries in groups:
        for col_name, types in entries:
            merged.setdefault(col_name, set()).update(types)
    return tuple(
        (col_name, frozenset(types)) for col_name, types in sorted(merged.items())
    )


def _table_column_index(
    catalog: NormalizedSchemaCatalog, *, dialect: AnalysisDialect
) -> dict[_TableKey, tuple[_ColumnEntry, ...]]:
    exact: dict[_TableKey, tuple[_ColumnEntry, ...]] = {}
    for table in catalog.tables:
        full_key = table.identifier.normalized_key(dialect)
        exact[full_key] = tuple(
            (
                _column_key(
                    str(name),
                    dialect=dialect,
                    quoted=name in table.quoted_columns,
                ),
                frozenset({_normalize_type(col_type)}),
            )
            for name, col_type in table.columns
        )
    by_name: dict[str, list[tuple[_ColumnEntry, ...]]] = {}
    for full_key, entries in exact.items():
        by_name.setdefault(full_key[2], []).append(entries)
    index = dict(exact)
    for name, groups in by_name.items():
        unqualified = (None, None, name)
        if unqualified not in exact:
            index[unqualified] = (
                groups[0] if len(groups) == 1 else _merge_column_entries(groups)
            )
    return index


def _root_scope(expr: _Node, rt: _Node) -> _Node | None:
    try:
        return rt.build_scope(expr)
    except Exception:  # noqa: BLE001
        return None


def _scope_column_types(
    expr: _Node,
    rt: _Node,
    *,
    authored: AnalysisDialect,
    catalog: NormalizedSchemaCatalog,
) -> tuple[Mapping[int, frozenset[str]], bool]:
    root = _root_scope(expr, rt)
    if root is None:
        return {}, False
    resolver = _ScopeTypeResolver(
        rt,
        authored=authored,
        table_columns=_table_column_index(catalog, dialect=authored),
    )
    resolver.resolve(root)
    return resolver.node_types, True


def _column_has_type(node: _Node, ctx: _GuardContext, types: frozenset[str]) -> bool:
    return bool(_column_types(node, ctx) & types)


def _looks_float(text: str) -> bool:
    return any(char in _FLOAT_CHARS for char in text)


def _is_float_operand(node: _Node, ctx: _GuardContext) -> bool:
    if isinstance(node, ctx.rt.exp.Neg):
        return _is_float_operand(node.this, ctx)
    if isinstance(node, ctx.rt.exp.Literal):
        return not node.is_string and _looks_float(str(node.this))
    if isinstance(node, ctx.rt.exp.Column):
        return _column_has_type(node, ctx, _NUMERIC_TYPES)
    return False


def _is_text_operand(node: _Node, ctx: _GuardContext) -> bool:
    if isinstance(node, (ctx.rt.exp.Paren, ctx.rt.exp.Alias)):
        return _is_text_operand(node.this, ctx)
    if isinstance(node, ctx.rt.exp.Literal):
        return bool(node.is_string)
    if isinstance(node, ctx.rt.exp.Column):
        return _column_has_type(node, ctx, _TEXT_TYPES)
    return False


def _has_float_operand(node: _Node, ctx: _GuardContext) -> bool:
    return any(_is_float_operand(child, ctx) for child in node.iter_expressions())


def _has_text_operand(node: _Node, ctx: _GuardContext) -> bool:
    return any(_is_text_operand(child, ctx) for child in node.iter_expressions())


def _divergence(
    category: DialectCategory,
    code: str,
    message: str,
    node: _Node,
    ctx: _GuardContext,
) -> DialectDivergence:
    return DialectDivergence(
        category=category,
        code=code,
        message=message,
        expression_sql=_render(node, ctx.authored_dialect),
        authored_dialect=ctx.authored_dialect,
        execution_dialect=ctx.execution_dialect,
        remediation=_REMEDIATION.get(code),
    )


def _standalone_divergence(
    category: DialectCategory,
    code: str,
    message: str,
    *,
    authored: AnalysisDialect,
    execution: AnalysisDialect,
) -> DialectDivergence:
    return DialectDivergence(
        category=category,
        code=code,
        message=message,
        authored_dialect=authored,
        execution_dialect=execution,
        remediation=_REMEDIATION.get(code),
    )


def _check_integer_division(
    node: _Node, ctx: _GuardContext
) -> tuple[DialectDivergence, ...]:
    if not _isinstance_any(node, ctx.groups.integer_division):
        return ()
    return (
        _divergence(
            DialectCategory.INTEGER_DIVISION,
            'integer_division',
            'Division, integer division and modulo differ in truncation, '
            'result type and sign handling between dialects',
            node,
            ctx,
        ),
    )


def _check_decimal_precision(
    node: _Node, ctx: _GuardContext
) -> tuple[DialectDivergence, ...]:
    if _isinstance_any(node, ctx.groups.decimal) or _is_anonymous_named(
        node, ctx, _DECIMAL_FUNCTIONS
    ):
        return (
            _divergence(
                DialectCategory.DECIMAL_PRECISION,
                'decimal_precision',
                'Numeric rounding and math functions differ in precision, '
                'scale and result type',
                node,
                ctx,
            ),
        )
    if _isinstance_any(node, ctx.groups.arithmetic) and _has_float_operand(node, ctx):
        return (
            _divergence(
                DialectCategory.DECIMAL_PRECISION,
                'decimal_arithmetic',
                'Arithmetic on decimal or floating point operands differs in '
                'precision and rounding',
                node,
                ctx,
            ),
        )
    return ()


def _check_timezone(node: _Node, ctx: _GuardContext) -> tuple[DialectDivergence, ...]:
    if _isinstance_any(node, ctx.groups.timezone) or _is_anonymous_named(
        node, ctx, _TIMEZONE_FUNCTIONS
    ):
        return (
            _divergence(
                DialectCategory.TIMEZONE,
                'timezone',
                'Time zone handling, session time zone and truncation differ '
                'between dialects',
                node,
                ctx,
            ),
        )
    if isinstance(node, ctx.rt.exp.Column) and _column_has_type(
        node, ctx, _TEMPORAL_TYPES
    ):
        return (
            _divergence(
                DialectCategory.TIMEZONE,
                'timezone',
                'Temporal column semantics depend on the dialect time zone model',
                node,
                ctx,
            ),
        )
    return ()


def _check_null_ordering(
    node: _Node, ctx: _GuardContext
) -> tuple[DialectDivergence, ...]:
    if not ctx.policy.require_explicit_null_ordering:
        return ()
    if not _isinstance_any(node, ctx.groups.ordered):
        return ()
    if node.args.get('nulls_first') is None or id(node) in ctx.explicit_orders:
        return ()
    return (
        _divergence(
            DialectCategory.NULL_ORDERING,
            'null_ordering',
            'ORDER BY without NULLS FIRST or NULLS LAST: the dialects place '
            'NULLs on opposite ends of the result',
            node,
            ctx,
        ),
    )


def _check_text_comparison(
    node: _Node, ctx: _GuardContext
) -> tuple[DialectDivergence, ...]:
    if _isinstance_any(node, ctx.groups.text) or _is_anonymous_named(
        node, ctx, _TEXT_FUNCTIONS
    ):
        return (
            _divergence(
                DialectCategory.TEXT_COMPARISON,
                'text_comparison',
                'String functions, collation and concatenation semantics differ '
                'between dialects',
                node,
                ctx,
            ),
        )
    if _isinstance_any(node, ctx.groups.range_comparison) and _has_text_operand(
        node, ctx
    ):
        return (
            _divergence(
                DialectCategory.TEXT_COMPARISON,
                'text_ordering',
                'Ordering, range or min/max over text depends on collation, '
                'which differs between dialects',
                node,
                ctx,
            ),
        )
    if _isinstance_any(node, ctx.groups.equality) and _has_text_operand(node, ctx):
        return _check_text_equality(node, ctx)
    return ()


def _check_text_equality(
    node: _Node, ctx: _GuardContext
) -> tuple[DialectDivergence, ...]:
    if ctx.policy.allow_text_equality:
        return ()
    return (
        _divergence(
            DialectCategory.TEXT_COMPARISON,
            'text_equality',
            'Text equality is disabled by policy: collation and '
            'trailing-space semantics may differ',
            node,
            ctx,
        ),
    )


def _check_cast(node: _Node, ctx: _GuardContext) -> tuple[DialectDivergence, ...]:
    if not _isinstance_any(node, ctx.groups.cast):
        return ()
    return (
        _divergence(
            DialectCategory.CAST,
            'cast',
            'Casts differ in output type, overflow behaviour and failure mode',
            node,
            ctx,
        ),
    )


def _check_json(node: _Node, ctx: _GuardContext) -> tuple[DialectDivergence, ...]:
    if _isinstance_any(node, ctx.groups.json) or _is_json_function(node, ctx):
        return (
            _divergence(
                DialectCategory.JSON,
                'json',
                'JSON access paths and constructors differ between dialects',
                node,
                ctx,
            ),
        )
    if isinstance(node, ctx.rt.exp.Column) and _column_has_type(node, ctx, _JSON_TYPES):
        return (
            _divergence(
                DialectCategory.JSON,
                'json',
                'JSON column access depends on dialect-specific JSON semantics',
                node,
                ctx,
            ),
        )
    return ()


def _is_json_function(node: _Node, ctx: _GuardContext) -> bool:
    if not isinstance(node, ctx.rt.exp.Anonymous):
        return False
    return 'json' in _function_name(node)


def _is_known_function(node: _Node, ctx: _GuardContext) -> bool:
    return (
        _is_anonymous_named(node, ctx, _DECIMAL_FUNCTIONS)
        or _is_anonymous_named(node, ctx, _TIMEZONE_FUNCTIONS)
        or _is_anonymous_named(node, ctx, _TEXT_FUNCTIONS)
        or _is_json_function(node, ctx)
    )


def _exotic_join(node: _Node) -> bool:
    parts = ' '.join(
        str(node.args.get(key) or '') for key in ('side', 'kind', 'method')
    ).upper()
    return any(token in parts for token in _EXOTIC_JOIN_TOKENS)


def _check_dialect_syntax(
    node: _Node, ctx: _GuardContext
) -> tuple[DialectDivergence, ...]:
    found: list[DialectDivergence] = []
    if _isinstance_any(node, ctx.groups.distinct) and (node.args.get('on') is not None):
        found.append(
            _divergence(
                DialectCategory.DIALECT_SYNTAX,
                'dialect_syntax',
                'DISTINCT ON has no equivalent in the execution dialect',
                node,
                ctx,
            ),
        )
    if _isinstance_any(node, ctx.groups.join) and _exotic_join(node):
        found.append(
            _divergence(
                DialectCategory.DIALECT_SYNTAX,
                'dialect_syntax',
                'LATERAL, NATURAL, SEMI and ANTI joins have no equivalent in '
                'the execution dialect',
                node,
                ctx,
            ),
        )
    if _isinstance_any(node, ctx.groups.lateral):
        found.append(
            _divergence(
                DialectCategory.DIALECT_SYNTAX,
                'dialect_syntax',
                'LATERAL joins have no equivalent in the execution dialect',
                node,
                ctx,
            ),
        )
    return tuple(found)


def _check_unproven(node: _Node, ctx: _GuardContext) -> tuple[DialectDivergence, ...]:
    name = type(node).__name__
    if (
        name in _SAFE_NODE_NAMES
        or _isinstance_any(node, ctx.known)
        or _is_known_function(node, ctx)
    ):
        return ()
    return (
        _divergence(
            DialectCategory.UNPROVEN_CONSTRUCT,
            'unproven_construct',
            f'Construct {name} is outside the proven translation subset',
            node,
            ctx,
        ),
    )


type _Check = Callable[[_Node, _GuardContext], tuple[DialectDivergence, ...]]

_CHECKS: tuple[_Check, ...] = (
    _check_integer_division,
    _check_decimal_precision,
    _check_timezone,
    _check_null_ordering,
    _check_text_comparison,
    _check_cast,
    _check_json,
    _check_dialect_syntax,
    _check_unproven,
)


def _collect_divergences(
    expr: _Node, ctx: _GuardContext
) -> tuple[DialectDivergence, ...]:
    found: list[DialectDivergence] = []
    for node in expr.walk():
        if not isinstance(node, ctx.rt.exp.Expression):
            continue
        for check in _CHECKS:
            found.extend(check(node, ctx))
    return _dedupe(found)


def _dedupe(found: list[DialectDivergence]) -> tuple[DialectDivergence, ...]:
    unique: dict[tuple[str, str, str | None], DialectDivergence] = {}
    for item in found:
        unique.setdefault((item.category.value, item.code, item.expression_sql), item)
    ordered = sorted(
        unique.values(),
        key=lambda item: (
            item.category.value,
            item.code,
            item.expression_sql or '',
        ),
    )
    return tuple(ordered[:_MAX_DIVERGENCES])


__all__ = [
    'DialectCategory',
    'DialectDivergence',
    'DialectGuardResult',
    'DialectTranslationPolicy',
    'TranslationStatus',
    'UnprovenDialectTranslationError',
    'guard_dialect_translation',
    'guard_predicate_translation',
]
