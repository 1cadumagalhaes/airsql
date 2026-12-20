"""Sound projection pruning and predicate pushdown for AirSQL planning.

Rewrites are strictly conservative: a column is pruned only when the table's
schema is known and every reference in the query scope is accounted for, and a
predicate is pushed only to a non-nullable, directly selected physical table
with no unsafe barriers or unproven cross-dialect drift.

SQLGlot is loaded lazily through :mod:`airsql.analysis._adapter`. Importing
this module never imports ``sqlglot`` and no SQLGlot AST node or exception
ever reaches a public return value.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

from airsql.analysis._adapter import (
    find_scope_source,
    identifier_needs_quoting,
    iter_scope_selected_sources,
    normalize_dialect,
    parse_predicate_expression,
    parse_single_query,
    table_identifier_from_exp,
)
from airsql.analysis._schema import NormalizedSchemaCatalog, NormalizedTableSchema
from airsql.analysis.types import (
    AnalysisDialect,
    ScopeKind,
    SQLParseError,
    TableIdentifier,
)
from airsql.planner.capabilities import redact_secrets
from airsql.planner.dialect import (
    DialectTranslationPolicy,
    TranslationStatus,
    guard_predicate_translation,
)

if TYPE_CHECKING:
    from airsql.analysis._adapter import _SQLGlotRuntime
    from airsql.analysis.types import SchemaCatalogInput
    from airsql.table import Table

type _Node = Any
type _BytesMethod = Literal[
    'column_bytes', 'type_weighted', 'proportional', 'unavailable'
]

_DUMMY_ROW_ALIAS = '__airsql_row'
_DEFAULT_TYPE_WEIGHT = 8
_SINGLE_SOURCE_COUNT = 1
_AMBIGUOUS_COUNT = 2
_BYTES_METHOD_COLUMN: _BytesMethod = 'column_bytes'
_BYTES_METHOD_WEIGHTED: _BytesMethod = 'type_weighted'
_BYTES_METHOD_PROPORTIONAL: _BytesMethod = 'proportional'
_BYTES_METHOD_UNAVAILABLE: _BytesMethod = 'unavailable'

_NATURAL_JOIN_KIND = 'NATURAL'
_UNSUPPORTED_JOIN_TOKENS: frozenset[str] = frozenset({
    'LATERAL',
    _NATURAL_JOIN_KIND,
    'SEMI',
    'ANTI',
})
_BARRIER_SELECT_ARGS: tuple[str, ...] = (
    'group',
    'having',
    'windows',
    'limit',
    'offset',
    'fetch',
    'distinct',
    'qualify',
    'sample',
)
_VOLATILE_NODE_NAMES: frozenset[str] = frozenset({
    'CurrentDate',
    'CurrentTime',
    'CurrentTimestamp',
    'CurrentUser',
    'Localtime',
    'Localtimestamp',
    'Rand',
    'SessionUser',
    'Uuid',
})
_VOLATILE_FUNCTION_NAMES: frozenset[str] = frozenset({
    'CLOCK_TIMESTAMP',
    'CURRENT_DATE',
    'CURRENT_TIME',
    'CURRENT_TIMESTAMP',
    'CURRVAL',
    'GEN_RANDOM_UUID',
    'LOCALTIMESTAMP',
    'NEXTVAL',
    'NOW',
    'RAND',
    'RANDOM',
    'SETVAL',
    'STATEMENT_TIMESTAMP',
    'TRANSACTION_TIMESTAMP',
    'UUID',
})
_TYPE_WEIGHTS: dict[str, int] = {
    'bigint': 8,
    'bignumeric': 8,
    'bigdecimal': 8,
    'blob': 32,
    'bool': 1,
    'boolean': 1,
    'bpchar': 32,
    'bytea': 32,
    'bytes': 32,
    'char': 32,
    'citext': 32,
    'date': 4,
    'datetime': 8,
    'decimal': 8,
    'double': 8,
    'float': 4,
    'float4': 4,
    'float8': 8,
    'float64': 8,
    'int': 4,
    'int1': 1,
    'int2': 4,
    'int4': 4,
    'int8': 8,
    'int64': 8,
    'integer': 4,
    'interval': 16,
    'json': 32,
    'jsonb': 32,
    'name': 32,
    'nchar': 32,
    'numeric': 8,
    'nvarchar': 32,
    'real': 4,
    'smallint': 4,
    'string': 32,
    'text': 32,
    'time': 8,
    'timestamp': 8,
    'timestamp_ltz': 8,
    'timestamp_ntz': 8,
    'timestamp_tz': 8,
    'timestamptz': 8,
    'tinyint': 1,
    'uuid': 16,
    'varchar': 32,
}


class PushdownRejectionCode(StrEnum):
    """Machine-readable reasons a predicate could not be pushed down."""

    NULLABLE_OUTER_JOIN_SIDE = 'nullable_outer_join_side'
    MULTI_SOURCE_PREDICATE = 'multi_source_predicate'
    UNSAFE_CLAUSE_BARRIER = 'unsafe_clause_barrier'
    CONTAINS_SUBQUERY = 'contains_subquery'
    NON_DETERMINISTIC_OR_VOLATILE = 'non_deterministic_or_volatile'
    UNPROVEN_CROSS_DIALECT = 'unproven_cross_dialect'
    AMBIGUOUS_OR_UNRESOLVED_COLUMN = 'ambiguous_or_unresolved_column'
    UNSUPPORTED_JOIN_KIND = 'unsupported_join_kind'
    DISABLED_BY_POLICY = 'disabled_by_policy'


def _validate_non_negative_int(value: int | None, field_name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f'{field_name} must be a non-negative integer, got {value!r}')
    return value


@dataclass(frozen=True, slots=True, kw_only=True)
class TableStatistics:
    """Optional size statistics used to estimate bytes avoided."""

    row_count: int | None = None
    total_bytes: int | None = None
    column_bytes: Mapping[str, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _validate_non_negative_int(self.row_count, 'row_count')
        _validate_non_negative_int(self.total_bytes, 'total_bytes')
        normalized: dict[str, int] = {}
        for col, size in self.column_bytes.items():
            checked = _validate_non_negative_int(size, f'column_bytes[{col!r}]')
            if checked is None:
                raise ValueError(f'column_bytes[{col!r}] must not be None')
            normalized[str(col)] = checked
        object.__setattr__(self, 'column_bytes', MappingProxyType(normalized))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'row_count': self.row_count,
            'total_bytes': self.total_bytes,
            'column_bytes': dict(self.column_bytes),
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class PushdownOptions:
    """Configuration knobs for projection pruning and predicate pushdown."""

    enable_projection_pruning: bool = True
    enable_predicate_pushdown: bool = True
    dialect_policy: DialectTranslationPolicy | None = None
    default_catalog: str | None = None
    default_schema: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'enable_projection_pruning': self.enable_projection_pruning,
            'enable_predicate_pushdown': self.enable_predicate_pushdown,
            'dialect_policy': (
                self.dialect_policy.to_dict()
                if self.dialect_policy is not None
                else None
            ),
            'default_catalog': self.default_catalog,
            'default_schema': self.default_schema,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class PredicateDecision:
    """Decision recorded for one top-level WHERE conjunct."""

    predicate_sql: str
    pushed: bool
    target_source: TableIdentifier | None = None
    target_alias: str | None = None
    target_binding_name: str | None = None
    pushed_sql: str | None = None
    target_dialect: AnalysisDialect | None = None
    rejection_code: PushdownRejectionCode | None = None
    reason: str

    def __post_init__(self) -> None:
        object.__setattr__(self, 'reason', redact_secrets(self.reason))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'predicate_sql': redact_secrets(self.predicate_sql),
            'pushed': self.pushed,
            'target_source': (
                self.target_source.to_dict() if self.target_source is not None else None
            ),
            'target_alias': self.target_alias,
            'target_binding_name': self.target_binding_name,
            'pushed_sql': (
                redact_secrets(self.pushed_sql) if self.pushed_sql is not None else None
            ),
            'target_dialect': self.target_dialect,
            'rejection_code': (
                self.rejection_code.value if self.rejection_code is not None else None
            ),
            'reason': self.reason,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class SourceOptimizationPlan:
    """Optimization outcome for one physical table occurrence in a query."""

    source: TableIdentifier
    alias: str
    binding_name: str | None = None
    dialect: AnalysisDialect
    available_columns: tuple[str, ...] = ()
    projected_columns: tuple[str, ...] = ()
    required_columns: tuple[str, ...] = ()
    predicate_columns: tuple[str, ...] = ()
    pruned_columns: tuple[str, ...] = ()
    projection_pruned: bool = False
    projection_reason: str
    pushed_predicates: tuple[str, ...] = ()
    source_select_sql: str | None = None
    estimated_bytes_before: int | None = None
    estimated_bytes_after: int | None = None
    estimated_bytes_avoided: int | None = None
    bytes_estimate_method: _BytesMethod = _BYTES_METHOD_UNAVAILABLE

    def __post_init__(self) -> None:
        object.__setattr__(
            self, 'projection_reason', redact_secrets(self.projection_reason)
        )
        object.__setattr__(self, 'available_columns', tuple(self.available_columns))
        object.__setattr__(self, 'projected_columns', tuple(self.projected_columns))
        object.__setattr__(self, 'required_columns', tuple(self.required_columns))
        object.__setattr__(self, 'predicate_columns', tuple(self.predicate_columns))
        object.__setattr__(self, 'pruned_columns', tuple(self.pruned_columns))
        object.__setattr__(self, 'pushed_predicates', tuple(self.pushed_predicates))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'source': self.source.to_dict(),
            'alias': self.alias,
            'binding_name': self.binding_name,
            'dialect': self.dialect,
            'available_columns': list(self.available_columns),
            'projected_columns': list(self.projected_columns),
            'required_columns': list(self.required_columns),
            'predicate_columns': list(self.predicate_columns),
            'pruned_columns': list(self.pruned_columns),
            'projection_pruned': self.projection_pruned,
            'projection_reason': self.projection_reason,
            'pushed_predicates': [redact_secrets(p) for p in self.pushed_predicates],
            'source_select_sql': (
                redact_secrets(self.source_select_sql)
                if self.source_select_sql is not None
                else None
            ),
            'estimated_bytes_before': self.estimated_bytes_before,
            'estimated_bytes_after': self.estimated_bytes_after,
            'estimated_bytes_avoided': self.estimated_bytes_avoided,
            'bytes_estimate_method': self.bytes_estimate_method,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class OptimizationMetrics:
    """Aggregate column, predicate, and byte-avoidance metrics for a query."""

    total_available_columns: int
    total_required_columns: int
    total_pruned_columns: int
    predicates_evaluated: int
    predicates_pushed: int
    predicates_retained: int
    estimated_bytes_before: int | None = None
    estimated_bytes_after: int | None = None
    estimated_bytes_avoided: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'total_available_columns': self.total_available_columns,
            'total_required_columns': self.total_required_columns,
            'total_pruned_columns': self.total_pruned_columns,
            'predicates_evaluated': self.predicates_evaluated,
            'predicates_pushed': self.predicates_pushed,
            'predicates_retained': self.predicates_retained,
            'estimated_bytes_before': self.estimated_bytes_before,
            'estimated_bytes_after': self.estimated_bytes_after,
            'estimated_bytes_avoided': self.estimated_bytes_avoided,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class QueryOptimizationPlan:
    """Immutable plan returned by :func:`optimize_query_pushdown`."""

    dialect: AnalysisDialect
    original_sql: str
    optimized_sql: str
    modified: bool
    sources: tuple[SourceOptimizationPlan, ...]
    predicate_decisions: tuple[PredicateDecision, ...]
    metrics: OptimizationMetrics
    warnings: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'sources', tuple(self.sources))
        object.__setattr__(self, 'predicate_decisions', tuple(self.predicate_decisions))
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(warning) for warning in self.warnings),
        )

    def explain(self) -> str:
        """Return a human-readable, redacted explanation of the plan."""
        lines = [
            f'pushdown plan: dialect={self.dialect} modified={self.modified}',
            (
                f'columns: available={self.metrics.total_available_columns} '
                f'required={self.metrics.total_required_columns} '
                f'pruned={self.metrics.total_pruned_columns}'
            ),
            (
                f'predicates: evaluated={self.metrics.predicates_evaluated} '
                f'pushed={self.metrics.predicates_pushed} '
                f'retained={self.metrics.predicates_retained}'
            ),
        ]
        if self.metrics.estimated_bytes_avoided is not None:
            lines.append(
                f'bytes: before={self.metrics.estimated_bytes_before} '
                f'after={self.metrics.estimated_bytes_after} '
                f'avoided={self.metrics.estimated_bytes_avoided}'
            )
        lines.extend(
            f'- source {source.alias} ({source.source.qualified_name}, '
            f'{source.dialect}): pruned={len(source.pruned_columns)} '
            f'pushed={len(source.pushed_predicates)} [{source.projection_reason}]'
            for source in self.sources
        )
        for decision in self.predicate_decisions:
            status = 'PUSHED' if decision.pushed else 'RETAINED'
            code = (
                f' ({decision.rejection_code.value})'
                if decision.rejection_code is not None
                else ''
            )
            lines.append(
                f'- predicate [{status}{code}] {decision.predicate_sql}: '
                f'{decision.reason}'
            )
        lines.extend(f'! warning: {warning}' for warning in self.warnings)
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'dialect': self.dialect,
            'original_sql': redact_secrets(self.original_sql),
            'optimized_sql': redact_secrets(self.optimized_sql),
            'modified': self.modified,
            'sources': [source.to_dict() for source in self.sources],
            'predicate_decisions': [
                decision.to_dict() for decision in self.predicate_decisions
            ],
            'metrics': self.metrics.to_dict(),
            'warnings': list(self.warnings),
        }


@dataclass(frozen=True, slots=True)
class _PlanContext:
    dialect: AnalysisDialect
    rt: _SQLGlotRuntime
    schema_input: SchemaCatalogInput | None
    catalog: NormalizedSchemaCatalog
    table_lookup: Mapping[tuple[str | None, str | None, str], tuple[str, Table]]
    source_dialects: Mapping[str, AnalysisDialect]
    source_stats: Mapping[str, TableStatistics]
    options: PushdownOptions


@dataclass(frozen=True, slots=True)
class _ScopeVisit:
    scope: _Node
    path: tuple[str, ...]
    kind: ScopeKind


@dataclass(frozen=True, slots=True)
class _JoinAnalysis:
    nullable_aliases: frozenset[str]
    unsupported_kind: str | None
    has_natural_join: bool
    using_columns: frozenset[str]


@dataclass(frozen=True, slots=True)
class _PhysicalSource:
    alias: str
    alias_quoted: bool
    has_explicit_alias: bool
    table_expr: _Node
    raw_id: TableIdentifier
    resolved_id: TableIdentifier
    binding_name: str | None
    dialect: AnalysisDialect
    schema: NormalizedTableSchema | None
    stats: TableStatistics | None


@dataclass(slots=True)
class _PredicateOutcome:
    decision: PredicateDecision
    target_alias: str | None = None
    pushed_node: _Node | None = None
    pushed_sql: str | None = None
    retained_node: _Node | None = None


@dataclass(frozen=True, slots=True)
class _BytesEstimate:
    before: int | None
    after: int | None
    avoided: int | None
    method: _BytesMethod


@dataclass(frozen=True, slots=True)
class _ScopeColumnUsage:
    outer_by_alias: dict[str, set[str]]
    blocked_aliases: dict[str, str]


@dataclass(frozen=True, slots=True)
class _SourceRewrite:
    source: _PhysicalSource
    plan: SourceOptimizationPlan
    projected_cols: tuple[str, ...]
    can_prune: bool
    modified: bool


def optimize_query_pushdown(
    sql: str,
    *,
    dialect: str,
    schema: SchemaCatalogInput | None = None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None = None,
    source_dialects: Mapping[str, str] | None = None,
    source_stats: Mapping[str, TableStatistics] | None = None,
    options: PushdownOptions | None = None,
) -> QueryOptimizationPlan:
    """Compute a sound projection-pruning and predicate-pushdown plan.

    Args:
        sql: Single SQL ``SELECT`` or set-operation statement.
        dialect: Authored SQL dialect name (``postgres`` or ``bigquery``).
        schema: Optional schema catalog used to resolve columns and prune safely.
        table_bindings: Optional mapping or sequence of AirSQL ``Table`` objects.
        source_dialects: Optional per-source execution dialect overrides.
        source_stats: Optional per-source size statistics for byte estimates.
        options: Optional :class:`PushdownOptions` controlling rewrite behavior.

    Returns:
        An immutable :class:`QueryOptimizationPlan` with executable SQL preserved
        verbatim on its dataclass fields and secrets redacted in serialized views.
    """
    normalized_dialect = normalize_dialect(dialect)
    normalized_source_dialects = _normalize_source_dialects(source_dialects)
    original_sql = _validate_sql(sql)
    resolved_options = options if options is not None else PushdownOptions()
    expr, _kind, rt = parse_single_query(original_sql, dialect=normalized_dialect)
    catalog = NormalizedSchemaCatalog.from_input(
        schema,
        dialect=normalized_dialect,
        default_catalog=resolved_options.default_catalog,
        default_schema=resolved_options.default_schema,
    )
    ctx = _PlanContext(
        dialect=normalized_dialect,
        rt=rt,
        schema_input=schema,
        catalog=catalog,
        table_lookup=_build_table_lookup(
            table_bindings,
            dialect=normalized_dialect,
            default_catalog=resolved_options.default_catalog,
            default_schema=resolved_options.default_schema,
        ),
        source_dialects=normalized_source_dialects,
        source_stats=_normalize_stats_map(source_stats),
        options=resolved_options,
    )
    root_scope = rt.build_scope(expr)
    if root_scope is None:
        raise SQLParseError('SQL expression does not contain an analyzable query scope')
    visits = _collect_scope_visits(root_scope)
    source_plans: list[SourceOptimizationPlan] = []
    predicate_decisions: list[PredicateDecision] = []
    warnings: list[str] = []
    modified = False
    for visit in visits:
        if not isinstance(visit.scope.expression, rt.exp.Select):
            continue
        scope_modified, scope_sources, scope_preds, scope_warnings = _process_scope(
            visit, ctx
        )
        modified = modified or scope_modified
        source_plans.extend(scope_sources)
        predicate_decisions.extend(scope_preds)
        warnings.extend(scope_warnings)
    optimized_sql = expr.sql(dialect=normalized_dialect) if modified else original_sql
    metrics = _build_metrics(source_plans, predicate_decisions)
    return QueryOptimizationPlan(
        dialect=normalized_dialect,
        original_sql=original_sql,
        optimized_sql=optimized_sql,
        modified=modified,
        sources=tuple(source_plans),
        predicate_decisions=tuple(predicate_decisions),
        metrics=metrics,
        warnings=tuple(warnings),
    )


def _validate_sql(sql: str) -> str:
    if not isinstance(sql, str) or not sql.strip():
        raise SQLParseError('SQL must be a non-empty string')
    return sql


def _normalize_source_dialects(
    source_dialects: Mapping[str, str] | None,
) -> dict[str, AnalysisDialect]:
    if not source_dialects:
        return {}
    return {
        str(name): normalize_dialect(dialect_name)
        for name, dialect_name in source_dialects.items()
    }


def _normalize_stats_map(
    source_stats: Mapping[str, TableStatistics] | None,
) -> dict[str, TableStatistics]:
    if not source_stats:
        return {}
    return {str(name): stats for name, stats in source_stats.items()}


def _build_table_lookup(
    table_bindings: Mapping[str, Table] | Sequence[Table] | None,
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> dict[tuple[str | None, str | None, str], tuple[str, Table]]:
    if not table_bindings:
        return {}
    is_mapping = isinstance(table_bindings, Mapping)
    items = (
        [(str(name), table) for name, table in table_bindings.items()]
        if is_mapping
        else [(table.table_name, table) for table in table_bindings]
    )
    lookup: dict[tuple[str | None, str | None, str], tuple[str, Table]] = {}
    for binding_name, table in items:
        identifier = TableIdentifier.from_table(table, dialect=dialect)
        lookup.setdefault(identifier.normalized_key(dialect), (binding_name, table))
        resolved = identifier.with_defaults(
            default_catalog=default_catalog, default_schema=default_schema
        )
        if resolved is not identifier:
            lookup.setdefault(resolved.normalized_key(dialect), (binding_name, table))
        if is_mapping:
            try:
                logical_id = TableIdentifier.parse(binding_name, dialect=dialect)
            except ValueError:
                continue
            lookup.setdefault(logical_id.normalized_key(dialect), (binding_name, table))
            resolved_logical = logical_id.with_defaults(
                default_catalog=default_catalog, default_schema=default_schema
            )
            if resolved_logical is not logical_id:
                lookup.setdefault(
                    resolved_logical.normalized_key(dialect), (binding_name, table)
                )
    return lookup


def _collect_scope_visits(root_scope: _Node) -> tuple[_ScopeVisit, ...]:
    visits: list[_ScopeVisit] = []
    _append_scope_visit(visits, _ScopeVisit(root_scope, ('root',), ScopeKind.ROOT))
    return tuple(visits)


def _append_scope_visit(visits: list[_ScopeVisit], visit: _ScopeVisit) -> None:
    visits.append(visit)
    scope = visit.scope
    for index, cte in enumerate(getattr(scope, 'cte_scopes', ())):
        _append_scope_visit(
            visits, _ScopeVisit(cte, (*visit.path, f'cte:{index}'), ScopeKind.CTE)
        )
    for index, derived in enumerate(getattr(scope, 'derived_table_scopes', ())):
        _append_scope_visit(
            visits,
            _ScopeVisit(
                derived, (*visit.path, f'derived:{index}'), ScopeKind.DERIVED_TABLE
            ),
        )
    for index, sub in enumerate(getattr(scope, 'subquery_scopes', ())):
        _append_scope_visit(
            visits,
            _ScopeVisit(sub, (*visit.path, f'subquery:{index}'), ScopeKind.SUBQUERY),
        )
    branches = getattr(scope, 'set_operation_scopes', None)
    if branches is None:
        branches = getattr(scope, 'union_scopes', ())
    for index, branch in enumerate(branches):
        _append_scope_visit(
            visits,
            _ScopeVisit(branch, (*visit.path, f'union:{index}'), ScopeKind.UNION),
        )


def _process_scope(
    visit: _ScopeVisit, ctx: _PlanContext
) -> tuple[bool, list[SourceOptimizationPlan], list[PredicateDecision], list[str]]:
    scope = visit.scope
    selected = iter_scope_selected_sources(scope, ctx.rt)
    if not selected:
        return False, [], [], []
    join_info = _analyze_joins(scope.expression, ctx.rt)
    physical_sources = _extract_physical_sources(selected, ctx)
    physical_by_alias = {src.alias: src for src in physical_sources}
    warnings: list[str] = []
    if join_info.unsupported_kind is not None:
        warnings.append(
            f'Unsupported join kind {join_info.unsupported_kind} in scope '
            f'{":".join(visit.path)}; predicate pushdown skipped'
        )
    outcomes = _evaluate_scope_predicates(scope, physical_by_alias, join_info, ctx)
    pushed_by_alias: dict[str, list[_PredicateOutcome]] = {}
    retained_nodes: list[_Node] = []
    for outcome in outcomes:
        if outcome.target_alias is not None and outcome.pushed_node is not None:
            pushed_by_alias.setdefault(outcome.target_alias, []).append(outcome)
        elif outcome.retained_node is not None:
            retained_nodes.append(outcome.retained_node)
    usage = _analyze_column_usage(scope, selected, physical_by_alias, join_info, ctx)
    rewrites = [
        _plan_and_rewrite_source(
            src,
            pushed_by_alias.get(src.alias, []),
            usage,
            join_info,
            ctx,
        )
        for src in physical_sources
    ]
    any_modified = any(item.modified for item in rewrites)
    if any_modified:
        _apply_scope_rewrites(scope.expression, rewrites, retained_nodes, outcomes, ctx)
    return (
        any_modified,
        [item.plan for item in rewrites],
        [outcome.decision for outcome in outcomes],
        warnings,
    )


def _extract_physical_sources(
    selected: tuple[tuple[str, _Node], ...], ctx: _PlanContext
) -> list[_PhysicalSource]:
    sources: list[_PhysicalSource] = []
    for alias, source_obj in selected:
        if not isinstance(source_obj, ctx.rt.exp.Table):
            continue
        if not getattr(source_obj, 'name', ''):
            continue
        raw_id = table_identifier_from_exp(source_obj, dialect=ctx.dialect)
        resolved_id = raw_id.with_defaults(
            default_catalog=ctx.options.default_catalog,
            default_schema=ctx.options.default_schema,
        )
        binding = ctx.table_lookup.get(
            resolved_id.normalized_key(ctx.dialect)
        ) or ctx.table_lookup.get(raw_id.normalized_key(ctx.dialect))
        binding_name = binding[0] if binding is not None else None
        schema = ctx.catalog.lookup(
            resolved_id,
            dialect=ctx.dialect,
            default_catalog=ctx.options.default_catalog,
            default_schema=ctx.options.default_schema,
        )
        if schema is None:
            schema = ctx.catalog.lookup(
                raw_id,
                dialect=ctx.dialect,
                default_catalog=ctx.options.default_catalog,
                default_schema=ctx.options.default_schema,
            )
        src_dialect = _lookup_source_value(
            ctx.source_dialects,
            binding_name=binding_name,
            alias=alias,
            resolved_id=resolved_id,
            raw_id=raw_id,
            dialect=ctx.dialect,
        )
        stats = _lookup_source_value(
            ctx.source_stats,
            binding_name=binding_name,
            alias=alias,
            resolved_id=resolved_id,
            raw_id=raw_id,
            dialect=ctx.dialect,
        )
        alias_arg = source_obj.args.get('alias')
        alias_this = getattr(alias_arg, 'this', alias_arg)
        sources.append(
            _PhysicalSource(
                alias=alias,
                alias_quoted=bool(getattr(alias_this, 'quoted', False)),
                has_explicit_alias=alias_arg is not None,
                table_expr=source_obj,
                raw_id=raw_id,
                resolved_id=resolved_id,
                binding_name=binding_name,
                dialect=src_dialect if src_dialect is not None else ctx.dialect,
                schema=schema,
                stats=stats,
            )
        )
    return sources


def _lookup_source_value[T](
    mapping: Mapping[str, T],
    *,
    binding_name: str | None,
    alias: str,
    resolved_id: TableIdentifier,
    raw_id: TableIdentifier,
    dialect: AnalysisDialect,
) -> T | None:
    if not mapping:
        return None
    candidates = [
        binding_name,
        alias,
        raw_id.qualified_name,
        resolved_id.qualified_name,
        raw_id.name,
    ]
    for candidate in candidates:
        if candidate is not None and candidate in mapping:
            return mapping[candidate]
    if dialect == 'postgres':
        lowered = {key.lower(): value for key, value in mapping.items()}
        for candidate in candidates:
            if candidate is not None and candidate.lower() in lowered:
                return lowered[candidate.lower()]
    return None


def _analyze_joins(select_expr: _Node, rt: _SQLGlotRuntime) -> _JoinAnalysis:
    from_clause = select_expr.args.get('from_')
    seen_aliases: set[str] = set()
    if from_clause is not None and from_clause.this is not None:
        base_alias = _node_alias(from_clause.this)
        if base_alias:
            seen_aliases.add(base_alias)
    nullable: set[str] = set()
    unsupported: str | None = None
    has_natural = False
    using_cols: set[str] = set()
    for join in select_expr.args.get('joins') or ():
        rhs_alias = _node_alias(join.this)
        kind_token = _unsupported_join_kind(join, rt)
        if kind_token is not None:
            unsupported = unsupported or kind_token
            has_natural = has_natural or kind_token == _NATURAL_JOIN_KIND
        _update_nullable_aliases(join, seen_aliases, rhs_alias, nullable)
        if rhs_alias:
            seen_aliases.add(rhs_alias)
        for col in join.args.get('using') or ():
            name = getattr(col, 'name', '')
            if name:
                using_cols.add(str(name))
    return _JoinAnalysis(
        nullable_aliases=frozenset(nullable),
        unsupported_kind=unsupported,
        has_natural_join=has_natural,
        using_columns=frozenset(using_cols),
    )


def _node_alias(node: _Node) -> str:
    alias = getattr(node, 'alias_or_name', '') or ''
    return str(alias)


def _unsupported_join_kind(join: _Node, rt: _SQLGlotRuntime) -> str | None:
    if isinstance(join.this, rt.exp.Lateral):
        return 'LATERAL'
    for arg_name in ('method', 'side', 'kind'):
        token = str(join.args.get(arg_name) or '').upper()
        if token in _UNSUPPORTED_JOIN_TOKENS:
            return token
    return None


def _update_nullable_aliases(
    join: _Node,
    prior_aliases: set[str],
    rhs_alias: str,
    nullable: set[str],
) -> None:
    side = str(join.args.get('side') or '').upper()
    if side == 'LEFT':
        if rhs_alias:
            nullable.add(rhs_alias)
    elif side == 'RIGHT':
        nullable.update(prior_aliases)
    elif side == 'FULL':
        nullable.update(prior_aliases)
        if rhs_alias:
            nullable.add(rhs_alias)


def _evaluate_scope_predicates(
    scope: _Node,
    physical_by_alias: Mapping[str, _PhysicalSource],
    join_info: _JoinAnalysis,
    ctx: _PlanContext,
) -> list[_PredicateOutcome]:
    where = scope.expression.args.get('where')
    if where is None or where.this is None:
        return []
    conjuncts = _split_conjuncts(where.this, ctx.rt)
    return [
        _evaluate_single_predicate(node, scope, physical_by_alias, join_info, ctx)
        for node in conjuncts
    ]


def _split_conjuncts(node: _Node, rt: _SQLGlotRuntime) -> list[_Node]:
    current = node
    while isinstance(current, rt.exp.Paren) and current.this is not None:
        current = current.this
    if isinstance(current, rt.exp.And):
        return [
            *_split_conjuncts(current.this, rt),
            *_split_conjuncts(current.expression, rt),
        ]
    return [current]


def _evaluate_single_predicate(
    node: _Node,
    scope: _Node,
    physical_by_alias: Mapping[str, _PhysicalSource],
    join_info: _JoinAnalysis,
    ctx: _PlanContext,
) -> _PredicateOutcome:
    pred_sql = node.sql(dialect=ctx.dialect)
    if not ctx.options.enable_predicate_pushdown:
        return _retained(
            node,
            pred_sql,
            PushdownRejectionCode.DISABLED_BY_POLICY,
            'Predicate pushdown is disabled by policy',
        )
    if join_info.unsupported_kind is not None:
        return _retained(
            node,
            pred_sql,
            PushdownRejectionCode.UNSUPPORTED_JOIN_KIND,
            f'Cannot push predicate across {join_info.unsupported_kind} join',
        )
    safety_rejection = _check_predicate_safety(node, ctx.rt)
    if safety_rejection is not None:
        code, reason = safety_rejection
        return _retained(node, pred_sql, code, reason)
    target, rejection = _resolve_predicate_target(
        node, scope, physical_by_alias, join_info, ctx
    )
    if rejection is not None or target is None:
        code, reason = rejection or (
            PushdownRejectionCode.MULTI_SOURCE_PREDICATE,
            'Predicate cannot be attributed to a single physical source',
        )
        return _retained(node, pred_sql, code, reason)
    return _finalize_pushed_predicate(node, pred_sql, target, ctx)


def _retained(
    node: _Node,
    pred_sql: str,
    code: PushdownRejectionCode,
    reason: str,
) -> _PredicateOutcome:
    return _PredicateOutcome(
        decision=PredicateDecision(
            predicate_sql=pred_sql,
            pushed=False,
            rejection_code=code,
            reason=reason,
        ),
        retained_node=node,
    )


def _check_predicate_safety(
    node: _Node, rt: _SQLGlotRuntime
) -> tuple[PushdownRejectionCode, str] | None:
    if _has_subquery(node, rt):
        return (
            PushdownRejectionCode.CONTAINS_SUBQUERY,
            'Predicate contains a subquery and cannot be pushed down',
        )
    if _has_agg_or_window(node, rt):
        return (
            PushdownRejectionCode.UNSAFE_CLAUSE_BARRIER,
            'Predicate contains an aggregate or window expression',
        )
    volatile = _find_volatile_function(node, rt)
    if volatile is not None:
        return (
            PushdownRejectionCode.NON_DETERMINISTIC_OR_VOLATILE,
            f'Predicate uses non-deterministic or volatile function {volatile}',
        )
    return None


def _has_subquery(node: _Node, rt: _SQLGlotRuntime) -> bool:
    exp = rt.exp
    for child in node.walk():
        if isinstance(child, (exp.Subquery, exp.Exists, exp.Select, exp.SetOperation)):
            return True
    return False


def _has_agg_or_window(node: _Node, rt: _SQLGlotRuntime) -> bool:
    exp = rt.exp
    return any(isinstance(child, (exp.AggFunc, exp.Window)) for child in node.walk())


def _find_volatile_function(node: _Node, rt: _SQLGlotRuntime) -> str | None:
    for child in node.walk():
        name = type(child).__name__
        if name in _VOLATILE_NODE_NAMES:
            return name
        if isinstance(child, rt.exp.Func):
            sql_name = _func_upper_name(child)
            if sql_name in _VOLATILE_FUNCTION_NAMES:
                return sql_name
    return None


def _func_upper_name(node: _Node) -> str:
    if type(node).__name__ == 'Anonymous':
        return str(getattr(node, 'name', '') or '').upper()
    sql_name_fn = getattr(node, 'sql_name', None)
    if callable(sql_name_fn):
        value = str(sql_name_fn() or '').upper()
        if value:
            return value
    return str(getattr(node, 'key', '') or '').upper()


def _resolve_predicate_target(
    node: _Node,
    scope: _Node,
    physical_by_alias: Mapping[str, _PhysicalSource],
    join_info: _JoinAnalysis,
    ctx: _PlanContext,
) -> tuple[_PhysicalSource | None, tuple[PushdownRejectionCode, str] | None]:
    selected = iter_scope_selected_sources(scope, ctx.rt)
    aliases: set[str] = set()
    for col in node.find_all(ctx.rt.exp.Column):
        resolved, err = _resolve_column_alias(col, selected, physical_by_alias, ctx)
        if err is not None:
            return None, err
        if resolved is not None:
            aliases.add(resolved)
    if len(aliases) == 0:
        return None, (
            PushdownRejectionCode.MULTI_SOURCE_PREDICATE,
            'Predicate references no single source (retained in outer WHERE)',
        )
    if len(aliases) > _SINGLE_SOURCE_COUNT:
        joined = ', '.join(sorted(aliases))
        return None, (
            PushdownRejectionCode.MULTI_SOURCE_PREDICATE,
            f'Predicate references multiple sources ({joined})',
        )
    target_alias = next(iter(aliases))
    return _validate_target_alias(
        target_alias, scope, physical_by_alias, join_info, ctx
    )


def _validate_target_alias(
    target_alias: str,
    scope: _Node,
    physical_by_alias: Mapping[str, _PhysicalSource],
    join_info: _JoinAnalysis,
    ctx: _PlanContext,
) -> tuple[_PhysicalSource | None, tuple[PushdownRejectionCode, str] | None]:
    if target_alias in join_info.nullable_aliases:
        return None, (
            PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE,
            f'Source {target_alias!r} is on the nullable side of an outer join',
        )
    source = physical_by_alias.get(target_alias)
    if source is not None:
        return source, None
    scope_src = find_scope_source(scope, target_alias, ctx.rt)
    barrier = _scope_barrier_reason(scope_src, ctx.rt)
    return None, (
        PushdownRejectionCode.UNSAFE_CLAUSE_BARRIER,
        barrier
        or f'Source {target_alias!r} is a CTE or derived table; pushdown blocked',
    )


def _scope_barrier_reason(scope_src: _Node | None, rt: _SQLGlotRuntime) -> str | None:
    if scope_src is None or not isinstance(scope_src, rt.scope_cls):
        return None
    src_expr = scope_src.expression
    if isinstance(src_expr, rt.exp.SetOperation):
        return 'Derived source contains a set operation barrier'
    if not isinstance(src_expr, rt.exp.Select):
        return None
    for arg_name in _BARRIER_SELECT_ARGS:
        if src_expr.args.get(arg_name):
            return f'Derived source contains a {arg_name.upper()} clause barrier'
    if any(src_expr.find_all((rt.exp.AggFunc, rt.exp.Window))):
        return 'Derived source contains an aggregate or window barrier'
    return None


def _resolve_column_alias(
    col: _Node,
    selected: tuple[tuple[str, _Node], ...],
    physical_by_alias: Mapping[str, _PhysicalSource],
    ctx: _PlanContext,
) -> tuple[str | None, tuple[PushdownRejectionCode, str] | None]:
    if col.table:
        match = _match_alias_name(col.table, selected, ctx.dialect)
        if match is None:
            return None, (
                PushdownRejectionCode.AMBIGUOUS_OR_UNRESOLVED_COLUMN,
                f'Column qualifier {col.table!r} does not match any source in scope',
            )
        return match, None
    return _resolve_unqualified_column_alias(col, selected, physical_by_alias, ctx)


def _resolve_unqualified_column_alias(
    col: _Node,
    selected: tuple[tuple[str, _Node], ...],
    physical_by_alias: Mapping[str, _PhysicalSource],
    ctx: _PlanContext,
) -> tuple[str | None, tuple[PushdownRejectionCode, str] | None]:
    if len(selected) == _SINGLE_SOURCE_COUNT:
        alias, _ = selected[0]
        src = physical_by_alias.get(alias)
        quoted = bool(getattr(col.this, 'quoted', False))
        if (
            src is not None
            and src.schema is not None
            and not src.schema.has_column(col.name, dialect=ctx.dialect, quoted=quoted)
        ):
            return None, (
                PushdownRejectionCode.AMBIGUOUS_OR_UNRESOLVED_COLUMN,
                f'Column {col.name!r} was not found on source {alias!r}',
            )
        return alias, None
    quoted = bool(getattr(col.this, 'quoted', False))
    present: list[str] = []
    unknown: list[str] = []
    for alias, _ in selected:
        src = physical_by_alias.get(alias)
        if src is None or src.schema is None:
            unknown.append(alias)
        elif src.schema.has_column(col.name, dialect=ctx.dialect, quoted=quoted):
            present.append(alias)
    if len(present) == _SINGLE_SOURCE_COUNT and not unknown:
        return present[0], None
    if len(present) >= _AMBIGUOUS_COUNT or unknown:
        return None, (
            PushdownRejectionCode.AMBIGUOUS_OR_UNRESOLVED_COLUMN,
            f'Unqualified column {col.name!r} is ambiguous across sources',
        )
    return None, (
        PushdownRejectionCode.AMBIGUOUS_OR_UNRESOLVED_COLUMN,
        f'Column {col.name!r} could not be resolved to any source in scope',
    )


def _match_alias_name(
    qualifier: str,
    selected: tuple[tuple[str, _Node], ...],
    dialect: AnalysisDialect,
) -> str | None:
    for alias, _ in selected:
        if dialect == 'bigquery' and alias.lower() == qualifier.lower():
            return alias
        if alias == qualifier:
            return alias
        if dialect == 'postgres' and alias.lower() == qualifier.lower():
            return alias
    return None


def _finalize_pushed_predicate(
    node: _Node,
    pred_sql: str,
    target: _PhysicalSource,
    ctx: _PlanContext,
) -> _PredicateOutcome:
    stripped = _strip_column_qualifiers(node.copy(), ctx.rt)
    stripped_sql = stripped.sql(dialect=ctx.dialect)
    pushed_node = stripped
    pushed_sql = stripped_sql
    if target.dialect != ctx.dialect:
        guard = guard_predicate_translation(
            stripped_sql,
            authored_dialect=ctx.dialect,
            execution_dialect=target.dialect,
            policy=ctx.options.dialect_policy,
            schema=ctx.schema_input,
        )
        if guard.status is not TranslationStatus.PROVEN_EQUIVALENT or guard.sql is None:
            cats = ', '.join(
                sorted({item.category.value for item in guard.divergences})
            )
            detail = f' ({cats})' if cats else ''
            return _retained(
                node,
                pred_sql,
                PushdownRejectionCode.UNPROVEN_CROSS_DIALECT,
                f'Refused {ctx.dialect} -> {target.dialect} pushdown: '
                f'{guard.reason}{detail}',
            )
        pushed_sql = guard.sql
        pushed_node, _rt = parse_predicate_expression(guard.sql, dialect=target.dialect)
    return _PredicateOutcome(
        decision=PredicateDecision(
            predicate_sql=pred_sql,
            pushed=True,
            target_source=target.resolved_id,
            target_alias=target.alias,
            target_binding_name=target.binding_name,
            pushed_sql=pushed_sql,
            target_dialect=target.dialect,
            reason=f'Pushed to non-nullable source {target.alias!r}',
        ),
        target_alias=target.alias,
        pushed_node=pushed_node,
        pushed_sql=pushed_sql,
    )


def _strip_column_qualifiers(node: _Node, rt: _SQLGlotRuntime) -> _Node:
    for col in node.find_all(rt.exp.Column):
        col.set('table', None)
        col.set('db', None)
        col.set('catalog', None)
    return node


def _analyze_column_usage(
    scope: _Node,
    selected: tuple[tuple[str, _Node], ...],
    physical_by_alias: Mapping[str, _PhysicalSource],
    join_info: _JoinAnalysis,
    ctx: _PlanContext,
) -> _ScopeColumnUsage:
    outer_by_alias: dict[str, set[str]] = {alias: set() for alias in physical_by_alias}
    blocked: dict[str, str] = {}
    if join_info.has_natural_join:
        for alias in physical_by_alias:
            blocked[alias] = 'NATURAL JOIN prevents safe projection pruning'
    _record_using_columns(
        join_info.using_columns, outer_by_alias, physical_by_alias, ctx
    )
    _mark_star_blockers(scope, selected, physical_by_alias, blocked, ctx)
    output_aliases = _output_aliases(scope.expression, ctx.rt)
    columns = _collect_scope_and_correlated_columns(scope, ctx.rt)
    for col in columns:
        _record_column_use(
            col,
            scope,
            selected,
            physical_by_alias,
            output_aliases,
            outer_by_alias,
            blocked,
            ctx,
        )
    return _ScopeColumnUsage(outer_by_alias=outer_by_alias, blocked_aliases=blocked)


def _record_using_columns(
    using_cols: frozenset[str],
    outer_by_alias: dict[str, set[str]],
    physical_by_alias: Mapping[str, _PhysicalSource],
    ctx: _PlanContext,
) -> None:
    for col_name in using_cols:
        for alias, src in physical_by_alias.items():
            if src.schema is None:
                continue
            canonical = _canonical_column_name(
                src.schema, col_name, quoted=False, dialect=ctx.dialect
            )
            if canonical is not None:
                outer_by_alias[alias].add(canonical)


def _mark_star_blockers(
    scope: _Node,
    selected: tuple[tuple[str, _Node], ...],
    physical_by_alias: Mapping[str, _PhysicalSource],
    blocked: dict[str, str],
    ctx: _PlanContext,
) -> None:
    exp = ctx.rt.exp
    for star in scope.expression.find_all(exp.Star):
        if star.find_ancestor(exp.Select) is not scope.expression:
            continue
        if isinstance(star.parent, exp.Count):
            continue
        if isinstance(star.parent, exp.Column) and star.parent.table:
            match = _match_alias_name(star.parent.table, selected, ctx.dialect)
            if match is not None and match in physical_by_alias:
                blocked[match] = f'Qualified wildcard {match}.* prevents pruning'
            continue
        for alias in physical_by_alias:
            blocked[alias] = 'Unqualified wildcard * prevents safe pruning'


def _output_aliases(select_expr: _Node, rt: _SQLGlotRuntime) -> frozenset[str]:
    aliases: set[str] = set()
    for proj in select_expr.expressions:
        if isinstance(proj, rt.exp.Alias) and proj.alias:
            aliases.add(proj.alias.lower())
    return frozenset(aliases)


def _collect_scope_and_correlated_columns(
    scope: _Node, rt: _SQLGlotRuntime
) -> list[_Node]:
    columns: list[_Node] = [
        col
        for col in scope.expression.find_all(rt.exp.Column)
        if col.find_ancestor(rt.exp.Select) is scope.expression
    ]
    for sub in getattr(scope, 'subquery_scopes', ()):
        columns.extend(sub.expression.find_all(rt.exp.Column))
    return columns


def _record_column_use(
    col: _Node,
    scope: _Node,
    selected: tuple[tuple[str, _Node], ...],
    physical_by_alias: Mapping[str, _PhysicalSource],
    output_aliases: frozenset[str],
    outer_by_alias: dict[str, set[str]],
    blocked: dict[str, str],
    ctx: _PlanContext,
) -> None:
    if isinstance(col.this, ctx.rt.exp.Star):
        return
    is_local = col.find_ancestor(ctx.rt.exp.Select) is scope.expression
    if not col.table:
        if not is_local:
            return
        if _is_output_alias_ref(col, scope.expression, output_aliases, ctx.rt):
            return
        _record_unqualified_use(
            col, selected, physical_by_alias, outer_by_alias, blocked, ctx
        )
        return
    match = _match_alias_name(col.table, selected, ctx.dialect)
    if match is None or match not in physical_by_alias:
        return
    src = physical_by_alias[match]
    if src.schema is None:
        return
    quoted = bool(getattr(col.this, 'quoted', False))
    canonical = _canonical_column_name(
        src.schema, col.name, quoted=quoted, dialect=ctx.dialect
    )
    if canonical is not None:
        outer_by_alias[match].add(canonical)


def _record_unqualified_use(
    col: _Node,
    selected: tuple[tuple[str, _Node], ...],
    physical_by_alias: Mapping[str, _PhysicalSource],
    outer_by_alias: dict[str, set[str]],
    blocked: dict[str, str],
    ctx: _PlanContext,
) -> None:
    quoted = bool(getattr(col.this, 'quoted', False))
    present: list[tuple[str, str]] = []
    unknown: list[str] = []
    for alias, _ in selected:
        src = physical_by_alias.get(alias)
        if src is None or src.schema is None:
            unknown.append(alias)
            continue
        canonical = _canonical_column_name(
            src.schema, col.name, quoted=quoted, dialect=ctx.dialect
        )
        if canonical is not None:
            present.append((alias, canonical))
    if len(present) == _SINGLE_SOURCE_COUNT and not unknown:
        alias, canonical = present[0]
        outer_by_alias[alias].add(canonical)
        return
    if len(present) >= _AMBIGUOUS_COUNT or (unknown and not present):
        reason = f'Ambiguous unqualified column {col.name!r} prevents pruning'
        for alias in physical_by_alias:
            blocked.setdefault(alias, reason)


def _is_output_alias_ref(
    col: _Node,
    select_expr: _Node,
    output_aliases: frozenset[str],
    rt: _SQLGlotRuntime,
) -> bool:
    if col.name.lower() not in output_aliases:
        return False
    ancestor = col.parent
    while ancestor is not None and ancestor is not select_expr:
        if isinstance(ancestor, (rt.exp.Order, rt.exp.Group, rt.exp.Having)):
            return True
        ancestor = ancestor.parent
    return False


def _canonical_column_name(
    schema: NormalizedTableSchema,
    col_name: str,
    *,
    quoted: bool,
    dialect: AnalysisDialect,
) -> str | None:
    if dialect == 'bigquery':
        target = col_name.lower()
        for name in schema.column_names:
            if name.lower() == target:
                return name
        return None
    target_key = col_name if quoted else col_name.lower()
    for name in schema.column_names:
        stored_key = name if name in schema.quoted_columns else name.lower()
        if stored_key == target_key:
            return name
    return None


def _plan_and_rewrite_source(
    src: _PhysicalSource,
    pushed: list[_PredicateOutcome],
    usage: _ScopeColumnUsage,
    join_info: _JoinAnalysis,
    ctx: _PlanContext,
) -> _SourceRewrite:
    pushed_sqls = tuple(item.pushed_sql or '' for item in pushed)
    pred_cols = _collect_predicate_columns(src, pushed, ctx)
    available = src.schema.column_names if src.schema is not None else ()
    outer_cols = usage.outer_by_alias.get(src.alias, set())
    pushed_col_set = set(pred_cols)
    can_prune, reason = _can_prune_source(src, usage, join_info, ctx)
    if can_prune:
        projected_cols = tuple(col for col in available if col in outer_cols)
        required = tuple(
            col for col in available if col in outer_cols or col in pushed_col_set
        )
        pruned = tuple(col for col in available if col not in required)
        projection_pruned = bool(pruned)
        if not projection_pruned:
            reason = 'All available columns are required'
    else:
        projected_cols = available
        required = available
        pruned = ()
        projection_pruned = False
    is_modified = projection_pruned or bool(pushed)
    subquery_sql = (
        _render_source_subquery(
            src,
            projected_cols,
            pushed,
            ctx,
            projection_pruned=can_prune,
        )
        if is_modified
        else None
    )
    estimate = _estimate_source_bytes(src, available, required, ctx)
    plan = SourceOptimizationPlan(
        source=src.resolved_id,
        alias=src.alias,
        binding_name=src.binding_name,
        dialect=src.dialect,
        available_columns=available,
        projected_columns=projected_cols,
        required_columns=required,
        predicate_columns=pred_cols,
        pruned_columns=pruned,
        projection_pruned=projection_pruned,
        projection_reason=reason,
        pushed_predicates=pushed_sqls,
        source_select_sql=subquery_sql,
        estimated_bytes_before=estimate.before,
        estimated_bytes_after=estimate.after,
        estimated_bytes_avoided=estimate.avoided,
        bytes_estimate_method=estimate.method,
    )
    return _SourceRewrite(
        source=src,
        plan=plan,
        projected_cols=projected_cols,
        can_prune=can_prune,
        modified=is_modified,
    )


def _can_prune_source(
    src: _PhysicalSource,
    usage: _ScopeColumnUsage,
    join_info: _JoinAnalysis,
    ctx: _PlanContext,
) -> tuple[bool, str]:
    if not ctx.options.enable_projection_pruning:
        return False, 'Projection pruning is disabled by policy'
    if src.schema is None:
        return False, 'Table schema is unknown; keeping all columns'
    if join_info.has_natural_join:
        return False, 'NATURAL JOIN prevents safe projection pruning'
    blocker = usage.blocked_aliases.get(src.alias)
    if blocker is not None:
        return False, blocker
    return True, 'Pruned unused columns using known schema'


def _collect_predicate_columns(
    src: _PhysicalSource,
    pushed: list[_PredicateOutcome],
    ctx: _PlanContext,
) -> tuple[str, ...]:
    if not pushed:
        return ()
    found: set[str] = set()
    for outcome in pushed:
        if outcome.pushed_node is None:
            continue
        for col in outcome.pushed_node.find_all(ctx.rt.exp.Column):
            if src.schema is None:
                found.add(col.name)
                continue
            quoted = bool(getattr(col.this, 'quoted', False))
            canonical = _canonical_column_name(
                src.schema, col.name, quoted=quoted, dialect=ctx.dialect
            )
            found.add(canonical if canonical is not None else col.name)
    if src.schema is not None:
        ordered = [name for name in src.schema.column_names if name in found]
        extras = sorted(found.difference(ordered))
        return tuple((*ordered, *extras))
    return tuple(sorted(found))


def _render_source_subquery(
    src: _PhysicalSource,
    projected_cols: tuple[str, ...],
    pushed: list[_PredicateOutcome],
    ctx: _PlanContext,
    *,
    projection_pruned: bool,
) -> str:
    subquery = _build_source_subquery(
        src,
        projected_cols,
        pushed,
        ctx,
        projection_pruned=projection_pruned,
    )
    return subquery.sql(dialect=src.dialect)


def _build_source_subquery(
    src: _PhysicalSource,
    projected_cols: tuple[str, ...],
    pushed: list[_PredicateOutcome],
    ctx: _PlanContext,
    *,
    projection_pruned: bool,
) -> _Node:
    exp = ctx.rt.exp
    expressions = _build_projection_expressions(
        src,
        projected_cols,
        ctx,
        projection_pruned=projection_pruned,
    )
    physical_table = src.table_expr.copy()
    physical_table.set('alias', None)
    inner = exp.Select(expressions=expressions).from_(physical_table)
    pushed_nodes = [
        item.pushed_node.copy() for item in pushed if item.pushed_node is not None
    ]
    if pushed_nodes:
        inner.set('where', exp.Where(this=_combine_and(pushed_nodes, ctx.rt)))
    alias_id = exp.to_identifier(
        src.alias,
        quoted=identifier_needs_quoting(
            src.alias, dialect=src.dialect, quoted=src.alias_quoted
        ),
    )
    return exp.Subquery(this=inner, alias=exp.TableAlias(this=alias_id))


def _build_projection_expressions(
    src: _PhysicalSource,
    projected_cols: tuple[str, ...],
    ctx: _PlanContext,
    *,
    projection_pruned: bool,
) -> list[_Node]:
    exp = ctx.rt.exp
    if src.schema is None or not projection_pruned:
        return [exp.Star()]
    if not projected_cols:
        return [exp.alias_(exp.Literal.number(1), _DUMMY_ROW_ALIAS)]
    quoted_set = src.schema.quoted_columns
    return [
        exp.column(
            exp.to_identifier(
                name,
                quoted=identifier_needs_quoting(
                    name, dialect=src.dialect, quoted=name in quoted_set
                ),
            )
        )
        for name in projected_cols
    ]


def _combine_and(nodes: list[_Node], rt: _SQLGlotRuntime) -> _Node:
    combined = nodes[0]
    for node in nodes[1:]:
        combined = rt.exp.And(this=combined, expression=node)
    return combined


def _apply_scope_rewrites(
    select_expr: _Node,
    rewrites: list[_SourceRewrite],
    retained_nodes: list[_Node],
    outcomes: list[_PredicateOutcome],
    ctx: _PlanContext,
) -> None:
    pushed_by_alias: dict[str, list[_PredicateOutcome]] = {}
    for outcome in outcomes:
        if outcome.target_alias is not None and outcome.pushed_node is not None:
            pushed_by_alias.setdefault(outcome.target_alias, []).append(outcome)
    rewritten_aliases: set[str] = set()
    for item in rewrites:
        if not item.modified:
            continue
        src = item.source
        pushed = pushed_by_alias.get(src.alias, [])
        projected = item.projected_cols
        subquery = _build_source_subquery(
            src,
            projected,
            pushed,
            ctx,
            projection_pruned=item.can_prune,
        )
        src.table_expr.replace(subquery)
        rewritten_aliases.add(src.alias)
    if rewritten_aliases:
        _normalize_qualified_columns(select_expr, rewritten_aliases, ctx)
    if any(item.pushed_node is not None for item in outcomes):
        if retained_nodes:
            select_expr.set(
                'where', ctx.rt.exp.Where(this=_combine_and(retained_nodes, ctx.rt))
            )
        else:
            select_expr.set('where', None)


def _normalize_qualified_columns(
    select_expr: _Node, rewritten_aliases: set[str], ctx: _PlanContext
) -> None:
    for col in select_expr.find_all(ctx.rt.exp.Column):
        if col.find_ancestor(ctx.rt.exp.Select) is not select_expr:
            continue
        if not (col.args.get('db') or col.args.get('catalog')):
            continue
        if col.table in rewritten_aliases:
            col.set('db', None)
            col.set('catalog', None)


def _estimate_source_bytes(
    src: _PhysicalSource,
    available: tuple[str, ...],
    required: tuple[str, ...],
    ctx: _PlanContext,
) -> _BytesEstimate:
    stats = src.stats
    if stats is None or not available:
        return _BytesEstimate(None, None, None, _BYTES_METHOD_UNAVAILABLE)
    col_est = _estimate_column_bytes(stats, available, required, ctx.dialect)
    if col_est is not None:
        return col_est
    if stats.total_bytes is None:
        return _BytesEstimate(None, None, None, _BYTES_METHOD_UNAVAILABLE)
    if src.schema is not None:
        weighted = _estimate_type_weighted_bytes(
            stats.total_bytes, src.schema, available, required
        )
        if weighted is not None:
            return weighted
    after = round(stats.total_bytes * (len(required) / len(available)))
    return _BytesEstimate(
        before=stats.total_bytes,
        after=after,
        avoided=max(0, stats.total_bytes - after),
        method=_BYTES_METHOD_PROPORTIONAL,
    )


def _estimate_column_bytes(
    stats: TableStatistics,
    available: tuple[str, ...],
    required: tuple[str, ...],
    dialect: AnalysisDialect,
) -> _BytesEstimate | None:
    if not stats.column_bytes:
        return None
    lookup = (
        {key.lower(): val for key, val in stats.column_bytes.items()}
        if dialect == 'bigquery'
        else dict(stats.column_bytes)
    )
    before = 0
    after = 0
    req_set = set(required)
    for col in available:
        key = col.lower() if dialect == 'bigquery' else col
        size = lookup.get(key)
        if size is None:
            return None
        before += size
        if col in req_set:
            after += size
    return _BytesEstimate(
        before=before,
        after=after,
        avoided=max(0, before - after),
        method=_BYTES_METHOD_COLUMN,
    )


def _estimate_type_weighted_bytes(
    total_bytes: int,
    schema: NormalizedTableSchema,
    available: tuple[str, ...],
    required: tuple[str, ...],
) -> _BytesEstimate | None:
    type_map = {name: raw_type for name, raw_type in schema.columns}
    if all(type_map.get(col, 'UNKNOWN').upper() == 'UNKNOWN' for col in available):
        return None
    total_weight = sum(_type_weight(type_map.get(col, 'UNKNOWN')) for col in available)
    if total_weight <= 0:
        return None
    req_set = set(required)
    req_weight = sum(
        _type_weight(type_map.get(col, 'UNKNOWN'))
        for col in available
        if col in req_set
    )
    after = round(total_bytes * (req_weight / total_weight))
    return _BytesEstimate(
        before=total_bytes,
        after=after,
        avoided=max(0, total_bytes - after),
        method=_BYTES_METHOD_WEIGHTED,
    )


def _type_weight(raw_type: str) -> int:
    base = raw_type.strip().lower().split('(', 1)[0].split('<', 1)[0].strip()
    return _TYPE_WEIGHTS.get(base, _DEFAULT_TYPE_WEIGHT)


def _build_metrics(
    source_plans: list[SourceOptimizationPlan],
    predicate_decisions: list[PredicateDecision],
) -> OptimizationMetrics:
    before_vals = [
        s.estimated_bytes_before
        for s in source_plans
        if s.estimated_bytes_before is not None
    ]
    after_vals = [
        s.estimated_bytes_after
        for s in source_plans
        if s.estimated_bytes_after is not None
    ]
    avoided_vals = [
        s.estimated_bytes_avoided
        for s in source_plans
        if s.estimated_bytes_avoided is not None
    ]
    pushed_count = sum(1 for decision in predicate_decisions if decision.pushed)
    return OptimizationMetrics(
        total_available_columns=sum(len(s.available_columns) for s in source_plans),
        total_required_columns=sum(len(s.required_columns) for s in source_plans),
        total_pruned_columns=sum(len(s.pruned_columns) for s in source_plans),
        predicates_evaluated=len(predicate_decisions),
        predicates_pushed=pushed_count,
        predicates_retained=len(predicate_decisions) - pushed_count,
        estimated_bytes_before=sum(before_vals) if before_vals else None,
        estimated_bytes_after=sum(after_vals) if after_vals else None,
        estimated_bytes_avoided=sum(avoided_vals) if avoided_vals else None,
    )


__all__ = [
    'OptimizationMetrics',
    'PredicateDecision',
    'PushdownOptions',
    'PushdownRejectionCode',
    'QueryOptimizationPlan',
    'SourceOptimizationPlan',
    'TableStatistics',
    'optimize_query_pushdown',
]
