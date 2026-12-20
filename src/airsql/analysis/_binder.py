"""Scope binding and analysis for AirSQL SQL analysis."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from airsql.analysis._adapter import (
    build_mapping_schema,
    find_scope_source,
    iter_scope_selected_sources,
    normalize_dialect,
    table_identifier_from_exp,
)
from airsql.analysis.types import (
    AmbiguousColumnError,
    AnalysisDiagnostic,
    AnalysisDialect,
    BoundSource,
    CTEDefinition,
    DiagnosticCode,
    DiagnosticSeverity,
    ScopeKind,
    SQLParseError,
    TableIdentifier,
    UnresolvedColumnError,
    UnresolvedStarError,
)

_AMBIGUOUS_SOURCE_COUNT = 2

type _SQLGlotNode = Any

if TYPE_CHECKING:
    from collections.abc import Sequence

    from airsql.analysis._adapter import _SQLGlotRuntime
    from airsql.analysis._schema import NormalizedSchemaCatalog
    from airsql.table import Table


@dataclass(frozen=True, slots=True)
class ScopeBindingReport:
    """Bindings, CTE metadata, and diagnostics for a query's scopes."""

    sources: tuple[BoundSource, ...]
    unique_sources: tuple[TableIdentifier, ...]
    ctes: tuple[CTEDefinition, ...]
    diagnostics: tuple[AnalysisDiagnostic, ...]
    has_unresolved_stars: bool
    has_ambiguous_columns: bool
    qualified_expr: _SQLGlotNode | None
    qualified_sql: str | None
    source_lookup: dict[tuple[str | None, str | None, str], BoundSource]


@dataclass(frozen=True, slots=True)
class _ScopeVisit:
    scope: _SQLGlotNode
    path: tuple[str, ...]
    kind: ScopeKind
    cte_name: str | None = None
    cte_quoted: bool = False
    cte_recursive: bool = False


@dataclass(frozen=True, slots=True)
class _BindingContext:
    dialect: AnalysisDialect
    schema_catalog: NormalizedSchemaCatalog
    default_catalog: str | None
    default_schema: str | None
    table_lookup: dict[tuple[str | None, str | None, str], tuple[str, Table]]
    rt: _SQLGlotRuntime
    strict_columns: bool
    strict_stars: bool


@dataclass(slots=True)
class _BindingState:
    sources: list[BoundSource] = field(default_factory=list)
    unique_sources: list[TableIdentifier] = field(default_factory=list)
    ctes: list[CTEDefinition] = field(default_factory=list)
    diagnostics: list[AnalysisDiagnostic] = field(default_factory=list)
    diagnostic_keys: set[tuple[tuple[str, ...], DiagnosticCode, str | None]] = field(
        default_factory=set
    )
    source_lookup: dict[tuple[str | None, str | None, str], BoundSource] = field(
        default_factory=dict
    )
    source_keys: set[tuple[str | None, str | None, str]] = field(default_factory=set)
    has_unresolved_stars: bool = False
    has_ambiguous_columns: bool = False


def bind_and_analyze_scopes(  # noqa: PLR0913
    expr: _SQLGlotNode,
    *,
    dialect: AnalysisDialect,
    schema_catalog: NormalizedSchemaCatalog,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None = None,
    strict_columns: bool = False,
    strict_stars: bool = False,
    rt: _SQLGlotRuntime,
) -> ScopeBindingReport:
    """Bind physical sources and analyze scopes of a parsed query."""
    normalized = normalize_dialect(dialect)
    lookup = _build_table_lookup(
        table_bindings,
        dialect=normalized,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )
    ctx = _BindingContext(
        dialect=normalized,
        schema_catalog=schema_catalog,
        default_catalog=default_catalog,
        default_schema=default_schema,
        table_lookup=lookup,
        rt=rt,
        strict_columns=strict_columns,
        strict_stars=strict_stars,
    )
    root_scope = rt.build_scope(expr)
    if root_scope is None:
        raise SQLParseError('SQL expression does not contain an analyzable query scope')
    visits = _collect_visits(root_scope, rt)
    state = _BindingState()
    _bind_sources(visits, ctx, state)
    _collect_cte_metadata(visits, ctx, state)
    _inspect_all_stars(visits, ctx, state)
    _inspect_all_columns(visits, ctx, state)
    qualified_expr, qualified_sql = _qualify_expression(expr, ctx, state)
    return ScopeBindingReport(
        sources=tuple(state.sources),
        unique_sources=tuple(state.unique_sources),
        ctes=tuple(state.ctes),
        diagnostics=tuple(state.diagnostics),
        has_unresolved_stars=state.has_unresolved_stars,
        has_ambiguous_columns=state.has_ambiguous_columns,
        qualified_expr=qualified_expr,
        qualified_sql=qualified_sql,
        source_lookup=dict(state.source_lookup),
    )


def _build_table_lookup(
    table_bindings: Mapping[str, Table] | Sequence[Table] | None,
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> dict[tuple[str | None, str | None, str], tuple[str, Table]]:
    if not table_bindings:
        return {}
    lookup: dict[tuple[str | None, str | None, str], tuple[str, Table]] = {}
    for binding_name, table in _table_binding_items(table_bindings):
        identifier = TableIdentifier.from_table(table, dialect=dialect)
        _index_table_binding(
            lookup,
            binding_name,
            table,
            identifier,
            default_catalog=default_catalog,
            default_schema=default_schema,
            dialect=dialect,
        )
    return lookup


def _table_binding_items(
    table_bindings: Mapping[str, Table] | Sequence[Table],
) -> list[tuple[str, Table]]:
    if isinstance(table_bindings, Mapping):
        return [(str(name), table) for name, table in table_bindings.items()]
    return [(table.table_name, table) for table in table_bindings]


def _index_table_binding(
    lookup: dict[tuple[str | None, str | None, str], tuple[str, Table]],
    binding_name: str,
    table: Table,
    identifier: TableIdentifier,
    *,
    default_catalog: str | None,
    default_schema: str | None,
    dialect: AnalysisDialect,
) -> None:
    lookup.setdefault(identifier.normalized_key(dialect), (binding_name, table))
    resolved = identifier.with_defaults(
        default_catalog=default_catalog, default_schema=default_schema
    )
    if resolved is not identifier:
        lookup.setdefault(resolved.normalized_key(dialect), (binding_name, table))


def _collect_visits(
    root_scope: _SQLGlotNode, rt: _SQLGlotRuntime
) -> tuple[_ScopeVisit, ...]:
    visits: list[_ScopeVisit] = []
    root = _ScopeVisit(
        scope=root_scope,
        path=('root',),
        kind=ScopeKind.ROOT,
    )
    _append_scope_tree(visits, root, rt)
    return tuple(visits)


def _append_scope_tree(
    visits: list[_ScopeVisit], visit: _ScopeVisit, rt: _SQLGlotRuntime
) -> None:
    visits.append(visit)
    for child in _child_visits(visit, rt):
        _append_scope_tree(visits, child, rt)


def _child_visits(parent: _ScopeVisit, rt: _SQLGlotRuntime) -> list[_ScopeVisit]:
    children: list[_ScopeVisit] = []
    children.extend(_cte_child_visits(parent, rt))
    children.extend(_derived_child_visits(parent))
    children.extend(
        _indexed_child_visits(
            parent,
            parent.scope.subquery_scopes,
            'subquery',
            ScopeKind.SUBQUERY,
        )
    )
    children.extend(
        _indexed_child_visits(
            parent,
            _set_operation_scopes(parent.scope),
            'union',
            ScopeKind.UNION,
        )
    )
    children.extend(
        _indexed_child_visits(
            parent,
            parent.scope.udtf_scopes,
            'udtf',
            ScopeKind.UDTF,
        )
    )
    return children


def _indexed_child_visits(
    parent: _ScopeVisit,
    scopes: Sequence[_SQLGlotNode],
    label: str,
    kind: ScopeKind,
) -> list[_ScopeVisit]:
    return [
        _ScopeVisit(
            scope=scope,
            path=(*parent.path, f'{label}:{index}'),
            kind=kind,
        )
        for index, scope in enumerate(scopes)
    ]


def _cte_child_visits(parent: _ScopeVisit, rt: _SQLGlotRuntime) -> list[_ScopeVisit]:
    with_expr = parent.scope.expression.args.get('with_')
    cte_nodes = list(with_expr.expressions) if with_expr is not None else []
    recursive = (
        bool(with_expr.args.get('recursive')) if with_expr is not None else False
    )
    visits: list[_ScopeVisit] = []
    for index, cte_scope in enumerate(parent.scope.cte_scopes):
        name, quoted = _cte_alias(cte_scope, cte_nodes, index, rt)
        visits.append(
            _ScopeVisit(
                scope=cte_scope,
                path=(*parent.path, f'cte:{name}'),
                kind=ScopeKind.CTE,
                cte_name=name,
                cte_quoted=quoted,
                cte_recursive=recursive,
            )
        )
    return visits


def _cte_alias(
    cte_scope: _SQLGlotNode,
    cte_nodes: Sequence[_SQLGlotNode],
    index: int,
    rt: _SQLGlotRuntime,
) -> tuple[str, bool]:
    parent = getattr(cte_scope.expression, 'parent', None)
    if isinstance(parent, rt.exp.CTE):
        return _alias_from_node(parent)
    if index < len(cte_nodes):
        return _alias_from_node(cte_nodes[index])
    return '', False


def _alias_from_node(node: _SQLGlotNode) -> tuple[str, bool]:
    alias = getattr(node, 'alias', '') or ''
    alias_arg = node.args.get('alias')
    alias_this = getattr(alias_arg, 'this', alias_arg)
    return str(alias), bool(getattr(alias_this, 'quoted', False))


def _derived_child_visits(parent: _ScopeVisit) -> list[_ScopeVisit]:
    visits: list[_ScopeVisit] = []
    for derived in parent.scope.derived_table_scopes:
        alias = _derived_alias(derived)
        visits.append(
            _ScopeVisit(
                scope=derived,
                path=(*parent.path, f'derived:{alias}'),
                kind=ScopeKind.DERIVED_TABLE,
            )
        )
    return visits


def _derived_alias(derived: _SQLGlotNode) -> str:
    expression = derived.expression
    parent_alias = getattr(getattr(expression, 'parent', None), 'alias', None)
    if parent_alias:
        return str(parent_alias)
    alias = getattr(expression, 'alias_or_name', '') or ''
    return str(alias)


def _set_operation_scopes(scope: _SQLGlotNode) -> list[_SQLGlotNode]:
    branches = getattr(scope, 'set_operation_scopes', None)
    if branches is not None:
        return list(branches)
    return list(getattr(scope, 'union_scopes', ()))


def _bind_sources(
    visits: Sequence[_ScopeVisit],
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    for visit in visits:
        _bind_scope_sources(visit, ctx, state)


def _bind_scope_sources(
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    for alias, source_obj in iter_scope_selected_sources(visit.scope, ctx.rt):
        if not isinstance(source_obj, ctx.rt.exp.Table):
            continue
        if not getattr(source_obj, 'name', ''):
            continue
        _bind_physical_source(visit, alias, source_obj, ctx, state)


def _bind_physical_source(
    visit: _ScopeVisit,
    alias: str,
    table_expr: _SQLGlotNode,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    raw_id = table_identifier_from_exp(table_expr, dialect=ctx.dialect)
    resolved_id = _resolved_identifier(raw_id, ctx)
    binding = _lookup_binding(resolved_id, raw_id, ctx)
    binding_name, table = binding if binding is not None else (None, None)
    schema = _lookup_table_schema(raw_id, resolved_id, ctx)
    bound = BoundSource(
        identifier=resolved_id,
        raw_identifier=raw_id,
        alias=alias,
        has_explicit_alias=bool(table_expr.args.get('alias')),
        scope_path=visit.path,
        scope_kind=visit.kind,
        occurrence_index=len(state.sources),
        table=table,
        binding_name=binding_name,
        is_schema_known=schema is not None,
    )
    state.sources.append(bound)
    key = resolved_id.normalized_key(ctx.dialect)
    if key not in state.source_keys:
        state.source_keys.add(key)
        state.unique_sources.append(resolved_id)
        state.source_lookup[key] = bound


def _resolved_identifier(
    identifier: TableIdentifier, ctx: _BindingContext
) -> TableIdentifier:
    return identifier.with_defaults(
        default_catalog=ctx.default_catalog,
        default_schema=ctx.default_schema,
    )


def _lookup_binding(
    resolved_id: TableIdentifier,
    raw_id: TableIdentifier,
    ctx: _BindingContext,
) -> tuple[str, Table] | None:
    binding = ctx.table_lookup.get(resolved_id.normalized_key(ctx.dialect))
    if binding is not None:
        return binding
    return ctx.table_lookup.get(raw_id.normalized_key(ctx.dialect))


def _lookup_schema(
    identifier: TableIdentifier, ctx: _BindingContext
) -> _SQLGlotNode | None:
    return ctx.schema_catalog.lookup(
        identifier,
        dialect=ctx.dialect,
        default_catalog=ctx.default_catalog,
        default_schema=ctx.default_schema,
    )


def _lookup_table_schema(
    raw_id: TableIdentifier,
    resolved_id: TableIdentifier,
    ctx: _BindingContext,
) -> _SQLGlotNode | None:
    schema = _lookup_schema(resolved_id, ctx)
    if schema is not None:
        return schema
    return _lookup_schema(raw_id, ctx)


def _collect_cte_metadata(
    visits: Sequence[_ScopeVisit],
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    physical_names = {
        source.identifier.normalized_key(ctx.dialect)[2] for source in state.sources
    }
    for visit in visits:
        if visit.kind is not ScopeKind.CTE:
            continue
        _record_cte_definition(visit, physical_names, ctx, state)


def _record_cte_definition(
    visit: _ScopeVisit,
    physical_names: set[str],
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    name = visit.cte_name or ''
    normalized_name = TableIdentifier(
        name=name, quoted_name=visit.cte_quoted
    ).normalized_key(ctx.dialect)[2]
    shadows = normalized_name in physical_names
    references = _referenced_sources(visit.scope, ctx)
    cte = CTEDefinition(
        name=name,
        scope_path=visit.path,
        recursive=visit.cte_recursive,
        shadows_physical_source=shadows,
        referenced_sources=references,
    )
    state.ctes.append(cte)
    if shadows:
        message = f'CTE {name!r} shadows a physical source with the same name'
        diagnostic = AnalysisDiagnostic(
            code=DiagnosticCode.CTE_SHADOWING,
            severity=DiagnosticSeverity.INFO,
            message=message,
            scope_path=visit.path,
            source=name,
        )
        _add_diagnostic(
            state,
            (visit.path, DiagnosticCode.CTE_SHADOWING, name),
            diagnostic,
        )


def _referenced_sources(scope: _SQLGlotNode, ctx: _BindingContext) -> tuple[str, ...]:
    references: list[str] = []
    seen: set[str] = set()
    _collect_scope_references(scope, ctx, references, seen)
    return tuple(references)


def _collect_scope_references(
    scope: _SQLGlotNode,
    ctx: _BindingContext,
    references: list[str],
    seen: set[str],
) -> None:
    for alias, source_obj in iter_scope_selected_sources(scope, ctx.rt):
        if isinstance(source_obj, ctx.rt.exp.Table):
            if not getattr(source_obj, 'name', ''):
                continue
            raw_id = table_identifier_from_exp(source_obj, dialect=ctx.dialect)
            reference = raw_id.qualified_name
        else:
            reference = alias
        if reference not in seen:
            seen.add(reference)
            references.append(reference)
    if isinstance(scope.expression, ctx.rt.exp.SetOperation):
        for branch in _set_operation_scopes(scope):
            _collect_scope_references(branch, ctx, references, seen)


def _add_diagnostic(
    state: _BindingState,
    key: tuple[tuple[str, ...], DiagnosticCode, str | None],
    diagnostic: AnalysisDiagnostic,
) -> None:
    if key in state.diagnostic_keys:
        return
    state.diagnostic_keys.add(key)
    state.diagnostics.append(diagnostic)


def _inspect_all_stars(
    visits: Sequence[_ScopeVisit],
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    for visit in visits:
        _inspect_scope_stars(visit, ctx, state)


def _inspect_scope_stars(
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    expression = visit.scope.expression
    if not isinstance(expression, ctx.rt.exp.Select):
        return
    for projection in expression.expressions:
        _inspect_projection_star(projection, visit, ctx, state)


def _inspect_projection_star(
    projection: _SQLGlotNode,
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    exp = ctx.rt.exp
    if isinstance(projection, exp.Star):
        _inspect_unqualified_star(projection, visit, ctx, state)
    elif isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star):
        _inspect_qualified_star(projection, visit, ctx, state)


def _inspect_unqualified_star(
    projection: _SQLGlotNode,
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    seen = frozenset({id(visit.scope)})
    for alias, source_obj in iter_scope_selected_sources(visit.scope, ctx.rt):
        if not _source_has_known_columns(source_obj, ctx, seen):
            _mark_unresolved_star(projection, visit, alias, ctx, state)
            return


def _inspect_qualified_star(
    projection: _SQLGlotNode,
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    alias = projection.table
    source_obj = find_scope_source(visit.scope, alias, ctx.rt)
    if source_obj is None:
        _mark_unresolved_star(projection, visit, alias, ctx, state)
        return
    seen = frozenset({id(visit.scope)})
    if not _source_has_known_columns(source_obj, ctx, seen):
        _mark_unresolved_star(projection, visit, alias, ctx, state)


def _mark_unresolved_star(
    projection: _SQLGlotNode,
    visit: _ScopeVisit,
    source_name: str,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    state.has_unresolved_stars = True
    star_sql = projection.sql(dialect=ctx.dialect)
    message = (
        f'Cannot expand star expression {star_sql!r} for source '
        f'{source_name!r}: source columns are unknown'
    )
    diagnostic = AnalysisDiagnostic(
        code=DiagnosticCode.UNRESOLVED_STAR,
        severity=DiagnosticSeverity.WARNING,
        message=message,
        scope_path=visit.path,
        column=star_sql,
        source=source_name,
    )
    _add_diagnostic(
        state,
        (visit.path, DiagnosticCode.UNRESOLVED_STAR, star_sql),
        diagnostic,
    )
    if ctx.strict_stars:
        raise UnresolvedStarError(
            message,
            star_expression=star_sql,
            source_name=source_name,
            diagnostics=(diagnostic,),
        )


def _source_has_known_columns(
    source_obj: _SQLGlotNode,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> bool:
    return _source_output_columns(source_obj, ctx, seen) is not None


def _source_output_columns(
    source_obj: _SQLGlotNode,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> tuple[tuple[str, bool], ...] | None:
    exp = ctx.rt.exp
    if isinstance(source_obj, exp.Table):
        return _table_output_columns(source_obj, ctx)
    if isinstance(source_obj, ctx.rt.scope_cls):
        return _scope_output_columns(source_obj, ctx, seen)
    return None


def _table_output_columns(
    table_expr: _SQLGlotNode, ctx: _BindingContext
) -> tuple[tuple[str, bool], ...] | None:
    if not getattr(table_expr, 'name', ''):
        return None
    table_id = table_identifier_from_exp(table_expr, dialect=ctx.dialect)
    resolved = _resolved_identifier(table_id, ctx)
    schema = _lookup_table_schema(table_id, resolved, ctx)
    if schema is None:
        return None
    quoted = schema.quoted_columns
    return tuple((name, name in quoted) for name, _ in schema.columns)


def _scope_output_columns(
    scope: _SQLGlotNode,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> tuple[tuple[str, bool], ...] | None:
    explicit = _explicit_alias_columns(scope, ctx)
    if explicit is not None:
        return explicit
    scope_id = id(scope)
    if scope_id in seen:
        if isinstance(scope.expression, ctx.rt.exp.SetOperation):
            branches = _set_operation_scopes(scope)
            if branches:
                return _source_output_columns(branches[0], ctx, seen)
        return None
    next_seen = seen | {scope_id}
    expression = scope.expression
    if isinstance(expression, ctx.rt.exp.Select):
        return _select_output_columns(scope, expression, ctx, next_seen)
    if isinstance(expression, ctx.rt.exp.SetOperation):
        return _set_operation_output_columns(scope, ctx, next_seen)
    return None


def _explicit_alias_columns(
    scope: _SQLGlotNode, ctx: _BindingContext
) -> tuple[tuple[str, bool], ...] | None:
    """Return explicit column names from a CTE/derived-table alias list."""
    exp = ctx.rt.exp
    parent = getattr(scope.expression, 'parent', None)
    while isinstance(parent, exp.SetOperation):
        parent = getattr(parent, 'parent', None)
    if not isinstance(parent, (exp.CTE, exp.Subquery)):
        return None
    alias_arg = getattr(parent, 'args', {}).get('alias')
    columns = getattr(alias_arg, 'columns', None)
    if not columns:
        return None
    explicit = tuple(
        (str(column.name), bool(getattr(column, 'quoted', False)))
        for column in columns
        if getattr(column, 'name', '')
    )
    return explicit or None


def _select_output_columns(
    scope: _SQLGlotNode,
    expression: _SQLGlotNode,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> tuple[tuple[str, bool], ...] | None:
    exp = ctx.rt.exp
    columns: list[tuple[str, bool]] = []
    for projection in expression.expressions:
        if isinstance(projection, exp.Star):
            source_columns = _all_sources_output_columns(scope, ctx, seen)
        elif isinstance(projection, exp.Column) and isinstance(
            projection.this, exp.Star
        ):
            source_columns = _alias_source_output_columns(
                scope, projection.table, ctx, seen
            )
        else:
            name_pair = _projection_name(projection, ctx)
            if name_pair is not None:
                columns.append(name_pair)
            continue
        if source_columns is None:
            return None
        columns.extend(source_columns)
    return tuple(columns)


def _all_sources_output_columns(
    scope: _SQLGlotNode,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> tuple[tuple[str, bool], ...] | None:
    columns: list[tuple[str, bool]] = []
    for _, source_obj in iter_scope_selected_sources(scope, ctx.rt):
        source_columns = _source_output_columns(source_obj, ctx, seen)
        if source_columns is None:
            return None
        columns.extend(source_columns)
    return tuple(columns)


def _alias_source_output_columns(
    scope: _SQLGlotNode,
    alias: str,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> tuple[tuple[str, bool], ...] | None:
    source_obj = find_scope_source(scope, alias, ctx.rt)
    if source_obj is None:
        return None
    return _source_output_columns(source_obj, ctx, seen)


def _projection_name(
    projection: _SQLGlotNode, ctx: _BindingContext
) -> tuple[str, bool] | None:
    exp = ctx.rt.exp
    if isinstance(projection, exp.Alias):
        alias = projection.alias
        if not alias:
            return None
        alias_node = projection.args.get('alias')
        quoted = bool(getattr(alias_node, 'quoted', False))
        return alias, quoted
    if isinstance(projection, exp.Column):
        name = projection.name
        if not name:
            return None
        quoted = bool(getattr(projection.this, 'quoted', False))
        return name, quoted
    name = getattr(projection, 'alias_or_name', '') or ''
    if name and name != '*':
        return str(name), False
    return None


def _set_operation_output_columns(
    scope: _SQLGlotNode, ctx: _BindingContext, seen: frozenset[int]
) -> tuple[tuple[str, bool], ...] | None:
    branches = _set_operation_scopes(scope)
    if not branches:
        return None
    return _source_output_columns(branches[0], ctx, seen)


def _inspect_all_columns(
    visits: Sequence[_ScopeVisit],
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    for visit in visits:
        _inspect_scope_columns(visit, ctx, state)


def _inspect_scope_columns(
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    scope = visit.scope
    if not isinstance(scope.expression, ctx.rt.exp.Select):
        return
    if not iter_scope_selected_sources(scope, ctx.rt):
        return
    output_aliases = _output_aliases(scope.expression, ctx)
    for column in scope.columns:
        if not _column_belongs_to_scope(column, scope, ctx):
            continue
        if isinstance(column.this, ctx.rt.exp.Star):
            continue
        _inspect_column(column, visit, output_aliases, ctx, state)


def _column_belongs_to_scope(
    column: _SQLGlotNode, scope: _SQLGlotNode, ctx: _BindingContext
) -> bool:
    nearest = column.find_ancestor(ctx.rt.exp.Select)
    return nearest is scope.expression


def _output_aliases(
    expression: _SQLGlotNode, ctx: _BindingContext
) -> tuple[tuple[str, bool], ...]:
    aliases: list[tuple[str, bool]] = []
    for projection in expression.expressions:
        if not isinstance(projection, ctx.rt.exp.Alias):
            continue
        if not projection.alias:
            continue
        alias_node = projection.args.get('alias')
        quoted = bool(getattr(alias_node, 'quoted', False))
        aliases.append((projection.alias, quoted))
    return tuple(aliases)


def _inspect_column(
    column: _SQLGlotNode,
    visit: _ScopeVisit,
    output_aliases: tuple[tuple[str, bool], ...],
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    if not column.table:
        if _is_output_alias_reference(column, visit.scope, output_aliases, ctx):
            return
        _inspect_unqualified_column(column, visit, ctx, state)
        return
    _inspect_qualified_column(column, visit, ctx, state)


def _is_output_alias_reference(
    column: _SQLGlotNode,
    scope: _SQLGlotNode,
    output_aliases: tuple[tuple[str, bool], ...],
    ctx: _BindingContext,
) -> bool:
    quoted = bool(getattr(column.this, 'quoted', False))
    matches = any(
        _names_match(
            column.name,
            left_quoted=quoted,
            right=alias_name,
            right_quoted=alias_quoted,
            dialect=ctx.dialect,
        )
        for alias_name, alias_quoted in output_aliases
    )
    if not matches:
        return False
    ancestor = column.parent
    while ancestor is not None and ancestor is not scope.expression:
        if isinstance(
            ancestor,
            (ctx.rt.exp.Order, ctx.rt.exp.Group, ctx.rt.exp.Having),
        ):
            return True
        ancestor = ancestor.parent
    return False


def _inspect_unqualified_column(
    column: _SQLGlotNode,
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    quoted = bool(getattr(column.this, 'quoted', False))
    seen = frozenset({id(visit.scope)})
    present, unknown, seen = _scope_column_status(
        column.name, quoted=quoted, scope=visit.scope, ctx=ctx, seen=seen
    )
    if _handle_column_resolution(column.name, visit, present, unknown, ctx, state):
        return
    _inspect_enclosing_column_scopes(
        column.name, quoted=quoted, visit=visit, ctx=ctx, state=state, seen=seen
    )


def _scope_column_status(
    col_name: str,
    *,
    quoted: bool,
    scope: _SQLGlotNode,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> tuple[list[str], list[str], frozenset[int]]:
    """Classify a column across a scope's local selected sources."""
    next_seen = seen | {id(scope)}
    present: list[str] = []
    unknown: list[str] = []
    for alias, source_obj in iter_scope_selected_sources(scope, ctx.rt):
        status = _column_status_in_source(
            col_name,
            quoted=quoted,
            source_obj=source_obj,
            ctx=ctx,
            seen=next_seen,
        )
        if status == 'present':
            present.append(alias)
        elif status == 'unknown':
            unknown.append(alias)
    return present, unknown, next_seen


def _inspect_enclosing_column_scopes(
    col_name: str,
    *,
    quoted: bool,
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
    seen: frozenset[int],
) -> None:
    """Resolve an unqualified column against correlated enclosing scopes."""
    current = visit.scope
    current_seen = seen
    while _scope_allows_correlated_parent(current, ctx):
        parent = getattr(current, 'parent', None)
        if parent is None:
            break
        present, unknown, current_seen = _scope_column_status(
            col_name, quoted=quoted, scope=parent, ctx=ctx, seen=current_seen
        )
        if _handle_column_resolution(col_name, visit, present, unknown, ctx, state):
            return
        parent_type = getattr(parent, 'scope_type', None)
        if parent_type in (ctx.rt.scope_type.CTE, ctx.rt.scope_type.ROOT):
            break
        current = parent
    _emit_unresolved_column(col_name, visit, None, ctx, state)


def _scope_allows_correlated_parent(scope: _SQLGlotNode, ctx: _BindingContext) -> bool:
    """Return whether a scope can traverse into an enclosing parent scope."""
    scope_type = getattr(scope, 'scope_type', None)
    types = ctx.rt.scope_type
    if scope_type in (types.SUBQUERY, types.DERIVED_TABLE, types.UDTF):
        return True
    return scope_type == types.SET_OPERATION


def _column_status_in_source(
    col_name: str,
    *,
    quoted: bool,
    source_obj: _SQLGlotNode,
    ctx: _BindingContext,
    seen: frozenset[int],
) -> Literal['present', 'absent', 'unknown']:
    output = _source_output_columns(source_obj, ctx, seen)
    if output is None:
        return 'unknown'
    for name, output_quoted in output:
        if _names_match(
            col_name,
            left_quoted=quoted,
            right=name,
            right_quoted=output_quoted,
            dialect=ctx.dialect,
        ):
            return 'present'
    return 'absent'


def _names_match(
    left: str,
    *,
    left_quoted: bool,
    right: str,
    right_quoted: bool,
    dialect: AnalysisDialect,
) -> bool:
    if dialect == 'bigquery':
        return left.lower() == right.lower()
    left_key = left if left_quoted else left.lower()
    right_key = right if right_quoted else right.lower()
    return left_key == right_key


def _handle_column_resolution(
    col_name: str,
    visit: _ScopeVisit,
    present: list[str],
    unknown: list[str],
    ctx: _BindingContext,
    state: _BindingState,
) -> bool:
    """Handle one scope's column status; return True if terminal."""
    if len(present) >= _AMBIGUOUS_SOURCE_COUNT:
        _emit_ambiguous_column(col_name, visit, present, ctx, state)
        return True
    if len(present) == 1:
        return True
    if len(unknown) >= _AMBIGUOUS_SOURCE_COUNT:
        _emit_ambiguous_column(col_name, visit, unknown, ctx, state)
        return True
    return bool(unknown)


def _emit_ambiguous_column(
    col_name: str,
    visit: _ScopeVisit,
    candidates: list[str],
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    state.has_ambiguous_columns = True
    joined = ', '.join(candidates)
    message = f'Column {col_name!r} is ambiguous across sources {joined}'
    diagnostic = AnalysisDiagnostic(
        code=DiagnosticCode.AMBIGUOUS_COLUMN,
        severity=DiagnosticSeverity.ERROR,
        message=message,
        scope_path=visit.path,
        column=col_name,
    )
    _add_diagnostic(
        state,
        (visit.path, DiagnosticCode.AMBIGUOUS_COLUMN, col_name),
        diagnostic,
    )
    if ctx.strict_columns:
        raise AmbiguousColumnError(
            message,
            column=col_name,
            candidate_sources=tuple(candidates),
            diagnostics=(diagnostic,),
        )


def _emit_unresolved_column(
    col_name: str,
    visit: _ScopeVisit,
    source_name: str | None,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    if source_name is None:
        message = f'Column {col_name!r} could not be resolved from available sources'
    else:
        message = f'Column {col_name!r} was not found on source {source_name!r}'
    diagnostic = AnalysisDiagnostic(
        code=DiagnosticCode.UNRESOLVED_COLUMN,
        severity=DiagnosticSeverity.ERROR,
        message=message,
        scope_path=visit.path,
        column=col_name,
        source=source_name,
    )
    _add_diagnostic(
        state,
        (visit.path, DiagnosticCode.UNRESOLVED_COLUMN, col_name),
        diagnostic,
    )
    if ctx.strict_columns:
        raise UnresolvedColumnError(
            message,
            column=col_name,
            source_name=source_name,
            diagnostics=(diagnostic,),
        )


def _inspect_qualified_column(
    column: _SQLGlotNode,
    visit: _ScopeVisit,
    ctx: _BindingContext,
    state: _BindingState,
) -> None:
    source_obj = find_scope_source(visit.scope, column.table, ctx.rt)
    if source_obj is None:
        return
    if not isinstance(source_obj, ctx.rt.exp.Table):
        return
    if not getattr(source_obj, 'name', ''):
        return
    raw_id = table_identifier_from_exp(source_obj, dialect=ctx.dialect)
    resolved = _resolved_identifier(raw_id, ctx)
    schema = _lookup_table_schema(raw_id, resolved, ctx)
    if schema is None:
        return
    quoted = bool(getattr(column.this, 'quoted', False))
    if schema.has_column(column.name, dialect=ctx.dialect, quoted=quoted):
        return
    _emit_unresolved_column(column.name, visit, column.table, ctx, state)


def _qualify_expression(
    expr: _SQLGlotNode,
    ctx: _BindingContext,
    state: _BindingState,
) -> tuple[_SQLGlotNode | None, str | None]:
    mapping_schema = build_mapping_schema(
        ctx.schema_catalog,
        dialect=ctx.dialect,
        rt=ctx.rt,
    )
    try:
        qualified = ctx.rt.qualify(
            expr.copy(),
            dialect=ctx.dialect,
            db=ctx.default_schema,
            catalog=ctx.default_catalog,
            schema=mapping_schema,
            expand_stars=bool(ctx.schema_catalog),
            validate_qualify_columns=False,
            allow_partial_qualification=True,
        )
    except (ctx.rt.optimize_error, ctx.rt.sqlglot_error) as exc:
        message = f'Could not fully qualify query: {exc}'
        diagnostic = AnalysisDiagnostic(
            code=DiagnosticCode.PARTIAL_LINEAGE,
            severity=DiagnosticSeverity.WARNING,
            message=message,
        )
        _add_diagnostic(
            state,
            ((), DiagnosticCode.PARTIAL_LINEAGE, None),
            diagnostic,
        )
        return None, None
    return qualified, qualified.sql(dialect=ctx.dialect)
