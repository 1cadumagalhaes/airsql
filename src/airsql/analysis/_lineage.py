"""Output column and column lineage extraction for AirSQL analysis."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from airsql.analysis._adapter import (
    build_mapping_schema,
    table_identifier_from_exp,
)
from airsql.analysis.types import (
    ColumnLineageEdge,
    ColumnReference,
    OutputColumn,
)

if TYPE_CHECKING:
    from airsql.analysis._adapter import _SQLGlotRuntime
    from airsql.analysis._binder import ScopeBindingReport
    from airsql.analysis._schema import NormalizedSchemaCatalog
    from airsql.analysis.types import AnalysisDialect, TableIdentifier

type _SQLGlotNode = Any

_STAR = '*'
_QUOTES = frozenset({'"', '`'})
_MAX_QUOTED_LENGTH = 2


@dataclass(frozen=True, slots=True)
class _LineageContext:
    """Shared state for extracting lineage for one output column."""

    dialect: AnalysisDialect
    binding: ScopeBindingReport
    rt: _SQLGlotRuntime
    cte_names: dict[str, str]
    default_catalog: str | None
    default_schema: str | None
    output_name: str
    output_quoted: bool
    is_set_op: bool
    is_direct_projection: bool


@dataclass(slots=True)
class _EdgeAccumulator:
    """Mutable accumulator for source references and lineage edges."""

    references: list[ColumnReference]
    edges: list[ColumnLineageEdge]
    reference_keys: set[tuple[Any, ...]]
    edge_keys: set[tuple[Any, ...]]
    unresolved_leaf: bool = False


def extract_output_and_lineage(
    expr: _SQLGlotNode,
    *,
    dialect: AnalysisDialect,
    binding: ScopeBindingReport,
    schema_catalog: NormalizedSchemaCatalog,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    rt: _SQLGlotRuntime,
) -> tuple[tuple[OutputColumn, ...], tuple[ColumnLineageEdge, ...]]:
    """Extract output columns and column lineage edges from a query."""
    target_expr = binding.qualified_expr if binding.qualified_expr is not None else expr
    projections = _root_projections(target_expr, rt)
    mapping_schema = build_mapping_schema(schema_catalog, dialect=dialect, rt=rt)
    name_counts = _projection_name_counts(projections, dialect, rt)
    cte_names = _cte_name_lookup(binding, dialect)
    output_columns: list[OutputColumn] = []
    lineage_edges: list[ColumnLineageEdge] = []
    for ordinal, projection in enumerate(projections):
        _append_projection(
            ordinal,
            projection,
            target_expr=target_expr,
            mapping_schema=mapping_schema,
            name_counts=name_counts,
            cte_names=cte_names,
            binding=binding,
            dialect=dialect,
            default_catalog=default_catalog,
            default_schema=default_schema,
            rt=rt,
            output_columns=output_columns,
            lineage_edges=lineage_edges,
        )
    return tuple(output_columns), tuple(lineage_edges)


def _append_projection(  # noqa: PLR0913
    ordinal: int,
    projection: _SQLGlotNode,
    *,
    target_expr: _SQLGlotNode,
    mapping_schema: _SQLGlotNode,
    name_counts: dict[str, int],
    cte_names: dict[str, str],
    binding: ScopeBindingReport,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
    rt: _SQLGlotRuntime,
    output_columns: list[OutputColumn],
    lineage_edges: list[ColumnLineageEdge],
) -> None:
    """Extract and append one projection's output column and edges."""
    if _is_star_projection(projection, rt):
        output_columns.append(_star_column(projection, ordinal, dialect))
        return
    ctx = _make_context(
        projection,
        target_expr=target_expr,
        cte_names=cte_names,
        binding=binding,
        dialect=dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
        rt=rt,
    )
    column, edges = _lineage_column(
        ordinal,
        projection,
        target_expr=target_expr,
        mapping_schema=mapping_schema,
        ctx=ctx,
        name_counts=name_counts,
    )
    output_columns.append(column)
    lineage_edges.extend(edges)


def _make_context(
    projection: _SQLGlotNode,
    *,
    target_expr: _SQLGlotNode,
    cte_names: dict[str, str],
    binding: ScopeBindingReport,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
    rt: _SQLGlotRuntime,
) -> _LineageContext:
    """Build the per-projection lineage context."""
    output_name = _projection_name(projection, dialect, rt)
    output_quoted = _projection_quoted(projection, rt)
    unwrapped = _unwrap_projection(projection, rt)
    is_set_op = isinstance(target_expr, rt.exp.SetOperation)
    is_direct_projection = not is_set_op and isinstance(unwrapped, rt.exp.Column)
    return _LineageContext(
        dialect=dialect,
        binding=binding,
        rt=rt,
        cte_names=cte_names,
        default_catalog=default_catalog,
        default_schema=default_schema,
        output_name=output_name,
        output_quoted=output_quoted,
        is_set_op=is_set_op,
        is_direct_projection=is_direct_projection,
    )


def _lineage_column(
    ordinal: int,
    projection: _SQLGlotNode,
    *,
    target_expr: _SQLGlotNode,
    mapping_schema: _SQLGlotNode,
    ctx: _LineageContext,
    name_counts: dict[str, int],
) -> tuple[OutputColumn, tuple[ColumnLineageEdge, ...]]:
    """Extract the output column and lineage edges for one projection."""
    rt = ctx.rt
    expression_sql = projection.sql(dialect=ctx.dialect)
    duplicate = name_counts.get(ctx.output_name, 0) > 1
    try:
        lineage_node = _run_lineage(
            ordinal,
            target_expr=target_expr,
            mapping_schema=mapping_schema,
            duplicate=duplicate,
            ctx=ctx,
        )
    except (rt.sqlglot_error, rt.optimize_error, ValueError, KeyError, IndexError):
        column = OutputColumn(
            name=ctx.output_name,
            ordinal=ordinal,
            expression_sql=expression_sql,
            is_star=False,
            is_computed=not ctx.is_direct_projection,
            source_columns=(),
            lineage_complete=False,
        )
        return column, ()
    references, edges, complete = _collect_lineage(lineage_node, ctx)
    if not edges and _contains_column(projection, rt):
        complete = False
    computed_edges = any(edge.transformation == 'computed' for edge in edges)
    is_computed = (not ctx.is_direct_projection) or computed_edges
    column = OutputColumn(
        name=ctx.output_name,
        ordinal=ordinal,
        expression_sql=expression_sql,
        is_star=False,
        is_computed=is_computed,
        source_columns=references,
        lineage_complete=complete,
    )
    return column, edges


def _run_lineage(
    ordinal: int,
    *,
    target_expr: _SQLGlotNode,
    mapping_schema: _SQLGlotNode,
    duplicate: bool,
    ctx: _LineageContext,
) -> _SQLGlotNode:
    """Invoke SQLGlot lineage for one projection."""
    query = target_expr.copy()
    if duplicate:
        sentinel = f'__airsql_lineage_col_{ordinal}'
        _rename_projection(query, ordinal, sentinel, ctx.rt)
        column_arg: _SQLGlotNode = sentinel
    else:
        column_arg = ctx.rt.exp.column(ctx.output_name, quoted=ctx.output_quoted)
    return ctx.rt.lineage(
        column_arg,
        query,
        schema=mapping_schema,
        dialect=ctx.dialect,
        trim_selects=True,
        copy=True,
    )


def _root_projections(
    expr: _SQLGlotNode, rt: _SQLGlotRuntime
) -> tuple[_SQLGlotNode, ...]:
    """Return the root projection list for a SELECT or set operation."""
    if isinstance(expr, rt.exp.Select):
        return tuple(expr.expressions)
    if isinstance(expr, rt.exp.SetOperation):
        leftmost = _leftmost_select(expr, rt)
        if leftmost is not None:
            return tuple(leftmost.expressions)
    return ()


def _leftmost_select(expr: _SQLGlotNode, rt: _SQLGlotRuntime) -> _SQLGlotNode | None:
    """Walk a set-operation tree to its leftmost SELECT."""
    current = expr
    while isinstance(current, rt.exp.SetOperation):
        current = current.this
    if isinstance(current, rt.exp.Subquery) and current.this is not None:
        return _leftmost_select(current.this, rt)
    if isinstance(current, rt.exp.Select):
        return current
    return None


def _is_star_projection(projection: _SQLGlotNode, rt: _SQLGlotRuntime) -> bool:
    """Return True when a projection is a non-expanded star."""
    if isinstance(projection, rt.exp.Star):
        return True
    return isinstance(projection, rt.exp.Column) and isinstance(
        projection.this, rt.exp.Star
    )


def _star_column(
    projection: _SQLGlotNode,
    ordinal: int,
    dialect: AnalysisDialect,
) -> OutputColumn:
    """Build the output column record for a star projection."""
    star_sql = projection.sql(dialect=dialect)
    return OutputColumn(
        name=star_sql,
        ordinal=ordinal,
        expression_sql=star_sql,
        is_star=True,
        is_computed=False,
        source_columns=(),
        lineage_complete=False,
    )


def _projection_name(
    projection: _SQLGlotNode, dialect: AnalysisDialect, rt: _SQLGlotRuntime
) -> str:
    """Return the clean output column name for a projection."""
    if isinstance(projection, rt.exp.Alias) and projection.alias:
        return str(projection.alias)
    if isinstance(projection, rt.exp.Column) and projection.name:
        return str(projection.name)
    alias_or_name = getattr(projection, 'alias_or_name', '') or ''
    if alias_or_name:
        return str(alias_or_name)
    return projection.sql(dialect=dialect)


def _projection_quoted(projection: _SQLGlotNode, rt: _SQLGlotRuntime) -> bool:
    """Return True when a projection's output identifier is quoted."""
    if isinstance(projection, rt.exp.Alias):
        alias_node = projection.args.get('alias')
        return bool(getattr(alias_node, 'quoted', False))
    if isinstance(projection, rt.exp.Column):
        return bool(getattr(projection.this, 'quoted', False))
    return False


def _projection_name_counts(
    projections: tuple[_SQLGlotNode, ...],
    dialect: AnalysisDialect,
    rt: _SQLGlotRuntime,
) -> dict[str, int]:
    """Count non-star output column names to detect duplicates."""
    names = [
        _projection_name(projection, dialect, rt)
        for projection in projections
        if not _is_star_projection(projection, rt)
    ]
    return dict(Counter(names))


def _unwrap_projection(projection: _SQLGlotNode, rt: _SQLGlotRuntime) -> _SQLGlotNode:
    """Unwrap alias, parenthesis, and subquery wrappers around a projection."""
    current = projection
    while isinstance(current, (rt.exp.Alias, rt.exp.Paren, rt.exp.Subquery)):
        current = current.this
        if current is None:
            break
    return current


def _contains_column(projection: _SQLGlotNode, rt: _SQLGlotRuntime) -> bool:
    """Return True when a projection expression references a column."""
    if isinstance(projection, rt.exp.Column):
        return True
    return any(True for _ in projection.find_all(rt.exp.Column))


def _rename_projection(
    expr: _SQLGlotNode, ordinal: int, sentinel: str, rt: _SQLGlotRuntime
) -> None:
    """Rename one projection at an ordinal on a copied query for lineage."""
    if isinstance(expr, rt.exp.SetOperation):
        for select in _set_op_selects(expr, rt):
            _rename_select_projection(select, ordinal, sentinel, rt)
        return
    if isinstance(expr, rt.exp.Select):
        _rename_select_projection(expr, ordinal, sentinel, rt)


def _set_op_selects(expr: _SQLGlotNode, rt: _SQLGlotRuntime) -> list[_SQLGlotNode]:
    """Return the SELECT branches of a set-operation tree in order."""
    if not isinstance(expr, rt.exp.SetOperation):
        return [expr] if isinstance(expr, rt.exp.Select) else []
    return _set_op_selects(expr.this, rt) + _set_op_selects(expr.expression, rt)


def _rename_select_projection(
    select: _SQLGlotNode,
    ordinal: int,
    sentinel: str,
    rt: _SQLGlotRuntime,
) -> None:
    """Give one SELECT projection a unique sentinel alias."""
    expressions = list(select.expressions)
    if ordinal >= len(expressions):
        return
    projection = expressions[ordinal]
    alias = rt.exp.to_identifier(sentinel)
    if isinstance(projection, rt.exp.Alias):
        projection.set('alias', alias)
        return
    expressions[ordinal] = rt.exp.Alias(this=projection, alias=alias)
    select.set('expressions', expressions)


def _cte_name_lookup(
    binding: ScopeBindingReport, dialect: AnalysisDialect
) -> dict[str, str]:
    """Map CTE names, and lowercase names for BigQuery, to canonical names."""
    lookup: dict[str, str] = {}
    for cte in binding.ctes:
        lookup[cte.name] = cte.name
        if dialect == 'bigquery':
            lookup.setdefault(cte.name.lower(), cte.name)
    return lookup


def _collect_lineage(
    root_node: _SQLGlotNode, ctx: _LineageContext
) -> tuple[tuple[ColumnReference, ...], tuple[ColumnLineageEdge, ...], bool]:
    """Traverse a lineage tree and collect references, edges, completeness."""
    accumulator = _EdgeAccumulator([], [], set(), set())
    _visit_lineage_node(
        root_node, ctx, (), accumulator, has_transform=False, is_root=True
    )
    return (
        tuple(accumulator.references),
        tuple(accumulator.edges),
        not accumulator.unresolved_leaf,
    )


def _visit_lineage_node(
    node: _SQLGlotNode,
    ctx: _LineageContext,
    via_ctes: tuple[str, ...],
    accumulator: _EdgeAccumulator,
    *,
    has_transform: bool,
    is_root: bool,
) -> None:
    """Walk one lineage node depth-first, accumulating path state."""
    rt = ctx.rt
    is_leaf = _is_leaf_node(node, rt)
    next_ctes = _extend_via_ctes(node, ctx, via_ctes, is_root=is_root, is_leaf=is_leaf)
    next_transform = has_transform or (
        not is_leaf and _is_transform_expression(node.expression, rt)
    )
    if is_leaf:
        _record_leaf(
            node,
            ctx,
            next_ctes,
            accumulator,
            has_transform=next_transform,
        )
        return
    if not node.downstream:
        return
    for child in node.downstream:
        _visit_lineage_node(
            child,
            ctx,
            next_ctes,
            accumulator,
            has_transform=next_transform,
            is_root=False,
        )


def _is_leaf_node(node: _SQLGlotNode, rt: _SQLGlotRuntime) -> bool:
    """Return True for physical table or placeholder lineage leaves."""
    return isinstance(node.source, (rt.exp.Table, rt.exp.Placeholder))


def _extend_via_ctes(
    node: _SQLGlotNode,
    ctx: _LineageContext,
    via_ctes: tuple[str, ...],
    *,
    is_root: bool,
    is_leaf: bool,
) -> tuple[str, ...]:
    """Append the CTE crossed at this node, if any, to the path."""
    cte_name = _node_cte_name(node, ctx, is_root=is_root, is_leaf=is_leaf)
    if cte_name is None:
        return via_ctes
    if via_ctes and via_ctes[-1] == cte_name:
        return via_ctes
    return (*via_ctes, cte_name)


def _node_cte_name(
    node: _SQLGlotNode,
    ctx: _LineageContext,
    *,
    is_root: bool,
    is_leaf: bool,
) -> str | None:
    """Resolve a CTE crossed at a lineage node."""
    reference = str(getattr(node, 'reference_node_name', '') or '')
    matched = _lookup_cte(ctx, reference)
    if matched is not None:
        return matched
    if is_root or is_leaf:
        return None
    node_name = str(getattr(node, 'name', '') or '')
    if '.' not in node_name:
        return None
    return _lookup_cte(ctx, node_name.split('.', 1)[0])


def _lookup_cte(ctx: _LineageContext, candidate: str) -> str | None:
    """Match a candidate name against known CTE names."""
    if not candidate:
        return None
    matched = ctx.cte_names.get(candidate)
    if matched is not None:
        return matched
    if ctx.dialect == 'bigquery':
        return ctx.cte_names.get(candidate.lower())
    return None


def _is_transform_expression(expression: _SQLGlotNode, rt: _SQLGlotRuntime) -> bool:
    """Return True when an expression is not a plain column passthrough."""
    inner = expression
    while isinstance(inner, (rt.exp.Alias, rt.exp.Paren, rt.exp.Subquery)):
        inner = inner.this
        if inner is None:
            return True
    return not isinstance(inner, rt.exp.Column)


def _record_leaf(
    node: _SQLGlotNode,
    ctx: _LineageContext,
    via_ctes: tuple[str, ...],
    accumulator: _EdgeAccumulator,
    *,
    has_transform: bool,
) -> None:
    """Record a physical source column edge for a lineage leaf."""
    source = node.source
    if not isinstance(source, ctx.rt.exp.Table) or not getattr(source, 'name', ''):
        accumulator.unresolved_leaf = True
        return
    column = _clean_column_name(node, ctx.rt)
    if not column:
        accumulator.unresolved_leaf = True
        return
    source_id = table_identifier_from_exp(source, dialect=ctx.dialect).with_defaults(
        default_catalog=ctx.default_catalog,
        default_schema=ctx.default_schema,
    )
    source_alias = str(source.alias_or_name or source_id.name)
    binding_name = _binding_name(ctx.binding, source_id, ctx.dialect)
    transformation = _transformation(ctx, has_transform=has_transform)
    _append_reference(
        accumulator,
        ColumnReference(
            source=source_id,
            column=column,
            source_alias=source_alias,
            binding_name=binding_name,
        ),
        ctx.dialect,
    )
    _append_edge(
        accumulator,
        ColumnLineageEdge(
            output_column=ctx.output_name,
            source=source_id,
            source_column=column,
            source_alias=source_alias,
            binding_name=binding_name,
            transformation=transformation,
            via_ctes=via_ctes,
        ),
        ctx.dialect,
    )


def _transformation(
    ctx: _LineageContext, *, has_transform: bool
) -> Literal['direct', 'computed', 'unknown']:
    """Classify the transformation applied along a lineage path."""
    if has_transform or ctx.is_set_op or not ctx.is_direct_projection:
        return 'computed'
    return 'direct'


def _binding_name(
    binding: ScopeBindingReport, source_id: TableIdentifier, dialect: AnalysisDialect
) -> str | None:
    """Look up a bound source's binding name for a physical table."""
    bound = binding.source_lookup.get(source_id.normalized_key(dialect))
    if bound is None:
        return None
    return bound.binding_name


def _append_reference(
    accumulator: _EdgeAccumulator,
    reference: ColumnReference,
    dialect: AnalysisDialect,
) -> None:
    """Append a source column reference unless already recorded."""
    key = (
        reference.source.normalized_key(dialect),
        reference.column,
        reference.source_alias,
        reference.binding_name,
    )
    if key in accumulator.reference_keys:
        return
    accumulator.reference_keys.add(key)
    accumulator.references.append(reference)


def _append_edge(
    accumulator: _EdgeAccumulator,
    edge: ColumnLineageEdge,
    dialect: AnalysisDialect,
) -> None:
    """Append a lineage edge unless already recorded."""
    key = (
        edge.output_column,
        edge.source.normalized_key(dialect),
        edge.source_column,
        edge.source_alias,
        edge.binding_name,
        edge.transformation,
        edge.via_ctes,
    )
    if key in accumulator.edge_keys:
        return
    accumulator.edge_keys.add(key)
    accumulator.edges.append(edge)


def _clean_column_name(node: _SQLGlotNode, rt: _SQLGlotRuntime) -> str | None:
    """Extract a clean unquoted source column name from a lineage leaf."""
    expression = node.expression
    if isinstance(expression, rt.exp.Column) and expression.name:
        return str(expression.name)
    raw_name = str(getattr(node, 'name', '') or '').strip()
    if not raw_name or raw_name == _STAR:
        return None
    return _trailing_identifier(raw_name)


def _trailing_identifier(raw_name: str) -> str | None:
    """Parse the trailing identifier segment from rendered column SQL."""
    text = raw_name.strip()
    if len(text) >= _MAX_QUOTED_LENGTH and text[-1] in _QUOTES:
        parsed = _parse_quoted_tail(text, text[-1])
        if parsed is not None:
            return parsed
    tail = text.rsplit('.', 1)[-1].strip()
    if not tail or tail == _STAR:
        return None
    if len(tail) >= _MAX_QUOTED_LENGTH and tail[0] == tail[-1] and tail[0] in _QUOTES:
        return tail[1:-1]
    return tail


def _parse_quoted_tail(text: str, quote: str) -> str | None:
    """Parse a trailing quoted identifier segment respecting doubled quotes."""
    chars: list[str] = []
    index = len(text) - 2
    while index >= 0:
        char = text[index]
        if char == quote:
            if quote == '"' and index > 0 and text[index - 1] == quote:
                chars.append(quote)
                index -= 2
                continue
            return ''.join(reversed(chars))
        chars.append(char)
        index -= 1
    return None


__all__ = ['extract_output_and_lineage']
