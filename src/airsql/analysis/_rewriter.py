"""Scoped SQL table rewriting for AirSQL analysis."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from airsql.analysis._adapter import (
    extract_parameters,
    identifier_needs_quoting,
    iter_scope_selected_sources,
    normalize_dialect,
    parse_single_query,
    table_identifier_from_exp,
)
from airsql.analysis.types import (
    RewriteResult,
    SQLParseError,
    TableIdentifier,
    TableRewrite,
)
from airsql.table import Table

if TYPE_CHECKING:
    from airsql.analysis._adapter import _SQLGlotRuntime
    from airsql.analysis.types import AnalysisDialect

type _SQLGlotNode = Any
type _RewriteTarget = str | TableIdentifier | Table
type _RewriteReplacements = (
    Mapping[_RewriteTarget, _RewriteTarget]
    | Sequence[tuple[_RewriteTarget, _RewriteTarget]]
)


@dataclass(frozen=True, slots=True)
class _ScopeEntry:
    """A query scope paired with its traversal path and CTE name."""

    scope: _SQLGlotNode
    path: tuple[str, ...]
    cte_name: str | None = None


@dataclass(frozen=True, slots=True)
class _RewriteContext:
    """Shared state for one table-rewriting pass."""

    dialect: AnalysisDialect
    default_catalog: str | None
    default_schema: str | None
    preserve_implicit_alias: bool
    table_map: dict[tuple[str | None, str | None, str], TableIdentifier]
    rt: _SQLGlotRuntime


def rewrite_sql_tables(
    sql: str,
    replacements: _RewriteReplacements,
    *,
    dialect: str,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    preserve_implicit_alias: bool = True,
) -> RewriteResult:
    """Rewrite physical table references in a single SQL query.

    Only physical tables bound in query scopes are rewritten. CTE definitions,
    CTE references, derived tables, string literals, and SQL parameters are
    preserved verbatim apart from SQLGlot's normal rendering.

    Args:
        sql: SQL query text to rewrite.
        replacements: Mapping or sequence of ``(source, target)`` pairs. Keys
            and values may be raw identifier strings, ``TableIdentifier``
            objects, or ``Table`` objects.
        dialect: SQL dialect name, such as ``'postgres'`` or ``'bigquery'``.
        default_catalog: Catalog used to resolve unqualified table names.
        default_schema: Schema used to resolve unqualified table names.
        preserve_implicit_alias: When True, a renamed unaliased table keeps its
            original name as an explicit alias so existing references resolve.

    Returns:
        A :class:`~airsql.analysis.types.RewriteResult` with rewritten SQL and
        rewrite records.

    Raises:
        UnsupportedDialectError: If ``dialect`` is not supported.
        MultiStatementSQLError: If ``sql`` contains multiple statements.
        UnsupportedStatementError: If ``sql`` is not a SELECT or set operation.
        SQLParseError: If ``sql`` cannot be parsed or scoped.
    """
    normalized = normalize_dialect(dialect)
    expr, _, rt = parse_single_query(sql, dialect=normalized)
    parameters = extract_parameters(expr, dialect=normalized, rt=rt)
    root_scope = rt.build_scope(expr)
    if root_scope is None:
        raise SQLParseError('SQL expression does not contain an analyzable query scope')
    entries = _scope_entries(root_scope, rt)
    ctx = _RewriteContext(
        dialect=normalized,
        default_catalog=default_catalog,
        default_schema=default_schema,
        preserve_implicit_alias=preserve_implicit_alias,
        table_map=_normalize_replacements(
            replacements,
            dialect=normalized,
            default_catalog=default_catalog,
            default_schema=default_schema,
        ),
        rt=rt,
    )
    rewrites = _rewrite_scopes(entries, ctx)
    preserved_ctes = tuple(
        entry.cte_name for entry in entries if entry.cte_name is not None
    )
    return RewriteResult(
        dialect=normalized,
        original_sql=sql,
        rewritten_sql=expr.sql(dialect=normalized),
        rewrites=rewrites,
        preserved_ctes=preserved_ctes,
        preserved_parameters=parameters,
    )


def _coerce_identifier(
    value: _RewriteTarget, dialect: AnalysisDialect
) -> TableIdentifier:
    """Convert a supported replacement value into a ``TableIdentifier``."""
    if isinstance(value, TableIdentifier):
        return value
    if isinstance(value, Table):
        return TableIdentifier.from_table(value, dialect=dialect)
    if isinstance(value, str):
        return TableIdentifier.parse(value, dialect=dialect)
    raise TypeError(f'Unsupported table identifier value: {value!r}')


def _replacement_keys(
    identifier: TableIdentifier,
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> tuple[tuple[str | None, str | None, str], ...]:
    """Return raw and default-resolved lookup keys for an identifier."""
    raw_key = identifier.normalized_key(dialect)
    resolved_key = identifier.with_defaults(
        default_catalog=default_catalog,
        default_schema=default_schema,
    ).normalized_key(dialect)
    if resolved_key == raw_key:
        return (raw_key,)
    return (resolved_key, raw_key)


def _replacement_items(
    replacements: _RewriteReplacements,
) -> list[tuple[_RewriteTarget, _RewriteTarget]]:
    """Normalize mapping or sequence replacements into item pairs."""
    if isinstance(replacements, Mapping):
        return [(key, value) for key, value in replacements.items()]
    return [(key, value) for key, value in replacements]


def _normalize_replacements(
    replacements: _RewriteReplacements,
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> dict[tuple[str | None, str | None, str], TableIdentifier]:
    """Build a normalized replacement lookup table."""
    table_map: dict[tuple[str | None, str | None, str], TableIdentifier] = {}
    for raw_key, raw_value in _replacement_items(replacements):
        key_id = _coerce_identifier(raw_key, dialect)
        target = _coerce_identifier(raw_value, dialect)
        for lookup_key in _replacement_keys(
            key_id,
            dialect=dialect,
            default_catalog=default_catalog,
            default_schema=default_schema,
        ):
            table_map[lookup_key] = target
    return table_map


def _scope_entries(
    root_scope: _SQLGlotNode, rt: _SQLGlotRuntime
) -> tuple[_ScopeEntry, ...]:
    """Collect scopes in the same traversal order used by scope binding."""
    entries: list[_ScopeEntry] = []
    _append_scope_entries(entries, root_scope, ('root',), None, rt)
    return tuple(entries)


def _append_scope_entries(
    entries: list[_ScopeEntry],
    scope: _SQLGlotNode,
    path: tuple[str, ...],
    cte_name: str | None,
    rt: _SQLGlotRuntime,
) -> None:
    """Append a scope and recursively append its child scopes."""
    entries.append(_ScopeEntry(scope=scope, path=path, cte_name=cte_name))
    for child_scope, child_path, child_cte in _child_entries(scope, path, rt):
        _append_scope_entries(entries, child_scope, child_path, child_cte, rt)


def _child_entries(
    scope: _SQLGlotNode, path: tuple[str, ...], rt: _SQLGlotRuntime
) -> list[tuple[_SQLGlotNode, tuple[str, ...], str | None]]:
    """Return child scopes in deterministic traversal order."""
    children: list[tuple[_SQLGlotNode, tuple[str, ...], str | None]] = []
    children.extend(_cte_entries(scope, path, rt))
    children.extend(_derived_entries(scope, path))
    children.extend(_indexed_entries(scope.subquery_scopes, path, 'subquery'))
    children.extend(_indexed_entries(_set_operation_scopes(scope), path, 'union'))
    children.extend(_indexed_entries(scope.udtf_scopes, path, 'udtf'))
    return children


def _indexed_entries(
    scopes: Sequence[_SQLGlotNode], path: tuple[str, ...], label: str
) -> list[tuple[_SQLGlotNode, tuple[str, ...], str | None]]:
    """Return indexed child scope entries."""
    return [
        (scope, (*path, f'{label}:{index}'), None) for index, scope in enumerate(scopes)
    ]


def _cte_entries(
    scope: _SQLGlotNode, path: tuple[str, ...], rt: _SQLGlotRuntime
) -> list[tuple[_SQLGlotNode, tuple[str, ...], str | None]]:
    """Return CTE child scope entries."""
    with_expr = scope.expression.args.get('with_')
    cte_nodes = list(with_expr.expressions) if with_expr is not None else []
    return [
        (
            cte_scope,
            (*path, f'cte:{name}'),
            name or None,
        )
        for index, cte_scope in enumerate(scope.cte_scopes)
        for name in (_cte_alias(cte_scope, cte_nodes, index, rt),)
    ]


def _cte_alias(
    cte_scope: _SQLGlotNode,
    cte_nodes: Sequence[_SQLGlotNode],
    index: int,
    rt: _SQLGlotRuntime,
) -> str:
    """Return the alias name for a CTE scope."""
    parent = getattr(cte_scope.expression, 'parent', None)
    if isinstance(parent, rt.exp.CTE):
        return _alias_from_node(parent)
    if index < len(cte_nodes):
        return _alias_from_node(cte_nodes[index])
    return ''


def _alias_from_node(node: _SQLGlotNode) -> str:
    """Extract a CTE alias name from a CTE node."""
    return str(getattr(node, 'alias', '') or '')


def _derived_entries(
    scope: _SQLGlotNode, path: tuple[str, ...]
) -> list[tuple[_SQLGlotNode, tuple[str, ...], str | None]]:
    """Return derived table scope entries."""
    entries: list[tuple[_SQLGlotNode, tuple[str, ...], str | None]] = []
    for derived in scope.derived_table_scopes:
        expression = derived.expression
        parent_alias = getattr(getattr(expression, 'parent', None), 'alias', None)
        alias = parent_alias or getattr(expression, 'alias_or_name', '') or ''
        entries.append((derived, (*path, f'derived:{alias}'), None))
    return entries


def _set_operation_scopes(scope: _SQLGlotNode) -> list[_SQLGlotNode]:
    """Return set-operation branches for a scope across SQLGlot versions."""
    branches = getattr(scope, 'set_operation_scopes', None)
    if branches is not None:
        return list(branches)
    return list(getattr(scope, 'union_scopes', ()))


def _rewrite_scopes(
    entries: Sequence[_ScopeEntry], ctx: _RewriteContext
) -> tuple[TableRewrite, ...]:
    """Rewrite matching physical tables across all scopes."""
    rewrites: list[TableRewrite] = []
    occurrence_index = 0
    for entry in entries:
        for source_obj in _scope_physical_tables(entry.scope, ctx.rt):
            current_index = occurrence_index
            occurrence_index += 1
            rewrite = _rewrite_table(
                source_obj, entry.scope, entry.path, current_index, ctx
            )
            if rewrite is not None:
                rewrites.append(rewrite)
    return tuple(rewrites)


def _scope_physical_tables(
    scope: _SQLGlotNode, rt: _SQLGlotRuntime
) -> list[_SQLGlotNode]:
    """Return physical table expressions bound in a scope."""
    tables: list[_SQLGlotNode] = []
    for _, source_obj in iter_scope_selected_sources(scope, rt):
        if not isinstance(source_obj, rt.exp.Table):
            continue
        if not getattr(source_obj, 'name', ''):
            continue
        tables.append(source_obj)
    return tables


def _rewrite_table(
    table_expr: _SQLGlotNode,
    scope: _SQLGlotNode,
    scope_path: tuple[str, ...],
    occurrence_index: int,
    ctx: _RewriteContext,
) -> TableRewrite | None:
    """Rewrite one physical table expression when its identifier matches."""
    raw_id = table_identifier_from_exp(table_expr, dialect=ctx.dialect)
    resolved_id = raw_id.with_defaults(
        default_catalog=ctx.default_catalog,
        default_schema=ctx.default_schema,
    )
    target = ctx.table_map.get(resolved_id.normalized_key(ctx.dialect))
    if target is None:
        target = ctx.table_map.get(raw_id.normalized_key(ctx.dialect))
    if target is None:
        return None
    alias_node = table_expr.args.get('alias')
    has_explicit_alias = alias_node is not None and bool(
        getattr(alias_node, 'name', '') or alias_node
    )
    alias = str(table_expr.alias_or_name or raw_id.name)
    collides = _implicit_alias_collides(scope, table_expr, raw_id, ctx)
    implicit_alias_added = _apply_implicit_alias(
        table_expr,
        raw_id,
        target,
        has_explicit_alias=has_explicit_alias,
        collides=collides,
        ctx=ctx,
    )
    if implicit_alias_added:
        alias = raw_id.name
    elif not has_explicit_alias:
        alias = target.name
    _apply_target_identifier(table_expr, target, ctx)
    return TableRewrite(
        original=raw_id,
        replacement=target,
        alias=alias,
        implicit_alias_added=implicit_alias_added,
        scope_path=scope_path,
        occurrence_index=occurrence_index,
    )


def _implicit_alias_collides(
    scope: _SQLGlotNode,
    table_expr: _SQLGlotNode,
    raw_id: TableIdentifier,
    ctx: _RewriteContext,
) -> bool:
    """Return whether an implicit alias would collide with another source."""
    if not ctx.preserve_implicit_alias or table_expr.args.get('alias') is not None:
        return False
    alias_name = _normalized_scope_name(raw_id.name)
    cte_sources = getattr(scope, 'cte_sources', None) or {}
    if any(
        _normalized_scope_name(str(cte_name)) == alias_name for cte_name in cte_sources
    ):
        return True
    for alias, source_obj in iter_scope_selected_sources(scope, ctx.rt):
        if source_obj is table_expr:
            continue
        candidates = [str(alias)] if alias else []
        if (
            isinstance(source_obj, ctx.rt.exp.Table)
            and source_obj.args.get('alias') is None
            and getattr(source_obj, 'name', '')
        ):
            candidates.append(str(source_obj.name))
        if any(
            _normalized_scope_name(candidate) == alias_name for candidate in candidates
        ):
            return True
    return False


def _normalized_scope_name(name: str) -> str:
    """Normalize an identifier for case-insensitive scope alias collision checks."""
    return name.lower()


def _apply_implicit_alias(
    table_expr: _SQLGlotNode,
    raw_id: TableIdentifier,
    target: TableIdentifier,
    *,
    has_explicit_alias: bool,
    collides: bool,
    ctx: _RewriteContext,
) -> bool:
    """Attach an implicit alias when a table is renamed."""
    if collides:
        return False
    if not _should_add_implicit_alias(
        raw_id, target, has_explicit_alias=has_explicit_alias, ctx=ctx
    ):
        return False
    quoted = identifier_needs_quoting(
        raw_id.name, dialect=ctx.dialect, quoted=raw_id.quoted_name
    )
    alias_node = ctx.rt.exp.TableAlias(
        this=ctx.rt.exp.Identifier(this=raw_id.name, quoted=quoted)
    )
    table_expr.set('alias', alias_node)
    return True


def _should_add_implicit_alias(
    raw_id: TableIdentifier,
    target: TableIdentifier,
    *,
    has_explicit_alias: bool,
    ctx: _RewriteContext,
) -> bool:
    """Return whether a renamed unaliased table needs an implicit alias."""
    if not ctx.preserve_implicit_alias or has_explicit_alias:
        return False
    return (
        target.normalized_key(ctx.dialect)[2] != raw_id.normalized_key(ctx.dialect)[2]
    )


def _apply_target_identifier(
    table_expr: _SQLGlotNode, target: TableIdentifier, ctx: _RewriteContext
) -> None:
    """Apply a target identifier's parts and quoting to a table expression."""
    table_expr.set(
        'this',
        _identifier_node(target.name, quoted=target.quoted_name, ctx=ctx),
    )
    table_expr.set(
        'db',
        _optional_identifier(target.schema, quoted=target.quoted_schema, ctx=ctx),
    )
    table_expr.set(
        'catalog',
        _optional_identifier(target.catalog, quoted=target.quoted_catalog, ctx=ctx),
    )


def _optional_identifier(
    part: str | None, *, quoted: bool, ctx: _RewriteContext
) -> _SQLGlotNode | None:
    """Build an identifier node for an optional identifier part."""
    if part is None:
        return None
    return _identifier_node(part, quoted=quoted, ctx=ctx)


def _identifier_node(part: str, *, quoted: bool, ctx: _RewriteContext) -> _SQLGlotNode:
    """Build an ``exp.Identifier`` node with dialect-appropriate quoting."""
    needs_quoting = identifier_needs_quoting(part, dialect=ctx.dialect, quoted=quoted)
    return ctx.rt.exp.Identifier(this=part, quoted=needs_quoting)


__all__ = ['rewrite_sql_tables']
