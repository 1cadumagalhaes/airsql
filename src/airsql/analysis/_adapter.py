"""Lazy SQLGlot adapter for AirSQL SQL analysis."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from airsql._extras import require_module
from airsql.analysis.types import (
    AnalysisDialect,
    MultiStatementSQLError,
    ParameterStyle,
    SQLParameter,
    SQLParseError,
    StatementKind,
    TableIdentifier,
    UnsupportedDialectError,
    UnsupportedStatementError,
)

if TYPE_CHECKING:
    from airsql.analysis._schema import NormalizedSchemaCatalog

type _SQLGlotNode = Any

_SINGLE_STATEMENT = 1
_PREDICATE_WRAPPER = 'SELECT 1 WHERE '
_PYFORMAT_RE = re.compile(r'^%\((?P<name>[^)]+)\)s$')
_POSTGRES_SAFE_RE = re.compile(r'^[a-z_][a-z0-9_$]*$')
_BIGQUERY_SAFE_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
_DIALECT_ALIASES: dict[str, AnalysisDialect] = {
    'postgres': 'postgres',
    'postgresql': 'postgres',
    'bigquery': 'bigquery',
}
_RESERVED_KEYWORDS: frozenset[str] = frozenset({
    'all',
    'alter',
    'and',
    'any',
    'as',
    'asc',
    'between',
    'by',
    'case',
    'cast',
    'check',
    'column',
    'constraint',
    'create',
    'cross',
    'current_date',
    'current_time',
    'current_timestamp',
    'database',
    'default',
    'delete',
    'desc',
    'distinct',
    'drop',
    'else',
    'end',
    'except',
    'exists',
    'false',
    'fetch',
    'first',
    'for',
    'foreign',
    'from',
    'full',
    'grant',
    'group',
    'having',
    'in',
    'index',
    'inner',
    'insert',
    'intersect',
    'interval',
    'into',
    'is',
    'join',
    'key',
    'last',
    'lateral',
    'left',
    'limit',
    'not',
    'null',
    'nulls',
    'offset',
    'on',
    'or',
    'order',
    'outer',
    'over',
    'partition',
    'primary',
    'range',
    'recursive',
    'references',
    'revoke',
    'right',
    'rollback',
    'rows',
    'schema',
    'select',
    'set',
    'table',
    'then',
    'to',
    'transaction',
    'true',
    'union',
    'unique',
    'unnest',
    'update',
    'using',
    'values',
    'view',
    'when',
    'where',
    'window',
    'with',
})


@dataclass(frozen=True, slots=True)
class _SQLGlotRuntime:
    """Handles to the lazily loaded SQLGlot runtime."""

    sqlglot: _SQLGlotNode
    exp: _SQLGlotNode
    build_scope: _SQLGlotNode
    scope_cls: _SQLGlotNode
    scope_type: _SQLGlotNode
    qualify: _SQLGlotNode
    mapping_schema_cls: _SQLGlotNode
    lineage: _SQLGlotNode
    parse_error: type[BaseException]
    optimize_error: type[BaseException]
    sqlglot_error: type[BaseException]
    version: str


def load_sqlglot() -> _SQLGlotRuntime:
    """Import SQLGlot lazily and return its runtime handles."""
    sqlglot_module = require_module(
        'sqlglot',
        extra='analysis',
        feature='SQL analysis',
        package='sqlglot',
    )
    from sqlglot import exp  # noqa: PLC0415
    from sqlglot.errors import (  # noqa: PLC0415
        OptimizeError,
        ParseError,
        SqlglotError,
    )
    from sqlglot.lineage import lineage  # noqa: PLC0415
    from sqlglot.optimizer.qualify import qualify  # noqa: PLC0415
    from sqlglot.optimizer.scope import (  # noqa: PLC0415
        Scope,
        ScopeType,
        build_scope,
    )
    from sqlglot.schema import MappingSchema  # noqa: PLC0415

    return _SQLGlotRuntime(
        sqlglot=sqlglot_module,
        exp=exp,
        build_scope=build_scope,
        scope_cls=Scope,
        scope_type=ScopeType,
        qualify=qualify,
        mapping_schema_cls=MappingSchema,
        lineage=lineage,
        parse_error=ParseError,
        optimize_error=OptimizeError,
        sqlglot_error=SqlglotError,
        version=sqlglot_module.__version__,
    )


def iter_scope_selected_sources(
    scope: _SQLGlotNode, rt: _SQLGlotRuntime
) -> tuple[tuple[str, _SQLGlotNode], ...]:
    """Return selected sources for a scope without raising OptimizeError."""
    try:
        return tuple(
            (alias, source_obj)
            for alias, (_, source_obj) in scope.selected_sources.items()
        )
    except rt.optimize_error:
        pass
    try:
        return _fallback_scope_selected_sources(scope, rt)
    except rt.optimize_error:
        return ()


def find_scope_source(
    scope: _SQLGlotNode, alias: str, rt: _SQLGlotRuntime
) -> _SQLGlotNode | None:
    """Return the selected source bound to an alias, if any."""
    for name, source_obj in iter_scope_selected_sources(scope, rt):
        if name == alias:
            return source_obj
    return None


def _fallback_scope_selected_sources(
    scope: _SQLGlotNode, rt: _SQLGlotRuntime
) -> tuple[tuple[str, _SQLGlotNode], ...]:
    derived_ids = {
        id(derived) for derived in getattr(scope, 'derived_table_scopes', ())
    }
    udtf_ids = {id(udtf) for udtf in getattr(scope, 'udtf_scopes', ())}
    cte_refs = _unqualified_cte_reference_names(scope)
    sources = getattr(scope, 'sources', None) or {}
    selected: list[tuple[str, _SQLGlotNode]] = []
    for alias, source_obj in sources.items():
        is_table = isinstance(source_obj, rt.exp.Table)
        is_visible_scope = isinstance(
            source_obj, rt.scope_cls
        ) and _is_visible_scope_source(
            scope,
            source_obj,
            derived_ids=derived_ids,
            udtf_ids=udtf_ids,
            cte_refs=cte_refs,
        )
        if is_table or is_visible_scope:
            selected.append((alias, source_obj))
    return tuple(selected)


def _unqualified_cte_reference_names(scope: _SQLGlotNode) -> frozenset[str]:
    names: set[str] = set()
    for table in getattr(scope, 'tables', ()):
        if getattr(table, 'db', None) or getattr(table, 'catalog', None):
            continue
        name = getattr(table, 'name', '')
        if name:
            names.add(str(name))
    return frozenset(names)


def _is_visible_scope_source(
    scope: _SQLGlotNode,
    source_obj: _SQLGlotNode,
    *,
    derived_ids: set[int],
    udtf_ids: set[int],
    cte_refs: frozenset[str],
) -> bool:
    source_id = id(source_obj)
    if source_id in derived_ids or source_id in udtf_ids:
        return True
    cte_sources = getattr(scope, 'cte_sources', None) or {}
    for name in cte_refs:
        if cte_sources.get(name) is source_obj:
            return True
        if any(
            str(key).lower() == name.lower() and value is source_obj
            for key, value in cte_sources.items()
        ):
            return True
    return False


def normalize_dialect(dialect: str) -> AnalysisDialect:
    """Normalize a dialect name into a supported analysis dialect."""
    normalized = dialect.strip().lower()
    resolved = _DIALECT_ALIASES.get(normalized)
    if resolved is None:
        raise UnsupportedDialectError(
            f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
        )
    return resolved


def parse_single_query(
    sql: str, *, dialect: AnalysisDialect
) -> tuple[_SQLGlotNode, StatementKind, _SQLGlotRuntime]:
    """Parse SQL into a single supported SELECT or set-operation statement."""
    normalized = normalize_dialect(dialect)
    rt = load_sqlglot()
    statements = _parse_statements(sql, normalized, rt)
    if not statements:
        raise UnsupportedStatementError(
            'SQL contains no executable query statement',
            statement_type='empty',
        )
    if len(statements) > _SINGLE_STATEMENT:
        raise MultiStatementSQLError(
            f'Expected a single SQL statement, got {len(statements)}',
            statement_count=len(statements),
        )
    stmt = _unwrap_statement(statements[0], rt)
    return _classify_statement(stmt, rt)


def _is_empty_clause_arg(value: object) -> bool:
    if value is None or value is False:
        return True
    if isinstance(value, (list, tuple, dict, set, frozenset)):
        return len(value) == 0
    return False


def _is_synthetic_projection(stmt: _SQLGlotNode, rt: _SQLGlotRuntime) -> bool:
    expressions = stmt.expressions
    if len(expressions) != _SINGLE_STATEMENT:
        return False
    first = expressions[0]
    return (
        isinstance(first, rt.exp.Literal)
        and not first.is_string
        and str(first.this) == '1'
    )


def parse_predicate_expression(
    predicate_sql: str, *, dialect: AnalysisDialect
) -> tuple[_SQLGlotNode, _SQLGlotRuntime]:
    """Parse a standalone boolean predicate into an expression node.

    The predicate is parsed inside a synthetic single-statement SELECT so
    multi-statement, command and non-predicate input keep failing with the
    same errors as full statements.
    """
    normalized = normalize_dialect(dialect)
    if not predicate_sql or not predicate_sql.strip():
        raise SQLParseError('SQL predicate must be a non-empty string')
    wrapped = f'{_PREDICATE_WRAPPER}{predicate_sql}'
    stmt, _kind, rt = parse_single_query(wrapped, dialect=normalized)
    if not isinstance(stmt, rt.exp.Select):
        raise SQLParseError('SQL predicate must be a single boolean expression')
    where = stmt.args.get('where')
    if where is None or where.this is None:
        raise SQLParseError('SQL predicate must be a single boolean expression')
    if not _is_synthetic_projection(stmt, rt):
        raise SQLParseError('SQL predicate must be a single boolean expression')
    unexpected = sorted(
        key
        for key, value in stmt.args.items()
        if key not in {'expressions', 'where'} and not _is_empty_clause_arg(value)
    )
    if unexpected:
        clauses = ', '.join(unexpected)
        raise SQLParseError(
            f'SQL predicate must not contain trailing clauses: {clauses}'
        )
    return where.this, rt


def _parse_statements(
    sql: str, dialect: AnalysisDialect, rt: _SQLGlotRuntime
) -> list[_SQLGlotNode]:
    try:
        parsed = rt.sqlglot.parse(sql, read=dialect)
    except (rt.parse_error, rt.sqlglot_error) as exc:
        message = f'Failed to parse SQL: {exc}'
        if '{{' in sql or '{%' in sql:
            message += (
                ' Hint: the SQL appears to contain an unrendered Jinja '
                'template; render the template before analysis.'
            )
        raise SQLParseError(message) from None
    return [statement for statement in parsed if statement is not None]


def _unwrap_statement(stmt: _SQLGlotNode, rt: _SQLGlotRuntime) -> _SQLGlotNode:
    unwrapped = stmt
    while isinstance(unwrapped, rt.exp.Subquery) and unwrapped.this is not None:
        unwrapped = unwrapped.this
    return unwrapped


def _classify_statement(
    stmt: _SQLGlotNode, rt: _SQLGlotRuntime
) -> tuple[_SQLGlotNode, StatementKind, _SQLGlotRuntime]:
    exp = rt.exp
    if isinstance(stmt, exp.Command):
        raise UnsupportedStatementError(
            'Unsupported SQL statement type: command',
            statement_type='command',
        )
    if isinstance(stmt, exp.Select):
        if stmt.args.get('into') is not None:
            raise UnsupportedStatementError(
                'SELECT ... INTO is not supported for SQL analysis',
                statement_type='select_into',
            )
        return stmt, StatementKind.SELECT, rt
    if isinstance(stmt, exp.SetOperation):
        return stmt, StatementKind.SET_OPERATION, rt
    statement_type = getattr(stmt, 'key', '') or type(stmt).__name__.lower()
    raise UnsupportedStatementError(
        f'Unsupported SQL statement type: {statement_type}',
        statement_type=statement_type,
    )


def extract_parameters(
    expr: _SQLGlotNode,
    *,
    dialect: AnalysisDialect,
    rt: _SQLGlotRuntime,
) -> tuple[SQLParameter, ...]:
    """Extract SQL parameter placeholders from a parsed expression."""
    normalized = normalize_dialect(dialect)
    parameters: list[SQLParameter] = []
    for node in expr.find_all((rt.exp.Placeholder, rt.exp.Parameter)):
        raw = node.sql(dialect=normalized)
        style, name = _classify_parameter(node, raw, rt)
        parameters.append(SQLParameter(raw=raw, name=name, style=style))
    return tuple(parameters)


def _classify_parameter(
    node: _SQLGlotNode, raw: str, rt: _SQLGlotRuntime
) -> tuple[ParameterStyle, str | None]:
    if isinstance(node, rt.exp.Parameter):
        return _classify_parameter_node(raw, _parameter_node_name(node))
    return _classify_placeholder_node(node, raw, rt)


def _parameter_node_name(node: _SQLGlotNode) -> str | None:
    name = getattr(node, 'name', None)
    if name is None:
        return None
    return str(name)


def _classify_parameter_node(
    raw: str, fallback_name: str | None
) -> tuple[ParameterStyle, str | None]:
    if raw.startswith('$'):
        style, name = ParameterStyle.NUMERIC, raw[1:] or fallback_name
    elif raw.startswith('@'):
        style, name = ParameterStyle.AT_NAMED, raw[1:] or fallback_name
    elif raw.startswith(':'):
        style, name = ParameterStyle.NAMED, raw[1:] or fallback_name
    elif raw == '?':
        style, name = ParameterStyle.QMARK, None
    elif fallback_name:
        style, name = ParameterStyle.NAMED, fallback_name
    else:
        style, name = ParameterStyle.QMARK, None
    return style, name


def _is_original_named_placeholder(node: _SQLGlotNode) -> bool:
    return isinstance(node.args.get('this'), str)


def _classify_placeholder_node(
    node: _SQLGlotNode, raw: str, rt: _SQLGlotRuntime
) -> tuple[ParameterStyle, str | None]:
    if raw == '%s':
        return ParameterStyle.POSITIONAL_PERCENT, None
    if raw == '?':
        return ParameterStyle.QMARK, None
    return _classify_symbol_placeholder(node, raw, rt)


def _classify_symbol_placeholder(
    node: _SQLGlotNode, raw: str, rt: _SQLGlotRuntime
) -> tuple[ParameterStyle, str | None]:
    match = _PYFORMAT_RE.match(raw)
    if match is not None:
        style = (
            ParameterStyle.NAMED
            if _is_original_named_placeholder(node)
            else ParameterStyle.PYFORMAT
        )
        return style, match.group('name')
    if raw.startswith('@'):
        style = (
            ParameterStyle.NAMED
            if _is_original_named_placeholder(node)
            else ParameterStyle.AT_NAMED
        )
        return style, raw[1:]
    if raw.startswith(':'):
        return ParameterStyle.NAMED, raw[1:]
    if raw.startswith('$'):
        return ParameterStyle.NUMERIC, raw[1:]
    return _fallback_placeholder_style(node, rt)


def _fallback_placeholder_style(
    node: _SQLGlotNode, rt: _SQLGlotRuntime
) -> tuple[ParameterStyle, str | None]:
    this = node.args.get('this')
    if isinstance(this, str) and this:
        return ParameterStyle.NAMED, this
    if isinstance(this, rt.exp.Identifier):
        return ParameterStyle.NAMED, this.name
    return ParameterStyle.QMARK, None


def table_identifier_from_exp(
    table_expr: _SQLGlotNode, *, dialect: AnalysisDialect
) -> TableIdentifier:
    """Build a TableIdentifier from a SQLGlot table expression."""
    _ = normalize_dialect(dialect)
    catalog = table_expr.catalog or None
    schema = table_expr.db or None
    name = table_expr.name
    if not name:
        raise SQLParseError('Table expression is missing a table name')
    if catalog is not None and schema is None:
        raise SQLParseError(
            f'Table identifier {catalog}.{name} has a catalog but no schema'
        )
    return TableIdentifier(
        name=name,
        schema=schema,
        catalog=catalog,
        quoted_name=bool(getattr(table_expr.this, 'quoted', False)),
        quoted_schema=bool(getattr(table_expr.args.get('db'), 'quoted', False)),
        quoted_catalog=bool(getattr(table_expr.args.get('catalog'), 'quoted', False)),
    )


def build_mapping_schema(
    catalog: NormalizedSchemaCatalog,
    *,
    dialect: AnalysisDialect,
    rt: _SQLGlotRuntime,
) -> _SQLGlotNode:
    """Build a SQLGlot MappingSchema from a normalized schema catalog."""
    normalized = normalize_dialect(dialect)
    if catalog:
        return rt.mapping_schema_cls(
            catalog.to_sqlglot_mapping_dict(normalized),
            dialect=normalized,
        )
    return rt.mapping_schema_cls(dialect=normalized)


def identifier_needs_quoting(
    name: str,
    *,
    dialect: AnalysisDialect,
    quoted: bool = False,
) -> bool:
    """Return whether an identifier part must be quoted in the dialect."""
    normalized = normalize_dialect(dialect)
    if quoted or not name or name.lower() in _RESERVED_KEYWORDS:
        return True
    if normalized == 'postgres':
        return _POSTGRES_SAFE_RE.match(name) is None
    return _BIGQUERY_SAFE_RE.match(name) is None
