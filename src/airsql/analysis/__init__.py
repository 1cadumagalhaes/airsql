"""Static SQL analysis for AirSQL queries.

This package parses a single SELECT or set-operation query with a supported
dialect (``postgres`` or ``bigquery``), binds physical table sources, extracts
output columns and column lineage, and rewrites physical table references.

SQLGlot is imported lazily only when an analysis function is called, so
importing :mod:`airsql.analysis` does not require the optional ``analysis``
extra.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from airsql.analysis._adapter import (
    extract_parameters,
    normalize_dialect,
    parse_single_query,
)
from airsql.analysis._binder import bind_and_analyze_scopes
from airsql.analysis._lineage import extract_output_and_lineage
from airsql.analysis._rewriter import rewrite_sql_tables
from airsql.analysis._schema import (
    NormalizedSchemaCatalog,
    NormalizedTableSchema,
    SchemaCatalogLookupResult,
)
from airsql.analysis._staging_lineage import (
    LogicalColumnLineageEdge,
    LogicalDatasetRef,
    StagedColumnLineageResult,
    StagingSourceMapping,
    StagingTraceStep,
    TracedOutputColumn,
    is_transient_staging_table,
    trace_plan_column_lineage,
    trace_staged_column_lineage,
)
from airsql.analysis.types import (
    SUPPORTED_DIALECTS,
    AmbiguousColumnError,
    AnalysisDiagnostic,
    AnalysisDialect,
    BoundSource,
    ColumnLineageEdge,
    ColumnReference,
    CTEDefinition,
    DiagnosticCode,
    DiagnosticSeverity,
    MultiStatementSQLError,
    OutputColumn,
    ParameterStyle,
    RewriteResult,
    SchemaCatalogInput,
    ScopeKind,
    SQLAnalysisError,
    SQLAnalysisResult,
    SQLParameter,
    SQLParseError,
    StatementKind,
    TableColumnsInput,
    TableIdentifier,
    TableRewrite,
    UnresolvedColumnError,
    UnresolvedStarError,
    UnsupportedDialectError,
    UnsupportedStatementError,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from airsql.async_metadata import (
        BackendResolver,
        BoundedAsyncConfig,
        TableSchemaFetcher,
    )
    from airsql.table import Table


@dataclass(frozen=True, slots=True)
class _AnalysisParts:
    """Parsed query, bound scopes, and shared analysis metadata."""

    dialect: AnalysisDialect
    statement_kind: StatementKind
    expr: Any
    rt: Any
    binding: Any
    schema_catalog: NormalizedSchemaCatalog
    parameters: tuple[SQLParameter, ...]


def _parse_and_bind(
    sql: str,
    *,
    dialect: str,
    schema: SchemaCatalogInput | None,
    default_catalog: str | None,
    default_schema: str | None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None,
    strict_columns: bool = False,
    strict_stars: bool = False,
) -> _AnalysisParts:
    """Parse SQL and bind its scopes for a public analysis entry point."""
    normalized = normalize_dialect(dialect)
    expr, statement_kind, rt = parse_single_query(sql, dialect=normalized)
    schema_catalog = NormalizedSchemaCatalog.from_input(
        schema,
        dialect=normalized,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )
    parameters = extract_parameters(expr, dialect=normalized, rt=rt)
    binding = bind_and_analyze_scopes(
        expr,
        dialect=normalized,
        schema_catalog=schema_catalog,
        default_catalog=default_catalog,
        default_schema=default_schema,
        table_bindings=table_bindings,
        strict_columns=strict_columns,
        strict_stars=strict_stars,
        rt=rt,
    )
    return _AnalysisParts(
        dialect=normalized,
        statement_kind=statement_kind,
        expr=expr,
        rt=rt,
        binding=binding,
        schema_catalog=schema_catalog,
        parameters=parameters,
    )


def bind_sql_sources(
    sql: str,
    *,
    dialect: str,
    schema: SchemaCatalogInput | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None = None,
) -> tuple[BoundSource, ...]:
    """Bind physical table sources referenced by a SQL query.

    Args:
        sql: SQL query text to analyze. Must contain exactly one SELECT or
            set-operation statement.
        dialect: SQL dialect name, such as ``'postgres'`` or ``'bigquery'``.
        schema: Optional schema catalog describing table columns.
        default_catalog: Catalog used to resolve unqualified table names.
        default_schema: Schema used to resolve unqualified table names.
        table_bindings: Optional mapping or sequence of :class:`~airsql.table.Table`
            objects used to bind physical sources.

    Returns:
        A tuple of :class:`~airsql.analysis.types.BoundSource` records in
        traversal order, covering physical tables only.

    Raises:
        UnsupportedDialectError: If ``dialect`` is not supported.
        MultiStatementSQLError: If ``sql`` contains multiple statements.
        UnsupportedStatementError: If ``sql`` is not a SELECT or set operation.
        SQLParseError: If ``sql`` cannot be parsed or scoped.
    """
    parts = _parse_and_bind(
        sql,
        dialect=dialect,
        schema=schema,
        default_catalog=default_catalog,
        default_schema=default_schema,
        table_bindings=table_bindings,
    )
    return parts.binding.sources


def extract_column_lineage(
    sql: str,
    *,
    dialect: str,
    schema: SchemaCatalogInput | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None = None,
) -> tuple[ColumnLineageEdge, ...]:
    """Extract column lineage edges for a SQL query's output columns.

    Args:
        sql: SQL query text to analyze. Must contain exactly one SELECT or
            set-operation statement.
        dialect: SQL dialect name, such as ``'postgres'`` or ``'bigquery'``.
        schema: Optional schema catalog describing table columns.
        default_catalog: Catalog used to resolve unqualified table names.
        default_schema: Schema used to resolve unqualified table names.
        table_bindings: Optional mapping or sequence of :class:`~airsql.table.Table`
            objects used to bind physical sources.

    Returns:
        A tuple of :class:`~airsql.analysis.types.ColumnLineageEdge` records
        from output columns to physical source columns. Unresolvable lineage
        is omitted rather than fabricated.

    Raises:
        UnsupportedDialectError: If ``dialect`` is not supported.
        MultiStatementSQLError: If ``sql`` contains multiple statements.
        UnsupportedStatementError: If ``sql`` is not a SELECT or set operation.
        SQLParseError: If ``sql`` cannot be parsed or scoped.
    """
    parts = _parse_and_bind(
        sql,
        dialect=dialect,
        schema=schema,
        default_catalog=default_catalog,
        default_schema=default_schema,
        table_bindings=table_bindings,
    )
    _, edges = extract_output_and_lineage(
        parts.expr,
        dialect=parts.dialect,
        binding=parts.binding,
        schema_catalog=parts.schema_catalog,
        default_catalog=default_catalog,
        default_schema=default_schema,
        rt=parts.rt,
    )
    return edges


def analyze_sql(
    sql: str,
    *,
    dialect: str,
    schema: SchemaCatalogInput | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None = None,
    strict_columns: bool = False,
    strict_stars: bool = False,
) -> SQLAnalysisResult:
    """Analyze a single SQL query and return sources, columns, and lineage.

    Args:
        sql: SQL query text to analyze. Must contain exactly one SELECT or
            set-operation statement.
        dialect: SQL dialect name, such as ``'postgres'`` or ``'bigquery'``.
        schema: Optional schema catalog describing table columns.
        default_catalog: Catalog used to resolve unqualified table names.
        default_schema: Schema used to resolve unqualified table names.
        table_bindings: Optional mapping or sequence of :class:`~airsql.table.Table`
            objects used to bind physical sources.
        strict_columns: When True, unresolved or ambiguous column references
            raise instead of emitting diagnostics.
        strict_stars: When True, unresolved star expansions raise instead of
            emitting diagnostics.

    Returns:
        A :class:`~airsql.analysis.types.SQLAnalysisResult` containing bound
        sources, CTE metadata, output columns, lineage edges, parameters,
        diagnostics, and the SQLGlot version used.

    Raises:
        UnsupportedDialectError: If ``dialect`` is not supported.
        MultiStatementSQLError: If ``sql`` contains multiple statements.
        UnsupportedStatementError: If ``sql`` is not a SELECT or set operation.
        SQLParseError: If ``sql`` cannot be parsed or scoped.
        UnresolvedStarError: If ``strict_stars`` is True and a star cannot be
            expanded.
        AmbiguousColumnError: If ``strict_columns`` is True and a column
            matches multiple sources.
        UnresolvedColumnError: If ``strict_columns`` is True and a column
            cannot be resolved.
    """
    parts = _parse_and_bind(
        sql,
        dialect=dialect,
        schema=schema,
        default_catalog=default_catalog,
        default_schema=default_schema,
        table_bindings=table_bindings,
        strict_columns=strict_columns,
        strict_stars=strict_stars,
    )
    output_columns, lineage_edges = extract_output_and_lineage(
        parts.expr,
        dialect=parts.dialect,
        binding=parts.binding,
        schema_catalog=parts.schema_catalog,
        default_catalog=default_catalog,
        default_schema=default_schema,
        rt=parts.rt,
    )
    return SQLAnalysisResult(
        dialect=parts.dialect,
        statement_kind=parts.statement_kind,
        original_sql=sql,
        qualified_sql=parts.binding.qualified_sql,
        sources=parts.binding.sources,
        unique_sources=parts.binding.unique_sources,
        ctes=parts.binding.ctes,
        output_columns=output_columns,
        lineage_edges=lineage_edges,
        parameters=parts.parameters,
        diagnostics=parts.binding.diagnostics,
        has_unresolved_stars=parts.binding.has_unresolved_stars,
        has_ambiguous_columns=parts.binding.has_ambiguous_columns,
        sqlglot_version=parts.rt.version,
    )


async def resolve_schema_catalog_async(
    tables: Sequence[Table],
    *,
    dialect: AnalysisDialect,
    fetcher: TableSchemaFetcher | None = None,
    backend_resolver: BackendResolver | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    config: BoundedAsyncConfig | None = None,
) -> SchemaCatalogLookupResult:
    """Resolve a normalized schema catalog concurrently from table references."""
    return await NormalizedSchemaCatalog.from_tables_async(
        tables,
        dialect=dialect,
        fetcher=fetcher,
        backend_resolver=backend_resolver,
        default_catalog=default_catalog,
        default_schema=default_schema,
        config=config,
    )


def resolve_schema_catalog(
    tables: Sequence[Table],
    *,
    dialect: AnalysisDialect,
    fetcher: TableSchemaFetcher | None = None,
    backend_resolver: BackendResolver | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    config: BoundedAsyncConfig | None = None,
) -> SchemaCatalogLookupResult:
    """Resolve a normalized schema catalog synchronously from table references."""
    return NormalizedSchemaCatalog.from_tables(
        tables,
        dialect=dialect,
        fetcher=fetcher,
        backend_resolver=backend_resolver,
        default_catalog=default_catalog,
        default_schema=default_schema,
        config=config,
    )


__all__ = [
    'SUPPORTED_DIALECTS',
    'AmbiguousColumnError',
    'AnalysisDiagnostic',
    'AnalysisDialect',
    'BoundSource',
    'CTEDefinition',
    'ColumnLineageEdge',
    'ColumnReference',
    'DiagnosticCode',
    'DiagnosticSeverity',
    'LogicalColumnLineageEdge',
    'LogicalDatasetRef',
    'MultiStatementSQLError',
    'NormalizedSchemaCatalog',
    'NormalizedTableSchema',
    'OutputColumn',
    'ParameterStyle',
    'RewriteResult',
    'SQLAnalysisError',
    'SQLAnalysisResult',
    'SQLParameter',
    'SQLParseError',
    'SchemaCatalogInput',
    'SchemaCatalogLookupResult',
    'ScopeKind',
    'StagedColumnLineageResult',
    'StagingSourceMapping',
    'StagingTraceStep',
    'StatementKind',
    'TableColumnsInput',
    'TableIdentifier',
    'TableRewrite',
    'TracedOutputColumn',
    'UnresolvedColumnError',
    'UnresolvedStarError',
    'UnsupportedDialectError',
    'UnsupportedStatementError',
    'analyze_sql',
    'bind_sql_sources',
    'extract_column_lineage',
    'is_transient_staging_table',
    'resolve_schema_catalog',
    'resolve_schema_catalog_async',
    'rewrite_sql_tables',
    'trace_plan_column_lineage',
    'trace_staged_column_lineage',
]
