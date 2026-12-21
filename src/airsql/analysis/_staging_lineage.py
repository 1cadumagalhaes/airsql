"""Staging-aware column-level lineage tracing for AirSQL.

Traces column lineage from an execution query back through transient
cross-engine staging tables (``_airsql_xjoin_*`` / ``_airsql_xstg_*``) to
logical upstream datasets and columns.

All SQLGlot and secret-redaction imports are deferred until tracing or
serialization runs, so importing this module never loads ``sqlglot``,
``openlineage``, or ``airsql.planner``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any, Literal
from urllib.parse import urlsplit

from airsql._lineage import is_transient_staging_uri
from airsql.analysis._schema import NormalizedSchemaCatalog
from airsql.analysis.types import (
    AnalysisDiagnostic,
    AnalysisDialect,
    ColumnLineageEdge,
    ColumnReference,
    CTEDefinition,
    DiagnosticCode,
    DiagnosticSeverity,
    MultiStatementSQLError,
    OutputColumn,
    SchemaCatalogInput,
    SQLAnalysisError,
    SQLAnalysisResult,
    SQLParseError,
    TableIdentifier,
    UnsupportedDialectError,
    UnsupportedStatementError,
)
from airsql.table import Table, build_asset_uri

_TRANSIENT_STAGING_MARKERS: tuple[str, ...] = ('_airsql_xjoin_', '_airsql_xstg_')
_MAX_STAGING_DEPTH = 8
_SYNTHETIC_ROW_COLUMN = '__airsql_row'
_STAGED_MOVE_PLACEMENT = 'staged_move'
_MAX_PARTS = 3
_TWO_PARTS = 2
_DIALECT_ALIASES: dict[str, AnalysisDialect] = {
    'postgres': 'postgres',
    'postgresql': 'postgres',
    'bigquery': 'bigquery',
}
_FALLBACK_MESSAGES: dict[str, str] = {
    'missing_sql': 'SQL text is missing or blank; returning dataset-level lineage only.',
    'missing_analysis_extra': (
        'Optional analysis dependency (sqlglot) is not installed; '
        'returning dataset-level lineage only.'
    ),
    'unsupported_dialect': (
        'SQL dialect is not supported for column lineage; '
        'returning dataset-level lineage only.'
    ),
    'sql_parse_error': (
        'SQL could not be parsed for column lineage; '
        'returning dataset-level lineage only.'
    ),
    'multi_statement_sql': (
        'Multiple SQL statements cannot be traced for column lineage; '
        'returning dataset-level lineage only.'
    ),
    'unsupported_statement': (
        'SQL statement type is not supported for column lineage; '
        'returning dataset-level lineage only.'
    ),
    'sql_analysis_error': (
        'SQL analysis failed for column lineage; returning dataset-level lineage only.'
    ),
}

type _NormalizedTableKey = tuple[str | None, str | None, str]
type _TransformationKind = Literal['direct', 'computed', 'unknown']
type _LineageStatus = Literal['complete', 'partial', 'unknown']
type _LineageLevel = Literal['column', 'partial_column', 'dataset_only']
type _PlanMode = Literal['native', 'staged', 'mixed', 'unknown']
type _MappingMode = Literal['staged', 'federated', 'native']
type _StepMode = Literal['staged', 'federated', 'native', 'unmapped_transient']


def _sanitize_str(value: str) -> str:
    """Redact secret-like patterns from a string without eager planner import."""
    from airsql.planner.capabilities import redact_secrets  # noqa: PLC0415

    return redact_secrets(value)


def _sanitize_opt_str(value: str | None) -> str | None:
    """Redact secret-like patterns from an optional string."""
    if value is None:
        return None
    return _sanitize_str(value)


def _sanitize_table_id_dict(identifier: TableIdentifier) -> dict[str, Any]:
    """Serialize a TableIdentifier with secret redaction applied."""
    return {
        'name': _sanitize_str(identifier.name),
        'schema': _sanitize_opt_str(identifier.schema),
        'catalog': _sanitize_opt_str(identifier.catalog),
        'quoted_name': identifier.quoted_name,
        'quoted_schema': identifier.quoted_schema,
        'quoted_catalog': identifier.quoted_catalog,
    }


def _sanitize_column_ref_dict(ref: ColumnReference) -> dict[str, Any]:
    """Serialize a ColumnReference with secret redaction applied."""
    return {
        'source': _sanitize_table_id_dict(ref.source),
        'column': _sanitize_str(ref.column),
        'source_alias': _sanitize_opt_str(ref.source_alias),
        'binding_name': _sanitize_opt_str(ref.binding_name),
    }


def _sanitize_cte_dict(cte: CTEDefinition) -> dict[str, Any]:
    """Serialize a CTEDefinition with secret redaction applied."""
    return {
        'name': _sanitize_str(cte.name),
        'scope_path': [_sanitize_str(part) for part in cte.scope_path],
        'recursive': cte.recursive,
        'shadows_physical_source': cte.shadows_physical_source,
        'referenced_sources': [_sanitize_str(src) for src in cte.referenced_sources],
    }


def _sanitize_diagnostic_dict(diag: AnalysisDiagnostic) -> dict[str, Any]:
    """Serialize an AnalysisDiagnostic with secret redaction applied."""
    return {
        'code': diag.code.value,
        'severity': diag.severity.value,
        'message': _sanitize_str(diag.message),
        'scope_path': [_sanitize_str(part) for part in diag.scope_path],
        'column': _sanitize_opt_str(diag.column),
        'source': _sanitize_opt_str(diag.source),
    }


def _sanitize_table_ref_dict(
    ref: Table | TableIdentifier | str,
) -> dict[str, Any] | str:
    """Serialize a table reference without exposing credentials or SQL."""
    if isinstance(ref, TableIdentifier):
        return _sanitize_table_id_dict(ref)
    if isinstance(ref, Table):
        return {
            'conn_id': _sanitize_opt_str(ref.conn_id),
            'table_name': _sanitize_str(ref.table_name),
            'project': _sanitize_opt_str(ref.project),
            'db_type': _sanitize_opt_str(ref.db_type),
            'asset_uri': _sanitize_str(ref.get_asset_uri()),
        }
    return _sanitize_str(ref)


def _has_transient_marker(text: str) -> bool:
    """Return True when ``text`` contains a transient staging marker."""
    return any(
        marker in text for marker in _TRANSIENT_STAGING_MARKERS
    ) or is_transient_staging_uri(text)


def is_transient_staging_table(table: str | TableIdentifier | Table) -> bool:
    """Return True when ``table`` refers to an internal transient staging table."""
    if isinstance(table, Table):
        return _has_transient_marker(table.table_name) or _has_transient_marker(
            table.get_asset_uri()
        )
    if isinstance(table, TableIdentifier):
        return _has_transient_marker(table.name) or _has_transient_marker(
            table.qualified_name
        )
    return _has_transient_marker(table)


@dataclass(frozen=True, slots=True, kw_only=True)
class StagingSourceMapping:
    """Mapping from a transient staging table back to its logical source."""

    staging_table: Table | TableIdentifier | str
    source_table: Table | TableIdentifier | str
    binding_name: str | None = None
    source_dialect: AnalysisDialect | None = None
    extract_sql: str | None = None
    projected_columns: tuple[str, ...] = ()
    column_mapping: Mapping[str, str] | None = None
    mode: _MappingMode = 'staged'

    def __post_init__(self) -> None:
        object.__setattr__(self, 'projected_columns', tuple(self.projected_columns))
        if self.column_mapping is not None:
            object.__setattr__(
                self,
                'column_mapping',
                MappingProxyType(dict(self.column_mapping)),
            )

    @classmethod
    def from_staged_spec(cls, spec: Any) -> StagingSourceMapping:  # noqa: ANN401
        """Build a mapping by duck-typing a ``StagedSourceSpec`` object."""
        raw_cols = getattr(spec, 'projected_columns', ()) or ()
        return cls(
            staging_table=spec.staging_table,
            source_table=spec.source_table,
            binding_name=getattr(spec, 'binding_name', None),
            source_dialect=getattr(spec, 'source_dialect', None),
            extract_sql=getattr(spec, 'extract_sql', None),
            projected_columns=tuple(raw_cols),
            mode='staged',
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a secret-redacted dict without ``extract_sql`` or raw SQL."""
        col_map = (
            {_sanitize_str(k): _sanitize_str(v) for k, v in self.column_mapping.items()}
            if self.column_mapping is not None
            else None
        )
        return {
            'staging_table': _sanitize_table_ref_dict(self.staging_table),
            'source_table': _sanitize_table_ref_dict(self.source_table),
            'binding_name': _sanitize_opt_str(self.binding_name),
            'source_dialect': _sanitize_opt_str(self.source_dialect),
            'projected_columns': [_sanitize_str(col) for col in self.projected_columns],
            'column_mapping': col_map,
            'mode': self.mode,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class LogicalDatasetRef:
    """Logical non-transient dataset referenced as a source or destination."""

    identifier: TableIdentifier
    conn_id: str | None = None
    asset_uri: str | None = None
    binding_name: str | None = None
    engine: str | None = None
    staged: bool = False
    via_staging_tables: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'via_staging_tables', tuple(self.via_staging_tables))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'identifier': _sanitize_table_id_dict(self.identifier),
            'conn_id': _sanitize_opt_str(self.conn_id),
            'asset_uri': _sanitize_opt_str(self.asset_uri),
            'binding_name': _sanitize_opt_str(self.binding_name),
            'engine': _sanitize_opt_str(self.engine),
            'staged': self.staged,
            'via_staging_tables': [
                _sanitize_str(tbl) for tbl in self.via_staging_tables
            ],
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class LogicalColumnLineageEdge:
    """Lineage edge resolved to a logical non-transient source column."""

    output_column: str
    source: TableIdentifier
    source_column: str
    source_uri: str | None = None
    source_conn_id: str | None = None
    source_alias: str | None = None
    binding_name: str | None = None
    transformation: _TransformationKind = 'direct'
    via_ctes: tuple[str, ...] = ()
    via_staging_tables: tuple[str, ...] = ()
    staged: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, 'via_ctes', tuple(self.via_ctes))
        object.__setattr__(self, 'via_staging_tables', tuple(self.via_staging_tables))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'output_column': _sanitize_str(self.output_column),
            'source': _sanitize_table_id_dict(self.source),
            'source_column': _sanitize_str(self.source_column),
            'source_alias': _sanitize_opt_str(self.source_alias),
            'binding_name': _sanitize_opt_str(self.binding_name),
            'transformation': self.transformation,
            'via_ctes': [_sanitize_str(cte) for cte in self.via_ctes],
            'source_uri': _sanitize_opt_str(self.source_uri),
            'source_conn_id': _sanitize_opt_str(self.source_conn_id),
            'via_staging_tables': [
                _sanitize_str(tbl) for tbl in self.via_staging_tables
            ],
            'staged': self.staged,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class TracedOutputColumn:
    """Output column metadata without raw ``expression_sql`` disclosure."""

    name: str
    ordinal: int
    is_star: bool = False
    is_computed: bool = False
    lineage_complete: bool = True
    lineage_status: _LineageStatus = 'complete'
    source_columns: tuple[ColumnReference, ...] = ()
    via_staging_tables: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'source_columns', tuple(self.source_columns))
        object.__setattr__(self, 'via_staging_tables', tuple(self.via_staging_tables))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'name': _sanitize_str(self.name),
            'ordinal': self.ordinal,
            'is_star': self.is_star,
            'is_computed': self.is_computed,
            'lineage_complete': self.lineage_complete,
            'lineage_status': self.lineage_status,
            'source_columns': [
                _sanitize_column_ref_dict(ref) for ref in self.source_columns
            ],
            'via_staging_tables': [
                _sanitize_str(tbl) for tbl in self.via_staging_tables
            ],
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class StagingTraceStep:
    """Audit step recording how a staging table was resolved."""

    staging_table: str
    logical_source: str | None = None
    logical_source_uri: str | None = None
    binding_name: str | None = None
    resolved: bool = True
    mode: _StepMode = 'staged'

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'staging_table': _sanitize_str(self.staging_table),
            'logical_source': _sanitize_opt_str(self.logical_source),
            'logical_source_uri': _sanitize_opt_str(self.logical_source_uri),
            'binding_name': _sanitize_opt_str(self.binding_name),
            'resolved': self.resolved,
            'mode': self.mode,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class StagedColumnLineageResult:
    """Result of tracing column-level lineage through staging artifacts."""

    dialect: str
    lineage_level: _LineageLevel
    lineage_status: _LineageStatus
    plan_mode: _PlanMode
    logical_sources: tuple[LogicalDatasetRef, ...]
    destination: LogicalDatasetRef | None = None
    ctes: tuple[CTEDefinition, ...] = ()
    output_columns: tuple[TracedOutputColumn, ...] = ()
    edges: tuple[LogicalColumnLineageEdge, ...] = ()
    staging_steps: tuple[StagingTraceStep, ...] = ()
    diagnostics: tuple[AnalysisDiagnostic, ...] = ()
    fallback_reason: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'logical_sources', tuple(self.logical_sources))
        object.__setattr__(self, 'ctes', tuple(self.ctes))
        object.__setattr__(self, 'output_columns', tuple(self.output_columns))
        object.__setattr__(self, 'edges', tuple(self.edges))
        object.__setattr__(self, 'staging_steps', tuple(self.staging_steps))
        object.__setattr__(self, 'diagnostics', tuple(self.diagnostics))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'dialect': _sanitize_str(self.dialect),
            'lineage_level': self.lineage_level,
            'lineage_status': self.lineage_status,
            'plan_mode': self.plan_mode,
            'logical_sources': [src.to_dict() for src in self.logical_sources],
            'destination': (
                self.destination.to_dict() if self.destination is not None else None
            ),
            'ctes': [_sanitize_cte_dict(cte) for cte in self.ctes],
            'output_columns': [col.to_dict() for col in self.output_columns],
            'edges': [edge.to_dict() for edge in self.edges],
            'staging_steps': [step.to_dict() for step in self.staging_steps],
            'diagnostics': [
                _sanitize_diagnostic_dict(diag) for diag in self.diagnostics
            ],
            'fallback_reason': _sanitize_opt_str(self.fallback_reason),
        }


# ---------------------------------------------------------------------------
# Internal helpers and context structures
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class _BindingEntry:
    """Normalized table binding entry."""

    binding_name: str | None
    table: Table
    identifier: TableIdentifier
    asset_uri: str
    conn_id: str
    engine: str | None
    staged: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class _ExtractAnalysis:
    """Cached analysis of a staging mapping's ``extract_sql``."""

    result: SQLAnalysisResult | None
    dialect: AnalysisDialect
    is_passthrough_star: bool
    error_reason: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class _NormalizedInputs:
    """Normalized request state collected before touching SQLGlot."""

    sql: str | None
    dialect_raw: str
    dialect: AnalysisDialect | None
    default_catalog: str | None
    default_schema: str | None
    schema: SchemaCatalogInput | None
    mappings: tuple[StagingSourceMapping, ...]
    bindings: tuple[_BindingEntry, ...]
    plan: Any
    execution_result: Any
    destination: LogicalDatasetRef | None
    staged_bindings: frozenset[str]
    staged_table_keys: frozenset[_NormalizedTableKey]
    baseline_sources: tuple[LogicalDatasetRef, ...]
    strict: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class _ResolutionContext:
    """Shared lookup tables for recursive edge tracing."""

    dialect: AnalysisDialect
    default_catalog: str | None
    default_schema: str | None
    mapping_lookup: Mapping[_NormalizedTableKey, StagingSourceMapping]
    mapping_by_schema_name: Mapping[tuple[str, str], StagingSourceMapping | None]
    mapping_by_name: Mapping[str, StagingSourceMapping | None]
    bindings_by_name: Mapping[str, _BindingEntry]
    bindings_by_alias: Mapping[_NormalizedTableKey, _BindingEntry]
    bindings_by_physical: Mapping[_NormalizedTableKey, _BindingEntry]
    staged_bindings: frozenset[str]
    staged_table_keys: frozenset[_NormalizedTableKey]
    expanded_schema: Mapping[
        _NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]
    ]
    extract_cache: dict[int, _ExtractAnalysis]


@dataclass(slots=True)
class _TraceCollector:
    """Mutable accumulator for resolved steps, diagnostics, and edges."""

    edges: list[LogicalColumnLineageEdge]
    steps: list[StagingTraceStep]
    diagnostics: list[AnalysisDiagnostic]
    visited_staging_tables: list[str]
    incomplete: bool = False
    has_computed: bool = False
    has_unmapped_transient: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class _HopState:
    """Per-recursion path state for staging resolution."""

    via_ctes: tuple[str, ...]
    via_staging_tables: tuple[str, ...]
    staged: bool
    transformation: _TransformationKind
    source_alias: str | None
    binding_name: str | None
    visited: frozenset[tuple[str, str]]
    depth: int
    from_extract: bool = False


def _normalize_dialect_pure(dialect: str) -> AnalysisDialect:
    """Normalize a dialect name without importing SQLGlot."""
    resolved = _DIALECT_ALIASES.get(dialect.strip().lower())
    if resolved is None:
        raise UnsupportedDialectError(
            f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
        )
    return resolved


def _safe_parse_identifier(
    raw: str, *, dialect: AnalysisDialect
) -> TableIdentifier | None:
    """Parse a table identifier or return None on syntax failure."""
    try:
        return TableIdentifier.parse(raw, dialect=dialect)
    except (ValueError, UnsupportedDialectError):
        return None


def _dialect_hint_for_table(table: Table, fallback: AnalysisDialect) -> AnalysisDialect:
    """Pick the dialect belonging to a ``Table`` instance."""
    if table.db_type in _DIALECT_ALIASES:
        return _DIALECT_ALIASES[table.db_type]
    if table.project:
        return 'bigquery'
    return fallback


def _to_identifier(
    ref: Table | TableIdentifier | str,
    *,
    dialect: AnalysisDialect,
) -> TableIdentifier | None:
    """Convert a table reference to a ``TableIdentifier``."""
    if isinstance(ref, TableIdentifier):
        return ref
    if isinstance(ref, Table):
        return TableIdentifier.from_table(
            ref, dialect=_dialect_hint_for_table(ref, dialect)
        )
    return _safe_parse_identifier(ref, dialect=dialect)


def _table_engine(table: Table) -> str | None:
    """Extract an engine label from a ``Table`` instance."""
    if table.db_type:
        return table.db_type
    if table.project:
        return 'bigquery'
    return None


def _ref_asset_uri(ref: Table | TableIdentifier | str) -> str | None:
    """Return a canonical asset URI when ``ref`` is a ``Table``."""
    if isinstance(ref, Table):
        return ref.get_asset_uri()
    return None


def _ref_conn_id(ref: Table | TableIdentifier | str) -> str | None:
    """Return the connection ID when ``ref`` is a ``Table``."""
    if isinstance(ref, Table):
        return ref.conn_id
    return None


def _enum_or_str(value: object) -> str | None:
    """Unwrap an enum or string attribute to its plain string value."""
    if value is None:
        return None
    raw = getattr(value, 'value', value)
    return str(raw) if raw is not None else None


def _dedup_tuple(items: Sequence[str]) -> tuple[str, ...]:
    """Deduplicate string items while preserving first-seen order."""
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return tuple(out)


def _combine_transformations(
    outer: _TransformationKind, inner: _TransformationKind
) -> _TransformationKind:
    """Combine transformation kinds across a staging hop."""
    if outer == 'unknown' or inner == 'unknown':
        return 'unknown'
    if outer == 'direct' and inner == 'direct':
        return 'direct'
    return 'computed'


def _partial_warning(
    message: str,
    *,
    column: str | None = None,
    source: str | None = None,
    severity: DiagnosticSeverity = DiagnosticSeverity.WARNING,
) -> AnalysisDiagnostic:
    """Create a generic, non-SQL-disclosing ``PARTIAL_LINEAGE`` diagnostic."""
    return AnalysisDiagnostic(
        code=DiagnosticCode.PARTIAL_LINEAGE,
        severity=severity,
        message=message,
        column=column,
        source=source,
    )


def _fallback_reason_for_error(exc: BaseException) -> str:
    """Map an analysis exception to a short fallback code without raw SQL."""
    if isinstance(exc, UnsupportedDialectError):
        return 'unsupported_dialect'
    if isinstance(exc, MultiStatementSQLError):
        return 'multi_statement_sql'
    if isinstance(exc, UnsupportedStatementError):
        return 'unsupported_statement'
    if isinstance(exc, SQLParseError):
        return 'sql_parse_error'
    if isinstance(exc, SQLAnalysisError):
        return exc.code or 'sql_analysis_error'
    return 'missing_analysis_extra'


def _extract_plan_and_mappings(
    sql: str | None,
    *,
    plan: Any,  # noqa: ANN401
    execution_result: Any,  # noqa: ANN401
    staging_mappings: Sequence[StagingSourceMapping | Any] | None,
) -> tuple[str | None, Any, tuple[StagingSourceMapping, ...]]:
    """Resolve effective SQL, plan, and staging mappings from caller inputs."""
    effective_plan = plan
    effective_sql = sql
    collected: list[StagingSourceMapping] = []
    if execution_result is not None:
        if effective_plan is None:
            effective_plan = getattr(execution_result, 'plan', None)
        if effective_sql is None:
            effective_sql = getattr(execution_result, 'execution_sql', None)
        collected.extend(
            _coerce_mapping(spec)
            for spec in getattr(execution_result, 'staged_sources', ()) or ()
        )
    if effective_sql is None and effective_plan is not None:
        effective_sql = getattr(effective_plan, 'executable_sql', None) or getattr(
            effective_plan, 'original_sql', None
        )
    collected.extend(_coerce_mapping(item) for item in staging_mappings or ())
    return effective_sql, effective_plan, tuple(collected)


def _coerce_mapping(item: StagingSourceMapping | Any) -> StagingSourceMapping:  # noqa: ANN401
    """Coerce a ``StagingSourceMapping`` or duck-typed ``StagedSourceSpec``."""
    if isinstance(item, StagingSourceMapping):
        return item
    return StagingSourceMapping.from_staged_spec(item)


def _collect_plan_staged_info(
    plan: Any,  # noqa: ANN401
    *,
    dialect: AnalysisDialect,
) -> tuple[frozenset[str], frozenset[_NormalizedTableKey]]:
    """Identify bindings and physical tables marked ``staged_move`` in a plan."""
    staged_bindings: set[str] = set()
    staged_keys: set[_NormalizedTableKey] = set()
    if plan is None:
        return frozenset(), frozenset()
    for sb in getattr(plan, 'source_bindings', ()) or ():
        if _enum_or_str(getattr(sb, 'placement', None)) != _STAGED_MOVE_PLACEMENT:
            continue
        bname = getattr(sb, 'binding_name', None)
        if isinstance(bname, str) and bname:
            staged_bindings.add(bname)
        tname = getattr(sb, 'table_name', None)
        if isinstance(tname, str) and tname:
            sb_dialect = _resolve_binding_dialect(sb, dialect)
            ident = _safe_parse_identifier(tname, dialect=sb_dialect)
            if ident is not None:
                staged_keys.add(ident.normalized_key(sb_dialect))
    return frozenset(staged_bindings), frozenset(staged_keys)


def _resolve_binding_dialect(sb: Any, fallback: AnalysisDialect) -> AnalysisDialect:  # noqa: ANN401
    """Resolve the SQL dialect for a duck-typed ``SourceBindingPlan``."""
    raw = getattr(sb, 'dialect', None)
    if isinstance(raw, str) and raw.strip().lower() in _DIALECT_ALIASES:
        return _DIALECT_ALIASES[raw.strip().lower()]
    engine = _enum_or_str(getattr(sb, 'engine', None))
    if engine and engine.lower() in _DIALECT_ALIASES:
        return _DIALECT_ALIASES[engine.lower()]
    return fallback


def _normalize_bindings(
    table_bindings: Mapping[str, Table] | Sequence[Table] | None,
    *,
    dialect: AnalysisDialect,
    staged_bindings: frozenset[str],
    staged_keys: frozenset[_NormalizedTableKey],
) -> tuple[_BindingEntry, ...]:
    """Normalize ``table_bindings`` mapping or sequence into binding entries."""
    if not table_bindings:
        return ()
    pairs: list[tuple[str | None, Table]]
    if isinstance(table_bindings, Mapping):
        pairs = [(str(k), v) for k, v in table_bindings.items()]
    else:
        pairs = [(None, v) for v in table_bindings]
    entries: list[_BindingEntry] = []
    for bname, table in pairs:
        if is_transient_staging_table(table):
            continue
        tdialect = _dialect_hint_for_table(table, dialect)
        ident = TableIdentifier.from_table(table, dialect=tdialect)
        is_staged = (
            bname in staged_bindings if bname else False
        ) or ident.normalized_key(tdialect) in staged_keys
        entries.append(
            _BindingEntry(
                binding_name=bname,
                table=table,
                identifier=ident,
                asset_uri=table.get_asset_uri(),
                conn_id=table.conn_id,
                engine=_table_engine(table),
                staged=is_staged,
            )
        )
    return tuple(entries)


def _destination_ref(
    destination: Table | None,
    *,
    plan: Any,  # noqa: ANN401
    execution_result: Any,  # noqa: ANN401
    dialect: AnalysisDialect,
) -> LogicalDatasetRef | None:
    """Resolve the destination ``LogicalDatasetRef`` from table, result, or plan."""
    if destination is not None:
        tdialect = _dialect_hint_for_table(destination, dialect)
        return LogicalDatasetRef(
            identifier=TableIdentifier.from_table(destination, dialect=tdialect),
            conn_id=destination.conn_id,
            asset_uri=destination.get_asset_uri(),
            engine=_table_engine(destination),
        )
    exec_uri = getattr(execution_result, 'destination_uri', None)
    plan_dest = getattr(plan, 'destination', None) if plan is not None else None
    if plan_dest is None:
        if isinstance(exec_uri, str) and exec_uri:
            return _parse_logical_from_uri(exec_uri, dialect=dialect)
        return None
    tname = getattr(plan_dest, 'table_name', None)
    if not isinstance(tname, str) or not tname:
        return None
    engine = _enum_or_str(getattr(plan_dest, 'engine', None))
    dest_dialect = _resolve_binding_dialect(plan_dest, dialect)
    ident = _safe_parse_identifier(tname, dialect=dest_dialect)
    if ident is None:
        return None
    conn_id = getattr(plan_dest, 'conn_id', None)
    uri = exec_uri if isinstance(exec_uri, str) and exec_uri else None
    if uri is None and isinstance(conn_id, str) and conn_id:
        uri = build_asset_uri(engine or dest_dialect, conn_id, tname)
    return LogicalDatasetRef(
        identifier=ident,
        conn_id=conn_id if isinstance(conn_id, str) else None,
        asset_uri=uri,
        engine=engine,
    )


def _parse_logical_from_uri(
    uri: str, *, dialect: AnalysisDialect
) -> LogicalDatasetRef | None:
    """Parse a non-transient AirSQL asset URI into a ``LogicalDatasetRef``."""
    if is_transient_staging_uri(uri):
        return None
    parsed = urlsplit(uri)
    path = parsed.path.lstrip('/')
    conn_id: str | None = None
    table_part = path
    if parsed.scheme == 'airsql' and '/' in path:
        conn_id, table_part = path.split('/', 1)
    elif not path:
        return None
    ident = _safe_parse_identifier(table_part, dialect=dialect)
    if ident is None:
        return None
    return LogicalDatasetRef(identifier=ident, conn_id=conn_id, asset_uri=uri)


def _baseline_from_mappings(
    mappings: Sequence[StagingSourceMapping],
    *,
    dialect: AnalysisDialect,
) -> list[LogicalDatasetRef]:
    """Collect non-transient logical sources from staging mappings."""
    refs: list[LogicalDatasetRef] = []
    for mapping in mappings:
        if is_transient_staging_table(mapping.source_table):
            continue
        src_dialect = mapping.source_dialect or dialect
        ident = _to_identifier(mapping.source_table, dialect=src_dialect)
        if ident is None or is_transient_staging_table(ident):
            continue
        stg_id = _to_identifier(mapping.staging_table, dialect=dialect)
        via = (stg_id.qualified_name,) if stg_id is not None else ()
        refs.append(
            LogicalDatasetRef(
                identifier=ident,
                conn_id=_ref_conn_id(mapping.source_table),
                asset_uri=_ref_asset_uri(mapping.source_table),
                binding_name=mapping.binding_name,
                engine=(
                    _table_engine(mapping.source_table)
                    if isinstance(mapping.source_table, Table)
                    else None
                ),
                staged=mapping.mode == 'staged',
                via_staging_tables=via if mapping.mode == 'staged' else (),
            )
        )
    return refs


def _baseline_from_plan(
    plan: Any,  # noqa: ANN401
    *,
    dialect: AnalysisDialect,
    known_bindings: frozenset[str] = frozenset(),
) -> list[LogicalDatasetRef]:
    """Collect non-transient logical sources from duck-typed ``plan.source_bindings``."""
    if plan is None:
        return []
    refs: list[LogicalDatasetRef] = []
    for sb in getattr(plan, 'source_bindings', ()) or ():
        if not getattr(sb, 'used', True):
            continue
        bname = getattr(sb, 'binding_name', None)
        if isinstance(bname, str) and bname in known_bindings:
            continue
        tname = getattr(sb, 'table_name', None)
        if not isinstance(tname, str) or not tname or is_transient_staging_table(tname):
            continue
        sb_dialect = _resolve_binding_dialect(sb, dialect)
        ident = _safe_parse_identifier(tname, dialect=sb_dialect)
        if ident is None or is_transient_staging_table(ident):
            continue
        engine = _enum_or_str(getattr(sb, 'engine', None))
        conn_id = getattr(sb, 'conn_id', None)
        uri = (
            build_asset_uri(sb_dialect, conn_id, tname)
            if isinstance(conn_id, str) and conn_id
            else None
        )
        placement = _enum_or_str(getattr(sb, 'placement', None))
        refs.append(
            LogicalDatasetRef(
                identifier=ident,
                conn_id=conn_id if isinstance(conn_id, str) else None,
                asset_uri=uri,
                binding_name=bname,
                engine=engine,
                staged=placement == _STAGED_MOVE_PLACEMENT,
            )
        )
    return refs


def _collect_baseline_sources(
    *,
    mappings: Sequence[StagingSourceMapping],
    bindings: Sequence[_BindingEntry],
    plan: Any,  # noqa: ANN401
    execution_result: Any,  # noqa: ANN401
    dialect: AnalysisDialect,
) -> tuple[LogicalDatasetRef, ...]:
    """Collect baseline logical sources before invoking SQLGlot."""
    raw: list[LogicalDatasetRef] = []
    raw.extend(_baseline_from_mappings(mappings, dialect=dialect))
    raw.extend(
        LogicalDatasetRef(
            identifier=entry.identifier,
            conn_id=entry.conn_id,
            asset_uri=entry.asset_uri,
            binding_name=entry.binding_name,
            engine=entry.engine,
            staged=entry.staged,
        )
        for entry in bindings
    )
    known_bindings = frozenset(ref.binding_name for ref in raw if ref.binding_name)
    raw.extend(
        _baseline_from_plan(plan, dialect=dialect, known_bindings=known_bindings)
    )
    known_uris = {ref.asset_uri for ref in raw if ref.asset_uri}
    for uri in getattr(execution_result, 'original_source_uris', ()) or ():
        if not isinstance(uri, str) or uri in known_uris:
            continue
        parsed_ref = _parse_logical_from_uri(uri, dialect=dialect)
        if parsed_ref is not None:
            raw.append(parsed_ref)
            known_uris.add(uri)
    return _merge_logical_sources(raw, dialect=dialect)


def _merge_logical_ref_pair(
    primary: LogicalDatasetRef,
    secondary: LogicalDatasetRef,
    *,
    inherit_asset_uri: bool = True,
) -> LogicalDatasetRef:
    """Merge metadata from ``secondary`` into ``primary``."""
    return LogicalDatasetRef(
        identifier=primary.identifier,
        conn_id=primary.conn_id or secondary.conn_id,
        asset_uri=(
            primary.asset_uri or secondary.asset_uri
            if inherit_asset_uri
            else primary.asset_uri
        ),
        binding_name=primary.binding_name or secondary.binding_name,
        engine=primary.engine or secondary.engine,
        staged=primary.staged or secondary.staged,
        via_staging_tables=_dedup_tuple((
            *primary.via_staging_tables,
            *secondary.via_staging_tables,
        )),
    )


def _collapse_unqualified_refs(
    merged: dict[tuple[_NormalizedTableKey, str, str], LogicalDatasetRef],
    *,
    dialect: AnalysisDialect,
) -> None:
    """Fold catalog-less refs into a unique catalog-qualified match when unambiguous."""
    qualified_by_scope: dict[
        tuple[str, str, str | None, str], list[tuple[_NormalizedTableKey, str, str]]
    ] = {}
    unqualified_keys: list[
        tuple[tuple[_NormalizedTableKey, str, str], tuple[str, str, str | None, str]]
    ] = []
    for key, ref in merged.items():
        if not ref.conn_id or not ref.binding_name:
            continue
        _, sch, name = ref.identifier.normalized_key(dialect)
        scope_key = (ref.conn_id, ref.binding_name, sch, name)
        if ref.identifier.catalog is not None:
            qualified_by_scope.setdefault(scope_key, []).append(key)
        else:
            unqualified_keys.append((key, scope_key))
    for unqual_key, scope_key in unqualified_keys:
        matches = qualified_by_scope.get(scope_key)
        if not matches or len(matches) != 1:
            continue
        qual_key = matches[0]
        merged[qual_key] = _merge_logical_ref_pair(
            merged[qual_key],
            merged.pop(unqual_key),
            inherit_asset_uri=False,
        )


def _merge_logical_sources(
    refs: Sequence[LogicalDatasetRef],
    *,
    dialect: AnalysisDialect,
) -> tuple[LogicalDatasetRef, ...]:
    """Deduplicate, merge metadata, filter transients, and sort logical sources."""
    merged: dict[tuple[_NormalizedTableKey, str, str], LogicalDatasetRef] = {}
    for ref in refs:
        if is_transient_staging_table(ref.identifier) or (
            ref.asset_uri and is_transient_staging_uri(ref.asset_uri)
        ):
            continue
        key = (
            ref.identifier.normalized_key(dialect),
            ref.conn_id or '',
            ref.binding_name or '',
        )
        existing = merged.get(key)
        if existing is None:
            merged[key] = ref
            continue
        merged[key] = _merge_logical_ref_pair(existing, ref)
    _collapse_unqualified_refs(merged, dialect=dialect)
    return tuple(
        sorted(
            merged.values(),
            key=lambda r: (
                r.identifier.qualified_name,
                r.conn_id or '',
                r.binding_name or '',
            ),
        )
    )


def _compute_plan_mode(logical_sources: Sequence[LogicalDatasetRef]) -> _PlanMode:
    """Classify the overall plan mode from resolved logical sources."""
    if not logical_sources:
        return 'unknown'
    staged_count = sum(1 for src in logical_sources if src.staged)
    if staged_count == len(logical_sources):
        return 'staged'
    if staged_count > 0:
        return 'mixed'
    return 'native'


def _make_fallback_result(
    inputs: _NormalizedInputs,
    *,
    reason: str,
    diagnostics: Sequence[AnalysisDiagnostic] = (),
) -> StagedColumnLineageResult:
    """Construct a dataset-only fallback result without leaking SQL text."""
    message = _FALLBACK_MESSAGES.get(reason, _FALLBACK_MESSAGES['sql_analysis_error'])
    all_diags = _dedup_diagnostics((*diagnostics, _partial_warning(message)))
    return StagedColumnLineageResult(
        dialect=inputs.dialect_raw,
        lineage_level='dataset_only',
        lineage_status='unknown',
        plan_mode=_compute_plan_mode(inputs.baseline_sources),
        logical_sources=inputs.baseline_sources,
        destination=inputs.destination,
        diagnostics=all_diags,
        fallback_reason=reason,
    )


def _dedup_diagnostics(
    diagnostics: Sequence[AnalysisDiagnostic],
) -> tuple[AnalysisDiagnostic, ...]:
    """Deduplicate diagnostics while preserving first-seen order."""
    seen: set[tuple[Any, ...]] = set()
    out: list[AnalysisDiagnostic] = []
    for diag in diagnostics:
        key = (
            diag.code,
            diag.severity,
            diag.message,
            diag.scope_path,
            diag.column,
            diag.source,
        )
        if key not in seen:
            seen.add(key)
            out.append(diag)
    return tuple(out)


def _dedup_steps(
    steps: Sequence[StagingTraceStep],
) -> tuple[StagingTraceStep, ...]:
    """Deduplicate staging trace steps while preserving first-seen order."""
    seen: set[tuple[Any, ...]] = set()
    out: list[StagingTraceStep] = []
    for step in steps:
        key = (
            step.staging_table,
            step.logical_source,
            step.logical_source_uri,
            step.binding_name,
            step.resolved,
            step.mode,
        )
        if key not in seen:
            seen.add(key)
            out.append(step)
    return tuple(out)


# ---------------------------------------------------------------------------
# Schema propagation & SQLGlot mixed-depth guard
# ---------------------------------------------------------------------------


def _build_expanded_schema(
    inputs: _NormalizedInputs,
    *,
    dialect: AnalysisDialect,
) -> dict[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]]:
    """Build normalized schema entries expanded to aliases and staging tables."""
    entries: dict[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]] = {}
    if inputs.schema:
        catalog = NormalizedSchemaCatalog.from_input(
            inputs.schema,
            dialect=dialect,
            default_catalog=inputs.default_catalog,
            default_schema=inputs.default_schema,
        )
        for tbl_schema in catalog.tables:
            col_map = dict(tbl_schema.columns)
            key = tbl_schema.identifier.normalized_key(dialect)
            entries[key] = (tbl_schema.identifier, col_map)
    _propagate_binding_schemas(entries, inputs.bindings, dialect=dialect)
    _propagate_staging_schemas(
        entries,
        inputs.mappings,
        dialect=dialect,
        default_catalog=inputs.default_catalog,
        default_schema=inputs.default_schema,
    )
    return entries


def _propagate_binding_schemas(
    entries: dict[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]],
    bindings: Sequence[_BindingEntry],
    *,
    dialect: AnalysisDialect,
) -> None:
    """Propagate schemas bidirectionally between physical tables and aliases."""
    for entry in bindings:
        phys_key = entry.identifier.normalized_key(dialect)
        alias_id = (
            _safe_parse_identifier(entry.binding_name, dialect=dialect)
            if entry.binding_name
            else None
        )
        alias_key = alias_id.normalized_key(dialect) if alias_id is not None else None
        if phys_key not in entries and entry.table.schema_fields:
            col_map = _fields_to_schema_map(entry.table.schema_fields)
            if col_map:
                entries[phys_key] = (entry.identifier, col_map)
        if alias_id is not None and alias_key is not None:
            if phys_key in entries and alias_key not in entries:
                entries[alias_key] = (alias_id, dict(entries[phys_key][1]))
            elif alias_key in entries and phys_key not in entries:
                entries[phys_key] = (entry.identifier, dict(entries[alias_key][1]))


def _fields_to_schema_map(fields: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    """Convert ``Table.schema_fields`` entries to a ``{column: type}`` dict."""
    out: dict[str, str] = {}
    for item in fields:
        if not isinstance(item, Mapping):
            continue
        name = item.get('name')
        dtype = item.get('type') or item.get('field_type') or 'UNKNOWN'
        if isinstance(name, str) and name:
            out[name] = str(dtype)
    return out


def _propagate_staging_schemas(
    entries: dict[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]],
    mappings: Sequence[StagingSourceMapping],
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> None:
    """Propagate column schemas onto staging tables (multi-hop safe)."""
    for _ in range(max(1, len(mappings))):
        changed = False
        for mapping in mappings:
            stg_id = _to_identifier(mapping.staging_table, dialect=dialect)
            if stg_id is None:
                continue
            stg_key = stg_id.normalized_key(dialect)
            if stg_key in entries:
                continue
            derived = _derive_staging_col_map(
                mapping,
                entries=entries,
                dialect=dialect,
                default_catalog=default_catalog,
                default_schema=default_schema,
            )
            if derived:
                entries[stg_key] = (stg_id, derived)
                with_def = stg_id.with_defaults(
                    default_catalog=default_catalog,
                    default_schema=default_schema,
                )
                def_key = with_def.normalized_key(dialect)
                if def_key not in entries:
                    entries[def_key] = (with_def, derived)
                changed = True
        if not changed:
            break


def _derive_staging_col_map(
    mapping: StagingSourceMapping,
    *,
    entries: Mapping[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]],
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> dict[str, str] | None:
    """Infer a staging table's column schema from mapping metadata."""
    src_schema = _lookup_source_schema(
        mapping,
        entries=entries,
        dialect=dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )
    if mapping.extract_sql is not None:
        extract_cols = _extract_output_schema_map(
            mapping,
            src_schema=src_schema,
            entries=entries,
            dialect=dialect,
            default_catalog=default_catalog,
            default_schema=default_schema,
        )
        if extract_cols:
            return extract_cols
    if mapping.column_mapping is not None:
        return {
            out_col: _lookup_col_type(src_schema, in_col, dialect=dialect)
            for out_col, in_col in mapping.column_mapping.items()
        }
    if mapping.projected_columns:
        return {
            col: _lookup_col_type(src_schema, col, dialect=dialect)
            for col in mapping.projected_columns
        }
    if src_schema:
        return dict(src_schema)
    return None


def _extract_output_schema_map(
    mapping: StagingSourceMapping,
    *,
    src_schema: Mapping[str, str] | None,
    entries: Mapping[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]],
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> dict[str, str] | None:
    """Derive staging output columns by analyzing ``mapping.extract_sql``."""
    extract_sql = mapping.extract_sql or ''
    if not extract_sql.strip():
        return None
    try:
        extract_dialect = _normalize_dialect_pure(mapping.source_dialect or dialect)
    except UnsupportedDialectError:
        return None
    from airsql._extras import MissingExtraError  # noqa: PLC0415
    from airsql.analysis import analyze_sql  # noqa: PLC0415

    d_cat = default_catalog if extract_dialect == dialect else None
    d_sch = default_schema if extract_dialect == dialect else None
    try:
        safe_schema, _ = _schema_for_sql(
            extract_sql,
            dialect=extract_dialect,
            entries=entries,
            default_catalog=d_cat,
            default_schema=d_sch,
        )
        res = analyze_sql(
            extract_sql,
            dialect=extract_dialect,
            schema=safe_schema,
            default_catalog=d_cat,
            default_schema=d_sch,
        )
    except (MissingExtraError, SQLAnalysisError, UnsupportedDialectError):
        return None
    if res.has_unresolved_stars or any(col.is_star for col in res.output_columns):
        return None
    cols = {
        col.name: _lookup_col_type(src_schema, col.name, dialect=extract_dialect)
        for col in res.output_columns
        if col.name
    }
    return cols or None


def _index_unambiguous_suffix[T](
    by_full: Mapping[_NormalizedTableKey, T],
    *,
    identity_fn: Callable[[T], int] = id,
) -> tuple[dict[tuple[str, str], T | None], dict[str, T | None]]:
    """Build unambiguous 2-part and 1-part suffix indexes from full keys."""
    by_schema_name: dict[tuple[str, str], T | None] = {}
    by_name: dict[str, T | None] = {}
    seen_sn: dict[tuple[str, str], int] = {}
    seen_n: dict[str, int] = {}
    for (_, schema, name), value in by_full.items():
        obj_id = identity_fn(value)
        if schema is not None:
            sn_key = (schema, name)
            if sn_key not in seen_sn:
                seen_sn[sn_key] = obj_id
                by_schema_name[sn_key] = value
            elif seen_sn[sn_key] != obj_id:
                by_schema_name[sn_key] = None
        if name not in seen_n:
            seen_n[name] = obj_id
            by_name[name] = value
        elif seen_n[name] != obj_id:
            by_name[name] = None
    return by_schema_name, by_name


def _lookup_suffix[T](
    source_id: TableIdentifier,
    suffix_indexes: tuple[
        Mapping[tuple[str, str], T | None],
        Mapping[str, T | None],
    ],
    *,
    dialect: AnalysisDialect,
) -> T | None:
    """Match ``source_id`` by unambiguous 2-part or 1-part suffix."""
    by_schema_name, by_name = suffix_indexes
    _, schema, name = source_id.normalized_key(dialect)
    if (
        source_id.catalog is None
        and source_id.schema is not None
        and schema is not None
    ):
        return by_schema_name.get((schema, name))
    if source_id.catalog is None and source_id.schema is None:
        return by_name.get(name)
    return None


def _lookup_source_schema(
    mapping: StagingSourceMapping,
    *,
    entries: Mapping[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]],
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> dict[str, str] | None:
    """Look up the source table's schema dict for a staging mapping."""
    src_dialect = mapping.source_dialect or dialect
    src_id = _to_identifier(mapping.source_table, dialect=src_dialect)
    if src_id is None:
        return None
    for candidate in (
        src_id.with_defaults(
            default_catalog=default_catalog, default_schema=default_schema
        ),
        src_id,
    ):
        found = entries.get(candidate.normalized_key(src_dialect))
        if found is not None:
            return found[1]
        found_outer = entries.get(candidate.normalized_key(dialect))
        if found_outer is not None:
            return found_outer[1]
    if is_transient_staging_table(src_id):
        suffix_indexes = _index_unambiguous_suffix(
            entries, identity_fn=lambda pair: id(pair[1])
        )
        found = _lookup_suffix(src_id, suffix_indexes, dialect=dialect)
        if found is not None:
            return found[1]
    return None


def _lookup_col_type(
    schema_map: Mapping[str, str] | None,
    column: str,
    *,
    dialect: AnalysisDialect,
) -> str:
    """Find a column's type in a schema map with dialect-aware matching."""
    if not schema_map:
        return 'UNKNOWN'
    if column in schema_map:
        return schema_map[column]
    target = column.lower()
    for name, dtype in schema_map.items():
        if name.lower() == target and (dialect == 'bigquery' or name == name.lower()):
            return dtype
    return 'UNKNOWN'


def _schema_for_sql(
    sql: str,
    *,
    dialect: AnalysisDialect,
    entries: Mapping[_NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]],
    default_catalog: str | None,
    default_schema: str | None,
) -> tuple[list[tuple[TableIdentifier, dict[str, str]]] | None, bool]:
    """Filter schema entries to match referenced table depths for SQLGlot.

    Returns ``(schema_pairs, omitted_for_mixed_depth)``.
    """
    if not entries:
        return None, False
    from airsql.analysis import bind_sql_sources  # noqa: PLC0415

    sources = bind_sql_sources(
        sql,
        dialect=dialect,
        schema=None,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )
    matched: list[tuple[TableIdentifier, dict[str, str]]] = []
    seen_keys: set[_NormalizedTableKey] = set()
    depths: set[int] = set()
    suffix_indexes: (
        tuple[
            dict[tuple[str, str], tuple[TableIdentifier, dict[str, str]] | None],
            dict[str, tuple[TableIdentifier, dict[str, str]] | None],
        ]
        | None
    ) = None
    for bound in sources:
        target_id = bound.identifier.with_defaults(
            default_catalog=default_catalog,
            default_schema=default_schema,
        )
        depths.add(len(target_id.parts))
        found = entries.get(target_id.normalized_key(dialect)) or entries.get(
            bound.raw_identifier.normalized_key(dialect)
        )
        if found is None and is_transient_staging_table(bound.raw_identifier):
            if suffix_indexes is None:
                suffix_indexes = _index_unambiguous_suffix(
                    entries, identity_fn=lambda pair: id(pair[1])
                )
            found = _lookup_suffix(
                bound.raw_identifier, suffix_indexes, dialect=dialect
            )
        if found is None:
            continue
        key = target_id.normalized_key(dialect)
        if key not in seen_keys:
            seen_keys.add(key)
            matched.append((target_id, found[1]))
    if len(depths) > 1:
        return None, True
    if not matched:
        return None, False
    return matched, False


# ---------------------------------------------------------------------------
# Recursive staging resolution
# ---------------------------------------------------------------------------


def _build_resolution_context(
    inputs: _NormalizedInputs,
    *,
    dialect: AnalysisDialect,
    expanded_schema: Mapping[
        _NormalizedTableKey, tuple[TableIdentifier, dict[str, str]]
    ],
) -> _ResolutionContext:
    """Index mappings and bindings for fast recursive edge resolution."""
    mapping_lookup: dict[_NormalizedTableKey, StagingSourceMapping] = {}
    for mapping in inputs.mappings:
        stg_id = _to_identifier(mapping.staging_table, dialect=dialect)
        if stg_id is None:
            continue
        mapping_lookup[stg_id.normalized_key(dialect)] = mapping
        with_def = stg_id.with_defaults(
            default_catalog=inputs.default_catalog,
            default_schema=inputs.default_schema,
        )
        mapping_lookup[with_def.normalized_key(dialect)] = mapping
    mapping_by_schema_name, mapping_by_name = _index_unambiguous_suffix(mapping_lookup)
    by_name, by_alias, by_physical = _index_bindings(inputs, dialect=dialect)
    return _ResolutionContext(
        dialect=dialect,
        default_catalog=inputs.default_catalog,
        default_schema=inputs.default_schema,
        mapping_lookup=mapping_lookup,
        mapping_by_schema_name=mapping_by_schema_name,
        mapping_by_name=mapping_by_name,
        bindings_by_name=by_name,
        bindings_by_alias=by_alias,
        bindings_by_physical=by_physical,
        staged_bindings=inputs.staged_bindings,
        staged_table_keys=inputs.staged_table_keys,
        expanded_schema=expanded_schema,
        extract_cache={},
    )


def _index_bindings(
    inputs: _NormalizedInputs, *, dialect: AnalysisDialect
) -> tuple[
    dict[str, _BindingEntry],
    dict[_NormalizedTableKey, _BindingEntry],
    dict[_NormalizedTableKey, _BindingEntry],
]:
    """Build lookup maps for explicit bindings and mapping source tables."""
    by_name: dict[str, _BindingEntry] = {}
    by_alias: dict[_NormalizedTableKey, _BindingEntry] = {}
    by_physical: dict[_NormalizedTableKey, _BindingEntry] = {}
    for entry in inputs.bindings:
        _register_binding_entry(
            entry,
            by_name=by_name,
            by_alias=by_alias,
            by_physical=by_physical,
            dialect=dialect,
            default_catalog=inputs.default_catalog,
            default_schema=inputs.default_schema,
        )
    for mapping in inputs.mappings:
        src = mapping.source_table
        if not isinstance(src, Table) or is_transient_staging_table(src):
            continue
        src_dialect = _dialect_hint_for_table(src, dialect)
        ident = TableIdentifier.from_table(src, dialect=src_dialect)
        phys_key = ident.normalized_key(dialect)
        if phys_key in by_physical:
            continue
        entry = _BindingEntry(
            binding_name=mapping.binding_name,
            table=src,
            identifier=ident,
            asset_uri=src.get_asset_uri(),
            conn_id=src.conn_id,
            engine=_table_engine(src),
            staged=mapping.mode == 'staged',
        )
        _register_binding_entry(
            entry,
            by_name=by_name,
            by_alias=by_alias,
            by_physical=by_physical,
            dialect=dialect,
            default_catalog=inputs.default_catalog,
            default_schema=inputs.default_schema,
            overwrite=False,
        )
    return by_name, by_alias, by_physical


def _register_binding_entry(
    entry: _BindingEntry,
    *,
    by_name: dict[str, _BindingEntry],
    by_alias: dict[_NormalizedTableKey, _BindingEntry],
    by_physical: dict[_NormalizedTableKey, _BindingEntry],
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
    overwrite: bool = True,
) -> None:
    """Insert a binding entry into name, alias, and physical lookup maps."""
    if entry.binding_name:
        if overwrite or entry.binding_name not in by_name:
            by_name[entry.binding_name] = entry
        alias_id = _safe_parse_identifier(entry.binding_name, dialect=dialect)
        if alias_id is not None:
            for candidate in (
                alias_id,
                alias_id.with_defaults(
                    default_catalog=default_catalog,
                    default_schema=default_schema,
                ),
            ):
                key = candidate.normalized_key(dialect)
                if overwrite or key not in by_alias:
                    by_alias[key] = entry
    for candidate in (
        entry.identifier,
        entry.identifier.with_defaults(
            default_catalog=default_catalog,
            default_schema=default_schema,
        ),
    ):
        key = candidate.normalized_key(dialect)
        if overwrite or key not in by_physical:
            by_physical[key] = entry


def _lookup_mapping(
    source_id: TableIdentifier, ctx: _ResolutionContext
) -> StagingSourceMapping | None:
    """Find a staging mapping by exact key (defaults, raw) or unique suffix."""
    with_def = source_id.with_defaults(
        default_catalog=ctx.default_catalog,
        default_schema=ctx.default_schema,
    )
    for candidate in (with_def, source_id):
        found = ctx.mapping_lookup.get(candidate.normalized_key(ctx.dialect))
        if found is not None:
            return found
    return _lookup_suffix(
        source_id,
        (ctx.mapping_by_schema_name, ctx.mapping_by_name),
        dialect=ctx.dialect,
    )


def _lookup_binding(
    source_id: TableIdentifier,
    binding_name: str | None,
    ctx: _ResolutionContext,
    *,
    from_extract: bool = False,
) -> _BindingEntry | None:
    """Find a logical table binding by alias key, physical key, or name."""
    with_def = source_id.with_defaults(
        default_catalog=ctx.default_catalog,
        default_schema=ctx.default_schema,
    )
    for candidate in (with_def, source_id):
        key = candidate.normalized_key(ctx.dialect)
        if key in ctx.bindings_by_alias:
            return ctx.bindings_by_alias[key]
        if key in ctx.bindings_by_physical:
            return ctx.bindings_by_physical[key]
    if not from_extract and binding_name and binding_name in ctx.bindings_by_name:
        return ctx.bindings_by_name[binding_name]
    return None


def _column_key(column: str, *, dialect: AnalysisDialect) -> str:
    """Normalize a column name for dialect-aware lookup."""
    if dialect == 'bigquery':
        return column.lower()
    return column.lower()


def _match_output_column(
    target_col: str,
    columns: Sequence[OutputColumn],
    *,
    dialect: AnalysisDialect,
) -> OutputColumn | None:
    """Match ``target_col`` against extract output columns."""
    for col in columns:
        if not col.is_star and col.name == target_col:
            return col
    if dialect == 'bigquery':
        target_low = target_col.lower()
        for col in columns:
            if not col.is_star and col.name.lower() == target_low:
                return col
        return None
    target_low = target_col.lower()
    matches = [
        col for col in columns if not col.is_star and col.name.lower() == target_low
    ]
    if len(matches) == 1:
        return matches[0]
    return None


def _match_column_mapping(
    target_col: str,
    col_map: Mapping[str, str],
    *,
    dialect: AnalysisDialect,
) -> str | None:
    """Look up ``target_col`` in a staging ``column_mapping`` dict."""
    if target_col in col_map:
        return col_map[target_col]
    target_low = target_col.lower()
    if dialect == 'bigquery':
        for out_col, in_col in col_map.items():
            if out_col.lower() == target_low:
                return in_col
        return None
    matches = [
        in_col for out_col, in_col in col_map.items() if out_col.lower() == target_low
    ]
    return matches[0] if len(matches) == 1 else None


def _contains_projected_column(
    target_col: str,
    projected: Sequence[str],
    *,
    dialect: AnalysisDialect,
) -> bool:
    """Return True when ``target_col`` is present in ``projected``."""
    if target_col in projected:
        return True
    target_low = target_col.lower()
    if dialect == 'bigquery':
        return any(col.lower() == target_low for col in projected)
    return sum(1 for col in projected if col.lower() == target_low) == 1


def _is_pure_single_table_select_star(sql: str, *, dialect: AnalysisDialect) -> bool:
    """Return True for a pure single-table ``SELECT *`` passthrough query."""
    from airsql.analysis._adapter import parse_single_query  # noqa: PLC0415

    try:
        stmt, _, rt = parse_single_query(sql, dialect=dialect)
    except (SQLAnalysisError, UnsupportedDialectError):
        return False
    return _is_passthrough_select(stmt, rt, allow_subquery=True)


def _is_passthrough_select(
    stmt: Any,  # noqa: ANN401
    rt: Any,  # noqa: ANN401
    *,
    allow_subquery: bool,
) -> bool:
    """Check whether a parsed SQLGlot SELECT is a single-table star passthrough."""
    if (
        not isinstance(stmt, rt.exp.Select)
        or _has_disqualifying_clauses(stmt, rt)
        or len(stmt.expressions) != 1
        or not _is_star_expr(stmt.expressions[0], rt)
    ):
        return False
    from_clause = stmt.args.get('from_') or stmt.args.get('from')
    if from_clause is None or from_clause.this is None:
        return False
    source = from_clause.this
    if isinstance(source, rt.exp.Table):
        return bool(source.name)
    if (
        allow_subquery
        and isinstance(source, rt.exp.Subquery)
        and isinstance(source.this, rt.exp.Select)
    ):
        return _is_passthrough_select(source.this, rt, allow_subquery=False)
    return False


def _has_disqualifying_clauses(select: Any, rt: Any) -> bool:  # noqa: ANN401
    """Return True when a SELECT uses clauses that break 1:1 passthrough."""
    disqualifying = (
        'with_',
        'joins',
        'group',
        'having',
        'distinct',
        'windows',
        'laterals',
        'pivots',
        'qualify',
    )
    if any(select.args.get(arg) for arg in disqualifying):
        return True
    return any(True for _ in select.find_all(rt.exp.Window))


def _is_star_expr(expr: Any, rt: Any) -> bool:  # noqa: ANN401
    """Return True when a projection expression is ``*`` or ``t.*``."""
    if isinstance(expr, rt.exp.Star):
        return True
    return isinstance(expr, rt.exp.Column) and isinstance(expr.this, rt.exp.Star)


def _analyze_extract(
    mapping: StagingSourceMapping,
    ctx: _ResolutionContext,
) -> _ExtractAnalysis:
    """Analyze and cache a staging mapping's ``extract_sql``."""
    cache_key = id(mapping)
    cached = ctx.extract_cache.get(cache_key)
    if cached is not None:
        return cached
    extract_sql = mapping.extract_sql or ''
    extract_dialect = mapping.source_dialect or ctx.dialect
    try:
        normalized = _normalize_dialect_pure(extract_dialect)
    except UnsupportedDialectError:
        analysis = _ExtractAnalysis(
            result=None,
            dialect=ctx.dialect,
            is_passthrough_star=False,
            error_reason='unsupported_dialect',
        )
        ctx.extract_cache[cache_key] = analysis
        return analysis
    from airsql._extras import MissingExtraError  # noqa: PLC0415
    from airsql.analysis import analyze_sql  # noqa: PLC0415

    d_cat = ctx.default_catalog if normalized == ctx.dialect else None
    d_sch = ctx.default_schema if normalized == ctx.dialect else None
    try:
        safe_schema, _ = _schema_for_sql(
            extract_sql,
            dialect=normalized,
            entries=ctx.expanded_schema,
            default_catalog=d_cat,
            default_schema=d_sch,
        )
        res = analyze_sql(
            extract_sql,
            dialect=normalized,
            schema=safe_schema,
            default_catalog=d_cat,
            default_schema=d_sch,
        )
        passthrough = _is_pure_single_table_select_star(extract_sql, dialect=normalized)
        analysis = _ExtractAnalysis(
            result=res, dialect=normalized, is_passthrough_star=passthrough
        )
    except (MissingExtraError, SQLAnalysisError, UnsupportedDialectError) as exc:
        analysis = _ExtractAnalysis(
            result=None,
            dialect=normalized,
            is_passthrough_star=False,
            error_reason=_fallback_reason_for_error(exc),
        )
    ctx.extract_cache[cache_key] = analysis
    return analysis


def _resolve_source_hop(
    *,
    output_column: str,
    source_id: TableIdentifier,
    source_column: str,
    state: _HopState,
    ctx: _ResolutionContext,
    collector: _TraceCollector,
) -> None:
    """Resolve one lineage hop recursively through staging or bindings."""
    mapping = _lookup_mapping(source_id, ctx)
    if mapping is not None:
        _resolve_mapped_staging(
            output_column=output_column,
            staging_id=source_id,
            source_column=source_column,
            mapping=mapping,
            state=state,
            ctx=ctx,
            collector=collector,
        )
        return
    if is_transient_staging_table(source_id):
        _record_unmapped_transient(
            output_column=output_column,
            staging_id=source_id,
            collector=collector,
        )
        return
    _record_terminal_source(
        output_column=output_column,
        source_id=source_id,
        source_column=source_column,
        state=state,
        ctx=ctx,
        collector=collector,
    )


def _record_unmapped_transient(
    *,
    output_column: str,
    staging_id: TableIdentifier,
    collector: _TraceCollector,
) -> None:
    """Record an unresolved transient staging table without emitting an edge."""
    staging_label = staging_id.qualified_name
    collector.steps.append(
        StagingTraceStep(
            staging_table=staging_label,
            logical_source=None,
            resolved=False,
            mode='unmapped_transient',
        )
    )
    collector.visited_staging_tables.append(staging_label)
    collector.incomplete = True
    collector.has_unmapped_transient = True
    collector.diagnostics.append(
        _partial_warning(
            'Unmapped transient staging table encountered; column lineage omitted.',
            column=output_column,
            source=staging_label,
        )
    )


def _record_terminal_source(
    *,
    output_column: str,
    source_id: TableIdentifier,
    source_column: str,
    state: _HopState,
    ctx: _ResolutionContext,
    collector: _TraceCollector,
) -> None:
    """Attach logical binding metadata and record a terminal lineage edge."""
    bound = _lookup_binding(
        source_id,
        state.binding_name,
        ctx,
        from_extract=state.from_extract,
    )
    if bound is not None and is_transient_staging_table(bound.table):
        _record_unmapped_transient(
            output_column=output_column,
            staging_id=bound.identifier,
            collector=collector,
        )
        return
    final_id = bound.identifier if bound is not None else source_id
    source_uri = bound.asset_uri if bound is not None else None
    source_conn_id = bound.conn_id if bound is not None else None
    binding_name = bound.binding_name if bound is not None else state.binding_name
    is_staged = state.staged or (bound is not None and bound.staged)
    if not is_staged:
        is_staged = (
            binding_name in ctx.staged_bindings if binding_name else False
        ) or final_id.normalized_key(ctx.dialect) in ctx.staged_table_keys
    if state.transformation == 'computed':
        collector.has_computed = True
    collector.edges.append(
        LogicalColumnLineageEdge(
            output_column=output_column,
            source=final_id,
            source_column=source_column,
            source_uri=source_uri,
            source_conn_id=source_conn_id,
            source_alias=state.source_alias,
            binding_name=binding_name,
            transformation=state.transformation,
            via_ctes=state.via_ctes,
            via_staging_tables=state.via_staging_tables,
            staged=is_staged,
        )
    )


def _resolve_mapped_staging(
    *,
    output_column: str,
    staging_id: TableIdentifier,
    source_column: str,
    mapping: StagingSourceMapping,
    state: _HopState,
    ctx: _ResolutionContext,
    collector: _TraceCollector,
) -> None:
    """Resolve one edge hop through a matched ``StagingSourceMapping``."""
    staging_label = staging_id.qualified_name
    src_dialect = mapping.source_dialect or ctx.dialect
    logical_id = _to_identifier(mapping.source_table, dialect=src_dialect)
    logical_label = logical_id.qualified_name if logical_id is not None else None
    logical_uri = _ref_asset_uri(mapping.source_table)
    visit_key = (
        str(staging_id.normalized_key(ctx.dialect)),
        _column_key(source_column, dialect=ctx.dialect),
    )
    if state.depth >= _MAX_STAGING_DEPTH or visit_key in state.visited:
        collector.steps.append(
            StagingTraceStep(
                staging_table=staging_label,
                logical_source=logical_label,
                logical_source_uri=logical_uri,
                binding_name=mapping.binding_name or state.binding_name,
                resolved=False,
                mode=mapping.mode,
            )
        )
        collector.incomplete = True
        collector.diagnostics.append(
            _partial_warning(
                'Staging lineage cycle or maximum depth reached; edge omitted.',
                column=output_column,
                source=staging_label,
            )
        )
        return
    collector.steps.append(
        StagingTraceStep(
            staging_table=staging_label,
            logical_source=logical_label,
            logical_source_uri=logical_uri,
            binding_name=mapping.binding_name or state.binding_name,
            resolved=True,
            mode=mapping.mode,
        )
    )
    is_staged_hop = mapping.mode == 'staged'
    if is_staged_hop:
        collector.visited_staging_tables.append(staging_label)
    next_state = _HopState(
        via_ctes=state.via_ctes,
        via_staging_tables=(
            _dedup_tuple((*state.via_staging_tables, staging_label))
            if is_staged_hop
            else state.via_staging_tables
        ),
        staged=state.staged or is_staged_hop,
        transformation=state.transformation,
        source_alias=state.source_alias,
        binding_name=mapping.binding_name or state.binding_name,
        visited=state.visited | {visit_key},
        depth=state.depth + 1,
    )
    if mapping.extract_sql is not None:
        _resolve_via_extract_sql(
            output_column=output_column,
            staging_label=staging_label,
            source_column=source_column,
            mapping=mapping,
            logical_id=logical_id,
            state=next_state,
            ctx=ctx,
            collector=collector,
        )
        return
    _resolve_without_extract_sql(
        output_column=output_column,
        staging_label=staging_label,
        source_column=source_column,
        mapping=mapping,
        logical_id=logical_id,
        state=next_state,
        ctx=ctx,
        collector=collector,
    )


def _resolve_via_extract_sql(
    *,
    output_column: str,
    staging_label: str,
    source_column: str,
    mapping: StagingSourceMapping,
    logical_id: TableIdentifier | None,
    state: _HopState,
    ctx: _ResolutionContext,
    collector: _TraceCollector,
) -> None:
    """Resolve a staging column by tracing through ``mapping.extract_sql``."""
    extract = _analyze_extract(mapping, ctx)
    if extract.result is None:
        collector.incomplete = True
        collector.diagnostics.append(
            _partial_warning(
                'Staging extract query could not be analyzed; column lineage omitted.',
                column=output_column,
                source=staging_label,
            )
        )
        return
    matched_col = _match_output_column(
        source_column, extract.result.output_columns, dialect=extract.dialect
    )
    if matched_col is not None:
        _follow_matched_extract_column(
            output_column=output_column,
            staging_label=staging_label,
            matched_col=matched_col,
            extract=extract,
            state=state,
            ctx=ctx,
            collector=collector,
        )
        return
    if (
        extract.is_passthrough_star
        and source_column != _SYNTHETIC_ROW_COLUMN
        and logical_id is not None
    ):
        _resolve_source_hop(
            output_column=output_column,
            source_id=logical_id,
            source_column=source_column,
            state=state,
            ctx=ctx,
            collector=collector,
        )
        return
    collector.incomplete = True
    collector.diagnostics.append(
        _partial_warning(
            'Column could not be matched in staging extract query; lineage omitted.',
            column=output_column,
            source=staging_label,
        )
    )


def _follow_matched_extract_column(
    *,
    output_column: str,
    staging_label: str,
    matched_col: OutputColumn,
    extract: _ExtractAnalysis,
    state: _HopState,
    ctx: _ResolutionContext,
    collector: _TraceCollector,
) -> None:
    """Trace inner edges of a matched ``extract_sql`` output column."""
    assert extract.result is not None  # noqa: S101
    inner_edges = [
        edge
        for edge in extract.result.lineage_edges
        if edge.output_column == matched_col.name
    ]
    if inner_edges:
        if not matched_col.lineage_complete:
            collector.incomplete = True
        for inner in inner_edges:
            combined = _combine_transformations(
                state.transformation, inner.transformation
            )
            if combined == 'computed':
                collector.has_computed = True
            next_state = replace(
                state,
                transformation=combined,
                via_ctes=_dedup_tuple((*state.via_ctes, *inner.via_ctes)),
                source_alias=state.source_alias or inner.source_alias,
                binding_name=state.binding_name or inner.binding_name,
                from_extract=True,
            )
            _resolve_source_hop(
                output_column=output_column,
                source_id=inner.source,
                source_column=inner.source_column,
                state=next_state,
                ctx=ctx,
                collector=collector,
            )
        return
    if not matched_col.is_star and matched_col.lineage_complete:
        if matched_col.is_computed:
            collector.has_computed = True
        return
    collector.incomplete = True
    collector.diagnostics.append(
        _partial_warning(
            'Staging extract column lineage is incomplete; edge omitted.',
            column=output_column,
            source=staging_label,
        )
    )


def _resolve_without_extract_sql(
    *,
    output_column: str,
    staging_label: str,
    source_column: str,
    mapping: StagingSourceMapping,
    logical_id: TableIdentifier | None,
    state: _HopState,
    ctx: _ResolutionContext,
    collector: _TraceCollector,
) -> None:
    """Resolve a staging column when ``extract_sql`` is absent."""
    if source_column == _SYNTHETIC_ROW_COLUMN:
        return
    if logical_id is None:
        collector.incomplete = True
        collector.diagnostics.append(
            _partial_warning(
                'Staging mapping logical source is invalid; column lineage omitted.',
                column=output_column,
                source=staging_label,
            )
        )
        return
    target_col = source_column
    if mapping.column_mapping is not None:
        mapped = _match_column_mapping(
            source_column, mapping.column_mapping, dialect=ctx.dialect
        )
        if mapped is None:
            collector.incomplete = True
            collector.diagnostics.append(
                _partial_warning(
                    'Staging column missing from explicit column_mapping; omitted.',
                    column=output_column,
                    source=staging_label,
                )
            )
            return
        target_col = mapped
    elif mapping.projected_columns and not _contains_projected_column(
        source_column, mapping.projected_columns, dialect=ctx.dialect
    ):
        collector.incomplete = True
        collector.diagnostics.append(
            _partial_warning(
                'Staging column missing from projected_columns; lineage omitted.',
                column=output_column,
                source=staging_label,
            )
        )
        return
    _resolve_source_hop(
        output_column=output_column,
        source_id=logical_id,
        source_column=target_col,
        state=state,
        ctx=ctx,
        collector=collector,
    )


# ---------------------------------------------------------------------------
# Result assembly
# ---------------------------------------------------------------------------


def _sanitize_diagnostic(diag: AnalysisDiagnostic) -> AnalysisDiagnostic:
    """Return a diagnostic copy with secret patterns redacted from ``message``."""
    redacted = _sanitize_str(diag.message)
    if redacted == diag.message:
        return diag
    return replace(diag, message=redacted)


def _diagnostic_problem_columns(
    diagnostics: Sequence[AnalysisDiagnostic], *, dialect: AnalysisDialect
) -> frozenset[str]:
    """Return normalized column names flagged ambiguous or unresolved."""
    flagged: set[str] = set()
    for diag in diagnostics:
        if (
            diag.code
            in (
                DiagnosticCode.AMBIGUOUS_COLUMN,
                DiagnosticCode.UNRESOLVED_COLUMN,
            )
            and diag.column
        ):
            flagged.add(_column_key(diag.column, dialect=dialect))
    return frozenset(flagged)


def _diagnostic_unresolved_refs(
    diagnostics: Sequence[AnalysisDiagnostic], *, dialect: AnalysisDialect
) -> frozenset[tuple[str, str | None]]:
    """Return ``(column_key, source_key_or_none)`` for unresolved columns."""
    unresolved: set[tuple[str, str | None]] = set()
    for diag in diagnostics:
        if diag.code is DiagnosticCode.UNRESOLVED_COLUMN and diag.column:
            src_key = (
                (diag.source if dialect == 'bigquery' else diag.source.lower())
                if diag.source
                else None
            )
            unresolved.add((_column_key(diag.column, dialect=dialect), src_key))
    return frozenset(unresolved)


def _edge_matches_unresolved(
    edge: ColumnLineageEdge,
    unresolved_refs: frozenset[tuple[str, str | None]],
    *,
    dialect: AnalysisDialect,
) -> bool:
    """Return True when ``edge`` references an ``UNRESOLVED_COLUMN`` diagnostic."""
    if not unresolved_refs:
        return False
    col_key = _column_key(edge.source_column, dialect=dialect)
    if (col_key, None) in unresolved_refs:
        return True
    for candidate in (
        edge.source_alias,
        edge.source.name,
        edge.source.qualified_name,
    ):
        if not candidate:
            continue
        src_key = candidate if dialect == 'bigquery' else candidate.lower()
        if (col_key, src_key) in unresolved_refs:
            return True
    return False


def _edges_for_column(
    col: OutputColumn, all_edges: Sequence[ColumnLineageEdge]
) -> list[ColumnLineageEdge]:
    """Select outer lineage edges belonging to ``col``."""
    return [edge for edge in all_edges if edge.output_column == col.name]


def _trace_output_column(
    col: OutputColumn,
    outer_edges: Sequence[ColumnLineageEdge],
    *,
    flagged_columns: frozenset[str],
    unresolved_refs: frozenset[tuple[str, str | None]],
    ctx: _ResolutionContext,
) -> tuple[
    TracedOutputColumn,
    list[LogicalColumnLineageEdge],
    list[StagingTraceStep],
    list[AnalysisDiagnostic],
]:
    """Trace one outer ``OutputColumn`` to its logical upstream columns."""
    collector = _TraceCollector([], [], [], [])
    is_flagged = _column_key(col.name, dialect=ctx.dialect) in flagged_columns
    if col.is_star or is_flagged or not col.lineage_complete:
        collector.incomplete = True
    if not col.is_star and not is_flagged:
        for edge in outer_edges:
            src_flagged = (
                not col.lineage_complete
                and _column_key(edge.source_column, dialect=ctx.dialect)
                in flagged_columns
            )
            if src_flagged or _edge_matches_unresolved(
                edge, unresolved_refs, dialect=ctx.dialect
            ):
                collector.incomplete = True
                continue
            init_state = _HopState(
                via_ctes=edge.via_ctes,
                via_staging_tables=(),
                staged=False,
                transformation=edge.transformation,
                source_alias=edge.source_alias,
                binding_name=edge.binding_name,
                visited=frozenset(),
                depth=0,
            )
            _resolve_source_hop(
                output_column=col.name,
                source_id=edge.source,
                source_column=edge.source_column,
                state=init_state,
                ctx=ctx,
                collector=collector,
            )
    deduped_edges = _dedup_logical_edges(collector.edges, dialect=ctx.dialect)
    complete = (not col.is_star) and (not collector.incomplete)
    if col.is_star:
        status: _LineageStatus = 'unknown'
    elif complete:
        status = 'complete'
    elif deduped_edges:
        status = 'partial'
    else:
        status = 'unknown'
    src_refs = _source_refs_from_edges(deduped_edges)
    traced_col = TracedOutputColumn(
        name=col.name,
        ordinal=col.ordinal,
        is_star=col.is_star,
        is_computed=col.is_computed or collector.has_computed,
        lineage_complete=complete,
        lineage_status=status,
        source_columns=src_refs,
        via_staging_tables=_dedup_tuple(collector.visited_staging_tables),
    )
    return traced_col, list(deduped_edges), collector.steps, collector.diagnostics


def _source_refs_from_edges(
    edges: Sequence[LogicalColumnLineageEdge],
) -> tuple[ColumnReference, ...]:
    """Build deduplicated ``ColumnReference`` tuples from resolved edges."""
    seen: set[tuple[Any, ...]] = set()
    refs: list[ColumnReference] = []
    for edge in edges:
        key = (
            edge.source.qualified_name,
            edge.source_column,
            edge.source_alias,
            edge.binding_name,
        )
        if key in seen:
            continue
        seen.add(key)
        refs.append(
            ColumnReference(
                source=edge.source,
                column=edge.source_column,
                source_alias=edge.source_alias,
                binding_name=edge.binding_name,
            )
        )
    return tuple(refs)


def _dedup_logical_edges(
    edges: Sequence[LogicalColumnLineageEdge],
    *,
    dialect: AnalysisDialect,
) -> tuple[LogicalColumnLineageEdge, ...]:
    """Deduplicate and deterministically sort logical lineage edges."""
    seen: set[tuple[Any, ...]] = set()
    unique: list[LogicalColumnLineageEdge] = []
    for edge in edges:
        key = (
            edge.output_column,
            edge.source.normalized_key(dialect),
            edge.source_column,
            edge.source_alias or '',
            edge.binding_name or '',
            edge.transformation,
            edge.via_ctes,
            edge.via_staging_tables,
            edge.staged,
        )
        if key not in seen:
            seen.add(key)
            unique.append(edge)
    unique.sort(
        key=lambda e: (
            e.output_column,
            e.source.qualified_name,
            e.source_column,
            e.source_alias or '',
            e.transformation,
            e.via_ctes,
            e.via_staging_tables,
        )
    )
    return tuple(unique)


def _overall_lineage_status(
    output_columns: Sequence[TracedOutputColumn],
    edges: Sequence[LogicalColumnLineageEdge],
    *,
    has_unresolved_stars: bool,
    has_ambiguous_columns: bool,
    has_unmapped_transient: bool,
) -> tuple[_LineageLevel, _LineageStatus]:
    """Determine overall ``(lineage_level, lineage_status)`` for a result."""
    any_incomplete = any(
        not col.lineage_complete or col.is_star for col in output_columns
    )
    if not output_columns or (not edges and any_incomplete):
        return 'dataset_only', 'unknown'
    if (
        not any_incomplete
        and not has_unresolved_stars
        and not has_ambiguous_columns
        and not has_unmapped_transient
    ):
        return 'column', 'complete'
    return 'partial_column', 'partial'


def _collect_analysis_source_refs(
    analysis: SQLAnalysisResult,
    ctx: _ResolutionContext,
) -> tuple[list[LogicalDatasetRef], list[StagingTraceStep]]:
    """Resolve dataset-level logical sources and steps from ``analysis.sources``."""
    dialect = analysis.dialect
    refs: list[LogicalDatasetRef] = []
    steps: list[StagingTraceStep] = []
    for bound_src in analysis.sources:
        staging_label = bound_src.identifier.qualified_name
        mapping = _lookup_mapping(bound_src.identifier, ctx)
        if mapping is not None:
            src_dialect = mapping.source_dialect or dialect
            logical_id = _to_identifier(mapping.source_table, dialect=src_dialect)
            logical_uri = _ref_asset_uri(mapping.source_table)
            binding_name = mapping.binding_name or bound_src.binding_name
            steps.append(
                StagingTraceStep(
                    staging_table=staging_label,
                    logical_source=(
                        logical_id.qualified_name if logical_id is not None else None
                    ),
                    logical_source_uri=logical_uri,
                    binding_name=binding_name,
                    resolved=True,
                    mode=mapping.mode,
                )
            )
            if (
                logical_id is not None
                and not is_transient_staging_table(logical_id)
                and not is_transient_staging_table(mapping.source_table)
            ):
                refs.append(
                    LogicalDatasetRef(
                        identifier=logical_id,
                        conn_id=_ref_conn_id(mapping.source_table),
                        asset_uri=logical_uri,
                        binding_name=binding_name,
                        engine=(
                            _table_engine(mapping.source_table)
                            if isinstance(mapping.source_table, Table)
                            else None
                        ),
                        staged=mapping.mode == 'staged',
                        via_staging_tables=(
                            (staging_label,) if mapping.mode == 'staged' else ()
                        ),
                    )
                )
            continue
        if is_transient_staging_table(bound_src.identifier):
            steps.append(
                StagingTraceStep(
                    staging_table=staging_label,
                    logical_source=None,
                    resolved=False,
                    mode='unmapped_transient',
                )
            )
            continue
        bound = _lookup_binding(bound_src.identifier, bound_src.binding_name, ctx)
        if bound is not None and is_transient_staging_table(bound.table):
            steps.append(
                StagingTraceStep(
                    staging_table=bound.identifier.qualified_name,
                    logical_source=None,
                    resolved=False,
                    mode='unmapped_transient',
                )
            )
            continue
        final_id = bound.identifier if bound is not None else bound_src.identifier
        if is_transient_staging_table(final_id):
            continue
        binding_name = (
            bound.binding_name if bound is not None else bound_src.binding_name
        )
        is_staged = (
            (bound is not None and bound.staged)
            or (binding_name in ctx.staged_bindings if binding_name else False)
            or final_id.normalized_key(dialect) in ctx.staged_table_keys
        )
        refs.append(
            LogicalDatasetRef(
                identifier=final_id,
                conn_id=bound.conn_id if bound is not None else None,
                asset_uri=bound.asset_uri if bound is not None else None,
                binding_name=binding_name,
                engine=bound.engine if bound is not None else None,
                staged=is_staged,
            )
        )
    return refs, steps


def _assemble_result(
    analysis: SQLAnalysisResult,
    inputs: _NormalizedInputs,
    ctx: _ResolutionContext,
    *,
    extra_diagnostics: Sequence[AnalysisDiagnostic] = (),
) -> StagedColumnLineageResult:
    """Assemble a complete ``StagedColumnLineageResult`` from outer analysis."""
    dialect = analysis.dialect
    flagged = _diagnostic_problem_columns(analysis.diagnostics, dialect=dialect)
    unresolved = _diagnostic_unresolved_refs(analysis.diagnostics, dialect=dialect)
    traced_columns: list[TracedOutputColumn] = []
    all_edges: list[LogicalColumnLineageEdge] = []
    all_steps: list[StagingTraceStep] = []
    all_diags: list[AnalysisDiagnostic] = [
        *(_sanitize_diagnostic(diag) for diag in analysis.diagnostics),
        *extra_diagnostics,
    ]
    for col in analysis.output_columns:
        tcol, edges, steps, diags = _trace_output_column(
            col,
            _edges_for_column(col, analysis.lineage_edges),
            flagged_columns=flagged,
            unresolved_refs=unresolved,
            ctx=ctx,
        )
        traced_columns.append(tcol)
        all_edges.extend(edges)
        all_steps.extend(steps)
        all_diags.extend(diags)
    source_refs, source_steps = _collect_analysis_source_refs(analysis, ctx)
    all_steps.extend(source_steps)
    final_edges = _dedup_logical_edges(all_edges, dialect=dialect)
    final_steps = _dedup_steps(all_steps)
    edge_sources = [
        LogicalDatasetRef(
            identifier=edge.source,
            conn_id=edge.source_conn_id,
            asset_uri=edge.source_uri,
            binding_name=edge.binding_name,
            staged=edge.staged,
            via_staging_tables=edge.via_staging_tables,
        )
        for edge in final_edges
    ]
    logical_sources = _merge_logical_sources(
        (*inputs.baseline_sources, *edge_sources, *source_refs),
        dialect=dialect,
    )
    has_unmapped = any(step.mode == 'unmapped_transient' for step in final_steps)
    level, status = _overall_lineage_status(
        traced_columns,
        final_edges,
        has_unresolved_stars=analysis.has_unresolved_stars,
        has_ambiguous_columns=analysis.has_ambiguous_columns,
        has_unmapped_transient=has_unmapped,
    )
    return StagedColumnLineageResult(
        dialect=dialect,
        lineage_level=level,
        lineage_status=status,
        plan_mode=_compute_plan_mode(logical_sources),
        logical_sources=logical_sources,
        destination=inputs.destination,
        ctes=analysis.ctes,
        output_columns=tuple(traced_columns),
        edges=final_edges,
        staging_steps=final_steps,
        diagnostics=_dedup_diagnostics(all_diags),
    )


def _prepare_inputs(  # noqa: PLR0913
    sql: str | None,
    *,
    dialect: str,
    schema: SchemaCatalogInput | None,
    default_catalog: str | None,
    default_schema: str | None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None,
    staging_mappings: Sequence[StagingSourceMapping | Any] | None,
    destination: Table | None,
    plan: Any,  # noqa: ANN401
    execution_result: Any,  # noqa: ANN401
    strict: bool,
) -> _NormalizedInputs:
    """Collect baseline metadata and normalize arguments before SQLGlot."""
    eff_sql, eff_plan, eff_mappings = _extract_plan_and_mappings(
        sql,
        plan=plan,
        execution_result=execution_result,
        staging_mappings=staging_mappings,
    )
    normalized_dialect: AnalysisDialect | None
    try:
        normalized_dialect = _normalize_dialect_pure(dialect)
    except UnsupportedDialectError:
        if strict:
            raise
        normalized_dialect = None
    fallback_dialect: AnalysisDialect = normalized_dialect or 'postgres'
    staged_bindings, staged_keys = _collect_plan_staged_info(
        eff_plan, dialect=fallback_dialect
    )
    bindings = _normalize_bindings(
        table_bindings,
        dialect=fallback_dialect,
        staged_bindings=staged_bindings,
        staged_keys=staged_keys,
    )
    dest_ref = _destination_ref(
        destination,
        plan=eff_plan,
        execution_result=execution_result,
        dialect=fallback_dialect,
    )
    baseline = _collect_baseline_sources(
        mappings=eff_mappings,
        bindings=bindings,
        plan=eff_plan,
        execution_result=execution_result,
        dialect=fallback_dialect,
    )
    return _NormalizedInputs(
        sql=eff_sql,
        dialect_raw=normalized_dialect or dialect,
        dialect=normalized_dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
        schema=schema,
        mappings=eff_mappings,
        bindings=bindings,
        plan=eff_plan,
        execution_result=execution_result,
        destination=dest_ref,
        staged_bindings=staged_bindings,
        staged_table_keys=staged_keys,
        baseline_sources=baseline,
        strict=strict,
    )


# ---------------------------------------------------------------------------
# Public entry points
# ---------------------------------------------------------------------------


def trace_staged_column_lineage(  # noqa: PLR0913
    sql: str | None,
    *,
    dialect: str,
    schema: SchemaCatalogInput | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    table_bindings: Mapping[str, Table] | Sequence[Table] | None = None,
    staging_mappings: Sequence[StagingSourceMapping | Any] | None = None,
    destination: Table | None = None,
    plan: Any = None,  # noqa: ANN401
    execution_result: Any = None,  # noqa: ANN401
    strict: bool = False,
) -> StagedColumnLineageResult:
    """Trace column-level lineage through transient staging tables.

    Never leaks raw SQL or secrets in serialized outputs or fallback
    diagnostics. Falls back gracefully to dataset-level lineage when
    ``strict=False``.
    """
    inputs = _prepare_inputs(
        sql,
        dialect=dialect,
        schema=schema,
        default_catalog=default_catalog,
        default_schema=default_schema,
        table_bindings=table_bindings,
        staging_mappings=staging_mappings,
        destination=destination,
        plan=plan,
        execution_result=execution_result,
        strict=strict,
    )
    if inputs.dialect is None:
        return _make_fallback_result(inputs, reason='unsupported_dialect')
    if inputs.sql is None or not inputs.sql.strip():
        return _make_fallback_result(inputs, reason='missing_sql')
    from airsql._extras import MissingExtraError  # noqa: PLC0415
    from airsql.analysis import analyze_sql  # noqa: PLC0415

    dialect_name = inputs.dialect
    try:
        expanded_schema = _build_expanded_schema(inputs, dialect=dialect_name)
        safe_schema, mixed_depth = _schema_for_sql(
            inputs.sql,
            dialect=dialect_name,
            entries=expanded_schema,
            default_catalog=inputs.default_catalog,
            default_schema=inputs.default_schema,
        )
        analysis = analyze_sql(
            inputs.sql,
            dialect=dialect_name,
            schema=safe_schema,
            default_catalog=inputs.default_catalog,
            default_schema=inputs.default_schema,
        )
    except (MissingExtraError, SQLAnalysisError, UnsupportedDialectError) as exc:
        if strict:
            raise
        return _make_fallback_result(inputs, reason=_fallback_reason_for_error(exc))
    extra_diags: list[AnalysisDiagnostic] = []
    if mixed_depth:
        extra_diags.append(
            _partial_warning(
                'Schema catalog omitted due to mixed table identifier depths.',
                severity=DiagnosticSeverity.INFO,
            )
        )
    ctx = _build_resolution_context(
        inputs, dialect=analysis.dialect, expanded_schema=expanded_schema
    )
    return _assemble_result(analysis, inputs, ctx, extra_diagnostics=extra_diags)


def trace_plan_column_lineage(
    plan_or_result: Any,  # noqa: ANN401
    *,
    sources: Mapping[str, Table] | None = None,
    schema: SchemaCatalogInput | None = None,
    destination: Table | None = None,
    staging_mappings: Sequence[StagingSourceMapping | Any] | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    strict: bool = False,
) -> StagedColumnLineageResult:
    """Trace column-level lineage from a plan or execution result object."""
    is_exec_result = hasattr(plan_or_result, 'plan') and hasattr(
        plan_or_result, 'execution_sql'
    )
    execution_result = plan_or_result if is_exec_result else None
    plan = getattr(plan_or_result, 'plan', None) if is_exec_result else plan_or_result
    dialect = (
        getattr(plan, 'execution_dialect', None)
        or getattr(plan, 'authored_dialect', None)
        or ''
    )
    return trace_staged_column_lineage(
        None,
        dialect=str(dialect),
        schema=schema,
        default_catalog=default_catalog,
        default_schema=default_schema,
        table_bindings=sources,
        staging_mappings=staging_mappings,
        destination=destination,
        plan=plan,
        execution_result=execution_result,
        strict=strict,
    )


__all__ = [
    'LogicalColumnLineageEdge',
    'LogicalDatasetRef',
    'StagedColumnLineageResult',
    'StagingSourceMapping',
    'StagingTraceStep',
    'TracedOutputColumn',
    'is_transient_staging_table',
    'trace_plan_column_lineage',
    'trace_staged_column_lineage',
]
