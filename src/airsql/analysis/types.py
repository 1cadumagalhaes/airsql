"""Immutable analysis models and errors for AirSQL SQL analysis."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import Any, Literal

from airsql.schema import SchemaSpec
from airsql.table import Table

type AnalysisDialect = Literal['postgres', 'bigquery']
type TableColumnsInput = SchemaSpec | Sequence[str] | Mapping[str, str]
type SchemaCatalogInput = (
    Mapping[
        str | TableIdentifier,
        TableColumnsInput | Mapping[str, Any],
    ]
    | Sequence[
        tuple[
            Table | TableIdentifier | str,
            TableColumnsInput,
        ]
    ]
)

SUPPORTED_DIALECTS: frozenset[str] = frozenset({'postgres', 'bigquery'})

_QUOTE_CHARS = frozenset({'"', '`'})
_DIALECT_QUOTE_CHARS: dict[str, str] = {'postgres': '"', 'bigquery': '`'}
_MAX_PARTS = 3
_TWO_PARTS = 2
_MIN_QUOTED_LENGTH = 2


class StatementKind(StrEnum):
    """Top-level SQL statement categories."""

    SELECT = 'select'
    SET_OPERATION = 'set_operation'


class ScopeKind(StrEnum):
    """Kinds of query scopes encountered during analysis."""

    ROOT = 'root'
    CTE = 'cte'
    SUBQUERY = 'subquery'
    DERIVED_TABLE = 'derived_table'
    UNION = 'union'
    UDTF = 'udtf'


class DiagnosticSeverity(StrEnum):
    """Severity levels for analysis diagnostics."""

    INFO = 'info'
    WARNING = 'warning'
    ERROR = 'error'


class DiagnosticCode(StrEnum):
    """Stable machine-readable diagnostic codes."""

    UNRESOLVED_STAR = 'unresolved_star'
    AMBIGUOUS_COLUMN = 'ambiguous_column'
    UNRESOLVED_COLUMN = 'unresolved_column'
    UNKNOWN_SCHEMA = 'unknown_schema'
    PARTIAL_LINEAGE = 'partial_lineage'
    CTE_SHADOWING = 'cte_shadowing'


class ParameterStyle(StrEnum):
    """Supported SQL parameter placeholder styles."""

    PYFORMAT = 'pyformat'
    NUMERIC = 'numeric'
    NAMED = 'named'
    QMARK = 'qmark'
    AT_NAMED = 'at_named'
    POSITIONAL_PERCENT = 'positional_percent'


class SQLAnalysisError(ValueError):
    """Base exception for pure AirSQL SQL analysis failures.

    Args:
        message: Human-readable error description.
        code: Machine-readable error code.
        diagnostics: Related analysis diagnostics.
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = 'sql_analysis_error',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.code = code
        self.diagnostics = tuple(diagnostics)
        super().__init__(message)


class UnsupportedDialectError(SQLAnalysisError):
    """Raised when a SQL dialect is not supported."""

    def __init__(
        self,
        message: str,
        *,
        dialect: str | None = None,
        code: str = 'unsupported_dialect',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.dialect = dialect
        super().__init__(message, code=code, diagnostics=diagnostics)


class MultiStatementSQLError(SQLAnalysisError):
    """Raised when SQL contains more than one statement."""

    def __init__(
        self,
        message: str,
        *,
        statement_count: int = 0,
        code: str = 'multi_statement_sql',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.statement_count = statement_count
        super().__init__(message, code=code, diagnostics=diagnostics)


class UnsupportedStatementError(SQLAnalysisError):
    """Raised when a SQL statement type is not supported."""

    def __init__(
        self,
        message: str,
        *,
        statement_type: str = '',
        code: str = 'unsupported_statement',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.statement_type = statement_type
        super().__init__(message, code=code, diagnostics=diagnostics)


class SQLParseError(SQLAnalysisError):
    """Raised when SQL cannot be parsed."""

    def __init__(
        self,
        message: str,
        *,
        code: str = 'sql_parse_error',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        super().__init__(message, code=code, diagnostics=diagnostics)


class AmbiguousColumnError(SQLAnalysisError):
    """Raised when a column reference matches multiple sources."""

    def __init__(
        self,
        message: str,
        *,
        column: str = '',
        candidate_sources: tuple[str, ...] = (),
        code: str = 'ambiguous_column',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.column = column
        self.candidate_sources = tuple(candidate_sources)
        super().__init__(message, code=code, diagnostics=diagnostics)


class UnresolvedStarError(SQLAnalysisError):
    """Raised when a star expression cannot be resolved."""

    def __init__(
        self,
        message: str,
        *,
        star_expression: str = '',
        source_name: str | None = None,
        code: str = 'unresolved_star',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.star_expression = star_expression
        self.source_name = source_name
        super().__init__(message, code=code, diagnostics=diagnostics)


class UnresolvedColumnError(SQLAnalysisError):
    """Raised when a column reference cannot be resolved."""

    def __init__(
        self,
        message: str,
        *,
        column: str = '',
        source_name: str | None = None,
        code: str = 'unresolved_column',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.column = column
        self.source_name = source_name
        super().__init__(message, code=code, diagnostics=diagnostics)


def _read_quoted(raw: str, start: int, quote: str) -> tuple[str, int]:
    """Read a quoted identifier segment starting at the opening quote."""
    chars: list[str] = []
    index = start + 1
    while index < len(raw):
        char = raw[index]
        if char == quote:
            if quote == '"' and index + 1 < len(raw) and raw[index + 1] == quote:
                chars.append(quote)
                index += 2
                continue
            index += 1
            break
        chars.append(char)
        index += 1
    else:
        raise ValueError(f'Unbalanced quote in identifier {raw!r}')
    if not chars:
        raise ValueError(f'Empty segment in identifier {raw!r}')
    return ''.join(chars), index


def _read_segment(
    raw: str, start: int, quote_char: str
) -> tuple[tuple[str, str | None], int]:
    """Read one identifier segment starting at ``start``."""
    index = start
    while index < len(raw) and raw[index].isspace():
        index += 1
    if index == len(raw):
        raise ValueError(f'Empty segment in identifier {raw!r}')
    if raw[index] in _QUOTE_CHARS:
        if raw[index] != quote_char:
            raise ValueError(f'Invalid quote in identifier {raw!r}')
        content, index = _read_quoted(raw, index, quote_char)
        while index < len(raw) and raw[index].isspace():
            index += 1
        if index < len(raw) and raw[index] != '.':
            raise ValueError(f'Invalid quoted segment in identifier {raw!r}')
        return (content, quote_char), index
    end = raw.find('.', index)
    if end == -1:
        end = len(raw)
    content = raw[index:end].strip()
    if not content:
        raise ValueError(f'Empty segment in identifier {raw!r}')
    if any(char in _QUOTE_CHARS for char in content):
        raise ValueError(f'Invalid quote in identifier {raw!r}')
    return (content, None), end


def _split_identifier(raw: str, quote_char: str) -> list[tuple[str, str | None]]:
    """Split a raw identifier into quoted or unquoted segments."""
    text = raw.strip()
    if not text:
        raise ValueError('Table identifier must not be empty')
    segments: list[tuple[str, str | None]] = []
    index = 0
    while index < len(text):
        segment, index = _read_segment(text, index, quote_char)
        segments.append(segment)
        if index < len(text):
            if text[index] != '.':
                raise ValueError(f'Invalid table identifier {raw!r}')
            index += 1
            if index == len(text):
                raise ValueError(f'Empty segment in identifier {raw!r}')
    if len(segments) > _MAX_PARTS:
        raise ValueError(f'Too many identifier parts in {raw!r}')
    return segments


def _expand_bigquery_segments(
    segments: list[tuple[str, str | None]], raw: str
) -> list[tuple[str, str | None]]:
    """Split dot-separated parts inside BigQuery backtick segments."""
    quote_char = _DIALECT_QUOTE_CHARS['bigquery']
    expanded: list[tuple[str, str | None]] = []
    for content, quote in segments:
        if quote != quote_char or '.' not in content:
            expanded.append((content, quote))
            continue
        parts = content.split('.')
        if any(not part for part in parts):
            raise ValueError(f'Invalid BigQuery identifier {raw!r}')
        expanded.extend((part, quote) for part in parts)
    return expanded


def _unwrap_postgres_part(value: str) -> tuple[str, bool]:
    """Strip surrounding PostgreSQL quotes and unescape doubled quotes."""
    if (
        len(value) >= _MIN_QUOTED_LENGTH
        and value[0] == value[-1] == _DIALECT_QUOTE_CHARS['postgres']
    ):
        return value[1:-1].replace('""', '"'), True
    return value, False


def _normalize_part(value: str | None, *, quoted: bool) -> str | None:
    """Fold an unquoted identifier part to lowercase."""
    if value is None:
        return None
    if quoted:
        return value
    return value.lower()


def _table_to_dict(table: Table | None) -> dict[str, Any] | None:
    """Serialize a Table reference into a minimal JSON-safe dict."""
    if table is None:
        return None
    return {
        'conn_id': table.conn_id,
        'table_name': table.table_name,
        'project': table.project,
        'db_type': table.db_type,
        'temporary': table.temporary,
        'temp_schema': table.temp_schema,
        'temporary_mode': table.temporary_mode,
    }


@dataclass(frozen=True, slots=True)
class TableIdentifier:
    """Structured, dialect-aware table identifier."""

    name: str
    schema: str | None = None
    catalog: str | None = None
    quoted_name: bool = False
    quoted_schema: bool = False
    quoted_catalog: bool = False

    def __post_init__(self) -> None:
        if self.catalog is not None and self.schema is None:
            raise ValueError('TableIdentifier cannot specify catalog without schema')

    @property
    def parts(self) -> tuple[str, ...]:
        """Return non-empty identifier parts from widest to narrowest."""
        return tuple(
            part for part in (self.catalog, self.schema, self.name) if part is not None
        )

    @property
    def qualified_name(self) -> str:
        """Return the dot-joined identifier parts."""
        return '.'.join(self.parts)

    def normalized_key(
        self, dialect: AnalysisDialect
    ) -> tuple[str | None, str | None, str]:
        """Return a normalized lookup key for the given dialect."""
        if dialect not in SUPPORTED_DIALECTS:
            raise UnsupportedDialectError(
                f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
            )
        if dialect == 'bigquery':
            return (self.catalog, self.schema, self.name)
        return (
            _normalize_part(self.catalog, quoted=self.quoted_catalog),
            _normalize_part(self.schema, quoted=self.quoted_schema),
            _normalize_part(self.name, quoted=self.quoted_name) or '',
        )

    def with_defaults(
        self,
        *,
        default_catalog: str | None = None,
        default_schema: str | None = None,
    ) -> TableIdentifier:
        """Fill missing catalog and schema parts with provided defaults."""
        schema = self.schema if self.schema is not None else default_schema
        catalog = self.catalog
        if catalog is None and schema is not None:
            catalog = default_catalog
        if catalog == self.catalog and schema == self.schema:
            return self
        return replace(self, catalog=catalog, schema=schema)

    @classmethod
    def from_table(
        cls,
        table: Table,
        *,
        dialect: AnalysisDialect | None = None,
    ) -> TableIdentifier:
        """Build an identifier from a Table without connection lookups."""
        resolved = dialect or table.db_type
        if resolved is None and table.project:
            resolved = 'bigquery'
        if resolved == 'bigquery':
            raw_id = table.bigquery_table_id().strip('`')
            return cls.parse(raw_id, dialect='bigquery')
        raw_schema, raw_name = table.effective_postgres_name()
        name, quoted_name = _unwrap_postgres_part(raw_name)
        if raw_schema is None:
            schema, quoted_schema = None, False
        else:
            schema, quoted_schema = _unwrap_postgres_part(raw_schema)
        return cls(
            name=name,
            schema=schema,
            quoted_name=quoted_name,
            quoted_schema=quoted_schema,
        )

    @classmethod
    def parse(
        cls, raw: str, *, dialect: AnalysisDialect = 'postgres'
    ) -> TableIdentifier:
        """Parse a raw table identifier string.

        Supports unquoted one-to-three-part names, PostgreSQL double-quoted
        segments (with ``""`` escapes), and BigQuery backtick-quoted paths.
        """
        quote_char = _DIALECT_QUOTE_CHARS.get(dialect)
        if quote_char is None:
            raise UnsupportedDialectError(
                f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
            )
        segments = _split_identifier(raw, quote_char)
        if dialect == 'bigquery':
            segments = _expand_bigquery_segments(segments, raw)
        return cls._from_segments(segments, raw)

    @classmethod
    def _from_segments(
        cls, segments: list[tuple[str, str | None]], raw: str
    ) -> TableIdentifier:
        """Construct an identifier from parsed segments."""
        if len(segments) > _MAX_PARTS:
            raise ValueError(f'Too many identifier parts in {raw!r}')
        names = [content for content, _ in segments]
        quoted = [quote is not None for _, quote in segments]
        if len(segments) == 1:
            return cls(name=names[0], quoted_name=quoted[0])
        if len(segments) == _TWO_PARTS:
            return cls(
                name=names[1],
                schema=names[0],
                quoted_name=quoted[1],
                quoted_schema=quoted[0],
            )
        return cls(
            name=names[2],
            schema=names[1],
            catalog=names[0],
            quoted_name=quoted[2],
            quoted_schema=quoted[1],
            quoted_catalog=quoted[0],
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'name': self.name,
            'schema': self.schema,
            'catalog': self.catalog,
            'quoted_name': self.quoted_name,
            'quoted_schema': self.quoted_schema,
            'quoted_catalog': self.quoted_catalog,
        }


@dataclass(frozen=True, slots=True)
class BoundSource:
    """A physical table source bound to a query scope.

    Unhashable when ``table`` is set because :class:`~airsql.table.Table`
    contains mutable list fields.
    """

    identifier: TableIdentifier
    raw_identifier: TableIdentifier
    alias: str
    has_explicit_alias: bool
    scope_path: tuple[str, ...]
    scope_kind: ScopeKind
    occurrence_index: int
    table: Table | None = None
    binding_name: str | None = None
    is_schema_known: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'identifier': self.identifier.to_dict(),
            'raw_identifier': self.raw_identifier.to_dict(),
            'alias': self.alias,
            'has_explicit_alias': self.has_explicit_alias,
            'scope_path': list(self.scope_path),
            'scope_kind': self.scope_kind.value,
            'occurrence_index': self.occurrence_index,
            'table': _table_to_dict(self.table),
            'binding_name': self.binding_name,
            'is_schema_known': self.is_schema_known,
        }


@dataclass(frozen=True, slots=True)
class CTEDefinition:
    """A common table expression defined in a query."""

    name: str
    scope_path: tuple[str, ...]
    recursive: bool = False
    shadows_physical_source: bool = False
    referenced_sources: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'name': self.name,
            'scope_path': list(self.scope_path),
            'recursive': self.recursive,
            'shadows_physical_source': self.shadows_physical_source,
            'referenced_sources': list(self.referenced_sources),
        }


@dataclass(frozen=True, slots=True)
class ColumnReference:
    """A reference to a column on a specific source."""

    source: TableIdentifier
    column: str
    source_alias: str | None = None
    binding_name: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'source': self.source.to_dict(),
            'column': self.column,
            'source_alias': self.source_alias,
            'binding_name': self.binding_name,
        }


@dataclass(frozen=True, slots=True)
class OutputColumn:
    """A projected output column of a query."""

    name: str
    ordinal: int
    expression_sql: str
    is_star: bool = False
    is_computed: bool = False
    source_columns: tuple[ColumnReference, ...] = ()
    lineage_complete: bool = True

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'name': self.name,
            'ordinal': self.ordinal,
            'expression_sql': self.expression_sql,
            'is_star': self.is_star,
            'is_computed': self.is_computed,
            'source_columns': [column.to_dict() for column in self.source_columns],
            'lineage_complete': self.lineage_complete,
        }


@dataclass(frozen=True, slots=True)
class ColumnLineageEdge:
    """A lineage edge from an output column to a source column."""

    output_column: str
    source: TableIdentifier
    source_column: str
    source_alias: str | None = None
    binding_name: str | None = None
    transformation: Literal['direct', 'computed', 'unknown'] = 'direct'
    via_ctes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'output_column': self.output_column,
            'source': self.source.to_dict(),
            'source_column': self.source_column,
            'source_alias': self.source_alias,
            'binding_name': self.binding_name,
            'transformation': self.transformation,
            'via_ctes': list(self.via_ctes),
        }


@dataclass(frozen=True, slots=True)
class SQLParameter:
    """A SQL parameter placeholder found in a statement."""

    raw: str
    name: str | None
    style: ParameterStyle

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'raw': self.raw,
            'name': self.name,
            'style': self.style.value,
        }


@dataclass(frozen=True, slots=True)
class AnalysisDiagnostic:
    """A diagnostic emitted during SQL analysis."""

    code: DiagnosticCode
    severity: DiagnosticSeverity
    message: str
    scope_path: tuple[str, ...] = ()
    column: str | None = None
    source: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'code': self.code.value,
            'severity': self.severity.value,
            'message': self.message,
            'scope_path': list(self.scope_path),
            'column': self.column,
            'source': self.source,
        }


@dataclass(frozen=True, slots=True)
class TableRewrite:
    """A rewrite applied to one table reference."""

    original: TableIdentifier
    replacement: TableIdentifier
    alias: str
    implicit_alias_added: bool
    scope_path: tuple[str, ...]
    occurrence_index: int

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'original': self.original.to_dict(),
            'replacement': self.replacement.to_dict(),
            'alias': self.alias,
            'implicit_alias_added': self.implicit_alias_added,
            'scope_path': list(self.scope_path),
            'occurrence_index': self.occurrence_index,
        }


@dataclass(frozen=True, slots=True)
class RewriteResult:
    """Result of rewriting table references in a SQL statement."""

    dialect: AnalysisDialect
    original_sql: str
    rewritten_sql: str
    rewrites: tuple[TableRewrite, ...]
    preserved_ctes: tuple[str, ...]
    preserved_parameters: tuple[SQLParameter, ...]

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'dialect': self.dialect,
            'original_sql': self.original_sql,
            'rewritten_sql': self.rewritten_sql,
            'rewrites': [rewrite.to_dict() for rewrite in self.rewrites],
            'preserved_ctes': list(self.preserved_ctes),
            'preserved_parameters': [
                parameter.to_dict() for parameter in self.preserved_parameters
            ],
        }


@dataclass(frozen=True, slots=True)
class SQLAnalysisResult:
    """Complete result of analyzing a SQL statement."""

    dialect: AnalysisDialect
    statement_kind: StatementKind
    original_sql: str
    qualified_sql: str | None
    sources: tuple[BoundSource, ...]
    unique_sources: tuple[TableIdentifier, ...]
    ctes: tuple[CTEDefinition, ...]
    output_columns: tuple[OutputColumn, ...]
    lineage_edges: tuple[ColumnLineageEdge, ...]
    parameters: tuple[SQLParameter, ...]
    diagnostics: tuple[AnalysisDiagnostic, ...]
    has_unresolved_stars: bool
    has_ambiguous_columns: bool
    sqlglot_version: str

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'dialect': self.dialect,
            'statement_kind': self.statement_kind.value,
            'original_sql': self.original_sql,
            'qualified_sql': self.qualified_sql,
            'sources': [source.to_dict() for source in self.sources],
            'unique_sources': [source.to_dict() for source in self.unique_sources],
            'ctes': [cte.to_dict() for cte in self.ctes],
            'output_columns': [column.to_dict() for column in self.output_columns],
            'lineage_edges': [edge.to_dict() for edge in self.lineage_edges],
            'parameters': [parameter.to_dict() for parameter in self.parameters],
            'diagnostics': [diagnostic.to_dict() for diagnostic in self.diagnostics],
            'has_unresolved_stars': self.has_unresolved_stars,
            'has_ambiguous_columns': self.has_ambiguous_columns,
            'sqlglot_version': self.sqlglot_version,
        }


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
    'MultiStatementSQLError',
    'OutputColumn',
    'ParameterStyle',
    'RewriteResult',
    'SQLAnalysisError',
    'SQLAnalysisResult',
    'SQLParameter',
    'SQLParseError',
    'SchemaCatalogInput',
    'ScopeKind',
    'StatementKind',
    'TableColumnsInput',
    'TableIdentifier',
    'TableRewrite',
    'UnresolvedColumnError',
    'UnresolvedStarError',
    'UnsupportedDialectError',
    'UnsupportedStatementError',
]
