"""Schema catalog normalization for SQL analysis."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from airsql.analysis.types import (
    _MAX_PARTS,
    _MIN_QUOTED_LENGTH,
    _QUOTE_CHARS,
    _TWO_PARTS,
    SUPPORTED_DIALECTS,
    AnalysisDialect,
    SchemaCatalogInput,
    TableIdentifier,
    UnsupportedDialectError,
)
from airsql.async_metadata import (
    BoundedAsyncConfig,
    MetadataBatchResult,
    TableSchemaValue,
    _ensure_no_running_loop,
    lookup_table_schemas_async,
)
from airsql.schema import SchemaSpec
from airsql.table import Table

if TYPE_CHECKING:
    from airsql.async_metadata import BackendResolver, TableSchemaFetcher


def _strip_quotes(raw: str) -> tuple[str, bool]:
    """Strip matching outer quotes from one identifier component."""
    text = raw.strip()
    if (
        len(text) >= _MIN_QUOTED_LENGTH
        and text[0] == text[-1]
        and text[0] in _QUOTE_CHARS
    ):
        inner = text[1:-1]
        if text[0] == '"':
            inner = inner.replace('""', '"')
        return inner, True
    return text, False


def _normalize_column_name(raw: str) -> tuple[str, bool]:
    """Return a normalized column name and whether it was quoted."""
    name, quoted = _strip_quotes(raw)
    if not name:
        raise ValueError('Column name must not be empty')
    return name, quoted


def _normalize_type(raw_type: object) -> str:
    """Normalize a type string, falling back to ``UNKNOWN``."""
    text = '' if raw_type is None else str(raw_type).strip()
    if not text or text.lower() == 'unknown':
        return 'UNKNOWN'
    return text


def _is_sequence(value: object) -> bool:
    """Return True for non-string sequences."""
    return isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray)
    )


def _is_table_columns(value: object) -> bool:
    """Return True when ``value`` describes table columns directly."""
    if isinstance(value, SchemaSpec):
        return True
    if isinstance(value, Mapping):
        return all(
            isinstance(key, str) and isinstance(item, str)
            for key, item in value.items()
        )
    return _is_sequence(value)


def _parse_columns(
    value: object,
) -> tuple[tuple[tuple[str, str], ...], frozenset[str]]:
    """Convert supported column inputs into normalized column pairs."""
    if isinstance(value, SchemaSpec):
        columns = tuple(
            (
                column.name,
                _normalize_type(column.raw_type or column.canonical_type.value),
            )
            for column in value.columns
        )
        quoted = frozenset(
            column.name
            for column in value.columns
            if not column.name.isidentifier() or column.name != column.name.lower()
        )
        return columns, quoted
    pairs: list[tuple[str, str]] = []
    quoted: set[str] = set()
    if isinstance(value, Mapping):
        for raw_name, raw_type in value.items():
            name, is_quoted = _normalize_column_name(str(raw_name))
            pairs.append((name, _normalize_type(raw_type)))
            if is_quoted:
                quoted.add(name)
        return tuple(pairs), frozenset(quoted)
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        for raw_name in value:
            name, is_quoted = _normalize_column_name(str(raw_name))
            pairs.append((name, 'UNKNOWN'))
            if is_quoted:
                quoted.add(name)
        return tuple(pairs), frozenset(quoted)
    raise ValueError(f'Unsupported table columns input: {value!r}')


def _make_schema(identifier: TableIdentifier, value: object) -> NormalizedTableSchema:
    """Build a normalized table schema from column input."""
    columns, quoted = _parse_columns(value)
    return NormalizedTableSchema(
        identifier=identifier, columns=columns, quoted_columns=quoted
    )


@dataclass(frozen=True, slots=True)
class NormalizedTableSchema:
    """Normalized column metadata for a single table."""

    identifier: TableIdentifier
    columns: tuple[tuple[str, str], ...]
    quoted_columns: frozenset[str] = frozenset()

    @property
    def column_names(self) -> tuple[str, ...]:
        """Return column names in declaration order."""
        return tuple(name for name, _ in self.columns)

    def has_column(
        self,
        column: str,
        *,
        dialect: AnalysisDialect,
        quoted: bool = False,
    ) -> bool:
        """Return whether the table contains ``column``.

        BigQuery column names match case-insensitively. PostgreSQL preserves
        case for quoted names and folds unquoted names to lowercase.
        """
        if dialect == 'bigquery':
            target = column.lower()
            return any(name.lower() == target for name, _ in self.columns)
        target_name = column if quoted else column.lower()
        for name in self.column_names:
            stored = name if name in self.quoted_columns else name.lower()
            if stored == target_name:
                return True
        return False

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'identifier': self.identifier.to_dict(),
            'columns': {name: col_type for name, col_type in self.columns},
            'quoted_columns': sorted(self.quoted_columns),
        }


def _component(raw: str, dialect: AnalysisDialect) -> tuple[str, bool]:
    """Parse a single identifier component into name and quote state."""
    parsed = TableIdentifier.parse(raw, dialect=dialect)
    if parsed.schema is not None or parsed.catalog is not None:
        raise ValueError(f'Expected a single identifier component: {raw!r}')
    return parsed.name, parsed.quoted_name


def _nested_identifier(
    parts: tuple[str, ...], dialect: AnalysisDialect
) -> TableIdentifier:
    """Build an identifier from one to three components."""
    if not 1 <= len(parts) <= _MAX_PARTS:
        raise ValueError(f'Invalid identifier parts: {parts!r}')
    parsed = [_component(part, dialect) for part in parts]
    if len(parsed) == 1:
        return TableIdentifier(name=parsed[0][0], quoted_name=parsed[0][1])
    if len(parsed) == _TWO_PARTS:
        return TableIdentifier(
            name=parsed[1][0],
            schema=parsed[0][0],
            quoted_name=parsed[1][1],
            quoted_schema=parsed[0][1],
        )
    return TableIdentifier(
        name=parsed[2][0],
        schema=parsed[1][0],
        catalog=parsed[0][0],
        quoted_name=parsed[2][1],
        quoted_schema=parsed[1][1],
        quoted_catalog=parsed[0][1],
    )


def _collect_three_level(
    catalog_key: str,
    schema_key: str,
    tables: Mapping[object, object],
    *,
    dialect: AnalysisDialect,
) -> list[NormalizedTableSchema]:
    """Collect entries from ``{table: columns}`` under catalog and schema."""
    entries: list[NormalizedTableSchema] = []
    for table_key, columns_value in tables.items():
        if not isinstance(table_key, str):
            raise TypeError(f'Unsupported table key: {table_key!r}')
        identifier = _nested_identifier((catalog_key, schema_key, table_key), dialect)
        entries.append(_make_schema(identifier, columns_value))
    return entries


def _collect_nested(
    outer_key: str,
    value: Mapping[object, object],
    *,
    dialect: AnalysisDialect,
) -> list[NormalizedTableSchema]:
    """Collect entries from a two- or three-level nested mapping."""
    entries: list[NormalizedTableSchema] = []
    for inner_key, inner_value in value.items():
        if not isinstance(inner_key, str):
            raise TypeError(f'Unsupported schema key: {inner_key!r}')
        if _is_table_columns(inner_value):
            identifier = _nested_identifier((outer_key, inner_key), dialect)
            entries.append(_make_schema(identifier, inner_value))
        elif isinstance(inner_value, Mapping):
            entries.extend(
                _collect_three_level(outer_key, inner_key, inner_value, dialect=dialect)
            )
        else:
            raise TypeError(
                f'Unsupported schema entry for {inner_key!r}: {inner_value!r}'
            )
    return entries


def _collect_entries(
    key: object, value: object, *, dialect: AnalysisDialect
) -> list[NormalizedTableSchema]:
    """Collect catalog entries for one top-level mapping item."""
    if isinstance(key, Table):
        identifier = TableIdentifier.from_table(key, dialect=dialect)
        return [_make_schema(identifier, value)]
    if isinstance(key, TableIdentifier):
        return [_make_schema(key, value)]
    if not isinstance(key, str):
        raise TypeError(f'Unsupported schema catalog key: {key!r}')
    if _is_table_columns(value):
        identifier = TableIdentifier.parse(key, dialect=dialect)
        return [_make_schema(identifier, value)]
    if not isinstance(value, Mapping):
        raise TypeError(f'Unsupported schema specification for {key!r}: {value!r}')
    return _collect_nested(key, value, dialect=dialect)


def _apply_defaults(
    entry: NormalizedTableSchema,
    *,
    default_catalog: str | None,
    default_schema: str | None,
) -> NormalizedTableSchema:
    """Fill missing catalog/schema parts on a catalog entry."""
    identifier = entry.identifier.with_defaults(
        default_catalog=default_catalog, default_schema=default_schema
    )
    if identifier is entry.identifier:
        return entry
    return replace(entry, identifier=identifier)


def _quote_postgres(name: str) -> str:
    """Quote a PostgreSQL identifier part and escape embedded quotes."""
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def _mapping_key(name: str, *, quoted: bool, dialect: AnalysisDialect) -> str:
    """Format an identifier part for a SQLGlot mapping schema."""
    if dialect == 'bigquery':
        return name
    if quoted:
        return _quote_postgres(name)
    folded = name.lower()
    if folded.isidentifier():
        return folded
    return _quote_postgres(folded)


def _insert_mapping_entry(
    mapping: dict[str, Any],
    table: NormalizedTableSchema,
    dialect: AnalysisDialect,
) -> None:
    """Insert one table schema into a SQLGlot-style nested mapping."""
    identifier = table.identifier
    column_map = {
        _mapping_key(
            name, quoted=name in table.quoted_columns, dialect=dialect
        ): _normalize_type(col_type)
        for name, col_type in table.columns
    }
    path: list[str] = []
    if identifier.catalog is not None and identifier.schema is not None:
        path.append(
            _mapping_key(
                identifier.catalog,
                quoted=identifier.quoted_catalog,
                dialect=dialect,
            )
        )
    if identifier.schema is not None:
        path.append(
            _mapping_key(
                identifier.schema,
                quoted=identifier.quoted_schema,
                dialect=dialect,
            )
        )
    path.append(
        _mapping_key(identifier.name, quoted=identifier.quoted_name, dialect=dialect)
    )
    node = mapping
    for key in path[:-1]:
        node = node.setdefault(key, {})
    node[path[-1]] = column_map


def _catalog_items(schema: SchemaCatalogInput) -> list[tuple[object, object]]:
    """Normalize schema catalog input into ``(table, columns)`` pairs."""
    if isinstance(schema, Mapping):
        return [(key, value) for key, value in schema.items()]
    items: list[tuple[object, object]] = []
    for item in schema:
        if len(item) != _TWO_PARTS:
            raise ValueError(f'Expected a (table, columns) pair: {item!r}')
        key, value = item
        items.append((key, value))
    return items


@dataclass(frozen=True, slots=True)
class NormalizedSchemaCatalog:
    """Immutable catalog of normalized table schemas."""

    tables: tuple[NormalizedTableSchema, ...] = ()

    def __bool__(self) -> bool:
        """Return True when at least one table schema is present."""
        return bool(self.tables)

    @classmethod
    def from_input(
        cls,
        schema: SchemaCatalogInput | None,
        *,
        dialect: AnalysisDialect,
        default_catalog: str | None = None,
        default_schema: str | None = None,
    ) -> NormalizedSchemaCatalog:
        """Build a catalog from flat or nested user-provided schemas.

        Accepts flat ``{table: columns}`` mappings, two-level
        ``{schema: {table: columns}}`` mappings, three-level
        ``{catalog: {schema: {table: columns}}}`` mappings, or a sequence of
        ``(table, columns)`` pairs. Table keys may be strings,
        :class:`TableIdentifier`, or :class:`~airsql.table.Table` (hashable
        keys in mappings, or any key in pair sequences). Duplicate table keys
        use last-wins semantics.
        """
        if dialect not in SUPPORTED_DIALECTS:
            raise UnsupportedDialectError(
                f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
            )
        if not schema:
            return cls()
        entries: list[NormalizedTableSchema] = []
        for key, value in _catalog_items(schema):
            entries.extend(_collect_entries(key, value, dialect=dialect))
        if default_catalog is not None or default_schema is not None:
            entries = [
                _apply_defaults(
                    entry,
                    default_catalog=default_catalog,
                    default_schema=default_schema,
                )
                for entry in entries
            ]
        deduped: dict[tuple[str | None, str | None, str], NormalizedTableSchema] = {}
        for entry in entries:
            deduped[entry.identifier.normalized_key(dialect)] = entry
        return cls(tables=tuple(deduped.values()))

    def lookup(
        self,
        identifier: TableIdentifier,
        *,
        dialect: AnalysisDialect,
        default_catalog: str | None = None,
        default_schema: str | None = None,
    ) -> NormalizedTableSchema | None:
        """Find a table schema matching ``identifier``."""
        candidates = (
            identifier.with_defaults(
                default_catalog=default_catalog,
                default_schema=default_schema,
            ),
            identifier,
        )
        for candidate in candidates:
            key = candidate.normalized_key(dialect)
            for table in self.tables:
                if table.identifier.normalized_key(dialect) == key:
                    return table
        return None

    def has_column(
        self,
        identifier: TableIdentifier,
        column: str,
        *,
        dialect: AnalysisDialect,
        default_catalog: str | None = None,
        default_schema: str | None = None,
        quoted: bool = False,
    ) -> bool | None:
        """Return whether ``identifier`` defines ``column``, or None if unknown."""
        table = self.lookup(
            identifier,
            dialect=dialect,
            default_catalog=default_catalog,
            default_schema=default_schema,
        )
        if table is None:
            return None
        return table.has_column(column, dialect=dialect, quoted=quoted)

    def to_sqlglot_mapping_dict(self, dialect: AnalysisDialect) -> dict[str, Any]:
        """Return a nested mapping suitable for SQLGlot's MappingSchema."""
        if dialect not in SUPPORTED_DIALECTS:
            raise UnsupportedDialectError(
                f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
            )
        mapping: dict[str, Any] = {}
        for table in self.tables:
            _insert_mapping_entry(mapping, table, dialect)
        return mapping

    def to_schema_input(self) -> tuple[tuple[TableIdentifier, dict[str, str]], ...]:
        """Return ``(identifier, columns_dict)`` pairs for analysis entry points."""
        return tuple((table.identifier, dict(table.columns)) for table in self.tables)

    @classmethod
    async def from_tables_async(
        cls,
        tables: Sequence[Table],
        *,
        dialect: AnalysisDialect,
        fetcher: TableSchemaFetcher | None = None,
        backend_resolver: BackendResolver | None = None,
        default_catalog: str | None = None,
        default_schema: str | None = None,
        config: BoundedAsyncConfig | None = None,
    ) -> SchemaCatalogLookupResult:
        """Fetch table schemas concurrently and build a normalized catalog."""
        if dialect not in SUPPORTED_DIALECTS:
            raise UnsupportedDialectError(
                f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
            )
        table_list = tuple(tables)
        batch = await lookup_table_schemas_async(
            table_list,
            fetcher=fetcher,
            backend_resolver=backend_resolver,
            config=config,
        )
        pairs: list[tuple[Table, TableSchemaValue]] = []
        for item in batch.items:
            if not item.ok or item.value is None:
                continue
            is_non_empty = (
                bool(item.value.columns)
                if isinstance(item.value, SchemaSpec)
                else bool(item.value)
            )
            if is_non_empty:
                pairs.append((table_list[item.index], item.value))
        catalog = cls.from_input(
            pairs,
            dialect=dialect,
            default_catalog=default_catalog,
            default_schema=default_schema,
        )
        return SchemaCatalogLookupResult(catalog=catalog, batch=batch)

    @classmethod
    def from_tables(
        cls,
        tables: Sequence[Table],
        *,
        dialect: AnalysisDialect,
        fetcher: TableSchemaFetcher | None = None,
        backend_resolver: BackendResolver | None = None,
        default_catalog: str | None = None,
        default_schema: str | None = None,
        config: BoundedAsyncConfig | None = None,
    ) -> SchemaCatalogLookupResult:
        """Synchronously fetch table schemas concurrently and build a catalog."""
        if dialect not in SUPPORTED_DIALECTS:
            raise UnsupportedDialectError(
                f'Unsupported SQL dialect: {dialect!r}', dialect=dialect
            )
        _ensure_no_running_loop(
            'NormalizedSchemaCatalog.from_tables',
            'NormalizedSchemaCatalog.from_tables_async',
        )
        return asyncio.run(
            cls.from_tables_async(
                tables,
                dialect=dialect,
                fetcher=fetcher,
                backend_resolver=backend_resolver,
                default_catalog=default_catalog,
                default_schema=default_schema,
                config=config,
            )
        )


@dataclass(frozen=True, slots=True)
class SchemaCatalogLookupResult:
    """Result of resolving a normalized schema catalog from table references."""

    catalog: NormalizedSchemaCatalog
    batch: MetadataBatchResult[TableSchemaValue]

    @property
    def all_succeeded(self) -> bool:
        """Return True when every table schema lookup succeeded."""
        return self.batch.all_succeeded

    @property
    def failed_tables(self) -> tuple[str, ...]:
        """Return keys for table lookups that did not succeed."""
        return tuple(item.key for item in self.batch.items if not item.ok)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'catalog': [table.to_dict() for table in self.catalog.tables],
            'batch': self.batch.to_dict(),
            'all_succeeded': self.all_succeeded,
            'failed_tables': list(self.failed_tables),
        }


__all__ = [
    'NormalizedSchemaCatalog',
    'NormalizedTableSchema',
    'SchemaCatalogLookupResult',
]
