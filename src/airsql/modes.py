"""Algebraic mode models and operation summary types for AirSQL."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from airsql.enums import BigQueryExportFormat, PostgresExportFormat

DEFAULT_AUDIT_EXCLUDE_COLS: frozenset[str] = frozenset({
    'created_at',
    'updated_at',
    'criado_em',
    'atualizado_em',
})


@dataclass(frozen=True, slots=True)
class Append:
    """Append rows to the destination table."""


@dataclass(frozen=True, slots=True)
class Replace:
    """Replace contents of the destination table."""

    truncate: bool = False


@dataclass(frozen=True, slots=True)
class FailIfExists:
    """Fail the operation if the destination table already exists."""


@dataclass(frozen=True, slots=True)
class Merge:
    """Merge rows into the destination table by conflict columns."""

    conflict_columns: tuple[str, ...]
    update_columns: tuple[str, ...] | None = None
    pre_truncate: bool = False
    update_where: str | None = None


@dataclass(frozen=True, slots=True)
class ExecuteDDL:
    """Execute a DDL statement without loading rows."""


type WriteMode = Append | Replace | FailIfExists | Merge | ExecuteDDL


@dataclass(frozen=True, slots=True)
class TableSource:
    """Source specification backed by an existing table and optional filter."""

    table: str
    where: str | None = None


@dataclass(frozen=True, slots=True)
class QuerySource:
    """Source specification backed by a custom SQL query."""

    sql: str


type SourceSpec = TableSource | QuerySource


@dataclass(frozen=True, slots=True)
class LoadAppend:
    """Load data by appending rows."""


@dataclass(frozen=True, slots=True)
class LoadReplace:
    """Load data by replacing existing table contents."""


@dataclass(frozen=True, slots=True)
class LoadUpsert:
    """Load data by upserting on conflict columns."""

    conflict_columns: tuple[str, ...]
    exclude_update_columns: frozenset[str] = DEFAULT_AUDIT_EXCLUDE_COLS
    update_where: str | None = None


@dataclass(frozen=True, slots=True)
class LoadPartitionSwap:
    """Load data by swapping a target partition."""

    column: str
    pg_type: str | None = None


@dataclass(frozen=True, slots=True)
class LoadDeleteInsert:
    """Load data by deleting matching rows before inserting."""

    where: str


type LoadStrategy = (
    LoadAppend | LoadReplace | LoadUpsert | LoadPartitionSwap | LoadDeleteInsert
)


@dataclass(frozen=True, slots=True)
class RequireExisting:
    """Require the destination table to already exist."""


@dataclass(frozen=True, slots=True)
class CreateTable:
    """Create or evolve the destination table when loading."""

    create_if_empty: bool = False
    type_overrides: Mapping[str, str] = field(default_factory=dict)
    source_schema: Mapping[str, str] = field(default_factory=dict)
    primary_key: tuple[str, ...] = ()
    evolve_schema: bool = False


type TableCreation = RequireExisting | CreateTable


@dataclass(frozen=True, slots=True)
class CopyStream:
    """PostgreSQL COPY streaming export configuration."""

    fmt: PostgresExportFormat = PostgresExportFormat.CSV
    via_temp_file: bool = False
    include_header: bool = True
    delimiter: str = ','
    quote: str = '"'
    escape: str = '"'
    null: str = ''


@dataclass(frozen=True, slots=True)
class ArrowExport:
    """PyArrow-based batch export configuration."""

    fmt: PostgresExportFormat | BigQueryExportFormat = BigQueryExportFormat.PARQUET
    batch_size: int = 50_000
    shard_size_mb: float | None = None


type ExportEngine = CopyStream | ArrowExport


@dataclass(frozen=True, slots=True)
class OperationSummary:
    """Immutable metrics and validation summary for data operations."""

    operation_type: str
    rows_extracted: int = 0
    rows_loaded: int = 0
    rows_skipped: int = 0
    duration_seconds: float = 0.0
    file_size_mb: float | None = None
    format_used: str = 'parquet'
    validation_errors: tuple[str, ...] = ()
    validation_warnings: tuple[str, ...] = ()
    dry_run: bool = False
    bytes_processed: int | None = None

    def to_log_summary(self) -> str:
        """Format operation metrics and validation results for logging."""
        prefix = '[DRY RUN] ' if self.dry_run else ''
        lines = [
            f'{prefix}Operation: {self.operation_type}',
            f'  Rows extracted: {self.rows_extracted}',
            f'  Rows loaded: {self.rows_loaded}',
        ]
        if self.rows_skipped > 0:
            lines.append(f'  Rows skipped: {self.rows_skipped}')
        lines.extend([
            f'  Duration: {self.duration_seconds:.2f}s',
            f'  Format: {self.format_used}',
        ])
        if self.file_size_mb is not None:
            lines.append(f'  File size: {self.file_size_mb:.2f} MB')
        if self.bytes_processed is not None:
            lines.append(f'  Bytes processed: {self.bytes_processed}')
        if self.validation_errors:
            lines.append('  Validation errors:')
            lines.extend(f'    - {err}' for err in self.validation_errors)
        if self.validation_warnings:
            lines.append('  Validation warnings:')
            lines.extend(f'    - {warn}' for warn in self.validation_warnings)
        if self.dry_run:
            lines.append('  [DRY RUN] No actual data written')
        return '\n'.join(lines)

    def to_dict(self) -> dict[str, Any]:
        """Convert summary metrics to a JSON-serializable dictionary."""
        return {
            'operation_type': self.operation_type,
            'rows_extracted': self.rows_extracted,
            'rows_loaded': self.rows_loaded,
            'rows_skipped': self.rows_skipped,
            'duration_seconds': round(self.duration_seconds, 2),
            'file_size_mb': (
                round(self.file_size_mb, 2) if self.file_size_mb is not None else None
            ),
            'bytes_processed': self.bytes_processed,
            'format_used': self.format_used,
            'validation_errors': list(self.validation_errors),
            'validation_warnings': list(self.validation_warnings),
            'dry_run': self.dry_run,
        }


__all__ = [
    'DEFAULT_AUDIT_EXCLUDE_COLS',
    'Append',
    'ArrowExport',
    'CopyStream',
    'CreateTable',
    'ExecuteDDL',
    'ExportEngine',
    'FailIfExists',
    'LoadAppend',
    'LoadDeleteInsert',
    'LoadPartitionSwap',
    'LoadReplace',
    'LoadStrategy',
    'LoadUpsert',
    'Merge',
    'OperationSummary',
    'QuerySource',
    'Replace',
    'RequireExisting',
    'SourceSpec',
    'TableCreation',
    'TableSource',
    'WriteMode',
]
