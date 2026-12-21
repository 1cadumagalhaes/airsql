"""Algebraic mode models and operation summary types for AirSQL."""

from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

from airsql.enums import PostgresExportFormat

DEFAULT_AUDIT_EXCLUDE_COLS: frozenset[str] = frozenset({
    'created_at',
    'updated_at',
    'criado_em',
    'atualizado_em',
})


@dataclass(frozen=True, slots=True)
class Append:
    pass


type ReplaceMode = Literal['truncate', 'reader_safe']
type WriterLockMode = Literal['serialize', 'fail_fast']
type CheckPhase = Literal['pre_publish', 'post_publish']
type PublicationStrategy = Literal['auto', 'in_place', 'swap']


@dataclass(frozen=True, slots=True)
class Replace:
    truncate: bool = False
    reader_safe: bool = False
    writer_lock: WriterLockMode = 'serialize'
    allow_empty_snapshot: bool = True

    def __post_init__(self) -> None:
        if self.truncate and self.reader_safe:
            raise ValueError(
                'Replace cannot set both truncate=True and reader_safe=True'
            )
        if self.writer_lock not in {'serialize', 'fail_fast'}:
            raise ValueError(
                f'Invalid writer_lock {self.writer_lock!r}; '
                "expected 'serialize' or 'fail_fast'"
            )


@dataclass(frozen=True, slots=True)
class FailIfExists:
    pass


@dataclass(frozen=True, slots=True)
class Merge:
    conflict_columns: tuple[str, ...]
    update_columns: tuple[str, ...] | None = None
    pre_truncate: bool = False
    update_where: str | None = None


@dataclass(frozen=True, slots=True)
class DeleteInsert:
    where: str


@dataclass(frozen=True, slots=True)
class ExecuteDDL:
    pass


type WriteMode = Append | Replace | FailIfExists | Merge | DeleteInsert | ExecuteDDL


@dataclass(frozen=True, slots=True)
class TableSource:
    table: str
    where: str | None = None


@dataclass(frozen=True, slots=True)
class QuerySource:
    sql: str


type SourceSpec = TableSource | QuerySource


@dataclass(frozen=True, slots=True)
class LoadAppend:
    pass


@dataclass(frozen=True, slots=True)
class LoadReplace:
    pass


class ConcurrentSnapshotReplaceError(RuntimeError):
    """Raised when fail_fast writer locking finds an active snapshot replace."""


@dataclass(frozen=True, slots=True)
class LoadReaderSafeReplace:
    writer_lock: WriterLockMode = 'serialize'
    allow_empty_snapshot: bool = True

    def __post_init__(self) -> None:
        if self.writer_lock not in {'serialize', 'fail_fast'}:
            raise ValueError(
                f'Invalid writer_lock {self.writer_lock!r}; '
                "expected 'serialize' or 'fail_fast'"
            )


@dataclass(frozen=True, slots=True)
class LoadUpsert:
    conflict_columns: tuple[str, ...]
    exclude_update_columns: frozenset[str] = DEFAULT_AUDIT_EXCLUDE_COLS
    update_where: str | None = None


@dataclass(frozen=True, slots=True)
class LoadPartitionSwap:
    column: str
    pg_type: str | None = None


@dataclass(frozen=True, slots=True)
class LoadDeleteInsert:
    where: str


type LoadStrategy = (
    LoadAppend
    | LoadReplace
    | LoadReaderSafeReplace
    | LoadUpsert
    | LoadPartitionSwap
    | LoadDeleteInsert
)


@dataclass(frozen=True, slots=True)
class RequireExisting:
    pass


@dataclass(frozen=True, slots=True)
class CreateTable:
    create_if_empty: bool = False
    type_overrides: Mapping[str, str] = field(default_factory=dict)
    source_schema: Mapping[str, str] = field(default_factory=dict)
    primary_key: tuple[str, ...] = ()
    evolve_schema: bool = False


type TableCreation = RequireExisting | CreateTable


@dataclass(frozen=True, slots=True)
class CopyStream:
    fmt: PostgresExportFormat = PostgresExportFormat.CSV
    via_temp_file: bool = False
    include_header: bool = True
    delimiter: str = ','
    quote: str = '"'
    escape: str = '"'
    null: str = ''
    shard_size_mb: float | None = None


type ExportEngine = CopyStream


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
        p = '[DRY RUN] ' if self.dry_run else ''
        lines = [
            f'{p}Operation: {self.operation_type}',
            f'  Rows extracted: {self.rows_extracted}',
            f'  Rows loaded: {self.rows_loaded}',
            f'  Duration: {self.duration_seconds:.2f}s',
            f'  Format: {self.format_used}',
        ]
        if self.rows_skipped > 0:
            lines.insert(3, f'  Rows skipped: {self.rows_skipped}')
        if self.file_size_mb is not None:
            lines.append(f'  File size: {self.file_size_mb:.2f} MB')
        if self.bytes_processed is not None:
            lines.append(f'  Bytes processed: {self.bytes_processed}')
        for lbl, items in (
            ('errors', self.validation_errors),
            ('warnings', self.validation_warnings),
        ):
            if items:
                lines.extend([f'  Validation {lbl}:', *(f'    - {x}' for x in items)])
        return '\n'.join(
            [*lines, '  [DRY RUN] No actual data written'] if self.dry_run else lines
        )

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d['duration_seconds'] = round(self.duration_seconds, 2)
        if self.file_size_mb is not None:
            d['file_size_mb'] = round(self.file_size_mb, 2)
        d['validation_errors'], d['validation_warnings'] = (
            list(self.validation_errors),
            list(self.validation_warnings),
        )
        return d
