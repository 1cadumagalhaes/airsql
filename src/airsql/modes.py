"""Algebraic mode models and operation summary types for AirSQL."""

import re
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from airsql.enums import PostgresExportFormat

DEFAULT_AUDIT_EXCLUDE_COLS: frozenset[str] = frozenset({
    'created_at',
    'updated_at',
    'criado_em',
    'atualizado_em',
})

_SCD2_RESERVED_COLUMNS: frozenset[str] = frozenset({
    '_airsql_scd2_eff_at',
    '_airsql_scd2_action',
    '_airsql_scd2_op',
    '_airsql_scd2_rn',
})
_ASCII_CONTROL_UPPER = 0x20
_ASCII_DEL = 0x7F
_ISO_TZ_SUFFIX_RE = re.compile(r'\d(?:[Zz]|[+-]\d{2}(?::?\d{2})?)$')

type SCD2DuplicateKeyPolicy = Literal['error', 'deduplicate_latest']
type SCD2LateArrivalPolicy = Literal['error', 'ignore']


def validate_scd2_identifier(name: str, *, field_name: str) -> str:
    """Validate an SCD2 column identifier name."""
    if not isinstance(name, str) or not name or name != name.strip():
        raise ValueError(
            f'{field_name} must be a non-empty string without leading or trailing whitespace'
        )
    if any(ord(ch) < _ASCII_CONTROL_UPPER or ord(ch) == _ASCII_DEL for ch in name):
        raise ValueError(f'{field_name} must not contain control characters')
    return name


def normalize_scd2_timestamp(value: datetime | str, *, field_name: str) -> str:
    """Normalize a timezone-aware datetime or ISO-8601 string to UTC ISO-8601."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f'{field_name} must be timezone-aware')
        return value.astimezone(UTC).isoformat()
    if isinstance(value, str):
        raw = value.strip()
        if not raw or _ISO_TZ_SUFFIX_RE.search(raw) is None:
            raise ValueError(
                f'{field_name} must be a non-empty ISO-8601 timestamp with an explicit timezone offset or trailing Z'
            )
        if raw.endswith('z'):
            raw = f'{raw[:-1]}Z'
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise ValueError(
                f'{field_name} must be a valid ISO-8601 timestamp: {exc}'
            ) from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError(
                f'{field_name} must include an explicit timezone offset or trailing Z'
            )
        return parsed.astimezone(UTC).isoformat()
    raise ValueError(
        f'{field_name} must be a timezone-aware datetime or ISO-8601 string'
    )


def _normalize_scd2_columns(
    values: Sequence[str], *, field_name: str
) -> tuple[str, ...]:
    if isinstance(values, (str, bytes, bytearray)) or not isinstance(values, Sequence):
        raise ValueError(  # noqa: TRY004
            f'{field_name} must be a sequence of column names, not {type(values).__name__}'
        )
    normalized = tuple(
        validate_scd2_identifier(item, field_name=field_name) for item in values
    )
    if not normalized:
        raise ValueError(f'{field_name} must contain at least one column')
    seen: set[str] = set()
    for col in normalized:
        if col in seen:
            raise ValueError(f'{field_name} contains duplicate column {col!r}')
        seen.add(col)
    return normalized


def _validate_scd2_layout(
    *,
    business_keys: tuple[str, ...],
    tracked_columns: tuple[str, ...] | None,
    deduplicate_order_by: tuple[str, ...] | None,
    valid_from_column: str,
    valid_to_column: str,
    is_current_column: str | None,
    effective_at_column: str | None,
) -> None:
    all_cols = [
        *business_keys,
        *(tracked_columns or ()),
        *(deduplicate_order_by or ()),
        valid_from_column,
        valid_to_column,
        *((is_current_column,) if is_current_column is not None else ()),
        *((effective_at_column,) if effective_at_column is not None else ()),
    ]
    reserved_used = sorted(_SCD2_RESERVED_COLUMNS.intersection(all_cols))
    if reserved_used:
        raise ValueError(
            f'SCD2 configuration uses reserved internal column(s): {reserved_used}'
        )

    history_cols = [valid_from_column, valid_to_column]
    if is_current_column is not None:
        history_cols.append(is_current_column)
    history_set = set(history_cols)
    if len(history_set) != len(history_cols):
        raise ValueError(
            'SCD2 history columns (valid_from_column, valid_to_column, is_current_column) must be distinct'
        )

    bk_set = set(business_keys)
    tracked_set = set(tracked_columns) if tracked_columns is not None else set()
    if bk_set & history_set:
        raise ValueError(
            f'business_keys cannot overlap history columns: {sorted(bk_set & history_set)}'
        )
    if tracked_set & history_set:
        raise ValueError(
            f'tracked_columns cannot overlap history columns: {sorted(tracked_set & history_set)}'
        )
    if bk_set & tracked_set:
        raise ValueError(
            f'business_keys cannot overlap tracked_columns: {sorted(bk_set & tracked_set)}'
        )
    if effective_at_column is not None:
        forbidden = bk_set | tracked_set | {valid_to_column}
        if is_current_column is not None:
            forbidden.add(is_current_column)
        if effective_at_column in forbidden:
            raise ValueError(
                f'effective_at_column {effective_at_column!r} cannot collide with '
                'business_keys, tracked_columns, valid_to_column, or is_current_column'
            )


def _validate_scd2_policies_and_times(
    *,
    effective_at: datetime | str | None,
    effective_at_column: str | None,
    open_valid_to: datetime | str | None,
    duplicate_key_policy: SCD2DuplicateKeyPolicy,
    late_arrival_policy: SCD2LateArrivalPolicy,
    deduplicate_order_by: tuple[str, ...] | None,
) -> tuple[str | None, str | None]:
    if effective_at is not None and effective_at_column is not None:
        raise ValueError(
            'SCD2 cannot specify both effective_at and effective_at_column'
        )
    if duplicate_key_policy not in {'error', 'deduplicate_latest'}:
        raise ValueError(
            f'Invalid duplicate_key_policy {duplicate_key_policy!r}; '
            "expected 'error' or 'deduplicate_latest'"
        )
    if late_arrival_policy not in {'error', 'ignore'}:
        raise ValueError(
            f'Invalid late_arrival_policy {late_arrival_policy!r}; '
            "expected 'error' or 'ignore'"
        )
    if (
        duplicate_key_policy == 'deduplicate_latest'
        and effective_at_column is None
        and deduplicate_order_by is None
    ):
        raise ValueError(
            "duplicate_key_policy='deduplicate_latest' requires effective_at_column or deduplicate_order_by"
        )
    eff_iso = (
        None
        if effective_at is None
        else normalize_scd2_timestamp(effective_at, field_name='effective_at')
    )
    open_iso = (
        None
        if open_valid_to is None
        else normalize_scd2_timestamp(open_valid_to, field_name='open_valid_to')
    )
    if (
        eff_iso is not None
        and open_iso is not None
        and (datetime.fromisoformat(eff_iso) >= datetime.fromisoformat(open_iso))
    ):
        raise ValueError('effective_at must be strictly earlier than open_valid_to')
    return eff_iso, open_iso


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


@dataclass(frozen=True, slots=True)
class SCD2:
    """Declarative Slowly Changing Dimension Type 2 write mode."""

    business_keys: tuple[str, ...]
    tracked_columns: tuple[str, ...] | None = None
    valid_from_column: str = 'valid_from'
    valid_to_column: str = 'valid_to'
    open_valid_to: datetime | str | None = None
    is_current_column: str | None = 'is_current'
    effective_at: datetime | str | None = None
    effective_at_column: str | None = None
    duplicate_key_policy: SCD2DuplicateKeyPolicy = 'error'
    late_arrival_policy: SCD2LateArrivalPolicy = 'error'
    deduplicate_order_by: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        business_keys = _normalize_scd2_columns(
            self.business_keys, field_name='business_keys'
        )
        tracked_columns = (
            None
            if self.tracked_columns is None
            else _normalize_scd2_columns(
                self.tracked_columns, field_name='tracked_columns'
            )
        )
        deduplicate_order_by = (
            None
            if self.deduplicate_order_by is None
            else _normalize_scd2_columns(
                self.deduplicate_order_by, field_name='deduplicate_order_by'
            )
        )
        valid_from_column = validate_scd2_identifier(
            self.valid_from_column, field_name='valid_from_column'
        )
        valid_to_column = validate_scd2_identifier(
            self.valid_to_column, field_name='valid_to_column'
        )
        is_current_column = (
            None
            if self.is_current_column is None
            else validate_scd2_identifier(
                self.is_current_column, field_name='is_current_column'
            )
        )
        effective_at_column = (
            None
            if self.effective_at_column is None
            else validate_scd2_identifier(
                self.effective_at_column, field_name='effective_at_column'
            )
        )
        _validate_scd2_layout(
            business_keys=business_keys,
            tracked_columns=tracked_columns,
            deduplicate_order_by=deduplicate_order_by,
            valid_from_column=valid_from_column,
            valid_to_column=valid_to_column,
            is_current_column=is_current_column,
            effective_at_column=effective_at_column,
        )
        eff_iso, open_iso = _validate_scd2_policies_and_times(
            effective_at=self.effective_at,
            effective_at_column=effective_at_column,
            open_valid_to=self.open_valid_to,
            duplicate_key_policy=self.duplicate_key_policy,
            late_arrival_policy=self.late_arrival_policy,
            deduplicate_order_by=deduplicate_order_by,
        )
        object.__setattr__(self, 'business_keys', business_keys)
        object.__setattr__(self, 'tracked_columns', tracked_columns)
        object.__setattr__(self, 'deduplicate_order_by', deduplicate_order_by)
        object.__setattr__(self, 'valid_from_column', valid_from_column)
        object.__setattr__(self, 'valid_to_column', valid_to_column)
        object.__setattr__(self, 'is_current_column', is_current_column)
        object.__setattr__(self, 'effective_at_column', effective_at_column)
        object.__setattr__(self, 'effective_at', eff_iso)
        object.__setattr__(self, 'open_valid_to', open_iso)


type WriteMode = (
    Append | Replace | FailIfExists | Merge | DeleteInsert | ExecuteDDL | SCD2
)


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
