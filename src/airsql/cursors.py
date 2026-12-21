"""Durable incremental cursor state, leases, fencing, and watermark tracking.

Provider and Airflow SDK imports are kept lazy: ``airflow.sdk.Variable`` (with
fallback to ``airflow.models.Variable``) is imported only inside
:class:`AirflowVariableCursorStore` methods, and ``airsql.transfers._predicates``
is imported only when rendering SQL via :meth:`CursorWindow.where`.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import logging
import re
import secrets
import threading
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast, runtime_checkable

from airsql._assets import redact_secret_text
from airsql._recovery import extract_task_identity, sanitize_checkpoint_metadata

if TYPE_CHECKING:
    from airflow.sdk.exceptions import AirflowException as _BaseException
else:
    try:
        from airflow.sdk.exceptions import AirflowException as _BaseException
    except ImportError:  # pragma: no cover - fallback without Airflow SDK
        _BaseException = RuntimeError

_logger = logging.getLogger(__name__)

CURSOR_SCHEMA_VERSION: Final[int] = 1
DEFAULT_CURSOR_VARIABLE_PREFIX: Final[str] = 'airsql:cursor:v1'

type CursorValueType = Literal['timestamp', 'date', 'int', 'string']
type CursorValue = str | int | datetime | date
type CanonicalCursorValue = str | int
type CursorPrimitive = str | int | float | bool | None
type TiePolicy = Literal['inclusive', 'strict', 'composite']
type LateArrivalPolicy = Literal['reprocess_window', 'warn', 'ignore', 'fail']
type DuplicateRetryPolicy = Literal['replay_window', 'noop', 'fail']
type WatermarkStrategy = Literal[
    'auto', 'upper_bound', 'target_max', 'sql', 'extractor'
]

_VALID_VALUE_TYPES: Final[frozenset[str]] = frozenset({
    'timestamp',
    'date',
    'int',
    'string',
})
_VALID_TIE_POLICIES: Final[frozenset[str]] = frozenset({
    'inclusive',
    'strict',
    'composite',
})
_VALID_LATE_POLICIES: Final[frozenset[str]] = frozenset({
    'reprocess_window',
    'warn',
    'ignore',
    'fail',
})
_VALID_DUPLICATE_POLICIES: Final[frozenset[str]] = frozenset({
    'replay_window',
    'noop',
    'fail',
})
_VALID_WATERMARK_STRATEGIES: Final[frozenset[str]] = frozenset({
    'auto',
    'upper_bound',
    'target_max',
    'sql',
    'extractor',
})
_VALID_WATERMARK_CONNS: Final[frozenset[str]] = frozenset({'source', 'target'})
_VALID_DIALECTS: Final[frozenset[str]] = frozenset({'postgres', 'bigquery'})

_CURSOR_NAME_RE: Final[re.Pattern[str]] = re.compile(
    r'^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$'
)
_IDENT_RE: Final[re.Pattern[str]] = re.compile(
    r'^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$'
)
_DATE_RE: Final[re.Pattern[str]] = re.compile(r'^\d{4}-\d{2}-\d{2}$')
_FORBIDDEN_LITERAL_CHARS: Final[frozenset[str]] = frozenset({
    "'",
    '"',
    '`',
    ';',
    '\n',
    '\r',
    '\x00',
})
_OWNER_FORBIDDEN_CHARS: Final[frozenset[str]] = frozenset({'\x00', '\n', '\r'})
_SECRET_VALUE_PATTERNS: Final[tuple[re.Pattern[str], ...]] = (
    re.compile(r'-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----', re.IGNORECASE),
    re.compile(r'\b(?:bearer|basic)\s+\S+', re.IGNORECASE),
    re.compile(r'://[^/\s:@]+:[^/\s@]+@'),
)
_MAX_VARIABLE_KEY_LEN: Final[int] = 250
_MIN_PRINTABLE_ASCII: Final[int] = 32
_ASCII_DEL: Final[int] = 127

__all__ = [
    'CURSOR_SCHEMA_VERSION',
    'DEFAULT_CURSOR_VARIABLE_PREFIX',
    'AirflowVariableCursorStore',
    'BackfillRange',
    'CanonicalCursorValue',
    'CursorCommitContext',
    'CursorConcurrencyError',
    'CursorConfigurationError',
    'CursorConflictError',
    'CursorError',
    'CursorLease',
    'CursorManager',
    'CursorOwnership',
    'CursorOwnershipError',
    'CursorPrimitive',
    'CursorRecord',
    'CursorRunResult',
    'CursorSession',
    'CursorSpec',
    'CursorStore',
    'CursorValue',
    'CursorValueType',
    'CursorWindow',
    'DuplicateCursorRunError',
    'DuplicateRetryPolicy',
    'InMemoryCursorStore',
    'IncrementalCursor',
    'LateArrivalError',
    'LateArrivalPolicy',
    'TiePolicy',
    'WatermarkObservation',
    'WatermarkStrategy',
    'compare_cursor_values',
    'detect_backfill_range',
    'normalize_cursor_value',
    'reset_cursor',
    'resolve_cursor_window',
]


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class CursorError(_BaseException):
    """Base error raised for durable incremental cursor failures."""

    def __init__(self, message: str) -> None:
        super().__init__(redact_secret_text(message))


class CursorConfigurationError(CursorError, ValueError):
    """Raised when cursor specs, values, or store payloads are invalid."""


class CursorOwnershipError(CursorError):
    """Raised when a caller attempts to access a cursor owned by another scope."""

    def __init__(
        self,
        message: str,
        *,
        cursor_name: str | None = None,
        expected_owner: str | None = None,
        actual_owner: str | None = None,
    ) -> None:
        self.cursor_name = cursor_name
        self.expected_owner = expected_owner
        self.actual_owner = actual_owner
        super().__init__(message)


class CursorConcurrencyError(CursorError):
    """Raised when another unexpired run holds the cursor lease."""

    def __init__(
        self,
        message: str,
        *,
        cursor_name: str | None = None,
        holder_run_id: str | None = None,
        holder_attempt_id: str | None = None,
        expires_at: str | None = None,
    ) -> None:
        self.cursor_name = cursor_name
        self.holder_run_id = holder_run_id
        self.holder_attempt_id = holder_attempt_id
        self.expires_at = expires_at
        super().__init__(message)


class CursorConflictError(CursorConcurrencyError):
    """Raised on compare-and-swap version or fencing token mismatches."""

    def __init__(
        self,
        message: str,
        *,
        cursor_name: str | None = None,
        holder_run_id: str | None = None,
        holder_attempt_id: str | None = None,
        expires_at: str | None = None,
        expected_version: int | None = None,
        actual_version: int | None = None,
        fencing_token: int | None = None,
    ) -> None:
        self.expected_version = expected_version
        self.actual_version = actual_version
        self.fencing_token = fencing_token
        super().__init__(
            message,
            cursor_name=cursor_name,
            holder_run_id=holder_run_id,
            holder_attempt_id=holder_attempt_id,
            expires_at=expires_at,
        )


class LateArrivalError(CursorError):
    """Raised when observed data precedes the cursor late-arrival boundary."""

    def __init__(
        self,
        message: str,
        *,
        cursor_name: str | None = None,
        observed_value: CanonicalCursorValue | None = None,
        boundary_value: CanonicalCursorValue | None = None,
    ) -> None:
        self.cursor_name = cursor_name
        self.observed_value = observed_value
        self.boundary_value = boundary_value
        super().__init__(message)


class DuplicateCursorRunError(CursorError):
    """Raised when a run ID has already committed under ``fail`` retry policy."""

    def __init__(
        self,
        message: str,
        *,
        cursor_name: str | None = None,
        run_id: str | None = None,
    ) -> None:
        self.cursor_name = cursor_name
        self.run_id = run_id
        super().__init__(message)


# ---------------------------------------------------------------------------
# Validation, normalization, comparison & lookback helpers
# ---------------------------------------------------------------------------


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _format_utc_iso(value: datetime) -> str:
    utc_dt = _ensure_utc(value)
    if utc_dt.microsecond == 0:
        return utc_dt.strftime('%Y-%m-%dT%H:%M:%SZ')
    return utc_dt.isoformat().replace('+00:00', 'Z')


def _check_no_injection(text: str, label: str) -> None:
    if (
        any(ch in _FORBIDDEN_LITERAL_CHARS for ch in text)
        or '--' in text
        or '/*' in text
    ):
        raise CursorConfigurationError(f'Invalid {label}: contains forbidden syntax')


def _check_no_control_chars(text: str, label: str) -> None:
    if any(ord(ch) < _MIN_PRINTABLE_ASCII or ord(ch) == _ASCII_DEL for ch in text):
        raise CursorConfigurationError(f'Invalid {label}: contains control characters')


def _check_no_secret(text: str, label: str) -> None:
    for pattern in _SECRET_VALUE_PATTERNS:
        if pattern.search(text):
            raise CursorConfigurationError(f'{label} appears to contain a credential')


def _validate_template_upper_bound(value: str) -> None:
    if not value.strip():
        raise CursorConfigurationError('upper_bound template cannot be empty')
    _check_no_control_chars(value, 'upper_bound')
    _check_no_injection(value, 'upper_bound')
    _check_no_secret(value, 'upper_bound')


def _validate_safe_optional_str(value: object, label: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CursorConfigurationError(f'{label} must be a string or None')
    _check_no_secret(value, label)
    return value


def _validate_safe_required_str(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CursorConfigurationError(f'{label} must be a non-empty string')
    _check_no_secret(value, label)
    return value


def _validate_non_negative_int(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise CursorConfigurationError(f'{label} must be a non-negative integer')
    return value


def _validate_positive_int(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise CursorConfigurationError(f'{label} must be a positive integer')
    return value


def _sanitize_metadata(
    metadata: Mapping[str, Any] | None,
) -> dict[str, CursorPrimitive]:
    try:
        sanitized = sanitize_checkpoint_metadata(metadata)
    except ValueError as exc:
        raise CursorConfigurationError(str(exc)) from exc
    for key, value in sanitized.items():
        if isinstance(value, str):
            _check_no_secret(value, f'metadata[{key!r}]')
    return sanitized


def _validate_value_type(value_type: object) -> CursorValueType:
    if not isinstance(value_type, str) or value_type not in _VALID_VALUE_TYPES:
        raise CursorConfigurationError(f'Unsupported cursor value_type: {value_type!r}')
    return cast('CursorValueType', value_type)


def _parse_timestamp(value: object) -> datetime:
    if isinstance(value, datetime):
        return _ensure_utc(value)
    if isinstance(value, date):
        raise CursorConfigurationError(
            'Timestamp cursor value must be a datetime or ISO-8601 datetime string, '
            'not a plain date'
        )
    if not isinstance(value, str):
        raise CursorConfigurationError(
            f'Timestamp cursor value must be datetime or str, got {type(value).__name__}'
        )
    stripped = value.strip()
    if not stripped:
        raise CursorConfigurationError('Timestamp cursor value must not be empty')
    _check_no_injection(stripped, 'timestamp cursor value')
    if 'T' not in stripped and 't' not in stripped and ' ' not in stripped:
        raise CursorConfigurationError(
            'Timestamp cursor string must include a time component'
        )
    try:
        parsed = datetime.fromisoformat(stripped)
    except ValueError as exc:
        raise CursorConfigurationError(
            f'Invalid ISO-8601 timestamp cursor value: {stripped!r}'
        ) from exc
    return _ensure_utc(parsed)


def _parse_date(value: object) -> date:
    if isinstance(value, datetime):
        raise CursorConfigurationError(
            'Date cursor value must be a date or YYYY-MM-DD string, not a datetime'
        )
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise CursorConfigurationError(
            f'Date cursor value must be date or str, got {type(value).__name__}'
        )
    stripped = value.strip()
    if not stripped:
        raise CursorConfigurationError('Date cursor value must not be empty')
    _check_no_injection(stripped, 'date cursor value')
    if not _DATE_RE.fullmatch(stripped):
        raise CursorConfigurationError(
            f'Invalid YYYY-MM-DD date cursor value: {stripped!r}'
        )
    try:
        return date.fromisoformat(stripped)
    except ValueError as exc:
        raise CursorConfigurationError(
            f'Invalid date cursor value: {stripped!r}'
        ) from exc


def _parse_int(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise CursorConfigurationError(
            f'Integer cursor value must be an int (not bool), got {type(value).__name__}'
        )
    return value


def _parse_string(value: object, label: str = 'cursor value') -> str:
    if not isinstance(value, str) or not value.strip():
        raise CursorConfigurationError(f'{label} must be a non-empty string')
    _check_no_control_chars(value, label)
    _check_no_injection(value, label)
    _check_no_secret(value, label)
    return value


def normalize_cursor_value(
    value: CursorValue,
    value_type: CursorValueType,
) -> CanonicalCursorValue:
    """Normalize a cursor value into its canonical JSON-safe representation.

    Args:
        value: Raw cursor value to validate and normalize.
        value_type: Logical type of the cursor column.

    Returns:
        Canonical UTC ISO-8601 string, ``YYYY-MM-DD`` string, ``int``, or ``str``.
    """
    vtype = _validate_value_type(value_type)
    if vtype == 'timestamp':
        return _format_utc_iso(_parse_timestamp(value))
    if vtype == 'date':
        return _parse_date(value).isoformat()
    if vtype == 'int':
        return _parse_int(value)
    return _parse_string(value, 'string cursor value')


def _cmp_values(left: Any, right: Any) -> int:  # noqa: ANN401
    if left < right:
        return -1
    if left > right:
        return 1
    return 0


def compare_cursor_values(
    left: CursorValue,
    right: CursorValue,
    value_type: CursorValueType,
) -> int:
    """Compare two cursor values using their typed semantics.

    Returns:
        ``-1`` if ``left < right``, ``0`` if equal, ``1`` if ``left > right``.
    """
    vtype = _validate_value_type(value_type)
    if vtype == 'timestamp':
        return _cmp_values(_parse_timestamp(left), _parse_timestamp(right))
    if vtype == 'date':
        return _cmp_values(_parse_date(left), _parse_date(right))
    if vtype == 'int':
        return _cmp_values(_parse_int(left), _parse_int(right))
    return _cmp_values(_parse_string(left), _parse_string(right))


def _validate_date_offset(
    offset: timedelta | int,
    field_name: str,
) -> timedelta | int:
    if isinstance(offset, bool):
        raise CursorConfigurationError(f'{field_name} must not be a bool')
    if isinstance(offset, timedelta):
        if offset < timedelta(0) or offset.seconds != 0 or offset.microseconds != 0:
            raise CursorConfigurationError(
                f'{field_name} for date cursors must be a non-negative whole-day timedelta'
            )
        return offset
    if isinstance(offset, int) and offset >= 0:
        return offset
    raise CursorConfigurationError(
        f'{field_name} for date cursors must be a non-negative whole-day timedelta or int days'
    )


def _validate_offset(
    offset: timedelta | int | None,
    value_type: CursorValueType,
    field_name: str,
) -> timedelta | int | None:
    if offset is None:
        return None
    if value_type == 'string':
        raise CursorConfigurationError(
            f'{field_name} is not supported for string cursors'
        )
    if value_type == 'timestamp':
        if not isinstance(offset, timedelta) or offset < timedelta(0):
            raise CursorConfigurationError(
                f'{field_name} for timestamp cursors must be a non-negative timedelta'
            )
        return offset
    if value_type == 'date':
        return _validate_date_offset(offset, field_name)
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise CursorConfigurationError(
            f'{field_name} for int cursors must be a non-negative integer'
        )
    return offset


def _is_nonzero_offset(offset: timedelta | int | None) -> bool:
    if offset is None:
        return False
    if isinstance(offset, timedelta):
        return offset > timedelta(0)
    return offset > 0


def _subtract_lookback(
    value: CursorValue,
    offset: timedelta | int,
    value_type: CursorValueType,
) -> CanonicalCursorValue:
    validated = _validate_offset(offset, value_type, 'lookback')
    if validated is None:
        return normalize_cursor_value(value, value_type)
    if value_type == 'timestamp':
        assert isinstance(validated, timedelta)  # noqa: S101
        return _format_utc_iso(_parse_timestamp(value) - validated)
    if value_type == 'date':
        delta = (
            validated if isinstance(validated, timedelta) else timedelta(days=validated)
        )
        return (_parse_date(value) - delta).isoformat()
    if value_type == 'int':
        assert isinstance(validated, int)  # noqa: S101
        return _parse_int(value) - validated
    raise CursorConfigurationError('lookback is not supported for string cursors')


def _normalize_tie_value(value: object) -> str | int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise CursorConfigurationError('tie_value must not be a bool')
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return _parse_string(value, 'tie_value')
    raise CursorConfigurationError(
        f'tie_value must be str, int, or None, got {type(value).__name__}'
    )


def _compare_tie_values(left: str | int, right: str | int) -> int:
    if type(left) is not type(right):
        raise CursorConfigurationError(
            f'Cannot compare tie values of different types: '
            f'{type(left).__name__} vs {type(right).__name__}'
        )
    return _cmp_values(left, right)


def _clean_owner_part(value: str | None, label: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CursorConfigurationError(f'CursorOwnership.{label} must be a str or None')
    if any(ch in _OWNER_FORBIDDEN_CHARS for ch in value):
        raise CursorConfigurationError(
            f'CursorOwnership.{label} must not contain control characters'
        )
    trimmed = value.strip()
    if not trimmed:
        return None
    _check_no_secret(trimmed, f'CursorOwnership.{label}')
    return trimmed


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CursorOwnership:
    """Explicit ownership scope for a durable incremental cursor."""

    dag_id: str | None = None
    task_id: str | None = None
    target: str | None = None
    owner_id: str | None = None

    def __post_init__(self) -> None:
        dag_id = _clean_owner_part(self.dag_id, 'dag_id')
        task_id = _clean_owner_part(self.task_id, 'task_id')
        target = _clean_owner_part(self.target, 'target')
        owner_id = _clean_owner_part(self.owner_id, 'owner_id')
        if dag_id is None and task_id is None and target is None and owner_id is None:
            raise CursorConfigurationError(
                'CursorOwnership requires at least one non-empty field'
            )
        object.__setattr__(self, 'dag_id', dag_id)
        object.__setattr__(self, 'task_id', task_id)
        object.__setattr__(self, 'target', target)
        object.__setattr__(self, 'owner_id', owner_id)

    def canonical(self) -> str:
        """Return the canonical string representation of this ownership scope."""
        payload: dict[str, str] = {}
        if self.owner_id is not None:
            payload['owner_id'] = self.owner_id
        if self.dag_id is not None:
            payload['dag_id'] = self.dag_id
        if self.task_id is not None:
            payload['task_id'] = self.task_id
        if self.target is not None:
            payload['target'] = self.target
        return json.dumps(payload, sort_keys=True, separators=(',', ':'))

    @classmethod
    def coerce(cls, value: str | CursorOwnership) -> CursorOwnership:
        """Coerce a string or existing ownership object into :class:`CursorOwnership`."""
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            return cls(owner_id=value)
        raise CursorConfigurationError(
            f'Cursor owner must be str or CursorOwnership, got {type(value).__name__}'
        )

    @classmethod
    def for_task(
        cls,
        *,
        dag_id: str,
        task_id: str,
        target: str | None = None,
    ) -> CursorOwnership:
        """Construct an ownership scope bound to a DAG task (and optional target)."""
        return cls(dag_id=dag_id, task_id=task_id, target=target)

    @classmethod
    def from_context(
        cls,
        context: Mapping[str, Any] | None,
        *,
        target: str | None = None,
        fallback_task_id: str = 'airsql',
    ) -> CursorOwnership:
        """Derive cursor ownership from an Airflow execution context."""
        ident = extract_task_identity(context, fallback_task_id=fallback_task_id)
        if ident is not None:
            return cls(dag_id=ident.dag_id, task_id=ident.task_id, target=target)
        return cls(task_id=fallback_task_id, target=target)


@dataclass(frozen=True, slots=True)
class BackfillRange:
    """Explicit inclusive/exclusive range for an isolated backfill execution."""

    start: CursorValue | None = None
    end: CursorValue | None = None
    inclusive_start: bool = field(default=True, kw_only=True)
    inclusive_end: bool = field(default=True, kw_only=True)

    def __post_init__(self) -> None:
        if self.start is None and self.end is None:
            raise CursorConfigurationError(
                'BackfillRange requires at least one of start or end'
            )


def _validate_tie_configuration(
    column: str,
    tie_policy: TiePolicy,
    tie_column: str | None,
    lookback: timedelta | int | None,
) -> None:
    if tie_policy not in _VALID_TIE_POLICIES:
        raise CursorConfigurationError(f'Unsupported tie_policy: {tie_policy!r}')
    if tie_policy == 'composite':
        if not isinstance(tie_column, str) or not _IDENT_RE.fullmatch(tie_column):
            raise CursorConfigurationError(
                'composite tie_policy requires a valid tie_column identifier'
            )
        if tie_column == column:
            raise CursorConfigurationError('tie_column must differ from cursor column')
    elif tie_column is not None:
        raise CursorConfigurationError(
            'tie_column is only allowed when tie_policy="composite"'
        )
    if tie_policy == 'strict' and _is_nonzero_offset(lookback):
        raise CursorConfigurationError(
            'tie_policy="strict" cannot be combined with a non-zero lookback'
        )


@dataclass(frozen=True, slots=True)
class CursorSpec:
    """Declarative specification for a durable incremental cursor."""

    name: str
    column: str
    owner: str | CursorOwnership
    value_type: CursorValueType = 'timestamp'
    initial_value: CursorValue | None = None
    lookback: timedelta | int | None = None
    tie_policy: TiePolicy = 'inclusive'
    tie_column: str | None = None
    late_arrival_policy: LateArrivalPolicy = 'reprocess_window'
    max_lateness: timedelta | int | None = None
    duplicate_retry_policy: DuplicateRetryPolicy = 'replay_window'
    advance_on_empty: bool = False
    lease_ttl: timedelta = timedelta(hours=1)
    dialect: Literal['postgres', 'bigquery'] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _CURSOR_NAME_RE.fullmatch(self.name):
            raise CursorConfigurationError(f'Invalid cursor name: {self.name!r}')
        if not isinstance(self.column, str) or not _IDENT_RE.fullmatch(self.column):
            raise CursorConfigurationError(f'Invalid cursor column: {self.column!r}')
        CursorOwnership.coerce(self.owner)
        vtype = _validate_value_type(self.value_type)
        if self.late_arrival_policy not in _VALID_LATE_POLICIES:
            raise CursorConfigurationError(
                f'Unsupported late_arrival_policy: {self.late_arrival_policy!r}'
            )
        if self.duplicate_retry_policy not in _VALID_DUPLICATE_POLICIES:
            raise CursorConfigurationError(
                f'Unsupported duplicate_retry_policy: {self.duplicate_retry_policy!r}'
            )
        if self.dialect is not None and self.dialect not in _VALID_DIALECTS:
            raise CursorConfigurationError(f'Unsupported dialect: {self.dialect!r}')
        if not isinstance(self.lease_ttl, timedelta) or self.lease_ttl <= timedelta(0):
            raise CursorConfigurationError('lease_ttl must be a positive timedelta')
        _validate_offset(self.lookback, vtype, 'lookback')
        _validate_offset(self.max_lateness, vtype, 'max_lateness')
        _validate_tie_configuration(
            self.column, self.tie_policy, self.tie_column, self.lookback
        )
        if self.initial_value is not None:
            normalize_cursor_value(self.initial_value, vtype)

    @property
    def canonical_owner(self) -> str:
        """Return the canonical ownership string for this cursor specification."""
        return CursorOwnership.coerce(self.owner).canonical()


@dataclass(frozen=True, slots=True)
class CursorLease:
    """Fenced execution lease held by an active cursor run attempt."""

    run_id: str
    attempt_id: str
    holder_owner: str
    fencing_token: int
    acquired_at: str
    expires_at: str
    try_number: int = 1

    def __post_init__(self) -> None:
        _validate_safe_required_str(self.run_id, 'lease.run_id')
        _validate_safe_required_str(self.attempt_id, 'lease.attempt_id')
        _validate_safe_required_str(self.holder_owner, 'lease.holder_owner')
        _validate_non_negative_int(self.fencing_token, 'lease.fencing_token')
        _validate_positive_int(self.try_number, 'lease.try_number')
        object.__setattr__(
            self, 'acquired_at', _format_utc_iso(_parse_timestamp(self.acquired_at))
        )
        object.__setattr__(
            self, 'expires_at', _format_utc_iso(_parse_timestamp(self.expires_at))
        )

    def is_expired(self, now: datetime | None = None) -> bool:
        """Return ``True`` when this lease has expired at ``now`` (UTC)."""
        ref = _ensure_utc(now) if now is not None else datetime.now(UTC)
        return ref >= _parse_timestamp(self.expires_at)

    def to_dict(self) -> dict[str, Any]:
        """Serialize this lease to a JSON-safe dictionary."""
        return {
            'run_id': self.run_id,
            'attempt_id': self.attempt_id,
            'holder_owner': self.holder_owner,
            'fencing_token': self.fencing_token,
            'acquired_at': self.acquired_at,
            'expires_at': self.expires_at,
            'try_number': self.try_number,
        }

    @classmethod
    def from_dict(cls, raw: object) -> CursorLease:
        """Deserialize and validate a lease dictionary."""
        if not isinstance(raw, Mapping):
            raise CursorConfigurationError('active_lease must be a mapping')
        try:
            return cls(
                run_id=raw['run_id'],
                attempt_id=raw['attempt_id'],
                holder_owner=raw['holder_owner'],
                fencing_token=raw['fencing_token'],
                acquired_at=raw['acquired_at'],
                expires_at=raw['expires_at'],
                try_number=raw.get('try_number', 1),
            )
        except KeyError as exc:
            raise CursorConfigurationError(
                f'Missing required lease field: {exc.args[0]!r}'
            ) from exc


def _normalize_optional_bound(
    value: object,
    value_type: CursorValueType,
    label: str,
) -> CanonicalCursorValue | None:
    if value is None:
        return None
    if not isinstance(value, (str, int, datetime, date)):
        raise CursorConfigurationError(
            f'{label} must be a cursor value or None, got {type(value).__name__}'
        )
    return normalize_cursor_value(value, value_type)


@dataclass(frozen=True, slots=True)
class CursorRecord:
    """Persisted state record for a durable incremental cursor."""

    name: str
    owner: str
    column: str
    value_type: CursorValueType
    schema_version: int = CURSOR_SCHEMA_VERSION
    value: CanonicalCursorValue | None = None
    tie_column: str | None = None
    tie_value: str | int | None = None
    version: int = 0
    fencing_token: int = 0
    active_lease: CursorLease | None = None
    last_run_id: str | None = None
    last_attempt_id: str | None = None
    last_window_lower: CanonicalCursorValue | None = None
    last_window_upper: CanonicalCursorValue | None = None
    last_rows_loaded: int | None = None
    updated_at: str | None = None
    reset_count: int = 0
    last_reset_reason: str | None = None
    metadata: Mapping[str, CursorPrimitive] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.schema_version != CURSOR_SCHEMA_VERSION:
            raise CursorConfigurationError(
                f'Unsupported cursor schema_version: {self.schema_version!r}'
            )
        if not isinstance(self.name, str) or not _CURSOR_NAME_RE.fullmatch(self.name):
            raise CursorConfigurationError(f'Invalid cursor name: {self.name!r}')
        if not isinstance(self.column, str) or not _IDENT_RE.fullmatch(self.column):
            raise CursorConfigurationError(f'Invalid cursor column: {self.column!r}')
        _validate_safe_required_str(self.owner, 'record.owner')
        vtype = _validate_value_type(self.value_type)
        if self.tie_column is not None and not _IDENT_RE.fullmatch(self.tie_column):
            raise CursorConfigurationError(f'Invalid tie_column: {self.tie_column!r}')
        _validate_non_negative_int(self.version, 'record.version')
        _validate_non_negative_int(self.fencing_token, 'record.fencing_token')
        _validate_non_negative_int(self.reset_count, 'record.reset_count')
        if self.last_rows_loaded is not None:
            _validate_non_negative_int(self.last_rows_loaded, 'record.last_rows_loaded')
        _validate_safe_optional_str(self.last_run_id, 'record.last_run_id')
        _validate_safe_optional_str(self.last_attempt_id, 'record.last_attempt_id')
        _validate_safe_optional_str(self.last_reset_reason, 'record.last_reset_reason')
        object.__setattr__(
            self, 'value', _normalize_optional_bound(self.value, vtype, 'record.value')
        )
        object.__setattr__(
            self,
            'last_window_lower',
            _normalize_optional_bound(
                self.last_window_lower, vtype, 'record.last_window_lower'
            ),
        )
        object.__setattr__(
            self,
            'last_window_upper',
            _normalize_optional_bound(
                self.last_window_upper, vtype, 'record.last_window_upper'
            ),
        )
        object.__setattr__(self, 'tie_value', _normalize_tie_value(self.tie_value))
        if self.updated_at is not None:
            object.__setattr__(
                self, 'updated_at', _format_utc_iso(_parse_timestamp(self.updated_at))
            )
        if self.active_lease is not None and not isinstance(
            self.active_lease, CursorLease
        ):
            raise CursorConfigurationError('active_lease must be a CursorLease or None')
        object.__setattr__(self, 'metadata', _sanitize_metadata(self.metadata))

    def to_dict(self) -> dict[str, Any]:
        """Serialize this record to a validated, credential-safe JSON dictionary."""
        return {
            'schema_version': self.schema_version,
            'name': self.name,
            'owner': self.owner,
            'column': self.column,
            'value_type': self.value_type,
            'value': self.value,
            'tie_column': self.tie_column,
            'tie_value': self.tie_value,
            'version': self.version,
            'fencing_token': self.fencing_token,
            'active_lease': (
                self.active_lease.to_dict() if self.active_lease is not None else None
            ),
            'last_run_id': self.last_run_id,
            'last_attempt_id': self.last_attempt_id,
            'last_window_lower': self.last_window_lower,
            'last_window_upper': self.last_window_upper,
            'last_rows_loaded': self.last_rows_loaded,
            'updated_at': self.updated_at,
            'reset_count': self.reset_count,
            'last_reset_reason': self.last_reset_reason,
            'metadata': _sanitize_metadata(self.metadata),
        }

    @classmethod
    def from_dict(cls, raw: object) -> CursorRecord:
        """Parse and validate a persisted cursor record dictionary."""
        if not isinstance(raw, Mapping):
            raise CursorConfigurationError('Cursor record payload must be a mapping')
        if raw.get('schema_version') != CURSOR_SCHEMA_VERSION:
            raise CursorConfigurationError(
                f'Unsupported cursor schema_version: {raw.get("schema_version")!r}'
            )
        lease_raw = raw.get('active_lease')
        lease = CursorLease.from_dict(lease_raw) if lease_raw is not None else None
        metadata_raw = raw.get('metadata')
        if metadata_raw is not None and not isinstance(metadata_raw, Mapping):
            raise CursorConfigurationError('Cursor record metadata must be a mapping')
        try:
            return cls(
                schema_version=raw['schema_version'],
                name=raw['name'],
                owner=raw['owner'],
                column=raw['column'],
                value_type=raw['value_type'],
                value=raw.get('value'),
                tie_column=raw.get('tie_column'),
                tie_value=raw.get('tie_value'),
                version=raw.get('version', 0),
                fencing_token=raw.get('fencing_token', 0),
                active_lease=lease,
                last_run_id=raw.get('last_run_id'),
                last_attempt_id=raw.get('last_attempt_id'),
                last_window_lower=raw.get('last_window_lower'),
                last_window_upper=raw.get('last_window_upper'),
                last_rows_loaded=raw.get('last_rows_loaded'),
                updated_at=raw.get('updated_at'),
                reset_count=raw.get('reset_count', 0),
                last_reset_reason=raw.get('last_reset_reason'),
                metadata=metadata_raw or {},
            )
        except KeyError as exc:
            raise CursorConfigurationError(
                f'Missing required cursor record field: {exc.args[0]!r}'
            ) from exc


@dataclass(frozen=True, slots=True)
class CursorWindow:
    """Resolved query bounds for a single incremental or backfill run."""

    cursor_name: str
    column: str
    value_type: CursorValueType
    lower_bound: CanonicalCursorValue | None
    upper_bound: CanonicalCursorValue | None
    lower_inclusive: bool = field(default=True, kw_only=True)
    upper_inclusive: bool = field(default=True, kw_only=True)
    previous_value: CanonicalCursorValue | None = field(default=None, kw_only=True)
    previous_tie_value: str | int | None = field(default=None, kw_only=True)
    tie_policy: TiePolicy = field(default='inclusive', kw_only=True)
    tie_column: str | None = field(default=None, kw_only=True)
    lookback_applied: bool = field(default=False, kw_only=True)
    is_initial: bool = field(default=False, kw_only=True)
    is_backfill: bool = field(default=False, kw_only=True)
    is_dry_run: bool = field(default=False, kw_only=True)
    is_duplicate_retry: bool = field(default=False, kw_only=True)

    def where(self, dialect: Literal['postgres', 'bigquery'] = 'postgres') -> str:
        """Render this window as a safe SQL ``WHERE`` predicate."""
        from airsql.transfers._predicates import lookback_where  # noqa: PLC0415

        return lookback_where(self.column, cursor=self, dialect=dialect)

    def to_template_vars(
        self,
        dialect: Literal['postgres', 'bigquery'] = 'postgres',
    ) -> dict[str, Any]:
        """Build Jinja template variables describing this cursor window."""
        return {
            'cursor_where': self.where(dialect=dialect),
            'cursor_lower': self.lower_bound,
            'cursor_upper': self.upper_bound,
            'cursor_start': self.lower_bound,
            'cursor_end': self.upper_bound,
            'cursor_value': self.previous_value,
            'cursor_tie_value': self.previous_tie_value,
            'cursor_window': self,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize this window to a JSON-safe dictionary."""
        return {
            'cursor_name': self.cursor_name,
            'column': self.column,
            'value_type': self.value_type,
            'lower_bound': self.lower_bound,
            'upper_bound': self.upper_bound,
            'lower_inclusive': self.lower_inclusive,
            'upper_inclusive': self.upper_inclusive,
            'previous_value': self.previous_value,
            'previous_tie_value': self.previous_tie_value,
            'tie_policy': self.tie_policy,
            'tie_column': self.tie_column,
            'lookback_applied': self.lookback_applied,
            'is_initial': self.is_initial,
            'is_backfill': self.is_backfill,
            'is_dry_run': self.is_dry_run,
            'is_duplicate_retry': self.is_duplicate_retry,
        }

    @classmethod
    def from_dict(cls, raw: object) -> CursorWindow:
        """Deserialize and validate a cursor window dictionary."""
        if not isinstance(raw, Mapping):
            raise CursorConfigurationError('window payload must be a mapping')
        try:
            vtype = _validate_value_type(raw['value_type'])
            tie_policy = raw.get('tie_policy', 'inclusive')
            if tie_policy not in _VALID_TIE_POLICIES:
                raise CursorConfigurationError(
                    f'Unsupported tie_policy: {tie_policy!r}'
                )
            return cls(
                cursor_name=_validate_safe_required_str(
                    raw['cursor_name'], 'window.cursor_name'
                ),
                column=_validate_safe_required_str(raw['column'], 'window.column'),
                value_type=vtype,
                lower_bound=_normalize_optional_bound(
                    raw.get('lower_bound'), vtype, 'window.lower_bound'
                ),
                upper_bound=_normalize_optional_bound(
                    raw.get('upper_bound'), vtype, 'window.upper_bound'
                ),
                lower_inclusive=bool(raw.get('lower_inclusive', True)),
                upper_inclusive=bool(raw.get('upper_inclusive', True)),
                previous_value=_normalize_optional_bound(
                    raw.get('previous_value'), vtype, 'window.previous_value'
                ),
                previous_tie_value=_normalize_tie_value(raw.get('previous_tie_value')),
                tie_policy=cast('TiePolicy', tie_policy),
                tie_column=_validate_safe_optional_str(
                    raw.get('tie_column'), 'window.tie_column'
                ),
                lookback_applied=bool(raw.get('lookback_applied', False)),
                is_initial=bool(raw.get('is_initial', False)),
                is_backfill=bool(raw.get('is_backfill', False)),
                is_dry_run=bool(raw.get('is_dry_run', False)),
                is_duplicate_retry=bool(raw.get('is_duplicate_retry', False)),
            )
        except KeyError as exc:
            raise CursorConfigurationError(
                f'Missing required window field: {exc.args[0]!r}'
            ) from exc


@dataclass(frozen=True, slots=True)
class WatermarkObservation:
    """Observed watermark values collected after a run writes data."""

    max_value: CursorValue | None = None
    min_value: CursorValue | None = None
    max_tie_value: str | int | None = None
    row_count: int | None = None
    metadata: Mapping[str, CursorPrimitive] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.row_count is not None:
            _validate_non_negative_int(self.row_count, 'observation.row_count')
        object.__setattr__(
            self, 'max_tie_value', _normalize_tie_value(self.max_tie_value)
        )
        object.__setattr__(self, 'metadata', _sanitize_metadata(self.metadata))


@dataclass(slots=True)
class CursorSession:
    """Live lease and window handle for an in-flight cursor execution."""

    spec: CursorSpec
    window: CursorWindow
    run_id: str
    attempt_id: str
    try_number: int
    fencing_token: int
    expected_version: int
    dry_run: bool = False
    is_backfill: bool = False
    already_committed_for_run: bool = False
    committed: bool = False
    aborted: bool = False

    def to_deferred_dict(self) -> dict[str, Any]:
        """Serialize this session for deferred trigger resumption."""
        return {
            'cursor_name': self.spec.name,
            'owner': self.spec.canonical_owner,
            'window': self.window.to_dict(),
            'run_id': self.run_id,
            'attempt_id': self.attempt_id,
            'try_number': self.try_number,
            'fencing_token': self.fencing_token,
            'expected_version': self.expected_version,
            'dry_run': self.dry_run,
            'is_backfill': self.is_backfill,
            'already_committed_for_run': self.already_committed_for_run,
            'committed': self.committed,
            'aborted': self.aborted,
        }

    @classmethod
    def from_deferred_dict(
        cls,
        raw: Mapping[str, Any],
        spec: CursorSpec,
    ) -> CursorSession:
        """Reconstruct a session from deferred state, validating ownership."""
        if not isinstance(raw, Mapping):
            raise CursorConfigurationError('Deferred session payload must be a mapping')
        cursor_name = raw.get('cursor_name')
        if cursor_name != spec.name:
            raise CursorConfigurationError(
                f'Deferred session cursor_name {cursor_name!r} does not match '
                f'spec {spec.name!r}'
            )
        owner = raw.get('owner')
        if owner != spec.canonical_owner:
            raise CursorOwnershipError(
                f'Deferred session owner mismatch for cursor {spec.name!r}',
                cursor_name=spec.name,
                expected_owner=spec.canonical_owner,
                actual_owner=owner if isinstance(owner, str) else None,
            )
        try:
            return cls(
                spec=spec,
                window=CursorWindow.from_dict(raw['window']),
                run_id=_validate_safe_required_str(raw['run_id'], 'session.run_id'),
                attempt_id=_validate_safe_required_str(
                    raw['attempt_id'], 'session.attempt_id'
                ),
                try_number=_validate_positive_int(
                    raw['try_number'], 'session.try_number'
                ),
                fencing_token=_validate_non_negative_int(
                    raw['fencing_token'], 'session.fencing_token'
                ),
                expected_version=_validate_non_negative_int(
                    raw['expected_version'], 'session.expected_version'
                ),
                dry_run=bool(raw.get('dry_run', False)),
                is_backfill=bool(raw.get('is_backfill', False)),
                already_committed_for_run=bool(
                    raw.get('already_committed_for_run', False)
                ),
                committed=bool(raw.get('committed', False)),
                aborted=bool(raw.get('aborted', False)),
            )
        except KeyError as exc:
            raise CursorConfigurationError(
                f'Missing required deferred session field: {exc.args[0]!r}'
            ) from exc


@dataclass(frozen=True, slots=True)
class CursorRunResult:
    """Outcome summary returned after committing a cursor session."""

    cursor_name: str
    owner: str
    window: CursorWindow
    previous_value: CanonicalCursorValue | None
    new_value: CanonicalCursorValue | None
    previous_tie_value: str | int | None
    new_tie_value: str | int | None
    advanced: bool
    version: int
    fencing_token: int
    is_dry_run: bool = False
    is_backfill: bool = False
    duplicate_retry: bool = False
    skipped_write: bool = False
    late_arrival_detected: bool = False
    late_arrival_message: str | None = None
    reason: str = ''

    def to_dict(self) -> dict[str, Any]:
        """Serialize this result to a JSON-safe dictionary."""
        return {
            'cursor_name': self.cursor_name,
            'owner': self.owner,
            'window': self.window.to_dict(),
            'previous_value': self.previous_value,
            'new_value': self.new_value,
            'previous_tie_value': self.previous_tie_value,
            'new_tie_value': self.new_tie_value,
            'advanced': self.advanced,
            'version': self.version,
            'fencing_token': self.fencing_token,
            'is_dry_run': self.is_dry_run,
            'is_backfill': self.is_backfill,
            'duplicate_retry': self.duplicate_retry,
            'skipped_write': self.skipped_write,
            'late_arrival_detected': self.late_arrival_detected,
            'late_arrival_message': self.late_arrival_message,
            'reason': self.reason,
        }


@dataclass(frozen=True, slots=True)
class CursorCommitContext:
    """Context passed to custom ``watermark_extractor`` callables."""

    summary: Any
    window: CursorWindow
    context: Mapping[str, Any] | None
    source_backend: Any
    target_backend: Any
    output_table: Any
    sql: str | None


@dataclass(frozen=True, slots=True)
class IncrementalCursor:
    """Execution binding combining a :class:`CursorSpec` with watermark strategy."""

    spec: CursorSpec
    store: CursorStore | None = None
    upper_bound: CursorValue | None = None
    backfill: BackfillRange | None = None
    detect_airflow_backfill: bool = True
    watermark_strategy: WatermarkStrategy = 'auto'
    watermark_sql: str | None = None
    watermark_conn: Literal['source', 'target'] = 'target'
    watermark_extractor: (
        Callable[[CursorCommitContext], WatermarkObservation | CursorValue | None]
        | None
    ) = None

    def __post_init__(self) -> None:
        if self.watermark_strategy not in _VALID_WATERMARK_STRATEGIES:
            raise CursorConfigurationError(
                f'Unsupported watermark_strategy: {self.watermark_strategy!r}'
            )
        if self.watermark_conn not in _VALID_WATERMARK_CONNS:
            raise CursorConfigurationError(
                f'Unsupported watermark_conn: {self.watermark_conn!r}'
            )
        self._validate_watermark_options()
        if self.upper_bound is not None:
            if isinstance(self.upper_bound, str) and (
                '{{' in self.upper_bound or '}}' in self.upper_bound
            ):
                _validate_template_upper_bound(self.upper_bound)
            else:
                normalize_cursor_value(self.upper_bound, self.spec.value_type)

    def _validate_watermark_options(self) -> None:
        strategy = self.watermark_strategy
        if strategy == 'sql' and (
            not isinstance(self.watermark_sql, str) or not self.watermark_sql.strip()
        ):
            raise CursorConfigurationError(
                'watermark_strategy="sql" requires a non-empty watermark_sql'
            )
        if strategy == 'extractor' and not callable(self.watermark_extractor):
            raise CursorConfigurationError(
                'watermark_strategy="extractor" requires a callable watermark_extractor'
            )
        if self.watermark_sql is not None and strategy not in {'auto', 'sql'}:
            raise CursorConfigurationError(
                f'watermark_sql cannot be combined with watermark_strategy={strategy!r}'
            )
        if self.watermark_extractor is not None and strategy not in {
            'auto',
            'extractor',
        }:
            raise CursorConfigurationError(
                'watermark_extractor cannot be combined with '
                f'watermark_strategy={strategy!r}'
            )
        if strategy == 'upper_bound' and self.upper_bound is None:
            raise CursorConfigurationError(
                'watermark_strategy="upper_bound" requires upper_bound to be set'
            )

    @classmethod
    def from_input(
        cls,
        cursor: CursorSpec | IncrementalCursor,
        *,
        store: CursorStore | None = None,
    ) -> IncrementalCursor:
        """Normalize a ``CursorSpec`` or ``IncrementalCursor`` with optional store."""
        if isinstance(cursor, CursorSpec):
            return cls(spec=cursor, store=store)
        if isinstance(cursor, IncrementalCursor):
            if store is not None:
                if cursor.store is not None and cursor.store is not store:
                    raise CursorConfigurationError(
                        'Conflicting cursor stores supplied to IncrementalCursor.from_input'
                    )
                if cursor.store is None:
                    return replace(cursor, store=store)
            return cursor
        raise CursorConfigurationError(
            f'Expected CursorSpec or IncrementalCursor, got {type(cursor).__name__}'
        )


# ---------------------------------------------------------------------------
# Stores
# ---------------------------------------------------------------------------


@runtime_checkable
class CursorStore(Protocol):
    """Protocol for versioned cursor persistence backends."""

    def get(self, name: str) -> CursorRecord | None:
        """Fetch a cursor record by name, or ``None`` if absent."""
        ...

    def compare_and_swap(
        self,
        name: str,
        *,
        expected_version: int,
        record: CursorRecord,
    ) -> bool:
        """Atomically persist ``record`` only when current version matches."""
        ...

    def delete(self, name: str) -> bool:
        """Delete a cursor record by name, returning ``True`` if it existed."""
        ...


def _parse_json_record(name: str, raw: object) -> CursorRecord | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise CursorError(
                f'Corrupted JSON payload for cursor {name!r}: {exc}'
            ) from exc
    elif isinstance(raw, Mapping):
        data = raw
    else:
        raise CursorError(
            f'Corrupted payload type for cursor {name!r}: {type(raw).__name__}'
        )
    return CursorRecord.from_dict(data)


def _dump_record_json(record: CursorRecord) -> str:
    return json.dumps(
        record.to_dict(),
        sort_keys=True,
        separators=(',', ':'),
        allow_nan=False,
    )


def _record_fingerprint(record: CursorRecord) -> tuple[Any, ...]:
    attempt_id = (
        record.active_lease.attempt_id if record.active_lease is not None else None
    )
    return (
        record.version,
        record.fencing_token,
        attempt_id,
        record.value,
        record.tie_value,
    )


class InMemoryCursorStore:
    """Thread-safe in-memory :class:`CursorStore` storing JSON-serialized records."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: dict[str, str] = {}

    def get(self, name: str) -> CursorRecord | None:
        """Return the stored record for ``name``, raising on corrupt payloads."""
        with self._lock:
            raw = self._records.get(name)
        return _parse_json_record(name, raw)

    def compare_and_swap(
        self,
        name: str,
        *,
        expected_version: int,
        record: CursorRecord,
    ) -> bool:
        """Atomically replace the stored record if its version matches."""
        with self._lock:
            raw = self._records.get(name)
            existing = _parse_json_record(name, raw)
            cur_version = 0 if existing is None else existing.version
            if cur_version != expected_version:
                return False
            self._records[name] = _dump_record_json(record)
            return True

    def delete(self, name: str) -> bool:
        """Remove ``name`` from the store if present."""
        with self._lock:
            return self._records.pop(name, None) is not None

    def snapshot(self) -> dict[str, dict[str, Any]]:
        """Return a deep JSON-decoded snapshot of all stored cursor records."""
        with self._lock:
            return {name: json.loads(raw) for name, raw in self._records.items()}


class AirflowVariableCursorStore:
    """Airflow Variable-backed :class:`CursorStore` with best-effort CAS.

    Note:
        Airflow Task SDK ``Variable`` RPC calls do not expose atomic server-side
        compare-and-swap across independent worker processes. This store uses a
        process-local lock plus a read-after-write verification to detect
        concurrent overwrites on a best-effort basis. For strict distributed
        multi-writer linearizability, configure ``max_active_runs=1`` on the DAG
        or supply a database-backed :class:`CursorStore`.
    """

    def __init__(
        self,
        prefix: str = DEFAULT_CURSOR_VARIABLE_PREFIX,
        variable_client: Any = None,  # noqa: ANN401
    ) -> None:
        if not isinstance(prefix, str) or not prefix.strip():
            raise CursorConfigurationError('Cursor variable prefix must be non-empty')
        _check_no_control_chars(prefix, 'cursor variable prefix')
        if any(ch.isspace() for ch in prefix):
            raise CursorConfigurationError(
                'Cursor variable prefix must not contain whitespace'
            )
        self.prefix = prefix
        self._variable_client = variable_client
        self._lock = threading.Lock()

    def _key(self, name: str) -> str:
        if not isinstance(name, str) or not _CURSOR_NAME_RE.fullmatch(name):
            raise CursorConfigurationError(f'Invalid cursor name: {name!r}')
        key = f'{self.prefix}:{name}'
        if len(key) > _MAX_VARIABLE_KEY_LEN:
            raise CursorConfigurationError(
                f'Cursor Variable key exceeds {_MAX_VARIABLE_KEY_LEN} characters: {len(key)}'
            )
        return key

    def _resolve_client(self) -> Any:  # noqa: ANN401
        if self._variable_client is not None:
            return self._variable_client
        try:
            from airflow.sdk import Variable  # noqa: PLC0415
        except ImportError:
            from airflow.models import Variable  # noqa: PLC0415
        return Variable

    @staticmethod
    def _read_raw(client: Any, key: str) -> Any:  # noqa: ANN401
        try:
            params = inspect.signature(client.get).parameters
        except (TypeError, ValueError):
            params = {}
        if 'default' in params:
            return client.get(key, default=None)
        if 'default_var' in params:
            return client.get(key, default_var=None)
        try:
            return client.get(key)
        except KeyError:
            return None

    @staticmethod
    def _write_raw(client: Any, key: str, payload: str, description: str) -> None:  # noqa: ANN401
        try:
            params = inspect.signature(client.set).parameters
        except (TypeError, ValueError):
            params = {}
        if 'description' in params:
            client.set(key, payload, description=description)
        else:
            client.set(key, payload)

    def get(self, name: str) -> CursorRecord | None:
        """Read and validate a cursor record from Airflow Variables."""
        key = self._key(name)
        client = self._resolve_client()
        raw = self._read_raw(client, key)
        return _parse_json_record(name, raw)

    def compare_and_swap(
        self,
        name: str,
        *,
        expected_version: int,
        record: CursorRecord,
    ) -> bool:
        """Perform best-effort CAS via Airflow Variables with read-back check."""
        key = self._key(name)
        payload = _dump_record_json(record)
        description = redact_secret_text(
            f'AirSQL cursor {name} (owner={record.owner}, v{record.version})'
        )[:_MAX_VARIABLE_KEY_LEN]
        client = self._resolve_client()
        with self._lock:
            existing = _parse_json_record(name, self._read_raw(client, key))
            cur_version = 0 if existing is None else existing.version
            if cur_version != expected_version:
                return False
            self._write_raw(client, key, payload, description)
            persisted = _parse_json_record(name, self._read_raw(client, key))
            return persisted is not None and (
                _record_fingerprint(persisted) == _record_fingerprint(record)
            )

    def delete(self, name: str) -> bool:
        """Delete the cursor Variable if present."""
        key = self._key(name)
        client = self._resolve_client()
        with self._lock:
            if self._read_raw(client, key) is None:
                return False
            client.delete(key)
            return True


# ---------------------------------------------------------------------------
# Window resolution & backfill detection
# ---------------------------------------------------------------------------


def _assert_bound_order(
    lower: CanonicalCursorValue | None,
    upper: CanonicalCursorValue | None,
    value_type: CursorValueType,
) -> None:
    if (
        lower is not None
        and upper is not None
        and compare_cursor_values(upper, lower, value_type) < 0
    ):
        raise CursorConfigurationError(
            f'Cursor upper_bound ({upper!r}) precedes lower_bound ({lower!r})'
        )


def _resolve_backfill_window(
    spec: CursorSpec,
    record: CursorRecord | None,
    backfill: BackfillRange,
    upper_bound: CursorValue | None,
    *,
    dry_run: bool,
) -> CursorWindow:
    start = (
        normalize_cursor_value(backfill.start, spec.value_type)
        if backfill.start is not None
        else None
    )
    if backfill.end is not None:
        end = normalize_cursor_value(backfill.end, spec.value_type)
    elif upper_bound is not None:
        end = normalize_cursor_value(upper_bound, spec.value_type)
    else:
        end = None
    _assert_bound_order(start, end, spec.value_type)
    return CursorWindow(
        cursor_name=spec.name,
        column=spec.column,
        value_type=spec.value_type,
        lower_bound=start,
        upper_bound=end,
        lower_inclusive=backfill.inclusive_start,
        upper_inclusive=backfill.inclusive_end,
        previous_value=record.value if record is not None else None,
        previous_tie_value=record.tie_value if record is not None else None,
        tie_policy=spec.tie_policy,
        tie_column=spec.tie_column,
        is_backfill=True,
        is_dry_run=dry_run,
    )


def _resolve_duplicate_window(
    spec: CursorSpec,
    record: CursorRecord,
    *,
    dry_run: bool,
) -> CursorWindow:
    lower = record.last_window_lower
    upper = record.last_window_upper
    lower_inc = not (
        spec.tie_policy == 'strict' and not _is_nonzero_offset(spec.lookback)
    )
    eff_tie_policy: TiePolicy = 'strict' if not lower_inc else 'inclusive'
    return CursorWindow(
        cursor_name=spec.name,
        column=spec.column,
        value_type=spec.value_type,
        lower_bound=lower,
        upper_bound=upper,
        lower_inclusive=lower_inc,
        upper_inclusive=True,
        previous_value=record.value,
        previous_tie_value=record.tie_value,
        tie_policy=eff_tie_policy,
        tie_column=spec.tie_column,
        is_duplicate_retry=True,
        is_dry_run=dry_run,
    )


def _resolve_forward_bounds(
    spec: CursorSpec,
    record: CursorRecord,
) -> tuple[CanonicalCursorValue, bool, TiePolicy, str | int | None, bool]:
    assert record.value is not None  # noqa: S101
    if _is_nonzero_offset(spec.lookback):
        assert spec.lookback is not None  # noqa: S101
        lower = _subtract_lookback(record.value, spec.lookback, spec.value_type)
        if spec.initial_value is not None:
            init_norm = normalize_cursor_value(spec.initial_value, spec.value_type)
            if compare_cursor_values(lower, init_norm, spec.value_type) < 0:
                lower = init_norm
        return lower, True, 'inclusive', None, True
    if spec.tie_policy == 'strict':
        return record.value, False, 'strict', None, False
    if spec.tie_policy == 'composite':
        return (
            record.value,
            record.tie_value is None,
            'composite',
            record.tie_value,
            False,
        )
    return record.value, True, 'inclusive', None, False


def resolve_cursor_window(
    spec: CursorSpec,
    record: CursorRecord | None,
    *,
    upper_bound: CursorValue | None = None,
    backfill: BackfillRange | None = None,
    dry_run: bool = False,
    duplicate_retry: bool = False,
) -> CursorWindow:
    """Resolve the SQL window bounds for a run against the stored cursor record."""
    if backfill is not None:
        return _resolve_backfill_window(
            spec, record, backfill, upper_bound, dry_run=dry_run
        )
    if duplicate_retry and record is not None:
        return _resolve_duplicate_window(spec, record, dry_run=dry_run)
    upper = (
        normalize_cursor_value(upper_bound, spec.value_type)
        if upper_bound is not None
        else None
    )
    if record is None or record.value is None:
        lower = (
            normalize_cursor_value(spec.initial_value, spec.value_type)
            if spec.initial_value is not None
            else None
        )
        _assert_bound_order(lower, upper, spec.value_type)
        return CursorWindow(
            cursor_name=spec.name,
            column=spec.column,
            value_type=spec.value_type,
            lower_bound=lower,
            upper_bound=upper,
            lower_inclusive=True,
            upper_inclusive=True,
            tie_policy=spec.tie_policy,
            tie_column=spec.tie_column,
            is_initial=True,
            is_dry_run=dry_run,
        )
    lower, lower_inc, tie_policy, prev_tie, lookback_applied = _resolve_forward_bounds(
        spec, record
    )
    _assert_bound_order(lower, upper, spec.value_type)
    return CursorWindow(
        cursor_name=spec.name,
        column=spec.column,
        value_type=spec.value_type,
        lower_bound=lower,
        upper_bound=upper,
        lower_inclusive=lower_inc,
        upper_inclusive=True,
        previous_value=record.value,
        previous_tie_value=prev_tie,
        tie_policy=tie_policy,
        tie_column=spec.tie_column,
        lookback_applied=lookback_applied,
        is_dry_run=dry_run,
    )


def _get_context_attr(obj: object, name: str) -> object:
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get(name)
    return getattr(obj, name, None)


def _coerce_interval_bound(
    raw: object,
    value_type: CursorValueType,
) -> datetime | date | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        utc_dt = _ensure_utc(raw)
        return utc_dt.date() if value_type == 'date' else utc_dt
    if isinstance(raw, date):
        return raw if value_type == 'date' else None
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = datetime.fromisoformat(raw.strip())
        except ValueError:
            return None
        utc_dt = _ensure_utc(parsed)
        return utc_dt.date() if value_type == 'date' else utc_dt
    return None


def _is_airflow_backfill(
    context: Mapping[str, Any],
    dag_run: object,
) -> bool:
    raw_run_type = _get_context_attr(dag_run, 'run_type')
    run_type_val = getattr(raw_run_type, 'value', raw_run_type)
    if isinstance(run_type_val, str) and run_type_val.lower() == 'backfill':
        return True
    run_id = context.get('run_id') or _get_context_attr(dag_run, 'run_id')
    return isinstance(run_id, str) and run_id.startswith('backfill__')


def detect_backfill_range(
    context: Mapping[str, Any] | None,
    *,
    value_type: CursorValueType,
) -> BackfillRange | None:
    """Detect an Airflow backfill run and derive its explicit :class:`BackfillRange`.

    Raises:
        CursorConfigurationError: If a backfill run is detected without usable
            interval bounds or for ``int``/``string`` cursors lacking an explicit range.
    """
    if not isinstance(context, Mapping):
        return None
    dag_run = context.get('dag_run')
    if not _is_airflow_backfill(context, dag_run):
        return None
    if value_type in {'int', 'string'}:
        raise CursorConfigurationError(
            f'Airflow backfill detected for {value_type!r} cursor; '
            'pass an explicit BackfillRange'
        )
    raw_start = context.get('data_interval_start') or _get_context_attr(
        dag_run, 'data_interval_start'
    )
    raw_end = context.get('data_interval_end') or _get_context_attr(
        dag_run, 'data_interval_end'
    )
    start = _coerce_interval_bound(raw_start, value_type)
    end = _coerce_interval_bound(raw_end, value_type)
    if start is None or end is None:
        raise CursorConfigurationError(
            'Airflow backfill requires both data_interval_start and '
            'data_interval_end; pass an explicit BackfillRange'
        )
    _assert_bound_order(
        normalize_cursor_value(start, value_type),
        normalize_cursor_value(end, value_type),
        value_type,
    )
    return BackfillRange(start=start, end=end, inclusive_start=True, inclusive_end=True)


# ---------------------------------------------------------------------------
# CursorManager & lifecycle helpers
# ---------------------------------------------------------------------------


def _is_strictly_newer(
    cand_val: CanonicalCursorValue,
    cand_tie: str | int | None,
    cur_val: CanonicalCursorValue | None,
    cur_tie: str | int | None,
    spec: CursorSpec,
) -> bool:
    if cur_val is None:
        return True
    cmp_res = compare_cursor_values(cand_val, cur_val, spec.value_type)
    if cmp_res != 0:
        return cmp_res > 0
    if spec.tie_policy != 'composite' or cand_tie is None:
        return False
    if cur_tie is None:
        return True
    return _compare_tie_values(cand_tie, cur_tie) > 0


def _validate_record_matches_spec(
    spec: CursorSpec,
    record: CursorRecord,
) -> None:
    if record.owner != spec.canonical_owner:
        raise CursorOwnershipError(
            f'Cursor {spec.name!r} is owned by {record.owner!r}, '
            f'not {spec.canonical_owner!r}',
            cursor_name=spec.name,
            expected_owner=spec.canonical_owner,
            actual_owner=record.owner,
        )
    if record.column != spec.column or record.value_type != spec.value_type:
        raise CursorConfigurationError(
            f'Cursor {spec.name!r} schema mismatch: stored '
            f'({record.column!r}, {record.value_type!r}) != '
            f'spec ({spec.column!r}, {spec.value_type!r})'
        )


def _conflict_from_record(
    message: str,
    spec: CursorSpec,
    latest: CursorRecord | None,
    *,
    expected_version: int,
    fencing_token: int | None = None,
) -> CursorConflictError:
    lease = latest.active_lease if latest is not None else None
    return CursorConflictError(
        message,
        cursor_name=spec.name,
        holder_run_id=lease.run_id if lease is not None else None,
        holder_attempt_id=lease.attempt_id if lease is not None else None,
        expires_at=lease.expires_at if lease is not None else None,
        expected_version=expected_version,
        actual_version=latest.version if latest is not None else None,
        fencing_token=fencing_token,
    )


def _evaluate_late_arrival(
    spec: CursorSpec,
    current: CursorRecord,
    observation: WatermarkObservation | None,
) -> tuple[bool, str | None]:
    if observation is None or observation.min_value is None or current.value is None:
        return False, None
    obs_min = normalize_cursor_value(observation.min_value, spec.value_type)
    eff_lateness = spec.max_lateness if spec.max_lateness is not None else spec.lookback
    boundary = (
        _subtract_lookback(current.value, eff_lateness, spec.value_type)
        if _is_nonzero_offset(eff_lateness) and eff_lateness is not None
        else current.value
    )
    if compare_cursor_values(obs_min, boundary, spec.value_type) >= 0:
        return False, None
    msg = redact_secret_text(
        f'Late arrival detected for cursor {spec.name!r}: observed {obs_min!r} '
        f'precedes boundary {boundary!r}; run an isolated backfill to reprocess'
    )
    return True, msg


def _compute_candidate(
    spec: CursorSpec,
    session: CursorSession,
    observation: WatermarkObservation | None,
) -> tuple[bool, CanonicalCursorValue | None, str | int | None, str]:
    is_empty = (
        observation is None
        or observation.row_count == 0
        or observation.max_value is None
    )
    if is_empty:
        if spec.advance_on_empty and session.window.upper_bound is not None:
            return True, session.window.upper_bound, None, 'empty_advanced_to_upper'
        reason = (
            'empty_input_no_upper_bound' if spec.advance_on_empty else 'empty_input'
        )
        return True, None, None, reason
    assert observation is not None  # noqa: S101
    assert observation.max_value is not None  # noqa: S101
    cand_val = normalize_cursor_value(observation.max_value, spec.value_type)
    cand_tie = (
        _normalize_tie_value(observation.max_tie_value)
        if spec.tie_policy == 'composite'
        else None
    )
    return False, cand_val, cand_tie, ''


def _result_for_non_advancing_session(
    session: CursorSession,
    *,
    reason: str,
    duplicate_retry: bool = False,
    skipped_write: bool = False,
) -> CursorRunResult:
    return CursorRunResult(
        cursor_name=session.spec.name,
        owner=session.spec.canonical_owner,
        window=session.window,
        previous_value=session.window.previous_value,
        new_value=session.window.previous_value,
        previous_tie_value=session.window.previous_tie_value,
        new_tie_value=session.window.previous_tie_value,
        advanced=False,
        version=session.expected_version,
        fencing_token=session.fencing_token,
        is_dry_run=session.dry_run,
        is_backfill=session.is_backfill,
        duplicate_retry=duplicate_retry,
        skipped_write=skipped_write,
        reason=reason,
    )


def _coerce_observation(
    observation: WatermarkObservation | CursorValue | None,
) -> WatermarkObservation | None:
    if observation is None or isinstance(observation, WatermarkObservation):
        return observation
    return WatermarkObservation(max_value=observation)


class CursorManager:
    """Coordinates cursor lease acquisition, commit, abort, and reset."""

    def __init__(
        self,
        store: CursorStore | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.store: CursorStore = (
            store if store is not None else AirflowVariableCursorStore()
        )
        self._clock: Callable[[], datetime] = (
            clock if clock is not None else lambda: datetime.now(UTC)
        )

    def get(self, name: str) -> CursorRecord | None:
        """Fetch the persisted cursor record for ``name``, if present."""
        return self.store.get(name)

    def _now_utc(self) -> datetime:
        return _ensure_utc(self._clock())

    @staticmethod
    def _derive_identity(
        context: Mapping[str, Any] | None,
        run_id: str | None,
        attempt_id: str | None,
        try_number: int | None,
    ) -> tuple[str, str, int]:
        ident = extract_task_identity(context)
        if run_id is not None:
            eff_run_id = run_id
        elif ident is not None:
            eff_run_id = ident.run_id
        elif (
            isinstance(context, Mapping)
            and isinstance(ctx_run_id := context.get('run_id'), str)
            and ctx_run_id.strip()
        ):
            eff_run_id = ctx_run_id
        else:
            eff_run_id = f'local-{secrets.token_hex(8)}'
        eff_try = (
            try_number if try_number is not None else (ident.try_number if ident else 1)
        )
        _validate_positive_int(eff_try, 'try_number')
        eff_attempt = (
            attempt_id
            if attempt_id is not None
            else f'{eff_run_id}:try{eff_try}:{secrets.token_hex(4)}'
        )
        _validate_safe_required_str(eff_run_id, 'run_id')
        _validate_safe_required_str(eff_attempt, 'attempt_id')
        return eff_run_id, eff_attempt, eff_try

    def _handle_duplicate_run(
        self,
        spec: CursorSpec,
        record: CursorRecord,
        run_id: str,
        attempt_id: str,
        try_number: int,
    ) -> tuple[bool, CursorSession | None]:
        policy = spec.duplicate_retry_policy
        if policy == 'fail':
            raise DuplicateCursorRunError(
                f'Cursor {spec.name!r} has already committed run_id {run_id!r}',
                cursor_name=spec.name,
                run_id=run_id,
            )
        if policy == 'noop':
            window = resolve_cursor_window(spec, record, duplicate_retry=True)
            session = CursorSession(
                spec=spec,
                window=window,
                run_id=run_id,
                attempt_id=attempt_id,
                try_number=try_number,
                fencing_token=0,
                expected_version=record.version,
                already_committed_for_run=True,
            )
            return False, session
        return True, None

    def _check_active_lease(
        self,
        spec: CursorSpec,
        record: CursorRecord | None,
        run_id: str,
        try_number: int,
        now: datetime,
    ) -> None:
        if record is None or record.active_lease is None:
            return
        lease = record.active_lease
        if lease.is_expired(now):
            return
        can_reclaim = (
            lease.run_id == run_id
            and lease.holder_owner == spec.canonical_owner
            and try_number > lease.try_number
        )
        if not can_reclaim:
            raise CursorConcurrencyError(
                f'Cursor {spec.name!r} is leased by run_id {lease.run_id!r} '
                f'(attempt {lease.attempt_id!r}) until {lease.expires_at}',
                cursor_name=spec.name,
                holder_run_id=lease.run_id,
                holder_attempt_id=lease.attempt_id,
                expires_at=lease.expires_at,
            )

    def _acquire_lease(
        self,
        spec: CursorSpec,
        record: CursorRecord | None,
        *,
        run_id: str,
        attempt_id: str,
        try_number: int,
        now: datetime,
    ) -> tuple[int, int]:
        expected_version = record.version if record is not None else 0
        new_version = expected_version + 1
        new_token = (record.fencing_token if record is not None else 0) + 1
        lease = CursorLease(
            run_id=run_id,
            attempt_id=attempt_id,
            holder_owner=spec.canonical_owner,
            fencing_token=new_token,
            acquired_at=_format_utc_iso(now),
            expires_at=_format_utc_iso(now + spec.lease_ttl),
            try_number=try_number,
        )
        if record is None:
            leased = CursorRecord(
                name=spec.name,
                owner=spec.canonical_owner,
                column=spec.column,
                value_type=spec.value_type,
                tie_column=spec.tie_column,
                version=new_version,
                fencing_token=new_token,
                active_lease=lease,
                updated_at=_format_utc_iso(now),
            )
        else:
            leased = replace(
                record,
                version=new_version,
                fencing_token=new_token,
                active_lease=lease,
                updated_at=_format_utc_iso(now),
            )
        if not self.store.compare_and_swap(
            spec.name, expected_version=expected_version, record=leased
        ):
            latest = self.store.get(spec.name)
            raise _conflict_from_record(
                f'Failed to acquire lease for cursor {spec.name!r} due to concurrent write',
                spec,
                latest,
                expected_version=expected_version,
                fencing_token=new_token,
            )
        return new_version, new_token

    def begin_run(  # noqa: PLR0913
        self,
        spec: CursorSpec,
        *,
        context: Mapping[str, Any] | None = None,
        run_id: str | None = None,
        attempt_id: str | None = None,
        try_number: int | None = None,
        upper_bound: CursorValue | None = None,
        backfill: BackfillRange | None = None,
        detect_airflow_backfill: bool = True,
        dry_run: bool = False,
    ) -> CursorSession:
        """Resolve the run window and acquire a fenced lease for forward runs."""
        eff_run_id, eff_attempt, eff_try = self._derive_identity(
            context, run_id, attempt_id, try_number
        )
        eff_backfill = (
            backfill
            if backfill is not None
            else (
                detect_backfill_range(context, value_type=spec.value_type)
                if detect_airflow_backfill
                else None
            )
        )
        record = self.store.get(spec.name)
        if record is not None:
            _validate_record_matches_spec(spec, record)
        if eff_backfill is not None:
            window = resolve_cursor_window(
                spec,
                record,
                upper_bound=upper_bound,
                backfill=eff_backfill,
                dry_run=dry_run,
            )
            return CursorSession(
                spec=spec,
                window=window,
                run_id=eff_run_id,
                attempt_id=eff_attempt,
                try_number=eff_try,
                fencing_token=0,
                expected_version=record.version if record is not None else 0,
                dry_run=dry_run,
                is_backfill=True,
            )
        is_duplicate = record is not None and record.last_run_id == eff_run_id
        if dry_run:
            window = resolve_cursor_window(
                spec,
                record,
                upper_bound=upper_bound,
                dry_run=True,
                duplicate_retry=is_duplicate,
            )
            return CursorSession(
                spec=spec,
                window=window,
                run_id=eff_run_id,
                attempt_id=eff_attempt,
                try_number=eff_try,
                fencing_token=0,
                expected_version=record.version if record is not None else 0,
                dry_run=True,
                already_committed_for_run=is_duplicate,
            )
        if is_duplicate and record is not None:
            need_lease, noop_session = self._handle_duplicate_run(
                spec, record, eff_run_id, eff_attempt, eff_try
            )
            if not need_lease and noop_session is not None:
                return noop_session
        window = resolve_cursor_window(
            spec, record, upper_bound=upper_bound, duplicate_retry=is_duplicate
        )
        now = self._now_utc()
        self._check_active_lease(spec, record, eff_run_id, eff_try, now)
        new_version, new_token = self._acquire_lease(
            spec,
            record,
            run_id=eff_run_id,
            attempt_id=eff_attempt,
            try_number=eff_try,
            now=now,
        )
        return CursorSession(
            spec=spec,
            window=window,
            run_id=eff_run_id,
            attempt_id=eff_attempt,
            try_number=eff_try,
            fencing_token=new_token,
            expected_version=new_version,
            already_committed_for_run=is_duplicate,
        )

    def _verify_fence(self, session: CursorSession) -> CursorRecord:
        current = self.store.get(session.spec.name)
        lease = current.active_lease if current is not None else None
        valid = (
            current is not None
            and current.version == session.expected_version
            and lease is not None
            and lease.fencing_token == session.fencing_token
            and lease.attempt_id == session.attempt_id
        )
        if not valid or current is None:
            raise _conflict_from_record(
                f'Fencing check failed for cursor {session.spec.name!r}',
                session.spec,
                current,
                expected_version=session.expected_version,
                fencing_token=session.fencing_token,
            )
        return current

    def _commit_replay_session(
        self,
        session: CursorSession,
    ) -> CursorRunResult:
        if session.fencing_token == 0:
            session.committed = True
            return _result_for_non_advancing_session(
                session,
                reason='duplicate_noop',
                duplicate_retry=True,
                skipped_write=True,
            )
        current = self._verify_fence(session)
        released = replace(
            current,
            version=current.version + 1,
            active_lease=None,
            updated_at=_format_utc_iso(self._now_utc()),
        )
        if not self.store.compare_and_swap(
            session.spec.name,
            expected_version=current.version,
            record=released,
        ):
            latest = self.store.get(session.spec.name)
            raise _conflict_from_record(
                f'Failed to release replay lease for cursor {session.spec.name!r}',
                session.spec,
                latest,
                expected_version=current.version,
                fencing_token=session.fencing_token,
            )
        session.committed = True
        return CursorRunResult(
            cursor_name=session.spec.name,
            owner=session.spec.canonical_owner,
            window=session.window,
            previous_value=current.value,
            new_value=current.value,
            previous_tie_value=current.tie_value,
            new_tie_value=current.tie_value,
            advanced=False,
            version=released.version,
            fencing_token=session.fencing_token,
            duplicate_retry=True,
            reason='duplicate_replay',
        )

    def _apply_late_arrival_policy(
        self,
        session: CursorSession,
        current: CursorRecord,
        observation: WatermarkObservation | None,
    ) -> tuple[bool, str | None]:
        detected, msg = _evaluate_late_arrival(session.spec, current, observation)
        if not detected or msg is None:
            return False, None
        policy = session.spec.late_arrival_policy
        if policy == 'fail':
            obs_norm = (
                normalize_cursor_value(observation.min_value, session.spec.value_type)
                if observation is not None and observation.min_value is not None
                else None
            )
            eff_lateness = (
                session.spec.max_lateness
                if session.spec.max_lateness is not None
                else session.spec.lookback
            )
            boundary = (
                _subtract_lookback(current.value, eff_lateness, session.spec.value_type)
                if current.value is not None
                and _is_nonzero_offset(eff_lateness)
                and eff_lateness is not None
                else current.value
            )
            self.abort_run(session, reason='late_arrival')
            raise LateArrivalError(
                msg,
                cursor_name=session.spec.name,
                observed_value=obs_norm,
                boundary_value=boundary,
            )
        if policy in {'warn', 'reprocess_window'}:
            _logger.warning('%s', msg)
        return True, msg

    def commit_run(
        self,
        session: CursorSession,
        *,
        observation: WatermarkObservation | CursorValue | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> CursorRunResult:
        """Advance (if monotonic) and release the fenced lease for ``session``."""
        eff_observation = _coerce_observation(observation)
        if session.committed:
            raise CursorError(
                f'Cursor session for {session.spec.name!r} is already committed'
            )
        if session.aborted:
            raise CursorError(
                f'Cursor session for {session.spec.name!r} was already aborted'
            )
        if session.dry_run:
            session.committed = True
            return _result_for_non_advancing_session(session, reason='dry_run')
        if session.is_backfill:
            session.committed = True
            return _result_for_non_advancing_session(
                session, reason='backfill_isolated'
            )
        if session.already_committed_for_run:
            return self._commit_replay_session(session)
        current = self._verify_fence(session)
        late_detected, late_msg = self._apply_late_arrival_policy(
            session, current, eff_observation
        )
        is_empty, cand_val, cand_tie, empty_reason = _compute_candidate(
            session.spec, session, eff_observation
        )
        advanced = cand_val is not None and _is_strictly_newer(
            cand_val, cand_tie, current.value, current.tie_value, session.spec
        )
        new_value = cand_val if advanced else current.value
        new_tie = cand_tie if advanced else current.tie_value
        reason = (
            (empty_reason if is_empty else 'advanced')
            if advanced
            else (empty_reason if is_empty else 'not_newer')
        )
        merged_meta = dict(current.metadata)
        if eff_observation is not None and eff_observation.metadata:
            merged_meta.update(_sanitize_metadata(eff_observation.metadata))
        if metadata is not None:
            merged_meta.update(_sanitize_metadata(metadata))
        update_run_fields = advanced or not is_empty
        updated = replace(
            current,
            value=new_value,
            tie_value=new_tie,
            version=current.version + 1,
            active_lease=None,
            last_run_id=session.run_id if update_run_fields else current.last_run_id,
            last_attempt_id=(
                session.attempt_id if update_run_fields else current.last_attempt_id
            ),
            last_window_lower=(
                session.window.lower_bound
                if update_run_fields
                else current.last_window_lower
            ),
            last_window_upper=(
                session.window.upper_bound
                if update_run_fields
                else current.last_window_upper
            ),
            last_rows_loaded=(
                (eff_observation.row_count if eff_observation is not None else 0)
                if update_run_fields
                else current.last_rows_loaded
            ),
            updated_at=_format_utc_iso(self._now_utc()),
            metadata=merged_meta,
        )
        if not self.store.compare_and_swap(
            session.spec.name,
            expected_version=current.version,
            record=updated,
        ):
            latest = self.store.get(session.spec.name)
            raise _conflict_from_record(
                f'Failed to commit cursor {session.spec.name!r} due to concurrent write',
                session.spec,
                latest,
                expected_version=current.version,
                fencing_token=session.fencing_token,
            )
        session.committed = True
        return CursorRunResult(
            cursor_name=session.spec.name,
            owner=session.spec.canonical_owner,
            window=session.window,
            previous_value=current.value,
            new_value=updated.value,
            previous_tie_value=current.tie_value,
            new_tie_value=updated.tie_value,
            advanced=advanced,
            version=updated.version,
            fencing_token=session.fencing_token,
            late_arrival_detected=late_detected,
            late_arrival_message=late_msg,
            reason=reason,
        )

    def abort_run(
        self,
        session: CursorSession,
        *,
        reason: str = 'aborted',
    ) -> bool:
        """Release the lease held by ``session`` without advancing the watermark."""
        if (
            session.dry_run
            or session.is_backfill
            or session.committed
            or session.aborted
            or session.fencing_token == 0
        ):
            return False
        current = self.store.get(session.spec.name)
        lease = current.active_lease if current is not None else None
        if (
            current is None
            or lease is None
            or lease.fencing_token != session.fencing_token
            or lease.attempt_id != session.attempt_id
        ):
            session.aborted = True
            return False
        released = replace(
            current,
            version=current.version + 1,
            active_lease=None,
            updated_at=_format_utc_iso(self._now_utc()),
        )
        ok = self.store.compare_and_swap(
            session.spec.name,
            expected_version=current.version,
            record=released,
        )
        session.aborted = True
        if not ok:
            _logger.warning(
                'Failed to release aborted lease for cursor %r (%s)',
                session.spec.name,
                redact_secret_text(reason),
            )
        return ok

    @contextmanager
    def open_run(  # noqa: PLR0913
        self,
        spec: CursorSpec,
        *,
        context: Mapping[str, Any] | None = None,
        run_id: str | None = None,
        attempt_id: str | None = None,
        try_number: int | None = None,
        upper_bound: CursorValue | None = None,
        backfill: BackfillRange | None = None,
        detect_airflow_backfill: bool = True,
        dry_run: bool = False,
    ) -> Generator[CursorSession]:
        """Context manager that aborts the lease if exited without committing."""
        session = self.begin_run(
            spec,
            context=context,
            run_id=run_id,
            attempt_id=attempt_id,
            try_number=try_number,
            upper_bound=upper_bound,
            backfill=backfill,
            detect_airflow_backfill=detect_airflow_backfill,
            dry_run=dry_run,
        )
        try:
            yield session
        finally:
            if not session.committed and not session.aborted:
                with contextlib.suppress(CursorError):
                    self.abort_run(session, reason='uncommitted_exit')

    def reset(
        self,
        spec: CursorSpec,
        *,
        to_value: CursorValue | None = None,
        to_tie_value: str | int | None = None,
        reason: str,
        force: bool = False,
        expected_version: int | None = None,
    ) -> CursorRecord:
        """Reset a cursor to ``to_value`` (or ``None``) with anti-ABA fencing bump."""
        if not isinstance(reason, str) or not reason.strip():
            raise CursorConfigurationError('Cursor reset requires a non-empty reason')
        norm_val = (
            normalize_cursor_value(to_value, spec.value_type)
            if to_value is not None
            else None
        )
        if to_tie_value is not None and (
            spec.tie_policy != 'composite' or norm_val is None
        ):
            raise CursorConfigurationError(
                'to_tie_value is only allowed for composite cursors with a non-null to_value'
            )
        norm_tie = _normalize_tie_value(to_tie_value)
        current = self.store.get(spec.name)
        cur_version = current.version if current is not None else 0
        if expected_version is not None and cur_version != expected_version:
            raise _conflict_from_record(
                f'Cursor {spec.name!r} version mismatch during reset',
                spec,
                current,
                expected_version=expected_version,
            )
        now = self._now_utc()
        if current is not None and not force:
            if current.owner != spec.canonical_owner:
                raise CursorOwnershipError(
                    f'Cursor {spec.name!r} is owned by {current.owner!r}, '
                    f'not {spec.canonical_owner!r}',
                    cursor_name=spec.name,
                    expected_owner=spec.canonical_owner,
                    actual_owner=current.owner,
                )
            self._check_active_lease(spec, current, '__reset__', 1, now)
        reset_record = CursorRecord(
            name=spec.name,
            owner=spec.canonical_owner,
            column=spec.column,
            value_type=spec.value_type,
            value=norm_val,
            tie_column=spec.tie_column,
            tie_value=norm_tie,
            version=cur_version + 1,
            fencing_token=(current.fencing_token if current is not None else 0) + 1,
            active_lease=None,
            last_run_id=None,
            last_attempt_id=None,
            last_window_lower=None,
            last_window_upper=None,
            last_rows_loaded=None,
            updated_at=_format_utc_iso(now),
            reset_count=(current.reset_count if current is not None else 0) + 1,
            last_reset_reason=redact_secret_text(reason.strip()),
            metadata=dict(current.metadata) if current is not None else {},
        )
        if not self.store.compare_and_swap(
            spec.name,
            expected_version=cur_version,
            record=reset_record,
        ):
            latest = self.store.get(spec.name)
            raise _conflict_from_record(
                f'Failed to reset cursor {spec.name!r} due to concurrent write',
                spec,
                latest,
                expected_version=cur_version,
                fencing_token=reset_record.fencing_token,
            )
        return reset_record


def reset_cursor(
    spec: CursorSpec,
    *,
    store: CursorStore | None = None,
    to_value: CursorValue | None = None,
    to_tie_value: str | int | None = None,
    reason: str,
    force: bool = False,
    expected_version: int | None = None,
) -> CursorRecord:
    """Convenience wrapper around :meth:`CursorManager.reset`."""
    manager = CursorManager(store=store)
    return manager.reset(
        spec,
        to_value=to_value,
        to_tie_value=to_tie_value,
        reason=reason,
        force=force,
        expected_version=expected_version,
    )
