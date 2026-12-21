"""Lightweight Airflow Asset outlet management and write-metric helpers."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, TypeGuard

from airflow.sdk import Asset

if TYPE_CHECKING:
    from collections.abc import Sequence

    from airsql.modes import OperationSummary

AUTO_OUTLETS_ATTR: Final[str] = '_airsql_auto_outlets'

_BYTES_PER_MB: Final[int] = 1024 * 1024
_DURATION_DECIMALS: Final[int] = 4
_MAX_OPERATION_LEN: Final[int] = 128

_SQL_PREFIXES: Final[tuple[str, ...]] = (
    'SELECT ',
    'INSERT ',
    'UPDATE ',
    'DELETE ',
    'MERGE ',
    'CREATE ',
    'DROP ',
    'ALTER ',
    'WITH ',
)

_PEM_KEY_RE: Final[re.Pattern[str]] = re.compile(
    r'-----BEGIN [^-]*PRIVATE KEY-----.*?-----END [^-]*PRIVATE KEY-----',
    re.DOTALL | re.IGNORECASE,
)
_AUTH_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r'\b(Bearer|Basic)\s+[^\s,;]+',
    re.IGNORECASE,
)
_URI_PASSWORD_RE: Final[re.Pattern[str]] = re.compile(
    r'([a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:)[^@\s/]+(@)',
)
_KV_SECRET_RE: Final[re.Pattern[str]] = re.compile(
    r'\b('
    r'client_secret|private_key|access_key|api_key|apikey|'
    r'password|passwd|secret|token'
    r')\b\s*[:=]\s*(?:"[^"]*"|\'[^\']*\'|[^\s,;&]+)',
    re.IGNORECASE,
)
_CONTROL_CHARS_RE: Final[re.Pattern[str]] = re.compile(r'[\x00-\x1f\x7f]+')

__all__ = [
    'AUTO_OUTLETS_ATTR',
    'WriteMetrics',
    'build_write_metrics_extra',
    'init_auto_outlets',
    'publish_write_metrics',
    'redact_secret_text',
    'resolve_target_assets',
    'restore_auto_outlets',
    'suppress_auto_outlets',
]


@dataclass(frozen=True, slots=True)
class WriteMetrics:
    """Configuration for extracting safe write metrics from an operation summary."""

    operation: str | None = None
    rows: int | None = None
    duration: float | None = None
    bytes_processed: int | None = None
    prefer_extracted_rows: bool = False
    rows_measured: bool = True
    duration_measured: bool = True


def _get_auto_outlets(op: object) -> tuple[Asset, ...]:
    raw = getattr(op, AUTO_OUTLETS_ATTR, ()) or ()
    return tuple(item for item in raw if isinstance(item, Asset))


def resolve_target_assets(
    op: object,
    runtime_assets: Sequence[Asset] = (),
) -> tuple[Asset, ...]:
    """Return deduplicated target assets across parse-time auto-outlets and runtime."""
    seen: set[str] = set()
    resolved: list[Asset] = []
    for asset in (*_get_auto_outlets(op), *runtime_assets):
        if isinstance(asset, Asset) and asset.uri not in seen:
            seen.add(asset.uri)
            resolved.append(asset)
    return tuple(resolved)


def _summary_field(
    summary: OperationSummary | Mapping[str, Any] | None,
    key: str,
) -> object:
    if summary is None:
        return None
    if isinstance(summary, Mapping):
        return summary.get(key)
    return getattr(summary, key, None)


def _is_non_negative_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _is_non_negative_finite_number(value: object) -> TypeGuard[int | float]:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def _extract_operation(
    summary: OperationSummary | Mapping[str, Any] | None,
    operation: str | None,
) -> str | None:
    raw = (
        operation
        if operation is not None
        else _summary_field(summary, 'operation_type')
    )
    if not isinstance(raw, str):
        return None
    stripped = raw.strip()
    if not stripped or ';' in stripped:
        return None
    sanitized = redact_secret_text(stripped)
    if not sanitized or ';' in sanitized or sanitized.upper().startswith(_SQL_PREFIXES):
        return None
    return sanitized[:_MAX_OPERATION_LEN].rstrip() or None


def _extract_bytes(
    summary: OperationSummary | Mapping[str, Any] | None,
    bytes_processed: int | None,
) -> int | None:
    raw_bytes = (
        bytes_processed
        if bytes_processed is not None
        else _summary_field(summary, 'bytes_processed')
    )
    if _is_non_negative_int(raw_bytes):
        return int(raw_bytes)
    file_size_mb = _summary_field(summary, 'file_size_mb')
    if _is_non_negative_finite_number(file_size_mb):
        return round(float(file_size_mb) * _BYTES_PER_MB)
    return None


def init_auto_outlets(
    op: Any,  # noqa: ANN401
    auto_outlets: Sequence[Asset],
    *,
    user_supplied: bool,
) -> None:
    """Record auto-generated outlets on an operator unless user-supplied."""
    if user_supplied:
        setattr(op, AUTO_OUTLETS_ATTR, ())
        return
    seen: set[str] = set()
    deduped: list[Asset] = []
    for asset in auto_outlets:
        if isinstance(asset, Asset) and asset.uri not in seen:
            seen.add(asset.uri)
            deduped.append(asset)
    setattr(op, AUTO_OUTLETS_ATTR, tuple(deduped))


def suppress_auto_outlets(
    op: Any,  # noqa: ANN401
    target_assets: Sequence[Asset] | None = None,
) -> None:
    """Remove auto-generated outlets (never user-supplied) matching target_assets."""
    auto = _get_auto_outlets(op)
    if not auto:
        return
    suppress_uris = {asset.uri for asset in auto}
    if target_assets is not None:
        suppress_uris &= {
            asset.uri for asset in target_assets if isinstance(asset, Asset)
        }
    if not suppress_uris:
        return
    current = getattr(op, 'outlets', None) or ()
    op.outlets = [
        outlet
        for outlet in current
        if not (isinstance(outlet, Asset) and outlet.uri in suppress_uris)
    ]


def restore_auto_outlets(
    op: Any,  # noqa: ANN401
    target_assets: Sequence[Asset] | None = None,
) -> None:
    """Restore previously suppressed auto-generated outlets without duplicating."""
    auto = _get_auto_outlets(op)
    if not auto:
        return
    if target_assets is not None:
        allowed_uris = {
            asset.uri for asset in target_assets if isinstance(asset, Asset)
        }
        to_restore = [asset for asset in auto if asset.uri in allowed_uris]
    else:
        to_restore = list(auto)
    if not to_restore:
        return
    current: list[object] = list(getattr(op, 'outlets', None) or ())
    existing_uris: set[str] = {
        outlet.uri for outlet in current if isinstance(outlet, Asset)
    }
    changed = False
    for asset in to_restore:
        if asset.uri not in existing_uris:
            existing_uris.add(asset.uri)
            current.append(asset)
            changed = True
    if changed:
        op.outlets = current


def redact_secret_text(text: str) -> str:
    """Redact common credential patterns and strip control characters."""
    redacted = _PEM_KEY_RE.sub('[REDACTED_PRIVATE_KEY]', text)
    redacted = _AUTH_HEADER_RE.sub(r'\1 [REDACTED]', redacted)
    redacted = _URI_PASSWORD_RE.sub(r'\1[REDACTED]\2', redacted)
    redacted = _KV_SECRET_RE.sub(r'\1=[REDACTED]', redacted)
    return _CONTROL_CHARS_RE.sub(' ', redacted).strip()


def build_write_metrics_extra(
    summary: OperationSummary | Mapping[str, Any] | None = None,
    *,
    operation: str | None = None,
    rows: int | None = None,
    duration: float | None = None,
    bytes_processed: int | None = None,
    prefer_extracted_rows: bool = False,
    rows_measured: bool = True,
    duration_measured: bool = True,
) -> dict[str, Any]:
    """Build a bounded, safe metadata dict of measured write metrics."""
    extra: dict[str, Any] = {}
    op_name = _extract_operation(summary, operation)
    if op_name is not None:
        extra['operation'] = op_name
    if rows_measured:
        row_key = 'rows_extracted' if prefer_extracted_rows else 'rows_loaded'
        raw_rows = rows if rows is not None else _summary_field(summary, row_key)
        if _is_non_negative_int(raw_rows):
            extra['rows'] = int(raw_rows)
    if duration_measured:
        raw_duration = (
            duration
            if duration is not None
            else _summary_field(summary, 'duration_seconds')
        )
        if _is_non_negative_finite_number(raw_duration):
            extra['duration'] = round(float(raw_duration), _DURATION_DECIMALS)
    byte_count = _extract_bytes(summary, bytes_processed)
    if byte_count is not None:
        extra['bytes'] = byte_count
    return extra


def _attach_outlet_extra(
    outlet_events: Any,  # noqa: ANN401
    matched: Sequence[Asset],
    extra: Mapping[str, Any],
) -> None:
    if not callable(getattr(outlet_events, '__getitem__', None)):
        return
    for asset in matched:
        try:
            accessor = outlet_events[asset]
        except (KeyError, TypeError):
            continue
        if accessor is None:
            continue
        existing = getattr(accessor, 'extra', None)
        merged = dict(existing) if isinstance(existing, Mapping) else {}
        merged.update(extra)
        try:
            accessor.extra = merged
        except (AttributeError, TypeError):
            continue


def publish_write_metrics(
    op: Any,  # noqa: ANN401
    context: Mapping[str, Any] | None,
    *,
    summary: OperationSummary | Mapping[str, Any] | None = None,
    target_assets: Sequence[Asset] | None = None,
    dry_run: bool = False,
    metrics: WriteMetrics | None = None,
) -> dict[str, Any]:
    """Publish measured write metrics to matching Airflow outlet_events accessors."""
    if dry_run or bool(_summary_field(summary, 'dry_run')):
        suppress_auto_outlets(op, target_assets)
        return {}
    restore_auto_outlets(op, target_assets)
    cfg = metrics if metrics is not None else WriteMetrics()
    extra = build_write_metrics_extra(
        summary,
        operation=cfg.operation,
        rows=cfg.rows,
        duration=cfg.duration,
        bytes_processed=cfg.bytes_processed,
        prefer_extracted_rows=cfg.prefer_extracted_rows,
        rows_measured=cfg.rows_measured,
        duration_measured=cfg.duration_measured,
    )
    if not extra or not isinstance(context, Mapping):
        return extra
    outlet_events = context.get('outlet_events')
    if outlet_events is None or not callable(
        getattr(outlet_events, '__getitem__', None)
    ):
        return extra
    target_uris = (
        {asset.uri for asset in target_assets if isinstance(asset, Asset)}
        if target_assets is not None
        else {asset.uri for asset in _get_auto_outlets(op)}
    )
    if not target_uris:
        return extra
    matched = [
        outlet
        for outlet in (getattr(op, 'outlets', None) or ())
        if isinstance(outlet, Asset) and outlet.uri in target_uris
    ]
    _attach_outlet_extra(outlet_events, matched, extra)
    return extra
