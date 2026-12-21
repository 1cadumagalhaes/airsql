"""Lightweight Airflow Asset outlet management and write-metric helpers."""

from __future__ import annotations

import importlib.metadata
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, TypeGuard

from airflow.sdk import Asset

if TYPE_CHECKING:
    from airsql.modes import OperationSummary

AUTO_OUTLETS_ATTR: Final[str] = '_airsql_auto_outlets'
MIN_AIRFLOW_PARTITION_VERSION: Final[str] = '3.4.0'
MIN_TASK_SDK_PARTITION_VERSION: Final[str] = '1.4.0'
MAX_PARTITION_KEY_LENGTH: Final[int] = 250

type AssetPartitionKeyInput = (
    str
    | Sequence[str]
    | Callable[[Mapping[str, Any]], str | Sequence[str] | None]
    | None
)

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
    'MAX_PARTITION_KEY_LENGTH',
    'MIN_AIRFLOW_PARTITION_VERSION',
    'MIN_TASK_SDK_PARTITION_VERSION',
    'AssetPartitionKeyInput',
    'UnsupportedAirflowPartitioningError',
    'WriteMetrics',
    'build_write_metrics_extra',
    'init_auto_outlets',
    'installed_airflow_version',
    'publish_write_metrics',
    'redact_secret_text',
    'render_asset_partition_key',
    'render_with_partition_key_guard',
    'require_asset_partition_keys',
    'resolve_asset_partition_keys',
    'resolve_target_assets',
    'restore_auto_outlets',
    'supports_asset_partition_keys',
    'suppress_auto_outlets',
    'validate_asset_partition_key_spec',
]


class UnsupportedAirflowPartitioningError(RuntimeError):
    """Raised when the installed Airflow version lacks required partitioning APIs."""

    def __init__(
        self,
        *,
        feature: str,
        minimum_airflow_version: str = MIN_AIRFLOW_PARTITION_VERSION,
        installed_airflow_version: str | None = None,
        missing_api: str | None = None,
        detail: str | None = None,
    ) -> None:
        self.feature = feature
        self.minimum_airflow_version = minimum_airflow_version
        self.installed_airflow_version = installed_airflow_version
        self.missing_api = missing_api
        installed = installed_airflow_version or 'unknown'
        parts = [
            f'{feature} requires Apache Airflow >= {minimum_airflow_version} '
            f'(apache-airflow-task-sdk >= {MIN_TASK_SDK_PARTITION_VERSION}); '
            f'installed version is {installed}.',
        ]
        if missing_api:
            parts.append(f'Missing API: {missing_api}.')
        if detail:
            parts.append(detail)
        super().__init__(' '.join(parts))


def installed_airflow_version() -> str | None:
    """Return the installed ``apache-airflow`` distribution version, if available."""
    try:
        return importlib.metadata.version('apache-airflow')
    except importlib.metadata.PackageNotFoundError:
        return None


def supports_asset_partition_keys() -> bool:
    """Return True when Airflow supports ``OutletEventAccessor.add_partitions``."""
    try:
        from airflow.sdk.execution_time.context import (  # noqa: PLC0415
            OutletEventAccessor,
        )
    except (ImportError, AttributeError):
        return False
    return callable(getattr(OutletEventAccessor, 'add_partitions', None))


def require_asset_partition_keys(
    *,
    feature: str = 'Logical asset partition keys',
) -> None:
    """Raise ``UnsupportedAirflowPartitioningError`` if partition keys are unavailable."""
    if not supports_asset_partition_keys():
        raise UnsupportedAirflowPartitioningError(
            feature=feature,
            installed_airflow_version=installed_airflow_version(),
            missing_api='airflow.sdk.execution_time.context.OutletEventAccessor.add_partitions',
        )


def _has_jinja_markers(text: str) -> bool:
    return '{{' in text or '{%' in text or '{#' in text


def _is_key_sequence(value: object) -> TypeGuard[Sequence[object]]:
    return isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray)
    )


def _validate_concrete_key(key: object, *, allow_template: bool = False) -> str:
    if not isinstance(key, str):
        raise TypeError(f'Asset partition key must be a str, got {type(key).__name__}.')
    if not key.strip():
        raise ValueError('Asset partition key must not be empty or whitespace-only.')
    if not (allow_template and _has_jinja_markers(key)):
        if _CONTROL_CHARS_RE.search(key):
            raise ValueError('Asset partition key must not contain control characters.')
        if len(key) > MAX_PARTITION_KEY_LENGTH:
            raise ValueError(
                f'Asset partition key exceeds maximum length of '
                f'{MAX_PARTITION_KEY_LENGTH} characters (got {len(key)}).'
            )
    return key


def validate_asset_partition_key_spec(value: AssetPartitionKeyInput) -> None:
    """Validate a parse-time ``asset_partition_key`` specification."""
    if value is None:
        return
    require_asset_partition_keys(feature='asset_partition_key')
    if callable(value):
        return
    if isinstance(value, str):
        _validate_concrete_key(value, allow_template=True)
        return
    if _is_key_sequence(value):
        if len(value) == 0:
            raise ValueError('asset_partition_key sequence must not be empty.')
        for item in value:
            _validate_concrete_key(item, allow_template=True)
        return
    raise TypeError(
        'asset_partition_key must be a str, sequence of str, callable, or None, '
        f'got {type(value).__name__}.'
    )


def render_asset_partition_key(
    value: AssetPartitionKeyInput,
    render_fn: Callable[[Any], Any],
) -> AssetPartitionKeyInput:
    """Render templated ``asset_partition_key`` strings while preserving callables."""
    if value is None or callable(value):
        return value
    if isinstance(value, str):
        return render_fn(value)
    if _is_key_sequence(value):
        return tuple(render_fn(item) for item in value)
    return value


def render_with_partition_key_guard(
    op: Any,  # noqa: ANN401
    super_render: Callable[[Any, Any], None],
    context: Any,  # noqa: ANN401
    jinja_env: Any = None,  # noqa: ANN401
) -> None:
    """Call ``super_render`` without Airflow invoking 1-arg partition key callables."""
    raw = getattr(op, 'asset_partition_key', None)
    if not callable(raw):
        super_render(context, jinja_env)
        return
    op.asset_partition_key = None
    try:
        super_render(context, jinja_env)
    finally:
        op.asset_partition_key = raw


def resolve_asset_partition_keys(
    value: AssetPartitionKeyInput,
    context: Mapping[str, Any] | None,
) -> tuple[str, ...]:
    """Resolve and validate concrete partition keys from a spec and task context."""
    if value is None:
        return ()
    if callable(value):
        ctx: Mapping[str, Any] = context if isinstance(context, Mapping) else {}
        raw: object = value(ctx)
        if raw is None:
            return ()
    else:
        raw = value
    if isinstance(raw, str):
        items: tuple[object, ...] = (raw,)
    elif _is_key_sequence(raw):
        if len(raw) == 0:
            raise ValueError('Resolved asset_partition_key sequence must not be empty.')
        items = tuple(raw)
    else:
        raise TypeError(
            'Resolved asset_partition_key must be a str, sequence of str, or None, '
            f'got {type(raw).__name__}.'
        )
    seen: set[str] = set()
    resolved: list[str] = []
    for item in items:
        key = _validate_concrete_key(item, allow_template=False)
        if key not in seen:
            seen.add(key)
            resolved.append(key)
    return tuple(resolved)


def _attach_outlet_partition_keys(
    outlet_events: Any,  # noqa: ANN401
    matched: Sequence[Asset],
    keys: Sequence[str],
) -> None:
    if not keys:
        return
    require_asset_partition_keys(feature='asset_partition_key')
    if not callable(getattr(outlet_events, '__getitem__', None)):
        return
    payload: str | list[str] = list(keys) if len(keys) > 1 else keys[0]
    for asset in matched:
        try:
            accessor = outlet_events[asset]
        except (KeyError, TypeError):
            continue
        if accessor is None:
            continue
        add_partitions = getattr(accessor, 'add_partitions', None)
        if not callable(add_partitions):
            raise UnsupportedAirflowPartitioningError(
                feature='asset_partition_key',
                installed_airflow_version=installed_airflow_version(),
                missing_api='OutletEventAccessor.add_partitions',
            )
        add_partitions(payload)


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
    published: bool = True,
    metrics: WriteMetrics | None = None,
    partition_key: AssetPartitionKeyInput = None,
) -> dict[str, Any]:
    """Publish write metrics and partition keys to matching Airflow outlet_events."""
    if not published or dry_run or bool(_summary_field(summary, 'dry_run')):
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
    resolved_keys = resolve_asset_partition_keys(partition_key, context)
    if (not extra and not resolved_keys) or not isinstance(context, Mapping):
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
    outlets = [
        outlet
        for outlet in (getattr(op, 'outlets', None) or ())
        if isinstance(outlet, Asset)
    ]
    matched = (
        [outlet for outlet in outlets if outlet.uri in target_uris]
        if target_uris
        else []
    )
    if extra and matched:
        _attach_outlet_extra(outlet_events, matched, extra)
    if resolved_keys:
        pk_targets = matched or outlets
        _attach_outlet_partition_keys(outlet_events, pk_targets, resolved_keys)
    return extra
