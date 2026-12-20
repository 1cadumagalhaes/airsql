"""Task-state-store checkpoints and external job reconciliation for Airflow.

This module evaluates Airflow 3.4.1's
``airflow.sdk.bases.resumablejobmixin.ResumableJobMixin`` and
``apache-airflow-providers-google`` 23.1.0's
``BigQueryInsertJobOperator(durable=...)`` support and fills the gaps that
remain for AirSQL's reusable sync and deferred job recovery:

1. ``ResumableJobMixin`` only persists ``external_id`` *after* ``submit_job()``
   returns. A worker dying between the provider submit and the checkpoint write
   therefore leaves an explicit submit-before-checkpoint double-append gap that
   a retry cannot detect from the mixin's state alone.
2. Upstream ``ResumableJobMixin.execute_resumable()`` returns
   ``self.poll_until_complete(reconnect_to, context)`` on reconnect without
   calling ``self.get_job_result(...)``, so completed work is not recovered
   through the same result path as a fresh execution.
3. ``ResumableJobMixin`` is synchronous-only: it does not persist an explicit
   phase or deadline for deferred jobs or multi-phase operations, and requires
   ``ABC``/``@BaseOperatorMeta._apply_defaults``, which is incompatible with
   backend classes and AirSQL's Airflow 3.3.1 minimum compatibility target.
4. ``BigQueryInsertJobOperator`` defaults to ``force_rerun=True`` (random job
   ID suffix) and raises on ``Conflict`` when an existing job is ``DONE``
   instead of recovering the completed job.

AirSQL therefore provides this version-gated, reusable task-state-store
checkpoint and reconciliation runtime for both synchronous and deferred jobs,
reusable across BigQuery and future Wave 2 transfers (#57/#58). Capability
probes are lazy and never eagerly import ``google.cloud``,
``airflow.providers.google`` or ``airflow.sdk.bases.resumablejobmixin``.
"""

from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import importlib.util
import inspect
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

from airsql._extras import require_attr
from airsql.planner.fingerprint import (
    ExecutionPlanFingerprint,
    PlanComparison,
    PlanComponent,
    compare_plan_fingerprints,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from inspect import Parameter

__all__ = [
    'CHECKPOINT_SCHEMA_VERSION',
    'DEFAULT_CHECKPOINT_PREFIX',
    'CheckpointPrimitive',
    'ExternalJobAdapter',
    'ExternalJobState',
    'JobCheckpoint',
    'ReconciledJob',
    'ReconciliationRequest',
    'RecoveryCapabilities',
    'RecoveryMode',
    'RecoveryPhase',
    'RecoveryPlanMismatchError',
    'TaskExecutionIdentity',
    'TaskStateCheckpointStore',
    'build_bigquery_job_trigger',
    'build_deterministic_job_id',
    'compare_checkpoint_plan',
    'compute_operation_fingerprint',
    'detect_recovery_capabilities',
    'extract_task_identity',
    'reconcile_external_job',
    'remaining_timeout',
    'resolve_deadline_utc',
    'resolve_timeout_seconds',
    'sanitize_checkpoint_metadata',
]

type RecoveryPhase = Literal[
    'preparing',
    'submitted',
    'deferred',
    'polling',
    'completed',
    'failed',
]
type ExternalJobState = Literal['active', 'succeeded', 'failed', 'not_found']
type RecoveryMode = Literal['disabled', 'state_store', 'unavailable']
type CheckpointPrimitive = str | int | float | bool | None
type ReconciledState = Literal['active', 'succeeded', 'failed']

CHECKPOINT_SCHEMA_VERSION = 1
DEFAULT_CHECKPOINT_PREFIX = 'airsql:recovery:v1'

_VALID_PHASES: tuple[RecoveryPhase, ...] = (
    'preparing',
    'submitted',
    'deferred',
    'polling',
    'completed',
    'failed',
)
_MIN_TASK_STATE_STORE_AIRFLOW = (3, 3, 0)
_MIN_DURABLE_GOOGLE_PROVIDER = (23, 0, 0)
_VERSION_RE = re.compile(r'(\d+)\.(\d+)(?:\.(\d+))?')
_LABEL_RE = re.compile(r'[^A-Za-z0-9_-]+')
_REQUIRED_STR_FIELDS = ('backend', 'operation', 'job_id', 'fingerprint')
_OPTIONAL_STR_FIELDS = ('project_id', 'location', 'conn_id', 'deadline_iso')
_HEX_CHARS = frozenset('0123456789abcdef')
_ALLOWED_COMPONENT_DIGEST_LENS = frozenset({16, 32, 64})
_VALID_COMPONENT_KEYS: Final[frozenset[str]] = frozenset(
    comp.value for comp in PlanComponent
)

_FORBIDDEN_METADATA_KEYS: tuple[str, ...] = (
    'password',
    'passwd',
    'secret',
    'token',
    'private_key',
    'keyfile',
    'credential',
    'authorization',
    'api_key',
    'auth_header',
    'cookie',
    'dsn',
    'conn_uri',
    'service_account',
)
_SECRET_VALUE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r'-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----'),
    re.compile(r'^bearer\s+\S+', re.IGNORECASE),
    re.compile(r'://[^/\s:@]+:[^/\s@]+@'),
)


@dataclass(frozen=True, slots=True, kw_only=True)
class RecoveryCapabilities:
    """Detected Airflow/provider capabilities for recovery orchestration."""

    airflow_version: str | None
    airflow_version_tuple: tuple[int, int, int] | None
    task_state_store_supported: bool
    task_state_store_available: bool
    resumable_job_mixin_available: bool
    google_provider_version: str | None
    google_provider_durable_supported: bool
    mode: RecoveryMode


def _read_airflow_version() -> str | None:
    try:
        return importlib.metadata.version('apache-airflow')
    except importlib.metadata.PackageNotFoundError:
        pass
    try:
        module = importlib.import_module('airflow')
    except ImportError:
        return None
    version = getattr(module, '__version__', None)
    return version if isinstance(version, str) else None


def _read_google_provider_version() -> str | None:
    try:
        return importlib.metadata.version('apache-airflow-providers-google')
    except importlib.metadata.PackageNotFoundError:
        return None


def _parse_version_tuple(version: str | None) -> tuple[int, int, int] | None:
    if version is None:
        return None
    match = _VERSION_RE.match(version.strip())
    if match is None:
        return None
    patch_group = match.group(3)
    patch = int(patch_group) if patch_group is not None else 0
    return int(match.group(1)), int(match.group(2)), patch


def _module_available(module_name: str) -> bool:
    try:
        return importlib.util.find_spec(module_name) is not None
    except (ImportError, ModuleNotFoundError, ValueError):
        return False


def _task_state_store_available(context: Mapping[str, Any] | None) -> bool:
    if context is None:
        return False
    store = context.get('task_state_store')
    if store is None:
        return False
    return callable(getattr(store, 'get', None)) and callable(
        getattr(store, 'set', None),
    )


def detect_recovery_capabilities(
    context: Mapping[str, Any] | None = None,
    *,
    durable: bool = True,
) -> RecoveryCapabilities:
    """Detect Airflow version, task-state-store and provider capabilities."""
    airflow_version = _read_airflow_version()
    airflow_tuple = _parse_version_tuple(airflow_version)
    state_store_available = _task_state_store_available(context)
    if airflow_tuple is not None and airflow_tuple < _MIN_TASK_STATE_STORE_AIRFLOW:
        state_store_supported = False
    else:
        state_store_supported = airflow_tuple is not None
    google_version = _read_google_provider_version()
    google_tuple = _parse_version_tuple(google_version)
    google_durable = (
        google_tuple is not None and google_tuple >= _MIN_DURABLE_GOOGLE_PROVIDER
    )
    resumable_available = _module_available(
        'airflow.sdk.bases.resumablejobmixin',
    )
    if not durable:
        mode: RecoveryMode = 'disabled'
    elif state_store_supported and state_store_available:
        mode = 'state_store'
    else:
        mode = 'unavailable'
    return RecoveryCapabilities(
        airflow_version=airflow_version,
        airflow_version_tuple=airflow_tuple,
        task_state_store_supported=state_store_supported,
        task_state_store_available=state_store_available,
        resumable_job_mixin_available=resumable_available,
        google_provider_version=google_version,
        google_provider_durable_supported=google_durable,
        mode=mode,
    )


def _validate_safe_string(field_name: str, value: str | None) -> str | None:
    if value is None:
        return None
    for pattern in _SECRET_VALUE_PATTERNS:
        if pattern.search(value):
            raise ValueError(f'{field_name} appears to contain a credential')
    return value


def _sanitize_primitive(key: str, value: object) -> CheckpointPrimitive:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        _validate_safe_string(key, value)
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f'checkpoint metadata value for {key!r} is not finite')
        return value
    raise ValueError(f'checkpoint metadata value for {key!r} must be a primitive')


def sanitize_checkpoint_metadata(
    metadata: Mapping[str, Any] | None,
) -> dict[str, CheckpointPrimitive]:
    """Validate checkpoint metadata and strip it to JSON-safe primitives."""
    if metadata is None:
        return {}
    sanitized: dict[str, CheckpointPrimitive] = {}
    for key, value in metadata.items():
        if not isinstance(key, str):
            raise ValueError('checkpoint metadata keys must be strings')  # noqa: TRY004
        lowered = key.lower()
        if any(fragment in lowered for fragment in _FORBIDDEN_METADATA_KEYS):
            raise ValueError(f'checkpoint metadata key is not allowed: {key!r}')
        sanitized[key] = _sanitize_primitive(key, value)
    return sanitized


def _require_safe_string(field_name: str, value: str) -> str:
    if not value:
        raise ValueError(f'{field_name} must be a non-empty string')
    validated = _validate_safe_string(field_name, value)
    if validated is None:
        raise ValueError(f'{field_name} must be a non-empty string')
    return validated


def _is_valid_generation(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and value >= 0


def _validate_generation(value: object) -> int:
    if not _is_valid_generation(value):
        raise ValueError('generation must be a non-negative integer')
    return cast('int', value)


def _is_valid_fingerprint_version(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and value > 0


def _validate_fingerprint_version(value: object) -> int | None:
    if value is None:
        return None
    if not _is_valid_fingerprint_version(value):
        raise ValueError('fingerprint_version must be a positive integer')
    return cast('int', value)


def _is_valid_digest_hex(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) in _ALLOWED_COMPONENT_DIGEST_LENS
        and all(ch in _HEX_CHARS for ch in value)
    )


def _validate_component_digests(value: object) -> dict[str, str] | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise ValueError('component_digests must be a mapping')  # noqa: TRY004
    validated: dict[str, str] = {}
    for key, digest in value.items():
        if not isinstance(key, str) or key not in _VALID_COMPONENT_KEYS:
            raise ValueError(f'component_digests key is not allowed: {key!r}')
        if not _is_valid_digest_hex(digest):
            raise ValueError(
                f'component_digests value for {key!r} must be a '
                'lowercase hex digest of length 16, 32, or 64'
            )
        validated[key] = digest
    return validated


def _as_phase(value: object) -> RecoveryPhase | None:
    if isinstance(value, str) and value in _VALID_PHASES:
        return value
    return None


def _read_required_strings(data: Mapping[str, Any]) -> dict[str, str] | None:
    values: dict[str, str] = {}
    for name in _REQUIRED_STR_FIELDS:
        value = data.get(name)
        if not isinstance(value, str) or not value:
            return None
        values[name] = value
    return values


def _read_optional_strings(data: Mapping[str, Any]) -> dict[str, str | None] | None:
    values: dict[str, str | None] = {}
    for name in _OPTIONAL_STR_FIELDS:
        value = data.get(name)
        if value is None:
            values[name] = None
        elif isinstance(value, str):
            values[name] = value
        else:
            return None
    return values


@dataclass(frozen=True, slots=True, kw_only=True)
class JobCheckpoint:
    """Credential-safe checkpoint for an external provider job."""

    backend: str
    operation: str
    phase: RecoveryPhase
    job_id: str
    fingerprint: str
    phase_key: str = 'main'
    project_id: str | None = None
    location: str | None = None
    conn_id: str | None = None
    generation: int = 0
    deadline_iso: str | None = None
    schema_version: int = CHECKPOINT_SCHEMA_VERSION
    fingerprint_version: int | None = None
    component_digests: Mapping[str, str] | None = None
    metadata: Mapping[str, CheckpointPrimitive] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the checkpoint as a validated, JSON-safe dictionary."""
        payload: dict[str, Any] = {
            'schema_version': self.schema_version,
            'backend': _require_safe_string('backend', self.backend),
            'operation': _require_safe_string('operation', self.operation),
            'phase': self.phase,
            'job_id': _require_safe_string('job_id', self.job_id),
            'fingerprint': _require_safe_string('fingerprint', self.fingerprint),
            'phase_key': _require_safe_string('phase_key', self.phase_key),
            'project_id': _validate_safe_string('project_id', self.project_id),
            'location': _validate_safe_string('location', self.location),
            'conn_id': _validate_safe_string('conn_id', self.conn_id),
            'generation': _validate_generation(self.generation),
            'deadline_iso': self.deadline_iso,
            'metadata': sanitize_checkpoint_metadata(self.metadata),
        }
        fp_version = _validate_fingerprint_version(self.fingerprint_version)
        if fp_version is not None:
            payload['fingerprint_version'] = fp_version
        digests = _validate_component_digests(self.component_digests)
        if digests is not None:
            payload['component_digests'] = digests
        return payload

    @classmethod
    def from_dict(cls, raw: object) -> JobCheckpoint | None:
        """Parse a checkpoint payload, returning ``None`` when corrupt or unsafe."""
        if not isinstance(raw, Mapping):
            return None
        data: Mapping[str, Any] = raw
        if data.get('schema_version') != CHECKPOINT_SCHEMA_VERSION:
            return None
        required = _read_required_strings(data)
        optional = _read_optional_strings(data)
        phase = _as_phase(data.get('phase'))
        generation = data.get('generation', 0)
        phase_key = data.get('phase_key', 'main')
        if (
            required is None
            or optional is None
            or phase is None
            or not _is_valid_generation(generation)
            or not isinstance(phase_key, str)
            or not phase_key
        ):
            return None
        metadata_raw = data.get('metadata')
        if metadata_raw is not None and not isinstance(metadata_raw, Mapping):
            return None
        try:
            fp_version = _validate_fingerprint_version(data.get('fingerprint_version'))
            component_digests = _validate_component_digests(
                data.get('component_digests')
            )
            checkpoint = cls(
                backend=required['backend'],
                operation=required['operation'],
                phase=phase,
                job_id=required['job_id'],
                fingerprint=required['fingerprint'],
                phase_key=phase_key,
                project_id=optional['project_id'],
                location=optional['location'],
                conn_id=optional['conn_id'],
                generation=cast('int', generation),
                deadline_iso=optional['deadline_iso'],
                fingerprint_version=fp_version,
                component_digests=component_digests,
                metadata=sanitize_checkpoint_metadata(metadata_raw),
            )
            checkpoint.to_dict()
        except (TypeError, ValueError):
            return None
        return checkpoint


class RecoveryPlanMismatchError(RuntimeError):
    """Raised when a stored recovery checkpoint does not match the current plan."""

    checkpoint: JobCheckpoint
    comparison: PlanComparison
    changed_components: tuple[PlanComponent, ...]

    def __init__(self, checkpoint: JobCheckpoint, comparison: PlanComparison) -> None:
        self.checkpoint = checkpoint
        self.comparison = comparison
        self.changed_components = comparison.changed_components
        super().__init__(comparison.explain())


def compare_checkpoint_plan(
    checkpoint: JobCheckpoint,
    plan: ExecutionPlanFingerprint | str,
    *,
    fingerprint_version: int | None = None,
) -> PlanComparison:
    """Compare a stored checkpoint against a target plan or legacy digest."""
    if isinstance(plan, ExecutionPlanFingerprint):
        return compare_plan_fingerprints(
            checkpoint.fingerprint,
            plan,
            expected_version=checkpoint.fingerprint_version,
            expected_component_digests=checkpoint.component_digests,
        )
    exp_ver = checkpoint.fingerprint_version
    act_ver = fingerprint_version
    if exp_ver is not None and act_ver is not None and exp_ver != act_ver:
        return PlanComparison(
            matched=False,
            expected_digest=checkpoint.fingerprint,
            actual_digest=plan,
            expected_version=exp_ver,
            actual_version=act_ver,
            version_mismatch=True,
            changed_components=(),
            component_diffs=(),
            reason=f'fingerprint_version_mismatch: expected v{exp_ver}, got v{act_ver}',
        )
    if not checkpoint.fingerprint or not plan:
        return PlanComparison(
            matched=False,
            expected_digest=checkpoint.fingerprint,
            actual_digest=plan,
            expected_version=exp_ver,
            actual_version=act_ver,
            version_mismatch=False,
            changed_components=(),
            component_diffs=(),
            reason='empty_or_invalid_digest',
        )
    matched = checkpoint.fingerprint == plan
    return PlanComparison(
        matched=matched,
        expected_digest=checkpoint.fingerprint,
        actual_digest=plan,
        expected_version=exp_ver,
        actual_version=act_ver,
        version_mismatch=False,
        changed_components=(),
        component_diffs=(),
        reason='plan_fingerprints_match' if matched else 'plan_digest_mismatch',
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class TaskExecutionIdentity:
    """Stable identity of a task execution within a DAG run."""

    dag_id: str
    run_id: str
    task_id: str
    map_index: int = -1
    try_number: int = 1


def _get_attr(obj: object, name: str) -> object:
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get(name)
    return getattr(obj, name, None)


def _first_string(*values: object) -> str | None:
    for value in values:
        if isinstance(value, str) and value:
            return value
    return None


def _optional_int(value: object, *, default: int, minimum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return default
    if minimum is not None and value < minimum:
        return default
    return value


def extract_task_identity(
    context: Mapping[str, Any] | None,
    *,
    fallback_task_id: str = 'airsql',
) -> TaskExecutionIdentity | None:
    """Extract a deterministic task identity from an Airflow context mapping."""
    if context is None:
        return None
    ti = context.get('ti') or context.get('task_instance')
    dag = context.get('dag')
    dag_run = context.get('dag_run')
    dag_id = _first_string(
        _get_attr(ti, 'dag_id'),
        _get_attr(dag, 'dag_id'),
        _get_attr(dag_run, 'dag_id'),
        context.get('dag_id'),
    )
    run_id = _first_string(
        _get_attr(ti, 'run_id'),
        context.get('run_id'),
        _get_attr(dag_run, 'run_id'),
    )
    task_obj = _get_attr(ti, 'task')
    task_id = _first_string(
        _get_attr(ti, 'task_id'),
        _get_attr(task_obj, 'task_id'),
        fallback_task_id,
    )
    if dag_id is None or run_id is None or task_id is None:
        return None
    map_index = _optional_int(_get_attr(ti, 'map_index'), default=-1)
    try_number = _optional_int(_get_attr(ti, 'try_number'), default=1, minimum=1)
    return TaskExecutionIdentity(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
    )


def _fingerprint_json_default(value: object) -> str:
    if isinstance(value, ExecutionPlanFingerprint):
        return value.versioned_digest
    return str(value)


def compute_operation_fingerprint(*parts: object) -> str:
    """Hash operation inputs into a stable 32-character fingerprint."""
    payload = json.dumps(
        parts,
        sort_keys=True,
        separators=(',', ':'),
        default=_fingerprint_json_default,
    )
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:32]


def _sanitize_label(value: str, *, max_length: int, fallback: str) -> str:
    cleaned = _LABEL_RE.sub('_', value).strip('_').lower()
    return cleaned[:max_length] or fallback


def build_deterministic_job_id(
    identity: TaskExecutionIdentity,
    *,
    operation: str,
    fingerprint: str | ExecutionPlanFingerprint,
    phase_key: str = 'main',
    generation: int = 0,
    prefix: str = 'airsql',
) -> str:
    """Build a provider-safe deterministic job ID that excludes ``try_number``."""
    _validate_generation(generation)
    safe_prefix = _sanitize_label(prefix, max_length=16, fallback='airsql')
    safe_operation = _sanitize_label(operation, max_length=24, fallback='job')
    fp_value = (
        fingerprint.versioned_digest
        if isinstance(fingerprint, ExecutionPlanFingerprint)
        else fingerprint
    )
    payload = {
        'dag_id': identity.dag_id,
        'run_id': identity.run_id,
        'task_id': identity.task_id,
        'map_index': identity.map_index,
        'operation': operation,
        'phase_key': phase_key,
        'fingerprint': fp_value,
        'generation': generation,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(',', ':'))
    digest = hashlib.sha256(canonical.encode('utf-8')).hexdigest()[:32]
    return f'{safe_prefix}_{safe_operation}_{digest}_g{generation}'


def _load_never_expire() -> timedelta | None:
    try:
        module = importlib.import_module('airflow.sdk.execution_time.context')
    except ImportError:
        return None
    value = getattr(module, 'NEVER_EXPIRE', None)
    return value if isinstance(value, timedelta) else None


def _signature_parameters(target: Callable[..., Any]) -> Mapping[str, Parameter]:
    try:
        return inspect.signature(target).parameters
    except (TypeError, ValueError):
        return {}


def _init_parameters(target: object) -> Mapping[str, Parameter]:
    try:
        signature = inspect.signature(target.__init__)
    except (AttributeError, TypeError, ValueError):
        return {}
    return signature.parameters


class TaskStateCheckpointStore:
    """Task-state-store wrapper with version gating and checkpoint validation."""

    capabilities: RecoveryCapabilities
    prefix: str
    _store: Any

    def __init__(
        self,
        context: Mapping[str, Any] | None = None,
        *,
        durable: bool = True,
        prefix: str = DEFAULT_CHECKPOINT_PREFIX,
    ) -> None:
        self.capabilities = detect_recovery_capabilities(context, durable=durable)
        self.prefix = prefix
        store: Any = context.get('task_state_store') if context is not None else None
        self._store = store if self.capabilities.mode == 'state_store' else None

    @property
    def is_active(self) -> bool:
        """Whether a usable task state store is attached and supported."""
        return self._store is not None

    def checkpoint_key(self, phase_key: str = 'main') -> str:
        """Return the namespaced task-state-store key for a phase."""
        return f'{self.prefix}:{phase_key}'

    def load(self, phase_key: str = 'main') -> JobCheckpoint | None:
        """Load and validate the checkpoint for a phase, if present."""
        if self._store is None:
            return None
        raw = self._store.get(self.checkpoint_key(phase_key))
        return JobCheckpoint.from_dict(raw)

    def save(self, checkpoint: JobCheckpoint) -> None:
        """Persist a validated checkpoint, requesting never-expire retention."""
        if self._store is None:
            return
        payload = checkpoint.to_dict()
        key = self.checkpoint_key(checkpoint.phase_key)
        retention = _load_never_expire()
        if retention is not None and 'retention' in _signature_parameters(
            self._store.set,
        ):
            self._store.set(key, payload, retention=retention)
        else:
            self._store.set(key, payload)

    def delete(self, phase_key: str = 'main') -> None:
        """Delete a stored checkpoint for a phase when supported."""
        if self._store is None:
            return
        delete = getattr(self._store, 'delete', None)
        if callable(delete):
            delete(self.checkpoint_key(phase_key))


def _timeout_seconds_value(
    execution_timeout: timedelta | float | int | None,
) -> float | None:
    if isinstance(execution_timeout, timedelta):
        return execution_timeout.total_seconds()
    if isinstance(execution_timeout, bool):
        return None
    if isinstance(execution_timeout, (int, float)):
        return float(execution_timeout)
    return None


def resolve_timeout_seconds(
    *,
    execution_timeout: timedelta | float | int | None = None,
    job_timeout_ms: int | None = None,
) -> float | None:
    """Resolve the tightest timeout in seconds, clamping non-positive to zero."""
    candidates: list[float] = []
    execution_seconds = _timeout_seconds_value(execution_timeout)
    if execution_seconds is not None:
        candidates.append(execution_seconds)
    if job_timeout_ms is not None and not isinstance(job_timeout_ms, bool):
        candidates.append(job_timeout_ms / 1000.0)
    if not candidates:
        return None
    return max(min(candidates), 0.0)


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def resolve_deadline_utc(
    *,
    timeout_seconds: float | None = None,
    checkpoint: JobCheckpoint | None = None,
    deadline_iso: str | None = None,
    now: datetime | None = None,
) -> datetime | None:
    """Resolve a UTC deadline, preserving existing checkpoint deadlines."""
    explicit = deadline_iso
    if explicit is None and checkpoint is not None:
        explicit = checkpoint.deadline_iso
    if explicit is not None:
        return _ensure_utc(datetime.fromisoformat(explicit))
    if timeout_seconds is None:
        return None
    base = _ensure_utc(now) if now is not None else datetime.now(tz=UTC)
    return base + timedelta(seconds=timeout_seconds)


def remaining_timeout(
    deadline: datetime | None,
    *,
    now: datetime | None = None,
) -> timedelta | None:
    """Return the remaining duration until a deadline, if one is set."""
    if deadline is None:
        return None
    base = _ensure_utc(now) if now is not None else datetime.now(tz=UTC)
    return _ensure_utc(deadline) - base


class ExternalJobAdapter[JobT](Protocol):
    """Provider-specific adapter used by the reconciliation engine."""

    def lookup(
        self,
        job_id: str,
        project_id: str | None,
        location: str | None,
    ) -> tuple[ExternalJobState, JobT | None]: ...

    def submit(
        self,
        job_id: str | None,
    ) -> tuple[str, JobT, str | None, str | None]: ...

    def extract_state(self, job: JobT) -> ExternalJobState: ...

    def is_conflict(self, exc: Exception) -> bool: ...


def _validate_plan_component_digests(
    plan_fingerprint: ExecutionPlanFingerprint,
    component_digests: Mapping[str, str],
) -> None:
    validated_digests = _validate_component_digests(component_digests)
    if validated_digests is None:
        return
    for key, digest in validated_digests.items():
        expected = plan_fingerprint.component_digest(key)
        if not expected.startswith(digest):
            raise ValueError(
                'component_digests does not match plan_fingerprint.component_digests'
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class ReconciliationRequest:
    """Inputs controlling one external job reconciliation attempt."""

    store: TaskStateCheckpointStore
    identity: TaskExecutionIdentity | None
    backend: str
    operation: str
    fingerprint: str = ''
    plan_fingerprint: ExecutionPlanFingerprint | None = None
    fingerprint_version: int | None = None
    component_digests: Mapping[str, str] | None = None
    reject_on_plan_mismatch: bool = False
    phase_key: str = 'main'
    conn_id: str | None = None
    project_id: str | None = None
    location: str | None = None
    deadline_iso: str | None = None
    metadata: Mapping[str, CheckpointPrimitive] = field(default_factory=dict)
    target_phase: RecoveryPhase = 'submitted'
    max_generations: int = 32

    def __post_init__(self) -> None:
        if self.plan_fingerprint is not None:
            if not self.fingerprint:
                object.__setattr__(self, 'fingerprint', self.plan_fingerprint.digest)
            elif self.fingerprint != self.plan_fingerprint.digest:
                raise ValueError('fingerprint does not match plan_fingerprint.digest')
            if self.fingerprint_version is None:
                object.__setattr__(
                    self,
                    'fingerprint_version',
                    self.plan_fingerprint.fingerprint_version,
                )
            elif self.fingerprint_version != self.plan_fingerprint.fingerprint_version:
                raise ValueError(
                    'fingerprint_version does not match '
                    'plan_fingerprint.fingerprint_version'
                )
            if self.component_digests is None:
                object.__setattr__(
                    self,
                    'component_digests',
                    self.plan_fingerprint.short_component_digests,
                )
            else:
                _validate_plan_component_digests(
                    self.plan_fingerprint, self.component_digests
                )
        if not self.fingerprint:
            raise ValueError('fingerprint or plan_fingerprint is required')


@dataclass(frozen=True, slots=True, kw_only=True)
class ReconciledJob[JobT]:
    """Result of reconciling an external job with task-state checkpoints."""

    job: JobT
    state: ReconciledState
    checkpoint: JobCheckpoint
    reattached: bool
    plan_mismatch: PlanComparison | None = None


def _persist_checkpoint(
    request: ReconciliationRequest,
    *,
    phase: RecoveryPhase,
    job_id: str,
    generation: int,
    project_id: str | None = None,
    location: str | None = None,
    deadline_iso: str | None = None,
    metadata: Mapping[str, CheckpointPrimitive] | None = None,
) -> JobCheckpoint:
    checkpoint = JobCheckpoint(
        backend=request.backend,
        operation=request.operation,
        phase=phase,
        job_id=job_id,
        fingerprint=request.fingerprint,
        phase_key=request.phase_key,
        project_id=project_id if project_id is not None else request.project_id,
        location=location if location is not None else request.location,
        conn_id=request.conn_id,
        generation=generation,
        deadline_iso=(
            deadline_iso if deadline_iso is not None else request.deadline_iso
        ),
        fingerprint_version=request.fingerprint_version,
        component_digests=request.component_digests,
        metadata=dict(metadata) if metadata is not None else dict(request.metadata),
    )
    request.store.save(checkpoint)
    return checkpoint


def _finish_submission[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
    job: JobT,
    job_id: str,
    generation: int,
    *,
    reattached: bool,
    project_id: str | None = None,
    location: str | None = None,
) -> ReconciledJob[JobT]:
    raw_state = adapter.extract_state(job)
    if raw_state == 'succeeded':
        state: ReconciledState = 'succeeded'
        phase: RecoveryPhase = 'completed'
    elif raw_state == 'failed':
        state = 'failed'
        phase = 'failed'
    else:
        state = 'active'
        phase = request.target_phase
    checkpoint = _persist_checkpoint(
        request,
        phase=phase,
        job_id=job_id,
        generation=generation,
        project_id=project_id,
        location=location,
    )
    return ReconciledJob(
        job=job,
        state=state,
        checkpoint=checkpoint,
        reattached=reattached,
    )


def _probe_prior[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
    prior: JobCheckpoint,
) -> tuple[ReconciledJob[JobT] | None, int]:
    state, job = adapter.lookup(
        prior.job_id,
        prior.project_id or request.project_id,
        prior.location or request.location,
    )
    project_id = prior.project_id or request.project_id
    location = prior.location or request.location
    if state == 'active' and job is not None:
        checkpoint = _persist_checkpoint(
            request,
            phase=request.target_phase,
            job_id=prior.job_id,
            generation=prior.generation,
            project_id=project_id,
            location=location,
            deadline_iso=prior.deadline_iso or request.deadline_iso,
            metadata=dict(prior.metadata) | dict(request.metadata),
        )
        return (
            ReconciledJob(
                job=job,
                state='active',
                checkpoint=checkpoint,
                reattached=True,
            ),
            0,
        )
    if state == 'succeeded' and job is not None:
        checkpoint = _persist_checkpoint(
            request,
            phase='completed',
            job_id=prior.job_id,
            generation=prior.generation,
            project_id=project_id,
            location=location,
            deadline_iso=prior.deadline_iso or request.deadline_iso,
            metadata=dict(prior.metadata) | dict(request.metadata),
        )
        return (
            ReconciledJob(
                job=job,
                state='succeeded',
                checkpoint=checkpoint,
                reattached=True,
            ),
            0,
        )
    if state == 'failed':
        _persist_checkpoint(
            request,
            phase='failed',
            job_id=prior.job_id,
            generation=prior.generation,
            project_id=project_id,
            location=location,
            deadline_iso=prior.deadline_iso or request.deadline_iso,
            metadata=dict(prior.metadata) | dict(request.metadata),
        )
        return None, prior.generation + 1
    if prior.phase == 'preparing':
        return None, prior.generation
    return None, prior.generation + 1


def _reconcile_conflict[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
    exc: Exception,
    candidate_id: str,
    generation: int,
) -> ReconciledJob[JobT] | None:
    state, job = adapter.lookup(candidate_id, request.project_id, request.location)
    if state == 'active' and job is not None:
        checkpoint = _persist_checkpoint(
            request,
            phase=request.target_phase,
            job_id=candidate_id,
            generation=generation,
        )
        return ReconciledJob(
            job=job,
            state='active',
            checkpoint=checkpoint,
            reattached=True,
        )
    if state == 'succeeded' and job is not None:
        checkpoint = _persist_checkpoint(
            request,
            phase='completed',
            job_id=candidate_id,
            generation=generation,
        )
        return ReconciledJob(
            job=job,
            state='succeeded',
            checkpoint=checkpoint,
            reattached=True,
        )
    if state == 'failed':
        _persist_checkpoint(
            request,
            phase='failed',
            job_id=candidate_id,
            generation=generation,
        )
        return None
    raise exc


def _submit_candidate[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
    candidate_id: str,
    generation: int,
) -> ReconciledJob[JobT] | None:
    try:
        _, job, _, _ = adapter.submit(candidate_id)
    except Exception as exc:
        if not adapter.is_conflict(exc):
            raise
        return _reconcile_conflict(
            request,
            adapter,
            exc,
            candidate_id,
            generation,
        )
    return _finish_submission(
        request,
        adapter,
        job,
        candidate_id,
        generation,
        reattached=False,
    )


def _attempt_generation[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
    identity: TaskExecutionIdentity,
    generation: int,
) -> ReconciledJob[JobT] | None:
    candidate_id = build_deterministic_job_id(
        identity,
        operation=request.operation,
        fingerprint=request.fingerprint,
        phase_key=request.phase_key,
        generation=generation,
    )
    state, job = adapter.lookup(candidate_id, request.project_id, request.location)
    if state == 'active' and job is not None:
        checkpoint = _persist_checkpoint(
            request,
            phase=request.target_phase,
            job_id=candidate_id,
            generation=generation,
        )
        return ReconciledJob(
            job=job,
            state='active',
            checkpoint=checkpoint,
            reattached=True,
        )
    if state == 'succeeded' and job is not None:
        checkpoint = _persist_checkpoint(
            request,
            phase='completed',
            job_id=candidate_id,
            generation=generation,
        )
        return ReconciledJob(
            job=job,
            state='succeeded',
            checkpoint=checkpoint,
            reattached=True,
        )
    if state == 'failed':
        _persist_checkpoint(
            request,
            phase='failed',
            job_id=candidate_id,
            generation=generation,
        )
        return None
    return _submit_candidate(request, adapter, candidate_id, generation)


def _reconcile_with_identity[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
    start_generation: int,
) -> ReconciledJob[JobT]:
    identity = request.identity
    if identity is None:
        raise ValueError('identity is required for generation reconciliation')
    end_generation = start_generation + request.max_generations
    for generation in range(start_generation, end_generation):
        outcome = _attempt_generation(request, adapter, identity, generation)
        if outcome is not None:
            return outcome
    raise RuntimeError(
        f'Exhausted {request.max_generations} external job generations for '
        f'operation {request.operation!r}',
    )


def _submit_without_identity[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
) -> ReconciledJob[JobT]:
    job_id, job, project_id, location = adapter.submit(None)
    return _finish_submission(
        request,
        adapter,
        job,
        job_id,
        0,
        reattached=False,
        project_id=project_id,
        location=location,
    )


def reconcile_external_job[JobT](
    request: ReconciliationRequest,
    adapter: ExternalJobAdapter[JobT],
) -> ReconciledJob[JobT]:
    """Recover or submit an external job without duplicate appends."""
    prior = request.store.load(request.phase_key)
    start_generation = 0
    plan_mismatch: PlanComparison | None = None
    if prior is not None:
        comparison = compare_checkpoint_plan(
            prior,
            request.plan_fingerprint
            if request.plan_fingerprint is not None
            else request.fingerprint,
            fingerprint_version=request.fingerprint_version,
        )
        if comparison.matched:
            outcome, start_generation = _probe_prior(request, adapter, prior)
            if outcome is not None:
                return outcome
        elif request.reject_on_plan_mismatch:
            raise RecoveryPlanMismatchError(prior, comparison)
        else:
            plan_mismatch = comparison
    if request.identity is None:
        outcome = _submit_without_identity(request, adapter)
    else:
        outcome = _reconcile_with_identity(request, adapter, start_generation)
    if plan_mismatch is not None:
        return replace(outcome, plan_mismatch=plan_mismatch)
    return outcome


def build_bigquery_job_trigger(
    *,
    conn_id: str,
    job_id: str,
    project_id: str,
    location: str | None,
    poll_interval: float = 4.0,
    cancel_on_kill: bool = True,
    dataset_id: str | None = None,
    table_id: str | None = None,
) -> Any:  # noqa: ANN401
    """Build a BigQueryInsertJobTrigger, version-gating its keyword arguments."""
    trigger_cls = require_attr(
        'airflow.providers.google.cloud.triggers.bigquery',
        'BigQueryInsertJobTrigger',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQuery deferrable execution',
    )
    parameters = _init_parameters(trigger_cls)
    kwargs: dict[str, Any] = {
        'conn_id': conn_id,
        'job_id': job_id,
        'project_id': project_id,
        'location': location,
        'poll_interval': poll_interval,
    }
    if dataset_id is not None and 'dataset_id' in parameters:
        kwargs['dataset_id'] = dataset_id
    if table_id is not None and 'table_id' in parameters:
        kwargs['table_id'] = table_id
    if 'cancel_on_kill' in parameters:
        kwargs['cancel_on_kill'] = cancel_on_kill
    return trigger_cls(**kwargs)
