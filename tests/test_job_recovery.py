"""Unit tests for the reusable task-state-store job recovery runtime (#56)."""

from __future__ import annotations

import importlib.util
import math
import re
import subprocess
import sys
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from airflow.sdk.execution_time.context import NEVER_EXPIRE

import airsql._recovery as recovery
from airsql._recovery import (
    CHECKPOINT_SCHEMA_VERSION,
    DEFAULT_CHECKPOINT_PREFIX,
    ExternalJobState,
    JobCheckpoint,
    ReconciliationRequest,
    RecoveryPhase,
    TaskExecutionIdentity,
    TaskStateCheckpointStore,
    build_bigquery_job_trigger,
    build_deterministic_job_id,
    compute_operation_fingerprint,
    detect_recovery_capabilities,
    extract_task_identity,
    reconcile_external_job,
    remaining_timeout,
    resolve_deadline_utc,
    resolve_timeout_seconds,
    sanitize_checkpoint_metadata,
)

JOB_ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,1024}$')


@pytest.fixture(autouse=True)
def _supported_airflow(monkeypatch):
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')


class RichStore:
    """In-memory task state store with retention keyword support."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.set_calls: list[tuple[str, Any]] = []
        self.retention_calls: list[tuple[str, Any]] = []

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(
        self,
        key: str,
        value: Any,
        *,
        retention: timedelta | None = None,
    ) -> None:
        self.set_calls.append((key, value))
        self.retention_calls.append((key, retention))
        self.data[key] = value

    def delete(self, key: str) -> None:
        self.data.pop(key, None)


class MinimalStore:
    """In-memory task state store without a retention parameter."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.set_calls: list[tuple[str, Any]] = []

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self.set_calls.append((key, value))
        self.data[key] = value


@dataclass
class FakeTI:
    dag_id: str = 'orders_dag'
    run_id: str = 'manual__2026-01-01'
    task_id: str = 'load_orders'
    map_index: int = -1
    try_number: int = 1


@dataclass
class FakeJob:
    job_id: str
    state: ExternalJobState


class FakeConflict(Exception):
    """Provider conflict raised when an existing external job id races submit."""


class FakeExternalBackend:
    """In-memory external provider backend used by reconciliation tests."""

    def __init__(self) -> None:
        self.jobs: dict[str, FakeJob] = {}
        self.submit_calls: list[str | None] = []
        self.lookup_calls: list[str] = []
        self.initial_state: ExternalJobState = 'active'
        self.manual_job_id = 'manual-job-1'
        self.project_id: str | None = 'derived-proj'
        self.location: str | None = 'EU'
        self.on_submit: Any = None

    def put(self, job_id: str, state: ExternalJobState) -> FakeJob:
        job = FakeJob(job_id=job_id, state=state)
        self.jobs[job_id] = job
        return job


class FakeAdapter:
    """Adapter over FakeExternalBackend."""

    def __init__(self, backend: FakeExternalBackend) -> None:
        self.backend = backend

    def lookup(
        self,
        job_id: str,
        project_id: str | None,
        location: str | None,
    ) -> tuple[ExternalJobState, FakeJob | None]:
        self.backend.lookup_calls.append(job_id)
        job = self.backend.jobs.get(job_id)
        if job is None:
            return 'not_found', None
        return job.state, job

    def submit(
        self,
        job_id: str | None,
    ) -> tuple[str, FakeJob, str | None, str | None]:
        backend = self.backend
        backend.submit_calls.append(job_id)
        if backend.on_submit is not None:
            backend.on_submit(job_id)
        resolved = job_id if job_id is not None else backend.manual_job_id
        job = FakeJob(job_id=resolved, state=backend.initial_state)
        backend.jobs[resolved] = job
        return resolved, job, backend.project_id, backend.location

    def extract_state(self, job: FakeJob) -> ExternalJobState:
        return job.state

    def is_conflict(self, exc: Exception) -> bool:
        return isinstance(exc, FakeConflict)


def _context(
    store: Any,
    *,
    ti: Any = None,
    **extra: Any,
) -> dict[str, Any]:
    context: dict[str, Any] = {'task_state_store': store}
    if ti is not None:
        context['ti'] = ti
    context.update(extra)
    return context


def _checkpoint(
    *,
    backend: str = 'bigquery',
    operation: str = 'load',
    phase: RecoveryPhase = 'submitted',
    job_id: str = 'job-1',
    fingerprint: str = 'fp',
    phase_key: str = 'main',
    generation: int = 0,
    project_id: str | None = 'proj',
    location: str | None = 'US',
    conn_id: str | None = 'google_cloud_default',
    deadline_iso: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> JobCheckpoint:
    return JobCheckpoint(
        backend=backend,
        operation=operation,
        phase=phase,
        job_id=job_id,
        fingerprint=fingerprint,
        phase_key=phase_key,
        project_id=project_id,
        location=location,
        conn_id=conn_id,
        generation=generation,
        deadline_iso=deadline_iso,
        metadata=metadata or {},
    )


def _request(
    store: TaskStateCheckpointStore,
    identity: TaskExecutionIdentity | None,
    *,
    operation: str = 'load',
    fingerprint: str = 'fp',
    phase_key: str = 'main',
    target_phase: RecoveryPhase = 'submitted',
    max_generations: int = 32,
    deadline_iso: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> ReconciliationRequest:
    return ReconciliationRequest(
        store=store,
        identity=identity,
        backend='bigquery',
        operation=operation,
        fingerprint=fingerprint,
        phase_key=phase_key,
        conn_id='google_cloud_default',
        project_id='proj',
        location='US',
        deadline_iso=deadline_iso,
        metadata=metadata or {},
        target_phase=target_phase,
        max_generations=max_generations,
    )


def _setup(
    *,
    ti: FakeTI | None = None,
) -> tuple[
    FakeExternalBackend,
    TaskStateCheckpointStore,
    TaskExecutionIdentity,
    FakeAdapter,
]:
    backend = FakeExternalBackend()
    store = RichStore()
    context = _context(store, ti=ti or FakeTI())
    checkpoint_store = TaskStateCheckpointStore(context)
    identity = extract_task_identity(context)
    assert identity is not None
    return backend, checkpoint_store, identity, FakeAdapter(backend)


# --- Capability and version gating -----------------------------------------


def test_capabilities_state_store_when_airflow_supports_it(monkeypatch):
    monkeypatch.setattr(recovery, '_read_google_provider_version', lambda: '23.1.0')
    store = RichStore()
    caps = detect_recovery_capabilities({'task_state_store': store})
    assert caps.airflow_version == '3.4.1'
    assert caps.airflow_version_tuple == (3, 4, 1)
    assert caps.task_state_store_supported is True
    assert caps.task_state_store_available is True
    assert isinstance(caps.resumable_job_mixin_available, bool)
    assert caps.google_provider_version == '23.1.0'
    assert caps.google_provider_durable_supported is True
    assert caps.mode == 'state_store'


def test_capabilities_airflow_3_3_boundary_is_supported(monkeypatch):
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.3.0')
    caps = detect_recovery_capabilities({'task_state_store': RichStore()})
    assert caps.airflow_version_tuple == (3, 3, 0)
    assert caps.task_state_store_supported is True
    assert caps.mode == 'state_store'


def test_capabilities_unavailable_before_airflow_3_3(monkeypatch):
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.2.1')
    caps = detect_recovery_capabilities({'task_state_store': RichStore()})
    assert caps.airflow_version_tuple == (3, 2, 1)
    assert caps.task_state_store_supported is False
    assert caps.task_state_store_available is True
    assert caps.mode == 'unavailable'


def test_capabilities_missing_task_state_store_is_unavailable():
    caps = detect_recovery_capabilities({'ti': FakeTI()})
    assert caps.task_state_store_available is False
    assert caps.mode == 'unavailable'


def test_capabilities_incomplete_task_state_store_is_unavailable():
    incomplete = SimpleNamespace(get=lambda key: None)
    caps = detect_recovery_capabilities({'task_state_store': incomplete})
    assert caps.task_state_store_available is False
    assert caps.mode == 'unavailable'


def test_capabilities_durable_false_disables_recovery():
    caps = detect_recovery_capabilities(
        {'task_state_store': RichStore()},
        durable=False,
    )
    assert caps.mode == 'disabled'


def test_capabilities_unknown_airflow_version_is_unavailable(monkeypatch):
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: None)
    caps = detect_recovery_capabilities({'task_state_store': RichStore()})
    assert caps.airflow_version is None
    assert caps.airflow_version_tuple is None
    assert caps.task_state_store_supported is False
    assert caps.mode == 'unavailable'


@pytest.mark.parametrize(
    ('version', 'expected'),
    [
        ('23.1.0', True),
        ('23.0.0', True),
        ('19.5.0', False),
        (None, False),
    ],
)
def test_capabilities_google_provider_durable_support(monkeypatch, version, expected):
    monkeypatch.setattr(recovery, '_read_google_provider_version', lambda: version)
    caps = detect_recovery_capabilities({'task_state_store': RichStore()})
    assert caps.google_provider_version == version
    assert caps.google_provider_durable_supported is expected


def test_resumable_probe_uses_find_spec_without_importing(monkeypatch):
    seen: list[str] = []

    def fake_find_spec(name: str) -> object:
        seen.append(name)
        return object()

    monkeypatch.setattr(importlib.util, 'find_spec', fake_find_spec)
    caps = detect_recovery_capabilities(None)
    assert seen == ['airflow.sdk.bases.resumablejobmixin']
    assert caps.resumable_job_mixin_available is True
    assert 'airflow.sdk.bases.resumablejobmixin' not in sys.modules


def test_resumable_probe_handles_missing_parent_package(monkeypatch):
    def failing_find_spec(name: str) -> object:
        raise ModuleNotFoundError(name)

    monkeypatch.setattr(importlib.util, 'find_spec', failing_find_spec)
    caps = detect_recovery_capabilities(None)
    assert caps.resumable_job_mixin_available is False


def test_google_probe_does_not_import_provider_operator_or_trigger(monkeypatch):
    monkeypatch.setattr(recovery, '_read_google_provider_version', lambda: '23.1.0')
    caps = detect_recovery_capabilities({'task_state_store': RichStore()})
    assert caps.google_provider_durable_supported is True
    assert 'airflow.providers.google.cloud.operators.bigquery' not in sys.modules
    assert 'airflow.providers.google.cloud.triggers.bigquery' not in sys.modules


def test_module_import_has_no_eager_optional_imports():
    src_dir = Path(recovery.__file__).resolve().parent
    script = """
import importlib.util
import sys
import types

src = sys.argv[1]
pkg = types.ModuleType('airsql')
pkg.__path__ = [src]
sys.modules['airsql'] = pkg

def load(name, filename):
    path = src + '/' + filename
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module

load('airsql._extras', '_extras.py')
mod = load('airsql._recovery', '_recovery.py')
caps = mod.detect_recovery_capabilities(None)
forbidden = [
    'google',
    'google.cloud',
    'airflow.providers.google',
    'airflow.sdk.bases.resumablejobmixin',
]
leaked = [name for name in forbidden if name in sys.modules]
if leaked:
    raise SystemExit(f'leaked {leaked}')
if caps.mode != 'unavailable' or caps.task_state_store_supported:
    raise SystemExit(f'unexpected caps {caps!r}')
print('OK')
"""
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-S', '-c', script, str(src_dir)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == 'OK'


# --- Credential-safe checkpoints -------------------------------------------


@pytest.mark.parametrize(
    'key',
    [
        'password',
        'PassWord',
        'client_secret',
        'access_token',
        'private_key',
        'keyfile',
        'google_credential',
        'authorization',
        'api_key',
        'auth_header',
        'cookie',
        'dsn',
        'conn_uri',
        'service_account',
    ],
)
def test_sanitize_metadata_rejects_forbidden_keys(key):
    with pytest.raises(ValueError, match='not allowed'):
        sanitize_checkpoint_metadata({key: 'safe'})


@pytest.mark.parametrize(
    'value',
    [
        '-----BEGIN RSA PRIVATE KEY-----\nabc',
        'Bearer abc.def',
        'bearer x',
        'postgres://user:pass@host/db',
        'https://user:secret@example.com/path',
    ],
)
def test_sanitize_metadata_rejects_secret_value_patterns(value):
    with pytest.raises(ValueError, match='credential'):
        sanitize_checkpoint_metadata({'note': value})


@pytest.mark.parametrize(
    'value',
    [
        ['a', 'b'],
        {'nested': True},
        b'bytes',
        object(),
        math.nan,
        math.inf,
        -math.inf,
    ],
)
def test_sanitize_metadata_rejects_non_primitive_values(value):
    with pytest.raises(ValueError, match=r'primitive|finite'):
        sanitize_checkpoint_metadata({'value': value})


def test_sanitize_metadata_accepts_primitives_and_none():
    assert sanitize_checkpoint_metadata(None) == {}
    metadata = {
        'attempt': 2,
        'dry_run': True,
        'ratio': 0.75,
        'label': 'orders',
        'empty': None,
    }
    assert sanitize_checkpoint_metadata(metadata) == metadata


@pytest.mark.parametrize(
    ('field', 'value'),
    [
        ('job_id', 'Bearer secret-token'),
        ('project_id', 'postgres://user:pass@host/db'),
        ('location', '-----BEGIN PRIVATE KEY-----'),
        ('conn_id', 'https://user:secret@example.com'),
        ('operation', 'Bearer secret-token'),
        ('phase_key', 'Bearer secret-token'),
    ],
)
def test_checkpoint_to_dict_rejects_credentials_in_fields(field, value):
    checkpoint = _checkpoint(**{field: value})
    with pytest.raises(ValueError):
        checkpoint.to_dict()


def test_checkpoint_round_trip_and_defaults():
    checkpoint = _checkpoint(
        deadline_iso='2026-06-01T12:00:00+00:00',
        generation=2,
        metadata={'attempt': 2, 'dry_run': False},
    )
    payload = checkpoint.to_dict()
    assert payload['schema_version'] == CHECKPOINT_SCHEMA_VERSION
    assert payload['phase'] == 'submitted'
    assert JobCheckpoint.from_dict(payload) == checkpoint

    minimal = JobCheckpoint(
        backend='bigquery',
        operation='load',
        phase='preparing',
        job_id='job-min',
        fingerprint='fp',
    )
    minimal_payload = minimal.to_dict()
    assert minimal_payload['phase_key'] == 'main'
    assert minimal_payload['generation'] == 0
    assert minimal_payload['schema_version'] == CHECKPOINT_SCHEMA_VERSION
    assert JobCheckpoint.from_dict(minimal_payload) == minimal


@pytest.mark.parametrize(
    'raw',
    [
        None,
        [],
        'checkpoint',
        42,
        {},
        {'schema_version': 2},
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'unknown',
            'job_id': 'job',
            'fingerprint': 'fp',
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': '',
            'fingerprint': 'fp',
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'generation': -1,
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'generation': True,
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'project_id': 123,
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'phase_key': '',
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'metadata': ['not', 'a', 'mapping'],
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'metadata': {'password': 'x'},
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'metadata': {'note': 'Bearer secret'},
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'Bearer secret',
            'fingerprint': 'fp',
        },
        {
            'schema_version': 1,
            'backend': 'bigquery',
            'operation': 'load',
            'phase': 'submitted',
            'job_id': 'job',
            'fingerprint': 'fp',
            'metadata': {'nested': {'a': 1}},
        },
    ],
)
def test_checkpoint_from_dict_rejects_malformed_or_unsafe_payloads(raw):
    assert JobCheckpoint.from_dict(raw) is None


# --- Deterministic identity and job IDs ------------------------------------


def test_extract_task_identity_from_ti():
    context = {
        'ti': FakeTI(
            dag_id='dag',
            run_id='run',
            task_id='task',
            map_index=2,
            try_number=3,
        )
    }
    assert extract_task_identity(context) == TaskExecutionIdentity(
        dag_id='dag',
        run_id='run',
        task_id='task',
        map_index=2,
        try_number=3,
    )


def test_extract_task_identity_fallbacks_and_defaults():
    context = {
        'ti': {'map_index': True, 'try_number': 0},
        'dag': {'dag_id': 'dag-from-dag'},
        'dag_run': {'run_id': 'run-from-dag-run'},
    }
    identity = extract_task_identity(context, fallback_task_id='fallback')
    assert identity == TaskExecutionIdentity(
        dag_id='dag-from-dag',
        run_id='run-from-dag-run',
        task_id='fallback',
        map_index=-1,
        try_number=1,
    )

    ti_only = SimpleNamespace(
        dag_id='d',
        run_id='r',
        task=SimpleNamespace(task_id='task-from-attr'),
    )
    attr_identity = extract_task_identity({'ti': ti_only})
    assert attr_identity == TaskExecutionIdentity(
        dag_id='d',
        run_id='r',
        task_id='task-from-attr',
    )


@pytest.mark.parametrize(
    'context',
    [
        None,
        {},
        {'ti': FakeTI(run_id='')},
        {'dag': {'dag_id': 'd'}},
        {'ti': FakeTI(dag_id=''), 'run_id': 'r'},
    ],
)
def test_extract_task_identity_returns_none_when_incomplete(context):
    assert extract_task_identity(context) is None


def test_deterministic_job_id_ignores_try_number():
    identity = TaskExecutionIdentity(dag_id='dag', run_id='run', task_id='task')
    ids = {
        build_deterministic_job_id(
            replace(identity, try_number=try_number),
            operation='load',
            fingerprint='fp',
        )
        for try_number in (1, 2, 3)
    }
    assert len(ids) == 1


def test_deterministic_job_id_varies_by_identity_component():
    identity = TaskExecutionIdentity(dag_id='dag', run_id='run', task_id='task')
    baseline = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
    )
    variants = {
        build_deterministic_job_id(
            replace(identity, map_index=0),
            operation='load',
            fingerprint='fp',
        ),
        build_deterministic_job_id(
            replace(identity, map_index=1),
            operation='load',
            fingerprint='fp',
        ),
        build_deterministic_job_id(
            replace(identity, task_id='other'),
            operation='load',
            fingerprint='fp',
        ),
        build_deterministic_job_id(
            replace(identity, run_id='other'),
            operation='load',
            fingerprint='fp',
        ),
        build_deterministic_job_id(
            replace(identity, dag_id='other'),
            operation='load',
            fingerprint='fp',
        ),
        build_deterministic_job_id(
            identity,
            operation='merge',
            fingerprint='fp',
        ),
        build_deterministic_job_id(
            identity,
            operation='load',
            fingerprint='fp',
            phase_key='phase-2',
        ),
        build_deterministic_job_id(
            identity,
            operation='load',
            fingerprint='other',
        ),
        build_deterministic_job_id(
            identity,
            operation='load',
            fingerprint='fp',
            generation=1,
        ),
    }
    assert baseline not in variants
    assert len(variants) == 9


def test_deterministic_job_id_is_provider_safe():
    identity = TaskExecutionIdentity(
        dag_id='dag with spaces',
        run_id='run/with:chars',
        task_id='Task.Name',
    )
    job_id = build_deterministic_job_id(
        identity,
        operation='Load Data/Job!',
        fingerprint='fp',
        prefix='My.Prefix!',
    )
    assert JOB_ID_RE.match(job_id)
    assert job_id.startswith('my_prefix_load_data_job_')
    assert job_id.endswith('_g0')


@pytest.mark.parametrize('generation', [-1, True, False])
def test_deterministic_job_id_rejects_invalid_generation(generation):
    identity = TaskExecutionIdentity(dag_id='dag', run_id='run', task_id='task')
    with pytest.raises(ValueError, match='generation'):
        build_deterministic_job_id(
            identity,
            operation='load',
            fingerprint='fp',
            generation=generation,
        )


def test_compute_operation_fingerprint_is_canonical():
    first = compute_operation_fingerprint('sql', {'b': 2, 'a': 1})
    second = compute_operation_fingerprint('sql', {'a': 1, 'b': 2})
    assert first == second
    assert len(first) == 32
    assert first != compute_operation_fingerprint({'a': 1, 'b': 2}, 'sql')
    assert compute_operation_fingerprint(datetime(2026, 1, 1, tzinfo=UTC))


# --- Task state checkpoint store -------------------------------------------


def test_store_save_roundtrip_and_delete_with_retention():
    store = RichStore()
    checkpoint_store = TaskStateCheckpointStore({'task_state_store': store})
    assert checkpoint_store.is_active is True
    assert checkpoint_store.checkpoint_key() == f'{DEFAULT_CHECKPOINT_PREFIX}:main'
    assert checkpoint_store.checkpoint_key('phase-2') == (
        f'{DEFAULT_CHECKPOINT_PREFIX}:phase-2'
    )
    checkpoint = _checkpoint(metadata={'attempt': 1})
    checkpoint_store.save(checkpoint)
    assert store.retention_calls == [(checkpoint_store.checkpoint_key(), NEVER_EXPIRE)]
    assert checkpoint_store.load() == checkpoint
    checkpoint_store.delete()
    assert checkpoint_store.load() is None


def test_store_load_returns_none_for_corrupt_payload():
    store = RichStore()
    checkpoint_store = TaskStateCheckpointStore({'task_state_store': store})
    store.data[checkpoint_store.checkpoint_key()] = {'schema_version': 1}
    assert checkpoint_store.load() is None


def test_store_save_omits_retention_for_minimal_store():
    store = MinimalStore()
    checkpoint_store = TaskStateCheckpointStore({'task_state_store': store})
    checkpoint = _checkpoint()
    checkpoint_store.save(checkpoint)
    assert store.set_calls == [
        (checkpoint_store.checkpoint_key(), checkpoint.to_dict())
    ]
    assert checkpoint_store.load() == checkpoint


@pytest.mark.parametrize(
    'context',
    [
        None,
        {},
        {'task_state_store': RichStore()},
    ],
)
def test_store_inactive_is_safe_noop(context, monkeypatch):
    if context is not None and 'task_state_store' in context:
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.2.1')
    store = TaskStateCheckpointStore(context)
    assert store.is_active is False
    assert store.load() is None
    store.save(_checkpoint())
    store.delete()


# --- Deadline helpers ------------------------------------------------------


def test_resolve_timeout_seconds():
    assert resolve_timeout_seconds() is None
    assert resolve_timeout_seconds(execution_timeout=timedelta(seconds=30)) == 30.0
    assert resolve_timeout_seconds(job_timeout_ms=45_000) == 45.0
    assert (
        resolve_timeout_seconds(
            execution_timeout=timedelta(minutes=5),
            job_timeout_ms=60_000,
        )
        == 60.0
    )
    assert resolve_timeout_seconds(execution_timeout=0) == 0.0
    assert resolve_timeout_seconds(execution_timeout=-5) == 0.0
    assert resolve_timeout_seconds(job_timeout_ms=0) == 0.0
    assert resolve_timeout_seconds(execution_timeout=True) is None


def test_resolve_deadline_utc_precedence_and_preservation():
    now = datetime(2026, 1, 1, tzinfo=UTC)
    assert resolve_deadline_utc(now=now) is None
    assert resolve_deadline_utc(timeout_seconds=30, now=now) == datetime(
        2026,
        1,
        1,
        0,
        0,
        30,
        tzinfo=UTC,
    )
    naive_now = datetime.fromisoformat('2026-01-01T00:00:00')
    assert resolve_deadline_utc(timeout_seconds=10, now=naive_now) == datetime(
        2026,
        1,
        1,
        0,
        0,
        10,
        tzinfo=UTC,
    )
    checkpoint = _checkpoint(deadline_iso='2026-01-01T01:00:00')
    assert resolve_deadline_utc(
        timeout_seconds=30,
        checkpoint=checkpoint,
        now=now,
    ) == datetime(2026, 1, 1, 1, 0, tzinfo=UTC)
    assert resolve_deadline_utc(
        deadline_iso='2026-01-01T02:00:00+00:00',
        checkpoint=checkpoint,
        timeout_seconds=30,
        now=now,
    ) == datetime(2026, 1, 1, 2, 0, tzinfo=UTC)


def test_remaining_timeout():
    now = datetime(2026, 1, 1, tzinfo=UTC)
    assert remaining_timeout(None, now=now) is None
    assert remaining_timeout(now + timedelta(seconds=90), now=now) == timedelta(
        seconds=90
    )
    assert remaining_timeout(now - timedelta(seconds=5), now=now) == timedelta(
        seconds=-5
    )
    naive_deadline = datetime.fromisoformat('2026-01-01T00:01:00')
    assert remaining_timeout(naive_deadline, now=now) == timedelta(seconds=60)


# --- Reconciliation engine -------------------------------------------------


def test_crash_before_checkpoint_active_reattaches_without_submit():
    backend, store, identity, adapter = _setup()
    expected_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )
    backend.put(expected_id, 'active')
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is True
    assert result.state == 'active'
    assert result.job.job_id == expected_id
    assert backend.submit_calls == []
    assert expected_id in backend.lookup_calls
    checkpoint = store.load()
    assert checkpoint == result.checkpoint
    assert checkpoint is not None
    assert checkpoint.job_id == expected_id
    assert checkpoint.phase == 'submitted'
    assert checkpoint.generation == 0


def test_crash_before_checkpoint_succeeded_recovers_completed_job():
    backend, store, identity, adapter = _setup()
    expected_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )
    backend.put(expected_id, 'succeeded')
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is True
    assert result.state == 'succeeded'
    assert result.job.job_id == expected_id
    assert backend.submit_calls == []
    checkpoint = store.load()
    assert checkpoint is not None
    assert checkpoint.phase == 'completed'
    assert checkpoint.job_id == expected_id


def test_crash_after_checkpoint_active_reattaches_and_preserves_deadline():
    backend, store, identity, adapter = _setup()
    prior = _checkpoint(
        phase='polling',
        job_id='recovered-job',
        generation=2,
        project_id='prior-proj',
        location='EU',
        deadline_iso='2026-06-01T12:00:00+00:00',
        metadata={'attempt': 2},
    )
    store.save(prior)
    backend.put('recovered-job', 'active')
    request = _request(
        store,
        identity,
        deadline_iso='2026-05-01T00:00:00+00:00',
        metadata={'note': 'retry'},
    )
    result = reconcile_external_job(request, adapter)
    assert result.reattached is True
    assert result.state == 'active'
    assert result.job.job_id == 'recovered-job'
    assert backend.submit_calls == []
    checkpoint = result.checkpoint
    assert checkpoint.phase == 'submitted'
    assert checkpoint.generation == 2
    assert checkpoint.job_id == 'recovered-job'
    assert checkpoint.project_id == 'prior-proj'
    assert checkpoint.location == 'EU'
    assert checkpoint.deadline_iso == '2026-06-01T12:00:00+00:00'
    assert checkpoint.metadata == {'attempt': 2, 'note': 'retry'}
    assert store.load() == checkpoint


def test_crash_after_checkpoint_succeeded_recovers_completed_job():
    backend, store, identity, adapter = _setup()
    prior = _checkpoint(
        phase='submitted',
        job_id='completed-job',
        generation=1,
    )
    store.save(prior)
    backend.put('completed-job', 'succeeded')
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is True
    assert result.state == 'succeeded'
    assert result.job.job_id == 'completed-job'
    assert result.checkpoint.phase == 'completed'
    assert backend.submit_calls == []


def test_failed_job_without_checkpoint_advances_generation_and_submits():
    backend, store, identity, adapter = _setup()
    g0_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )
    g1_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=1,
    )
    backend.put(g0_id, 'failed')
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is False
    assert result.state == 'active'
    assert result.job.job_id == g1_id
    assert backend.submit_calls == [g1_id]
    assert backend.lookup_calls[:2] == [g0_id, g1_id]
    checkpoint = store.load()
    assert checkpoint is not None
    assert checkpoint.generation == 1
    assert checkpoint.job_id == g1_id
    assert checkpoint.phase == 'submitted'


def test_failed_prior_checkpoint_advances_generation_and_submits():
    backend, store, identity, adapter = _setup()
    g0_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )
    g1_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=1,
    )
    prior = _checkpoint(
        phase='failed',
        job_id=g0_id,
        generation=0,
    )
    store.save(prior)
    backend.put(g0_id, 'failed')
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is False
    assert result.job.job_id == g1_id
    assert backend.submit_calls == [g1_id]
    assert result.checkpoint.generation == 1


def test_failed_job_then_crash_before_checkpoint_reattaches_next_generation():
    backend, store, identity, adapter = _setup()
    g0_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )
    g1_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=1,
    )
    backend.put(g0_id, 'failed')
    backend.put(g1_id, 'active')
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is True
    assert result.state == 'active'
    assert result.job.job_id == g1_id
    assert backend.submit_calls == []
    assert result.checkpoint.generation == 1
    assert result.checkpoint.job_id == g1_id


def test_preparing_checkpoint_with_not_found_reuses_generation():
    backend, store, identity, adapter = _setup()
    g3_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=3,
    )
    prior = _checkpoint(
        phase='preparing',
        job_id=g3_id,
        generation=3,
    )
    store.save(prior)
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is False
    assert result.job.job_id == g3_id
    assert backend.submit_calls == [g3_id]
    assert result.checkpoint.generation == 3


def test_conflict_race_reattaches_active_job():
    backend, store, identity, adapter = _setup()
    candidate = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )

    def on_submit(job_id: str | None) -> None:
        if job_id == candidate:
            backend.put(candidate, 'active')
            raise FakeConflict(f'conflict for {candidate}')

    backend.on_submit = on_submit
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is True
    assert result.state == 'active'
    assert result.job.job_id == candidate
    assert backend.submit_calls == [candidate]
    assert result.checkpoint.phase == 'submitted'


def test_conflict_race_recovers_succeeded_job():
    backend, store, identity, adapter = _setup()
    candidate = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )

    def on_submit(job_id: str | None) -> None:
        if job_id == candidate:
            backend.put(candidate, 'succeeded')
            raise FakeConflict(f'conflict for {candidate}')

    backend.on_submit = on_submit
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is True
    assert result.state == 'succeeded'
    assert result.job.job_id == candidate
    assert result.checkpoint.phase == 'completed'
    assert backend.submit_calls == [candidate]


def test_conflict_race_failed_job_advances_generation():
    backend, store, identity, adapter = _setup()
    g0_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=0,
    )
    g1_id = build_deterministic_job_id(
        identity,
        operation='load',
        fingerprint='fp',
        generation=1,
    )
    calls: list[str | None] = []

    def on_submit(job_id: str | None) -> None:
        calls.append(job_id)
        if len(calls) == 1:
            assert job_id is not None
            backend.put(job_id, 'failed')
            raise FakeConflict(f'conflict for {job_id}')

    backend.on_submit = on_submit
    result = reconcile_external_job(_request(store, identity), adapter)
    assert result.reattached is False
    assert result.state == 'active'
    assert result.job.job_id == g1_id
    assert backend.submit_calls == [g0_id, g1_id]
    assert result.checkpoint.generation == 1


def test_conflict_race_not_found_reraises_original_exception():
    backend, store, identity, adapter = _setup()

    def on_submit(job_id: str | None) -> None:
        raise FakeConflict(f'conflict for {job_id}')

    backend.on_submit = on_submit
    with pytest.raises(FakeConflict, match='conflict for'):
        reconcile_external_job(_request(store, identity), adapter)
    assert len(backend.submit_calls) == 1


def test_non_conflict_submit_error_propagates():
    backend, store, identity, adapter = _setup()

    def on_submit(job_id: str | None) -> None:
        raise RuntimeError(f'provider down for {job_id}')

    backend.on_submit = on_submit
    with pytest.raises(RuntimeError, match='provider down'):
        reconcile_external_job(_request(store, identity), adapter)
    assert len(backend.submit_calls) == 1


def test_max_generations_exhausted_raises():
    backend, store, identity, adapter = _setup()
    for generation in (0, 1):
        job_id = build_deterministic_job_id(
            identity,
            operation='load',
            fingerprint='fp',
            generation=generation,
        )
        backend.put(job_id, 'failed')
    request = _request(store, identity, max_generations=2)
    with pytest.raises(RuntimeError, match='Exhausted 2'):
        reconcile_external_job(request, adapter)
    assert backend.submit_calls == []


def test_mapped_tasks_are_isolated():
    backend = FakeExternalBackend()
    adapter = FakeAdapter(backend)
    store_even = RichStore()
    store_odd = RichStore()
    context_even = _context(
        store_even,
        ti=FakeTI(task_id='mapped', map_index=0),
    )
    context_odd = _context(
        store_odd,
        ti=FakeTI(task_id='mapped', map_index=1),
    )
    checkpoint_even = TaskStateCheckpointStore(context_even)
    checkpoint_odd = TaskStateCheckpointStore(context_odd)
    identity_even = extract_task_identity(context_even)
    identity_odd = extract_task_identity(context_odd)
    assert identity_even is not None
    assert identity_odd is not None
    assert identity_even.map_index == 0
    assert identity_odd.map_index == 1

    result_even = reconcile_external_job(
        _request(checkpoint_even, identity_even),
        adapter,
    )
    result_odd = reconcile_external_job(
        _request(checkpoint_odd, identity_odd),
        adapter,
    )
    assert result_even.job.job_id != result_odd.job.job_id
    assert backend.submit_calls == [
        result_even.job.job_id,
        result_odd.job.job_id,
    ]
    loaded_even = checkpoint_even.load()
    loaded_odd = checkpoint_odd.load()
    assert loaded_even is not None
    assert loaded_odd is not None
    assert loaded_even.job_id == result_even.job.job_id
    assert loaded_odd.job_id == result_odd.job.job_id


def test_identity_none_falls_back_to_manual_submit_and_persists_checkpoint():
    backend = FakeExternalBackend()
    store = RichStore()
    context = {'task_state_store': store}
    assert extract_task_identity(context) is None
    checkpoint_store = TaskStateCheckpointStore(context)
    adapter = FakeAdapter(backend)
    result = reconcile_external_job(_request(checkpoint_store, None), adapter)
    assert result.reattached is False
    assert result.state == 'active'
    assert result.job.job_id == backend.manual_job_id
    assert backend.submit_calls == [None]
    assert backend.lookup_calls == []
    checkpoint = checkpoint_store.load()
    assert checkpoint is not None
    assert checkpoint.job_id == backend.manual_job_id
    assert checkpoint.generation == 0
    assert checkpoint.project_id == 'derived-proj'
    assert checkpoint.location == 'EU'
    assert checkpoint.phase == 'submitted'


# --- Provider trigger builder ----------------------------------------------


def test_build_bigquery_job_trigger_forwards_supported_kwargs(monkeypatch):
    captured: dict[str, Any] = {}
    required_calls: list[dict[str, Any]] = []

    class FakeTrigger:
        def __init__(
            self,
            *,
            conn_id: str,
            job_id: str,
            project_id: str,
            location: str | None,
            poll_interval: float = 4.0,
            dataset_id: str | None = None,
            table_id: str | None = None,
            cancel_on_kill: bool = True,
        ) -> None:
            captured.update(
                conn_id=conn_id,
                job_id=job_id,
                project_id=project_id,
                location=location,
                poll_interval=poll_interval,
                dataset_id=dataset_id,
                table_id=table_id,
                cancel_on_kill=cancel_on_kill,
            )

    def fake_require_attr(module_name, attr_name, **kwargs):
        required_calls.append({
            'module_name': module_name,
            'attr_name': attr_name,
            **kwargs,
        })
        return FakeTrigger

    monkeypatch.setattr(recovery, 'require_attr', fake_require_attr)
    trigger = build_bigquery_job_trigger(
        conn_id='google_cloud_default',
        job_id='job-1',
        project_id='proj',
        location='US',
        poll_interval=2.5,
        cancel_on_kill=False,
        dataset_id='dataset',
        table_id='table',
    )
    assert isinstance(trigger, FakeTrigger)
    assert captured == {
        'conn_id': 'google_cloud_default',
        'job_id': 'job-1',
        'project_id': 'proj',
        'location': 'US',
        'poll_interval': 2.5,
        'dataset_id': 'dataset',
        'table_id': 'table',
        'cancel_on_kill': False,
    }
    assert required_calls == [
        {
            'module_name': 'airflow.providers.google.cloud.triggers.bigquery',
            'attr_name': 'BigQueryInsertJobTrigger',
            'extra': 'bigquery',
            'package': 'apache-airflow-providers-google',
            'feature': 'BigQuery deferrable execution',
        }
    ]


def test_build_bigquery_job_trigger_omits_cancel_on_kill_for_old_provider(
    monkeypatch,
):
    captured: dict[str, Any] = {}

    class OldTrigger:
        def __init__(
            self,
            *,
            conn_id: str,
            job_id: str,
            project_id: str,
            location: str | None,
            poll_interval: float = 4.0,
            dataset_id: str | None = None,
            table_id: str | None = None,
        ) -> None:
            captured.update(
                conn_id=conn_id,
                job_id=job_id,
                project_id=project_id,
                location=location,
                poll_interval=poll_interval,
                dataset_id=dataset_id,
                table_id=table_id,
            )

    monkeypatch.setattr(recovery, 'require_attr', lambda *args, **kwargs: OldTrigger)
    trigger = build_bigquery_job_trigger(
        conn_id='google_cloud_default',
        job_id='job-old',
        project_id='proj',
        location=None,
        cancel_on_kill=True,
    )
    assert isinstance(trigger, OldTrigger)
    assert 'cancel_on_kill' not in captured
    assert captured['job_id'] == 'job-old'
    assert captured['location'] is None
    assert captured['dataset_id'] is None
    assert captured['table_id'] is None
