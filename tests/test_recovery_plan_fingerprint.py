"""Unit tests for execution plan fingerprinting in job recovery (#86)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

import pytest

import airsql._recovery as recovery
from airsql._recovery import (
    CHECKPOINT_SCHEMA_VERSION,
    ExternalJobState,
    JobCheckpoint,
    ReconciliationRequest,
    RecoveryPhase,
    RecoveryPlanMismatchError,
    TaskExecutionIdentity,
    TaskStateCheckpointStore,
    build_deterministic_job_id,
    compare_checkpoint_plan,
    extract_task_identity,
    reconcile_external_job,
)
from airsql.planner.fingerprint import (
    PLAN_FINGERPRINT_VERSION,
    ExecutionPlanFingerprint,
    ExecutionPlanSpec,
    PlanComponent,
    fingerprint_execution_plan,
)

if TYPE_CHECKING:
    from datetime import timedelta

_SECRET_PATTERNS = (
    re.compile(r'-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----'),
    re.compile(r'bearer\s+\S+', re.IGNORECASE),
    re.compile(r'://[^/\s:@]+:[^/\s@]+@'),
)


@pytest.fixture(autouse=True)
def _supported_airflow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')


class RichStore:
    """In-memory task state store with retention keyword support."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.set_calls: list[tuple[str, Any]] = []

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(
        self,
        key: str,
        value: Any,
        *,
        retention: timedelta | None = None,
    ) -> None:
        _ = retention
        self.set_calls.append((key, value))
        self.data[key] = value

    def delete(self, key: str) -> None:
        self.data.pop(key, None)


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


class FakeExternalBackend:
    """In-memory external provider backend used by reconciliation tests."""

    def __init__(self) -> None:
        self.jobs: dict[str, FakeJob] = {}
        self.submit_calls: list[str | None] = []
        self.lookup_calls: list[str] = []
        self.initial_state: ExternalJobState = 'active'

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
        _ = project_id, location
        self.backend.lookup_calls.append(job_id)
        job = self.backend.jobs.get(job_id)
        if job is None:
            return 'not_found', None
        return job.state, job

    def submit(
        self,
        job_id: str | None,
    ) -> tuple[str, FakeJob, str | None, str | None]:
        resolved = job_id if job_id is not None else 'manual-job-1'
        self.backend.submit_calls.append(job_id)
        job = FakeJob(job_id=resolved, state=self.backend.initial_state)
        self.backend.jobs[resolved] = job
        return resolved, job, 'proj', 'US'

    def extract_state(self, job: FakeJob) -> ExternalJobState:
        return job.state

    def is_conflict(self, exc: Exception) -> bool:
        _ = exc
        return False


def _context(store: Any, *, ti: FakeTI | None = None) -> dict[str, Any]:
    return {'task_state_store': store, 'ti': ti or FakeTI()}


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
    context = _context(RichStore(), ti=ti or FakeTI())
    store = TaskStateCheckpointStore(context)
    identity = extract_task_identity(context)
    assert identity is not None
    return backend, store, identity, FakeAdapter(backend)


def _plan_fp(
    *,
    sql: str = 'SELECT id, amount FROM orders WHERE amount > 0',
    bindings: Any = None,
    schema: Any = None,
    policy: Any = None,
    engine: str = 'bigquery',
    write_mode: Any = None,
    artifacts: Any = None,
    parameters: dict[str, Any] | None = None,
) -> ExecutionPlanFingerprint:
    spec = ExecutionPlanSpec(
        sql=sql,
        bindings={'destination': 'proj.ds.orders'} if bindings is None else bindings,
        schema={'columns': ['id', 'amount']} if schema is None else schema,
        policy={'dry_run': False} if policy is None else policy,
        engine=engine,
        write_mode={'mode': 'replace'} if write_mode is None else write_mode,
        artifacts={'kind': 'query'} if artifacts is None else artifacts,
        parameters=parameters,
    )
    return fingerprint_execution_plan(spec)


def _checkpoint(
    *,
    fingerprint: str = 'fp',
    phase: RecoveryPhase = 'submitted',
    job_id: str = 'job-1',
    fingerprint_version: int | None = None,
    component_digests: dict[str, str] | None = None,
) -> JobCheckpoint:
    return JobCheckpoint(
        backend='bigquery',
        operation='load',
        phase=phase,
        job_id=job_id,
        fingerprint=fingerprint,
        project_id='proj',
        location='US',
        conn_id='google_cloud_default',
        fingerprint_version=fingerprint_version,
        component_digests=component_digests,
    )


def _legacy_payload(fingerprint: str = 'a' * 32) -> dict[str, Any]:
    return {
        'schema_version': CHECKPOINT_SCHEMA_VERSION,
        'backend': 'bigquery',
        'operation': 'load',
        'phase': 'submitted',
        'job_id': 'legacy-job-1',
        'fingerprint': fingerprint,
        'phase_key': 'main',
        'project_id': 'proj',
        'location': 'US',
        'conn_id': 'google_cloud_default',
        'generation': 0,
        'deadline_iso': None,
        'metadata': {},
    }


def _request(
    store: TaskStateCheckpointStore,
    identity: TaskExecutionIdentity,
    *,
    plan_fingerprint: ExecutionPlanFingerprint | None = None,
    fingerprint: str = '',
    reject_on_plan_mismatch: bool = False,
) -> ReconciliationRequest:
    return ReconciliationRequest(
        store=store,
        identity=identity,
        backend='bigquery',
        operation='load',
        fingerprint=fingerprint,
        plan_fingerprint=plan_fingerprint,
        reject_on_plan_mismatch=reject_on_plan_mismatch,
        conn_id='google_cloud_default',
        project_id='proj',
        location='US',
    )


# --- JobCheckpoint ---------------------------------------------------------


class TestJobCheckpointPlanFields:
    @pytest.mark.parametrize('digest_len', [16, 32, 64])
    def test_round_trip_with_version_and_component_digests(
        self, digest_len: int
    ) -> None:
        plan_fp = _plan_fp()
        digests = {
            comp.value: plan_fp.component_digest(comp)[:digest_len]
            for comp in PlanComponent
        }
        checkpoint = _checkpoint(
            fingerprint=plan_fp.digest,
            fingerprint_version=PLAN_FINGERPRINT_VERSION,
            component_digests=digests,
        )
        payload = checkpoint.to_dict()
        assert payload['fingerprint_version'] == PLAN_FINGERPRINT_VERSION
        assert payload['component_digests'] == digests
        assert JobCheckpoint.from_dict(payload) == checkpoint

    def test_omits_optional_plan_fields_when_none_matches_v022(self) -> None:
        checkpoint = _checkpoint(
            fingerprint='a' * 32,
            job_id='legacy-job-1',
            fingerprint_version=None,
            component_digests=None,
        )
        payload = checkpoint.to_dict()
        assert 'fingerprint_version' not in payload
        assert 'component_digests' not in payload
        assert json.dumps(payload, sort_keys=True) == json.dumps(
            _legacy_payload('a' * 32), sort_keys=True
        )

    def test_loads_legacy_v1_checkpoint_without_plan_fields(self) -> None:
        raw = _legacy_payload('b' * 32)
        loaded = JobCheckpoint.from_dict(raw)
        assert loaded is not None
        assert loaded.fingerprint == 'b' * 32
        assert loaded.fingerprint_version is None
        assert loaded.component_digests is None

    @pytest.mark.parametrize('bad_version', [0, -1, True, '1', 1.0])
    def test_rejects_invalid_fingerprint_version(self, bad_version: Any) -> None:
        checkpoint = _checkpoint(fingerprint_version=bad_version)
        with pytest.raises(ValueError, match='fingerprint_version'):
            checkpoint.to_dict()

        raw = _legacy_payload()
        raw['fingerprint_version'] = bad_version
        assert JobCheckpoint.from_dict(raw) is None

    @pytest.mark.parametrize(
        'bad_digests',
        [
            {'apiKey': 'a' * 16},
            {'privateKey': 'a' * 16},
            {'unknown': 'a' * 16},
            {'SQL': 'a' * 16},
            {'sql': 'g' * 16},
            {'sql': 'A' * 16},
            {'sql': 'a' * 15},
            {'sql': 'a' * 17},
            {'sql': 'a' * 33},
            'not-a-mapping',
        ],
    )
    def test_rejects_invalid_component_digests(self, bad_digests: Any) -> None:
        checkpoint = _checkpoint(
            fingerprint_version=1,
            component_digests=bad_digests,
        )
        with pytest.raises(ValueError, match='component_digests'):
            checkpoint.to_dict()

        raw = _legacy_payload()
        raw['component_digests'] = bad_digests
        assert JobCheckpoint.from_dict(raw) is None


# --- ReconciliationRequest -------------------------------------------------


class TestReconciliationRequestPlanFields:
    def test_populates_fields_from_plan_fingerprint(self) -> None:
        _, store, identity, _ = _setup()
        plan_fp = _plan_fp()
        req = _request(store, identity, plan_fingerprint=plan_fp)
        assert req.fingerprint == plan_fp.digest
        assert req.fingerprint_version == plan_fp.fingerprint_version
        assert req.component_digests == plan_fp.short_component_digests

    def test_rejects_missing_fingerprint_and_plan_fingerprint(self) -> None:
        _, store, identity, _ = _setup()
        with pytest.raises(ValueError, match='fingerprint or plan_fingerprint'):
            _request(store, identity)

    def test_rejects_mismatched_explicit_fingerprint(self) -> None:
        _, store, identity, _ = _setup()
        plan_fp = _plan_fp()
        with pytest.raises(
            ValueError, match=r'does not match plan_fingerprint\.digest'
        ):
            _request(
                store,
                identity,
                plan_fingerprint=plan_fp,
                fingerprint='0' * 64,
            )

    def test_rejects_mismatched_explicit_fingerprint_version(self) -> None:
        _, store, identity, _ = _setup()
        plan_fp = _plan_fp()
        with pytest.raises(
            ValueError, match=r'does not match plan_fingerprint\.fingerprint_version'
        ):
            ReconciliationRequest(
                store=store,
                identity=identity,
                backend='bigquery',
                operation='load',
                plan_fingerprint=plan_fp,
                fingerprint_version=2,
            )

    def test_rejects_mismatched_or_invalid_component_digests(self) -> None:
        _, store, identity, _ = _setup()
        plan_fp = _plan_fp()
        wrong_digest = (
            '0' * 16
            if not plan_fp.component_digest('sql').startswith('0' * 16)
            else 'f' * 16
        )
        with pytest.raises(
            ValueError,
            match=r'does not match plan_fingerprint\.component_digests',
        ):
            ReconciliationRequest(
                store=store,
                identity=identity,
                backend='bigquery',
                operation='load',
                plan_fingerprint=plan_fp,
                component_digests={'sql': wrong_digest},
            )
        with pytest.raises(ValueError, match='component_digests key is not allowed'):
            ReconciliationRequest(
                store=store,
                identity=identity,
                backend='bigquery',
                operation='load',
                plan_fingerprint=plan_fp,
                component_digests={'unknown': 'a' * 16},
            )


# --- compare_checkpoint_plan -----------------------------------------------


class TestCompareCheckpointPlan:
    def test_matching_plan_fingerprint_returns_matched(self) -> None:
        plan_fp = _plan_fp()
        checkpoint = _checkpoint(
            fingerprint=plan_fp.digest,
            fingerprint_version=plan_fp.fingerprint_version,
            component_digests=plan_fp.short_component_digests,
        )
        comp = compare_checkpoint_plan(checkpoint, plan_fp)
        assert comp.matched is True
        assert comp.changed_components == ()
        assert comp.version_mismatch is False

    def test_legacy_non_hex_checkpoint_fails_closed(self) -> None:
        plan_fp = _plan_fp()
        checkpoint = _checkpoint(fingerprint='fp')
        comp = compare_checkpoint_plan(checkpoint, plan_fp)
        assert comp.matched is False
        assert comp.reason == 'empty_or_invalid_digest'

    def test_legacy_32_hex_checkpoint_fails_with_digest_mismatch(self) -> None:
        plan_fp = _plan_fp()
        checkpoint = _checkpoint(fingerprint='a' * 32)
        comp = compare_checkpoint_plan(checkpoint, plan_fp)
        assert comp.matched is False
        assert comp.reason == 'plan_digest_mismatch'

    def test_legacy_string_vs_string_equality_and_version_mismatch(self) -> None:
        checkpoint = _checkpoint(fingerprint='legacy-fp', fingerprint_version=1)
        assert compare_checkpoint_plan(checkpoint, 'legacy-fp').matched is True
        assert (
            compare_checkpoint_plan(
                checkpoint, 'legacy-fp', fingerprint_version=1
            ).matched
            is True
        )
        mismatch_digest = compare_checkpoint_plan(checkpoint, 'other-fp')
        assert mismatch_digest.matched is False
        assert mismatch_digest.reason == 'plan_digest_mismatch'

        mismatch_ver = compare_checkpoint_plan(
            checkpoint, 'legacy-fp', fingerprint_version=2
        )
        assert mismatch_ver.matched is False
        assert mismatch_ver.version_mismatch is True
        assert 'fingerprint_version_mismatch' in mismatch_ver.reason

    def test_empty_digest_fails_closed(self) -> None:
        checkpoint = _checkpoint(fingerprint='')
        assert compare_checkpoint_plan(checkpoint, 'abc').matched is False
        assert compare_checkpoint_plan(checkpoint, '').matched is False
        assert (
            compare_checkpoint_plan(_checkpoint(fingerprint='abc'), '').matched is False
        )
        assert compare_checkpoint_plan(checkpoint, _plan_fp()).matched is False


# --- reconcile_external_job ------------------------------------------------


class TestReconcileExternalJobPlanFingerprint:
    def test_semantic_sql_equivalence_reattaches_without_duplicate_submit(
        self,
    ) -> None:
        backend, store, identity, adapter = _setup()
        plan_v1 = _plan_fp(sql='SELECT id, amount FROM orders WHERE amount > 0')
        plan_v2 = _plan_fp(
            sql="""
            -- leading comment
            SELECT   id,
                     amount   /* inline note */
            FROM     orders
            WHERE    amount > 0;
            """
        )
        assert plan_v1.digest == plan_v2.digest

        first = reconcile_external_job(
            _request(store, identity, plan_fingerprint=plan_v1),
            adapter,
        )
        assert first.reattached is False
        assert len(backend.submit_calls) == 1

        retry = reconcile_external_job(
            _request(store, identity, plan_fingerprint=plan_v2),
            adapter,
        )
        assert retry.reattached is True
        assert retry.job.job_id == first.job.job_id
        assert retry.plan_mismatch is None
        assert len(backend.submit_calls) == 1

    @pytest.mark.parametrize(
        ('component', 'overrides'),
        [
            (PlanComponent.SQL, {'sql': 'SELECT id FROM orders WHERE amount > 10'}),
            (PlanComponent.BINDINGS, {'bindings': {'destination': 'proj.ds.other'}}),
            (PlanComponent.SCHEMA, {'schema': {'columns': ['id', 'amount', 'extra']}}),
            (PlanComponent.POLICY, {'policy': {'dry_run': True}}),
            (PlanComponent.WRITE_MODE, {'write_mode': {'mode': 'append'}}),
        ],
    )
    def test_drifted_plan_submits_fresh_job_and_reports_mismatch(
        self,
        component: PlanComponent,
        overrides: dict[str, Any],
    ) -> None:
        backend, store, identity, adapter = _setup()
        base_plan = _plan_fp()
        drifted_plan = _plan_fp(**overrides)

        first = reconcile_external_job(
            _request(store, identity, plan_fingerprint=base_plan),
            adapter,
        )
        expected_new_id = build_deterministic_job_id(
            identity,
            operation='load',
            fingerprint=drifted_plan.digest,
            generation=0,
        )
        assert expected_new_id != first.job.job_id

        retry = reconcile_external_job(
            _request(store, identity, plan_fingerprint=drifted_plan),
            adapter,
        )
        assert retry.reattached is False
        assert retry.job.job_id == expected_new_id
        assert backend.submit_calls == [first.job.job_id, expected_new_id]
        assert retry.plan_mismatch is not None
        assert retry.plan_mismatch.matched is False
        assert retry.plan_mismatch.changed_components == (component,)

    def test_strict_reject_on_plan_mismatch_raises_without_submit_and_redacts(
        self,
    ) -> None:
        backend, store, identity, adapter = _setup()
        marker = 'super-secret-token-xyz'
        base_plan = _plan_fp(
            sql="SELECT 'super-secret-token-xyz' AS tok FROM orders",
            parameters={
                'api_key': marker,
                'dsn': f'postgres://admin:{marker}@db.example.com/prod',
            },
        )
        drifted_plan = _plan_fp(
            sql='SELECT id FROM orders -- Bearer another-secret-999',
            parameters={
                'api_key': 'other-secret-value-999',
                'note': 'Bearer another-secret-999',
            },
        )
        first = reconcile_external_job(
            _request(store, identity, plan_fingerprint=base_plan),
            adapter,
        )
        assert len(backend.submit_calls) == 1

        with pytest.raises(RecoveryPlanMismatchError) as exc_info:
            reconcile_external_job(
                _request(
                    store,
                    identity,
                    plan_fingerprint=drifted_plan,
                    reject_on_plan_mismatch=True,
                ),
                adapter,
            )

        err = exc_info.value
        assert err.checkpoint == first.checkpoint
        assert err.comparison.matched is False
        assert PlanComponent.SQL in err.changed_components
        assert len(backend.submit_calls) == 1
        msg = str(err)
        assert marker not in msg
        assert 'other-secret-value-999' not in msg
        assert 'another-secret-999' not in msg
        for pat in _SECRET_PATTERNS:
            assert not pat.search(msg)

    def test_mapped_task_isolation_produces_distinct_job_ids(self) -> None:
        backend = FakeExternalBackend()
        adapter = FakeAdapter(backend)
        plan_fp = _plan_fp()

        ctx_0 = _context(RichStore(), ti=FakeTI(task_id='mapped_load', map_index=0))
        ctx_1 = _context(RichStore(), ti=FakeTI(task_id='mapped_load', map_index=1))
        store_0 = TaskStateCheckpointStore(ctx_0)
        store_1 = TaskStateCheckpointStore(ctx_1)
        id_0 = extract_task_identity(ctx_0)
        id_1 = extract_task_identity(ctx_1)
        assert id_0 is not None
        assert id_1 is not None

        res_0 = reconcile_external_job(
            _request(store_0, id_0, plan_fingerprint=plan_fp),
            adapter,
        )
        res_1 = reconcile_external_job(
            _request(store_1, id_1, plan_fingerprint=plan_fp),
            adapter,
        )
        assert res_0.job.job_id != res_1.job.job_id
        assert res_0.reattached is False
        assert res_1.reattached is False
        assert backend.submit_calls == [res_0.job.job_id, res_1.job.job_id]

    def test_new_dag_run_with_identical_plan_never_reattaches_run_1(self) -> None:
        backend = FakeExternalBackend()
        adapter = FakeAdapter(backend)
        plan_fp = _plan_fp()

        ti_run_1 = FakeTI(dag_id='orders_dag', run_id='run_1', task_id='load_orders')
        ti_run_2 = replace(ti_run_1, run_id='run_2')

        ctx_1 = _context(RichStore(), ti=ti_run_1)
        ctx_2 = _context(RichStore(), ti=ti_run_2)
        store_1 = TaskStateCheckpointStore(ctx_1)
        store_2 = TaskStateCheckpointStore(ctx_2)
        id_1 = extract_task_identity(ctx_1)
        id_2 = extract_task_identity(ctx_2)
        assert id_1 is not None
        assert id_2 is not None

        res_1 = reconcile_external_job(
            _request(store_1, id_1, plan_fingerprint=plan_fp),
            adapter,
        )
        backend.jobs[res_1.job.job_id] = FakeJob(
            job_id=res_1.job.job_id, state='succeeded'
        )
        assert res_1.reattached is False

        res_2 = reconcile_external_job(
            _request(store_2, id_2, plan_fingerprint=plan_fp),
            adapter,
        )
        assert res_2.reattached is False
        assert res_2.job.job_id != res_1.job.job_id
        assert backend.submit_calls == [res_1.job.job_id, res_2.job.job_id]
