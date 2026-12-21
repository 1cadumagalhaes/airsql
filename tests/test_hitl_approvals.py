"""Unit and real Airflow 3 E2E tests for optional HITL approvals (#73)."""

from __future__ import annotations

import builtins
import contextlib
import json
import os
import subprocess
import sys
import types
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

import pytest
from airflow.sdk import DAG, BaseOperator, TaskGroup

from airsql._extras import MissingExtraError
from airsql.approvals import (
    ApprovalConfigurationError,
    ApprovalDecision,
    ApprovalOutcome,
    ApprovalPolicy,
    ApprovalRejectedError,
    ApprovalRequiredError,
    ApprovalTimeoutError,
    ApprovalTrigger,
    ApprovalTriggerKind,
    HITLUnavailableError,
    MaterializationRiskSignals,
    SQLHITLApprovalOperator,
    SQLStagedCleanupOperator,
    StagedApprovalEnvelope,
    approval_token_from_hitl_outcome,
    build_hitl_materialization_tasks,
    build_redacted_plan,
    cleanup_staged_candidate,
    evaluate_approval_policy,
    issue_hitl_approval_token,
    load_airflow_hitl_operators,
    prepare_staged_materialization,
    promote_staged_materialization,
    render_approval_markdown,
    resolve_approval_secret_key,
    revalidate_before_promotion,
)
from airsql.modes import Replace
from airsql.planner.fingerprint import (
    ApprovalStatus,
    PlanComponent,
    RunFreshnessIdentity,
    StaleApprovalError,
)
from airsql.schema import (
    CanonicalType,
    ChangeKind,
    ColumnSpec,
    SchemaChange,
    SchemaDiff,
    SchemaSpec,
)
from airsql.staging import StagedCheckFailedError, pre_publish_check
from airsql.table import Table

if TYPE_CHECKING:
    from pathlib import Path


# ---------------------------------------------------------------------------
# Helpers & stateful fake backends
# ---------------------------------------------------------------------------


def _make_ctx(
    *,
    dag_id: str = 'hitl_dag',
    run_id: str = 'manual__2026-03-01T00:00:00+00:00',
    task_id: str = 'orders_approve',
    map_index: int = -1,
    try_number: int = 1,
    xcoms: dict[str, Any] | None = None,
) -> dict[str, Any]:
    store = dict(xcoms or {})

    class _FakeTI:
        def __init__(self) -> None:
            self.dag_id = dag_id
            self.run_id = run_id
            self.task_id = task_id
            self.map_index = map_index
            self.try_number = try_number

        def xcom_pull(self, task_ids: str | None = None, **_: Any) -> Any:
            return store.get(task_ids) if task_ids is not None else None

        def xcom_push(self, key: str, value: Any) -> None:
            store[key] = value

    return {
        'dag': types.SimpleNamespace(dag_id=dag_id),
        'dag_run': types.SimpleNamespace(run_id=run_id),
        'ti': _FakeTI(),
        'task': types.SimpleNamespace(
            task_id=task_id,
            get_direct_relatives=lambda upstream=False: [],
            get_flat_relatives=lambda upstream=False: [],
        ),
    }


def _schema_spec(
    cols: list[tuple[str, str, CanonicalType, bool, int | None]],
    *,
    dialect: Literal['postgres', 'bigquery'] = 'postgres',
) -> SchemaSpec:
    return SchemaSpec(
        columns=tuple(
            ColumnSpec(
                name=name,
                raw_type=raw_type,
                canonical_type=canon,
                nullable=nullable,
                precision=precision,
                ordinal=idx,
            )
            for idx, (name, raw_type, canon, nullable, precision) in enumerate(cols)
        ),
        dialect=dialect,
    )


def _assert_no_canary(obj: object, canaries: list[str]) -> None:
    text = json.dumps(obj, default=str) if not isinstance(obj, str) else obj
    for canary in canaries:
        assert canary not in text, f'Secret canary leaked: {canary!r}'


class _FakeWarehouseState:
    """Shared warehouse state surviving across brand-new DB connections."""

    def __init__(
        self,
        *,
        target_name: str = 'public.orders',
        target_rows: int = 100,
        target_oid: int = 500,
        target_schema: SchemaSpec | None = None,
        bq_etag: str = 'etag-v1',
    ) -> None:
        self.tables: dict[str, dict[str, Any]] = {
            target_name: {
                'rows': target_rows,
                'oid': target_oid,
                'etag': bq_etag,
                'schema': target_schema
                or _schema_spec([
                    ('id', 'bigint', CanonicalType.INT64, False, None),
                    ('amount', 'numeric', CanonicalType.DECIMAL, True, 10),
                ]),
                'temporary': False,
            }
        }
        self.promotions: int = 0
        self.drop_calls: list[str] = []
        self.open_transactions: int = 0
        self.session_entries: int = 0
        self.active_locks: int = 0


class _FakePGBackend:
    dialect = 'postgres'

    def __init__(
        self,
        state: _FakeWarehouseState,
        *,
        fail_promote_once: bool = False,
        fail_check_once: bool = False,
    ) -> None:
        self.state = state
        self.session_temp_tables: set[str] = set()
        self.fail_promote_once = fail_promote_once
        self._promote_failed = False
        self.fail_check_once = fail_check_once
        self._check_failed = False

    def close(self) -> None:
        for name in list(self.session_temp_tables):
            self.state.tables.pop(name, None)
        self.session_temp_tables.clear()

    @contextlib.contextmanager
    def session(self) -> Any:
        self.state.session_entries += 1
        self.state.open_transactions += 1
        try:
            yield self
        finally:
            self.state.open_transactions -= 1
            self.state.session_entries -= 1

    def capture_target_snapshot(self, target: Table) -> dict[str, Any]:
        info = self.state.tables.get(target.table_name)
        if info is None:
            return {'exists': False}
        return {'exists': True, 'oid': info['oid'], 'relkind': 'r'}

    def get_table_schema_spec(self, table: Table) -> SchemaSpec | None:
        info = self.state.tables.get(table.table_name)
        return info['schema'] if info is not None else None

    def read_scalar(self, query: str) -> int | None:
        prefix = 'SELECT COUNT(*) FROM '
        if query.startswith(prefix):
            rel = query.removeprefix(prefix).strip().strip('`')
            info = self.state.tables.get(rel)
            if info is None:
                raise RuntimeError(f'relation {rel} does not exist')
            return int(info['rows'])
        return None

    def materialize_staged_candidate(
        self,
        sql_text: str,
        candidate: Table,
        *,
        target: Table,
        **_: Any,
    ) -> tuple[int, list[str], tuple[str, ...]]:
        if candidate.temporary and candidate.temporary_mode == 'session':
            self.session_temp_tables.add(candidate.table_name)
        tgt_info = self.state.tables[target.table_name]
        self.state.tables[candidate.table_name] = {
            'rows': int(tgt_info['rows']) // 2,
            'oid': 999,
            'schema': tgt_info['schema'],
            'temporary': bool(candidate.temporary),
        }
        return int(tgt_info['rows']) // 2, ['id', 'amount'], ()

    def run_staged_check(self, check_sql: str, **_: Any) -> list[tuple[Any, ...]]:
        if self.fail_check_once and not self._check_failed:
            self._check_failed = True
            return [(False,)]
        return [(True,)]

    def promote_staged_candidate(
        self,
        candidate: Table,
        target: Table,
        **kwargs: Any,
    ) -> int:
        if self.fail_promote_once and not self._promote_failed:
            self._promote_failed = True
            raise RuntimeError('transient promotion failure before commit')
        cand_info = self.state.tables[candidate.table_name]
        self.state.tables[target.table_name]['rows'] = cand_info['rows']
        self.state.tables[target.table_name]['schema'] = cand_info['schema']
        self.state.promotions += 1
        return int(cand_info['rows'])

    def drop_table(self, table: Table) -> None:
        self.state.drop_calls.append(table.table_name)
        self.state.tables.pop(table.table_name, None)
        self.session_temp_tables.discard(table.table_name)


class _FakeBQBackend:
    dialect = 'bigquery'
    project = 'proj'

    def __init__(self, state: _FakeWarehouseState) -> None:
        self.state = state

    def capture_target_snapshot(self, target: Table) -> dict[str, Any]:
        tid = target.bigquery_table_id(default_project=self.project)
        info = self.state.tables.get(tid)
        if info is None:
            return {'exists': False}
        return {
            'exists': True,
            'table_id': tid,
            'etag': info['etag'],
            'num_rows': info['rows'],
        }

    def get_table_schema_spec(self, table: Table) -> SchemaSpec | None:
        tid = table.bigquery_table_id(default_project=self.project)
        info = self.state.tables.get(tid)
        return info['schema'] if info is not None else None

    def read_scalar(self, query: str) -> int | None:
        prefix = 'SELECT COUNT(*) FROM '
        if query.startswith(prefix):
            rel = query.removeprefix(prefix).strip().strip('`')
            info = self.state.tables.get(rel)
            if info is None:
                raise RuntimeError(f'table {rel} not found')
            return int(info['rows'])
        return None

    def materialize_staged_candidate(
        self,
        sql_text: str,
        candidate: Table,
        *,
        target: Table,
        **_: Any,
    ) -> tuple[int, int, tuple[str, ...]]:
        cid = candidate.bigquery_table_id(default_project=self.project)
        tid = target.bigquery_table_id(default_project=self.project)
        tgt_info = self.state.tables[tid]
        rows = max(0, int(tgt_info['rows']) // 4)
        self.state.tables[cid] = {
            'rows': rows,
            'etag': 'cand-etag-1',
            'schema': tgt_info['schema'],
            'temporary': False,
        }
        return rows, 2 * 1024**3, ()

    def promote_staged_candidate(
        self,
        candidate: Table,
        target: Table,
        **kwargs: Any,
    ) -> tuple[int, int]:
        cid = candidate.bigquery_table_id(default_project=self.project)
        tid = target.bigquery_table_id(default_project=self.project)
        cand_info = self.state.tables[cid]
        self.state.tables[tid]['rows'] = cand_info['rows']
        self.state.tables[tid]['etag'] = 'etag-v2'
        self.state.promotions += 1
        return int(cand_info['rows']), 0

    def drop_table(self, table: Table) -> None:
        tid = table.bigquery_table_id(default_project=self.project)
        self.state.drop_calls.append(tid)
        self.state.tables.pop(tid, None)


def _approve_event(
    *,
    responded_at: datetime | None = None,
    user: dict[str, str] | None = None,
) -> dict[str, Any]:
    return {
        'chosen_options': ['Approve'],
        'params_input': {},
        'responded_at': responded_at or datetime(2026, 3, 1, 0, 5, tzinfo=UTC),
        'responded_by_user': user or {'id': 'u1', 'name': 'alice'},
    }


def _reject_event(*, responded_at: datetime | None = None) -> dict[str, Any]:
    return {
        'chosen_options': ['Reject'],
        'params_input': {},
        'responded_at': responded_at or datetime(2026, 3, 1, 0, 5, tzinfo=UTC),
        'responded_by_user': {'id': 'u2', 'name': 'bob'},
    }


def _timeout_event() -> dict[str, Any]:
    return {
        'error': 'Approval request timed out',
        'error_type': 'timeout',
    }


def _prepare_pg_scenario(
    *,
    policy: ApprovalPolicy | None = None,
    sql: str = 'SELECT id, amount FROM public.src',
    params: dict[str, Any] | None = None,
    source_freshness: dict[str, str] | None = None,
    target_rows: int = 100,
    now: datetime | None = None,
    context: dict[str, Any] | None = None,
) -> tuple[
    _FakeWarehouseState, _FakePGBackend, Table, StagedApprovalEnvelope, dict[str, Any]
]:
    state = _FakeWarehouseState(target_rows=target_rows)
    backend = _FakePGBackend(state)
    target = Table(conn_id='pg_conn', table_name='public.orders', db_type='postgres')
    ctx = context or _make_ctx(task_id='orders_prepare')
    eff_policy = policy or ApprovalPolicy(
        max_row_drop_ratio=0.2,
        require_hmac=True,
        approval_ttl_seconds=1800,
    )
    eff_now = now or datetime(2026, 3, 1, 0, 0, tzinfo=UTC)
    envelope = prepare_staged_materialization(
        dst_backend=backend,
        sql=sql,
        target=target,
        mode=Replace(),
        policy=eff_policy,
        context=ctx,
        task_id='orders_prepare',
        params=params,
        source_freshness=source_freshness
        or {'public.src': '2026-03-01T00:00:00+00:00'},
        now=eff_now,
    )
    return state, backend, target, envelope, ctx


# ---------------------------------------------------------------------------
# 1. Zero eager imports (clean subprocess isolation)
# ---------------------------------------------------------------------------


def test_approvals_zero_eager_imports_subprocess() -> None:
    script = """
import sys
import airsql.approvals
from airsql.approvals import SQLHITLApprovalOperator

assert SQLHITLApprovalOperator is not None
forbidden = (
    'airflow.providers.standard.operators.hitl',
    'psycopg',
    'google.cloud.bigquery',
    'pandas',
    'pyarrow',
    'sqlglot',
    'duckdb',
    'datafusion',
)
leaked = sorted(
    name for name in sys.modules
    if any(name == prefix or name.startswith(prefix + '.') for prefix in forbidden)
)
if leaked:
    raise SystemExit(f'Leaked optional modules: {leaked}')
print('CLEAN')
"""
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f'{proc.stderr}\n{proc.stdout}'
    assert proc.stdout.strip() == 'CLEAN'


# ---------------------------------------------------------------------------
# 2. Missing HITL provider, Airflow 3.3.1 compat & DagSerialization
# ---------------------------------------------------------------------------


def test_missing_hitl_provider_raises_actionable_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, 'airflow.providers.standard.operators.hitl', None)
    with pytest.raises(HITLUnavailableError) as exc_info:
        load_airflow_hitl_operators()
    err = exc_info.value
    assert isinstance(err, MissingExtraError)
    assert isinstance(err, ImportError)
    assert 'apache-airflow-providers-standard' in str(err)


def test_hitl_provider_import_error_and_optional_feature_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    class AirflowOptionalProviderFeatureException(ImportError):
        pass

    def _failing_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name in {
            'airflow.providers.standard.operators',
            'airflow.providers.standard.operators.hitl',
        }:
            raise AirflowOptionalProviderFeatureException('missing optional extra')
        return real_import(name, *args, **kwargs)

    monkeypatch.delitem(
        sys.modules, 'airflow.providers.standard.operators.hitl', raising=False
    )
    monkeypatch.setattr(builtins, '__import__', _failing_import)
    with pytest.raises(HITLUnavailableError) as exc_info:
        SQLHITLApprovalOperator(task_id='approve_test')
    assert 'apache-airflow-providers-standard' in str(exc_info.value)


def test_airflow_331_legacy_signature_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _LegacyRejectException(Exception):
        pass

    class _LegacyTimeoutError(TimeoutError):
        pass

    class _LegacyHITLOperator:
        def __init__(
            self,
            *,
            task_id: str,
            subject: str,
            body: str | None = None,
            defaults: list[str] | None = None,
            execution_timeout: timedelta | None = None,
        ) -> None:
            self.task_id = task_id
            self.subject = subject
            self.body = body
            self.defaults = defaults
            self.execution_timeout = execution_timeout

    class _LegacyApprovalOperator(_LegacyHITLOperator):
        def execute(self, context: Any) -> Any:
            return 'paused'

        def execute_complete(self, context: Any, event: dict[str, Any]) -> Any:
            return {
                'chosen_options': event['chosen_options'],
                'responded_by_user': event.get('responded_by_user'),
                'responded_at': event.get('responded_at'),
            }

    fake_hitl = types.ModuleType('airflow.providers.standard.operators.hitl')
    for attr, value in (
        ('ApprovalOperator', _LegacyApprovalOperator),
        ('HITLOperator', _LegacyHITLOperator),
        ('HITLRejectException', _LegacyRejectException),
        ('HITLTimeoutError', _LegacyTimeoutError),
    ):
        setattr(fake_hitl, attr, value)
    monkeypatch.setitem(
        sys.modules, 'airflow.providers.standard.operators.hitl', fake_hitl
    )

    policy = ApprovalPolicy(
        always_require=True,
        response_timeout_seconds=120,
        fail_on_reject=True,
    )
    _, _, _, envelope, ctx = _prepare_pg_scenario(policy=policy)

    op = SQLHITLApprovalOperator(
        task_id='legacy_approve',
        envelope=envelope,
        policy=policy,
    )
    assert isinstance(op, _LegacyApprovalOperator)
    assert isinstance(op, SQLHITLApprovalOperator)
    assert op.execution_timeout == timedelta(seconds=120)
    assert not hasattr(op, 'response_timeout')

    with pytest.raises(_LegacyRejectException, match='Reject'):
        op.execute_complete(context=ctx, event=_reject_event())


@pytest.mark.parametrize(
    'bad_kwargs',
    [
        {'defaults': 'Approve'},
        {'defaults': ['Approve']},
        {'options': ['Approve', 'Reject']},
        {'multiple': True},
    ],
)
def test_hitl_operator_rejects_unsafe_kwargs(bad_kwargs: dict[str, Any]) -> None:
    with pytest.raises(ApprovalConfigurationError):
        SQLHITLApprovalOperator(task_id='unsafe_approve', **bad_kwargs)


def test_real_airflow_isinstance_and_dag_serialization_roundtrip() -> None:
    from airflow.providers.standard.operators.hitl import (  # noqa: PLC0415
        ApprovalOperator,
        HITLOperator,
    )
    from airflow.serialization.serialized_objects import (  # noqa: PLC0415
        DagSerialization,
    )

    target = Table(conn_id='pg_conn', table_name='public.orders', db_type='postgres')
    policy = ApprovalPolicy(always_require=True, require_hmac=True)

    with (
        DAG(dag_id='hitl_ser_dag', schedule=None) as dag,
        TaskGroup(group_id='orders_group') as tg,
    ):
        tasks = build_hitl_materialization_tasks(
            task_id_prefix='orders',
            sql='SELECT id FROM public.src',
            target=target,
            policy=policy,
            task_group=tg,
        )

    assert isinstance(tasks.approve, ApprovalOperator)
    assert isinstance(tasks.approve, HITLOperator)
    assert isinstance(tasks.approve, BaseOperator)
    assert isinstance(tasks.approve, SQLHITLApprovalOperator)
    assert issubclass(type(tasks.approve), ApprovalOperator)
    assert issubclass(type(tasks.approve), SQLHITLApprovalOperator)

    blob = DagSerialization.to_dict(dag)
    roundtripped = DagSerialization.from_dict(blob)
    assert roundtripped.dag_id == 'hitl_ser_dag'
    expected_ids = {
        'orders_group.orders_prepare',
        'orders_group.orders_approve',
        'orders_group.orders_promote',
        'orders_group.orders_cleanup',
    }
    assert set(roundtripped.task_dict) == expected_ids


# ---------------------------------------------------------------------------
# 3. Default off (no approvals unless opted in)
# ---------------------------------------------------------------------------


def test_no_approvals_by_default() -> None:
    policy = ApprovalPolicy()
    assert policy.is_active is False

    signals = MaterializationRiskSignals(target_rows=100, candidate_rows=0)
    assessment = evaluate_approval_policy(policy, signals)
    assert assessment.requires_approval is False
    assert assessment.triggers == ()

    _, _, _, envelope, ctx = _prepare_pg_scenario(policy=policy)
    assert envelope.requires_approval is False

    op = SQLHITLApprovalOperator(task_id='noop_approve', envelope=envelope)
    outcome = op.execute(ctx)
    assert outcome['decision'] == ApprovalDecision.NOT_REQUIRED.value
    assert outcome['requires_approval'] is False
    assert outcome['token'] is None


# ---------------------------------------------------------------------------
# 4. Risk triggers & ApprovalPolicy validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'kind',
    [
        ChangeKind.MISSING_REQUIRED_COLUMN,
        ChangeKind.MISSING_NULLABLE_COLUMN,
        ChangeKind.TYPE_INCOMPATIBLE,
        ChangeKind.NULLABILITY_NARROWED,
        ChangeKind.PRECISION_NARROWED,
    ],
)
def test_destructive_schema_change_kinds_trigger(kind: ChangeKind) -> None:
    policy = ApprovalPolicy(require_on_destructive_schema=True)
    diff = SchemaDiff(
        changes=(
            SchemaChange(
                kind=kind,
                column='amount',
                message=f'simulated {kind.value}',
                severity='error',
            ),
        ),
        matched_columns=(),
        columns_to_add=(),
        ignored_source_columns=(),
        omitted_defaulted_columns=(),
        cast_columns={},
    )
    res = evaluate_approval_policy(policy, MaterializationRiskSignals(schema_diff=diff))
    assert res.requires_approval is True
    assert res.triggers[0].kind is ApprovalTriggerKind.DESTRUCTIVE_SCHEMA


def test_schema_mapping_diff_explicit_drops_and_additive_column() -> None:
    policy = ApprovalPolicy(require_on_destructive_schema=True)

    # Raw mapping diff: dropped column & changed type.
    drop_res = evaluate_approval_policy(
        policy,
        MaterializationRiskSignals(
            target_schema={'id': 'bigint', 'email': 'text'},
            candidate_schema={'id': 'integer'},
        ),
    )
    assert drop_res.requires_approval is True
    changes = drop_res.triggers[0].details['changes']
    assert any('dropped column email' in c for c in changes)
    assert any('changed column id' in c for c in changes)

    # Explicit destructive_changes & drops_target.
    assert (
        evaluate_approval_policy(
            policy, MaterializationRiskSignals(destructive_changes=('drop index',))
        ).requires_approval
        is True
    )
    assert (
        evaluate_approval_policy(
            policy, MaterializationRiskSignals(drops_target=True)
        ).requires_approval
        is True
    )

    # Additive nullable column on SchemaSpec does NOT trigger.
    tgt_spec = _schema_spec([('id', 'bigint', CanonicalType.INT64, False, None)])
    cand_spec = _schema_spec([
        ('id', 'bigint', CanonicalType.INT64, False, None),
        ('note', 'text', CanonicalType.STRING, True, None),
    ])
    additive = evaluate_approval_policy(
        policy,
        MaterializationRiskSignals(
            dialect='postgres',
            target_schema=tgt_spec,
            candidate_schema=cand_spec,
        ),
    )
    assert additive.requires_approval is False


def test_row_drop_cost_always_and_custom_evaluator_triggers() -> None:
    # Strict '>' boundaries for row_drop_ratio and row_drop_count.
    p_ratio = ApprovalPolicy(max_row_drop_ratio=0.2, max_row_drop_count=20)
    assert (
        evaluate_approval_policy(
            p_ratio, MaterializationRiskSignals(target_rows=100, candidate_rows=80)
        ).requires_approval
        is False
    )
    over_ratio = evaluate_approval_policy(
        p_ratio, MaterializationRiskSignals(target_rows=100, candidate_rows=79)
    )
    assert {t.code for t in over_ratio.triggers} == {
        'row_drop_ratio_exceeded',
        'row_drop_count_exceeded',
    }

    # min_candidate_rows strict '<'.
    p_min = ApprovalPolicy(min_candidate_rows=10)
    assert (
        evaluate_approval_policy(
            p_min, MaterializationRiskSignals(candidate_rows=10)
        ).requires_approval
        is False
    )
    assert (
        evaluate_approval_policy(
            p_min, MaterializationRiskSignals(candidate_rows=9)
        ).requires_approval
        is True
    )

    # require_on_empty_candidate and target_rows=0 (no ZeroDivisionError).
    p_empty = ApprovalPolicy(require_on_empty_candidate=True, max_row_drop_ratio=0.1)
    empty_res = evaluate_approval_policy(
        p_empty, MaterializationRiskSignals(target_rows=0, candidate_rows=0)
    )
    assert empty_res.requires_approval is True
    assert empty_res.row_drop_ratio is None
    assert empty_res.triggers[0].kind is ApprovalTriggerKind.EMPTY_CANDIDATE

    # Candidate growth round-trips negative drop metrics through envelope.
    _, _, _, growth_env, _ = _prepare_pg_scenario(
        policy=ApprovalPolicy(always_require=True),
        target_rows=10,
    )
    growth_assessment = evaluate_approval_policy(
        ApprovalPolicy(max_row_drop_ratio=0.5),
        MaterializationRiskSignals(target_rows=10, candidate_rows=25),
    )
    assert growth_assessment.row_drop_count == -15
    assert growth_assessment.row_drop_ratio == -1.5
    patched_env = replace(growth_env, assessment=growth_assessment)
    restored = StagedApprovalEnvelope.from_dict(patched_env.to_dict())
    assert restored.assessment.row_drop_count == -15
    assert restored.assessment.row_drop_ratio == -1.5

    # Cost/bytes billed strict '>' and derived from bytes_billed * cost_per_tb_usd / 2**40.
    one_tb = 2**40
    p_cost = ApprovalPolicy(
        max_bytes_billed=one_tb,
        max_estimated_cost_usd=6.25,
        cost_per_tb_usd=6.25,
    )
    at_limit = evaluate_approval_policy(
        p_cost, MaterializationRiskSignals(bytes_billed=one_tb)
    )
    assert at_limit.requires_approval is False
    over_limit = evaluate_approval_policy(
        p_cost, MaterializationRiskSignals(bytes_billed=one_tb + 1)
    )
    assert {t.code for t in over_limit.triggers} == {
        'bytes_billed_exceeded',
        'estimated_cost_exceeded',
    }
    direct_cost = evaluate_approval_policy(
        ApprovalPolicy(max_estimated_cost_usd=5.0),
        MaterializationRiskSignals(estimated_cost_usd=5.01),
    )
    assert direct_cost.requires_approval is True

    # always_require + custom evaluators (None, single, sequence).
    custom_single = ApprovalTrigger(
        kind=ApprovalTriggerKind.CUSTOM_RULE,
        code='custom_one',
        message='one',
    )
    custom_pair = (
        ApprovalTrigger(
            kind=ApprovalTriggerKind.CUSTOM_RULE,
            code='custom_two',
            message='two',
        ),
    )
    res_custom = evaluate_approval_policy(
        ApprovalPolicy(always_require=True),
        MaterializationRiskSignals(),
        extra_evaluators=(
            lambda _: None,
            lambda _: custom_single,
            lambda _: custom_pair,
        ),
    )
    assert [t.code for t in res_custom.triggers] == [
        'always_require',
        'custom_one',
        'custom_two',
    ]


@pytest.mark.parametrize(
    'bad_kwargs',
    [
        {'timeout_action': 'approve'},
        {'max_row_drop_ratio': 1.5},
        {'max_row_drop_ratio': -0.1},
        {'max_row_drop_ratio': float('nan')},
        {'max_row_drop_ratio': True},
        {'max_row_drop_count': -1},
        {'max_row_drop_count': True},
        {'min_candidate_rows': -1},
        {'max_bytes_billed': -1},
        {'max_estimated_cost_usd': float('inf')},
        {'cost_per_tb_usd': 0},
        {'approval_ttl_seconds': 0},
        {'response_timeout_seconds': 0},
    ],
)
def test_invalid_approval_policy_bounds_rejected(bad_kwargs: dict[str, Any]) -> None:
    with pytest.raises(ApprovalConfigurationError):
        ApprovalPolicy(**bad_kwargs)


def test_approval_policy_from_dict_rejects_unknown_key() -> None:
    with pytest.raises(ApprovalConfigurationError, match='Unknown ApprovalPolicy'):
        ApprovalPolicy.from_dict({'nope': True})


# ---------------------------------------------------------------------------
# 5. Redacted plan, secret canaries & resolve_approval_secret_key
# ---------------------------------------------------------------------------


def test_secret_canaries_never_leak_across_artifacts_and_errors() -> None:
    bearer = 'canary_bearer_tok_9182'
    pg_pw = 'canary_pg_supersecret_7364'
    api_key = 'canary_api_key_5566'
    pem = (
        '-----BEGIN PRIVATE KEY-----\n'
        'MIIBCgKCAQEAcanarypembody123456\n'
        '-----END PRIVATE KEY-----'
    )
    canaries = [bearer, pg_pw, api_key, 'canarypembody123456']

    sql = (
        f"SELECT * FROM dblink('postgres://user:{pg_pw}@db/prod', 'SELECT 1') "  # noqa: S608
        f"WHERE auth = 'Bearer {bearer}'"
    )
    params = {
        'api_key': api_key,
        'password': pg_pw,
        'note': f'key={pem}',
    }
    policy = ApprovalPolicy(always_require=True, require_hmac=True)
    _, _, _, envelope, ctx = _prepare_pg_scenario(
        policy=policy,
        sql=sql,
        params=params,
    )
    plan_obj = build_redacted_plan(
        target_table=f'public.orders Bearer {bearer}',
        candidate_table='public._airsql_stg_orders_abc',
        dialect='postgres',
        strategy='in_place',
        sql=sql,
        parameters=params,
        assessment=envelope.assessment,
        plan_fingerprint=envelope.plan_fingerprint,
        metadata={'api_key': api_key, 'dsn': f'postgres://u:{pg_pw}@host/db'},
    )
    secret = b'hmac-signing-key-value'
    token = issue_hitl_approval_token(
        envelope.plan_fingerprint,
        approved_by=f'Bearer {bearer}',
        reason=f'postgres://admin:{pg_pw}@db/prod',
        metadata={'api_key': api_key, 'note': pem},
        issued_at=datetime(2026, 3, 1, 0, 5, tzinfo=UTC),
        secret_key=secret,
        require_hmac=True,
    )
    outcome = ApprovalOutcome(
        decision=ApprovalDecision.APPROVED,
        requires_approval=True,
        plan_digest=envelope.plan_fingerprint.digest,
        token=token,
        approved_by=f'Bearer {bearer}',
        reason=f'api_key={api_key}',
    )

    _assert_no_canary(plan_obj.to_dict(), canaries)
    _assert_no_canary(render_approval_markdown(plan_obj), canaries)
    _assert_no_canary(plan_obj.render_subject(), canaries)
    _assert_no_canary(envelope.to_dict(), canaries)
    _assert_no_canary(token.to_dict(), canaries)
    _assert_no_canary(outcome.to_dict(), canaries)

    with pytest.raises(StaleApprovalError) as exc_info:
        revalidate_before_promotion(
            envelope,
            dst_backend=_FakePGBackend(_FakeWarehouseState()),
            sql=f'{sql} -- changed {bearer}',
            target=Table(
                conn_id='pg_conn', table_name='public.orders', db_type='postgres'
            ),
            mode=Replace(),
            approval_outcome=outcome,
            params=params,
            context=ctx,
            secret_key=secret,
        )
    _assert_no_canary(str(exc_info.value), canaries)


def test_resolve_approval_secret_key_sources_and_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = b'super-secret-bytes-999'
    assert resolve_approval_secret_key(secret_key=raw, require_hmac=True) == raw
    assert (
        resolve_approval_secret_key(
            secret_key_provider=lambda: 'provider-secret', require_hmac=True
        )
        == b'provider-secret'
    )
    monkeypatch.setenv('AIRSQL_TEST_HMAC_KEY', 'env-secret')
    assert (
        resolve_approval_secret_key(
            secret_key_env='AIRSQL_TEST_HMAC_KEY',  # noqa: S106
            require_hmac=True,
        )
        == b'env-secret'
    )
    with pytest.raises(ApprovalConfigurationError, match='no secret key'):
        resolve_approval_secret_key(require_hmac=True)

    with pytest.raises(ApprovalConfigurationError, match='empty'):
        resolve_approval_secret_key(secret_key=b'')
    with pytest.raises(ApprovalConfigurationError, match='empty'):
        resolve_approval_secret_key(secret_key_provider=lambda: '')

    monkeypatch.setenv('AIRSQL_TEST_EMPTY_KEY', '')
    with pytest.raises(ApprovalConfigurationError, match='empty'):
        resolve_approval_secret_key(
            secret_key_env='AIRSQL_TEST_EMPTY_KEY',  # noqa: S106
        )


# ---------------------------------------------------------------------------
# 6. Zero open DB transactions across HITL wait (PG + BigQuery)
# ---------------------------------------------------------------------------


def test_zero_open_transactions_and_candidate_survives_new_connection_pg() -> None:
    state = _FakeWarehouseState(target_rows=100)
    prepare_backend = _FakePGBackend(state)
    target = Table(conn_id='pg_conn', table_name='public.orders', db_type='postgres')
    policy = ApprovalPolicy(max_row_drop_ratio=0.2, require_hmac=True)
    ctx_prepare = _make_ctx(task_id='orders_prepare')

    envelope = prepare_staged_materialization(
        dst_backend=prepare_backend,
        sql='SELECT id, amount FROM public.src',
        target=target,
        mode=Replace(),
        policy=policy,
        context=ctx_prepare,
        task_id='orders_prepare',
        now=datetime(2026, 3, 1, 0, 0, tzinfo=UTC),
    )
    assert state.open_transactions == 0
    assert state.session_entries == 0
    assert state.active_locks == 0
    cand_info = state.tables[envelope.candidate_table]
    assert cand_info['temporary'] is False

    # Closing the prepare connection drops only session-temp tables; persistent candidate survives.
    prepare_backend.close()
    assert envelope.candidate_table in state.tables

    secret = b'pg-cross-conn-hmac'
    ctx_approve = _make_ctx(
        task_id='orders_approve', xcoms={'orders_prepare': envelope.to_dict()}
    )
    approve_op = SQLHITLApprovalOperator(
        task_id='orders_approve',
        prepare_task_id='orders_prepare',
        promote_task_id='orders_promote',
        policy=policy,
        secret_key=secret,
    )
    outcome = approve_op.execute_complete(context=ctx_approve, event=_approve_event())
    assert outcome['decision'] == ApprovalDecision.APPROVED.value

    # Brand-new connection promotes candidate cleanly.
    promote_backend = _FakePGBackend(state)
    ctx_promote = _make_ctx(task_id='orders_promote')
    result = promote_staged_materialization(
        StagedApprovalEnvelope.from_dict(envelope.to_dict()),
        dst_backend=promote_backend,
        sql='SELECT id, amount FROM public.src',
        target=target,
        mode=Replace(),
        policy=policy,
        approval_outcome=outcome,
        context=ctx_promote,
        expected_task_id='orders_promote',
        secret_key=secret,
        now=datetime(2026, 3, 1, 0, 6, tzinfo=UTC),
    )
    assert result.promoted is True
    assert result.cleaned_up is True
    assert state.promotions == 1
    assert state.tables['public.orders']['rows'] == 50
    assert envelope.candidate_table not in state.tables


def test_bigquery_prepare_approve_promote_and_etag_drift() -> None:
    tgt_id = 'proj.analytics.orders'
    state = _FakeWarehouseState(
        target_name=tgt_id,
        target_rows=200,
        bq_etag='etag-v1',
        target_schema=_schema_spec(
            [('id', 'INT64', CanonicalType.INT64, False, None)],
            dialect='bigquery',
        ),
    )
    backend = _FakeBQBackend(state)
    target = Table(
        conn_id='bq_conn',
        table_name=tgt_id,
        project='proj',
        db_type='bigquery',
    )
    policy = ApprovalPolicy(
        max_row_drop_ratio=0.2,
        max_bytes_billed=1024**3,
        require_hmac=True,
    )
    ctx = _make_ctx(task_id='bq_promote')
    secret = b'bq-hmac-secret'
    envelope = prepare_staged_materialization(
        dst_backend=backend,
        sql='SELECT id FROM `proj.analytics.src`',
        target=target,
        mode=Replace(),
        policy=policy,
        context=ctx,
        task_id='bq_prepare',
        now=datetime(2026, 3, 1, 0, 0, tzinfo=UTC),
    )
    assert envelope.dialect == 'bigquery'
    assert envelope.requires_approval is True
    assert envelope.target_snapshot_before['etag'] == 'etag-v1'

    run = RunFreshnessIdentity.from_airflow_context(ctx, fallback_task_id='bq_promote')
    token = issue_hitl_approval_token(
        envelope.plan_fingerprint,
        approved_by='alice',
        run_identity=run,
        issued_at=datetime(2026, 3, 1, 0, 1, tzinfo=UTC),
        ttl_seconds=1800,
        secret_key=secret,
        require_hmac=True,
    )

    # Concurrent etag drift fails closed with STALE_PLAN.
    state.tables[tgt_id]['etag'] = 'etag-concurrent'
    with pytest.raises(StaleApprovalError) as exc_info:
        promote_staged_materialization(
            envelope,
            dst_backend=backend,
            sql='SELECT id FROM `proj.analytics.src`',
            target=target,
            mode=Replace(),
            policy=policy,
            approval_token=token,
            context=ctx,
            expected_task_id='bq_promote',
            secret_key=secret,
            now=datetime(2026, 3, 1, 0, 2, tzinfo=UTC),
        )
    assert exc_info.value.status is ApprovalStatus.STALE_PLAN
    assert PlanComponent.ARTIFACTS in exc_info.value.changed_components
    assert state.promotions == 0

    # Restore etag and promote succeeds.
    state.tables[tgt_id]['etag'] = 'etag-v1'
    res = promote_staged_materialization(
        envelope,
        dst_backend=backend,
        sql='SELECT id FROM `proj.analytics.src`',
        target=target,
        mode=Replace(),
        policy=policy,
        approval_token=token,
        context=ctx,
        expected_task_id='bq_promote',
        secret_key=secret,
        now=datetime(2026, 3, 1, 0, 2, tzinfo=UTC),
    )
    assert res.promoted is True
    assert res.cleaned_up is True
    assert state.promotions == 1
    assert state.tables[tgt_id]['rows'] == 50


# ---------------------------------------------------------------------------
# 7. Stale approval drift matrix (all 12 vectors)
# ---------------------------------------------------------------------------


def _apply_drift_vector(
    vector: str,
    *,
    state: _FakeWarehouseState,
    envelope: StagedApprovalEnvelope,
    policy: ApprovalPolicy,
    issued: datetime,
    overrides: dict[str, Any],
) -> StagedApprovalEnvelope:
    simple_overrides: dict[str, dict[str, Any]] = {
        'sql': {'sql': 'SELECT id FROM public.src'},
        'params': {'params': {'ds': '2026-03-02'}},
        'tampered_policy': {'policy': None},
        'freshness': {'source_freshness': {'public.src': '2026-03-01T00:05:00+00:00'}},
        'expired': {'now': issued + timedelta(seconds=601)},
        'wrong_secret': {'secret_key': b'different-hmac-key'},
        'wrong_run': {
            'context': _make_ctx(
                run_id='other_run', task_id='orders_promote', map_index=0
            )
        },
        'wrong_map_index': {
            'context': _make_ctx(task_id='orders_promote', map_index=2)
        },
    }
    if vector in simple_overrides:
        overrides.update(simple_overrides[vector])
    if vector == 'tampered_policy':
        return replace(envelope, policy=ApprovalPolicy(always_require=False))
    if vector == 'candidate_schema':
        state.tables[envelope.candidate_table]['schema'] = _schema_spec([
            ('id', 'text', CanonicalType.STRING, True, None)
        ])
    elif vector == 'candidate_rows':
        state.tables[envelope.candidate_table]['rows'] = 12
    elif vector == 'target_oid':
        state.tables['public.orders']['oid'] = 99999
    return envelope


@pytest.mark.parametrize(
    ('vector', 'expected_status', 'expected_component'),
    [
        ('sql', ApprovalStatus.STALE_PLAN, PlanComponent.SQL),
        ('params', ApprovalStatus.STALE_PLAN, PlanComponent.SQL),
        ('candidate_schema', ApprovalStatus.STALE_PLAN, PlanComponent.SCHEMA),
        ('candidate_rows', ApprovalStatus.STALE_PLAN, PlanComponent.ARTIFACTS),
        ('target_oid', ApprovalStatus.STALE_PLAN, PlanComponent.ARTIFACTS),
        ('tampered_policy', ApprovalStatus.STALE_PLAN, PlanComponent.POLICY),
        ('freshness', ApprovalStatus.FRESHNESS_MISMATCH, None),
        ('expired', ApprovalStatus.EXPIRED, None),
        ('wrong_secret', ApprovalStatus.INVALID_TOKEN, None),
        ('wrong_run', ApprovalStatus.RUN_MISMATCH, None),
        ('wrong_map_index', ApprovalStatus.MAP_INDEX_MISMATCH, None),
        ('unbound_token', ApprovalStatus.RUN_MISMATCH, None),
    ],
)
def test_stale_approval_drift_matrix(
    vector: str,
    expected_status: ApprovalStatus,
    expected_component: PlanComponent | None,
) -> None:
    secret = b'matrix-hmac-key'
    policy = ApprovalPolicy(
        max_row_drop_ratio=0.2,
        require_hmac=True,
        approval_ttl_seconds=600,
    )
    freshness = {'public.src': '2026-03-01T00:00:00+00:00'}
    base_sql = 'SELECT id, amount FROM public.src'
    base_params = {'ds': '2026-03-01'}
    state, backend, target, envelope, _ = _prepare_pg_scenario(
        policy=policy,
        sql=base_sql,
        params=base_params,
        source_freshness=freshness,
        now=datetime(2026, 3, 1, 0, 0, tzinfo=UTC),
    )
    ctx_promote = _make_ctx(task_id='orders_promote', map_index=0)
    run = RunFreshnessIdentity.from_airflow_context(
        ctx_promote,
        fallback_task_id='orders_promote',
        source_freshness=freshness,
    )
    issued = datetime(2026, 3, 1, 0, 1, tzinfo=UTC)
    token = issue_hitl_approval_token(
        envelope.plan_fingerprint,
        approved_by='alice',
        run_identity=None if vector == 'unbound_token' else run,
        issued_at=issued,
        ttl_seconds=600,
        secret_key=secret,
        require_hmac=True,
    )
    kwargs: dict[str, Any] = {
        'dst_backend': backend,
        'sql': base_sql,
        'target': target,
        'mode': Replace(),
        'policy': policy,
        'approval_token': token,
        'params': base_params,
        'context': ctx_promote,
        'expected_task_id': 'orders_promote',
        'source_freshness': freshness,
        'secret_key': secret,
        'now': issued + timedelta(minutes=1),
    }
    envelope = _apply_drift_vector(
        vector,
        state=state,
        envelope=envelope,
        policy=policy,
        issued=issued,
        overrides=kwargs,
    )

    with pytest.raises(StaleApprovalError) as exc_info:
        promote_staged_materialization(envelope, **kwargs)
    assert exc_info.value.status is expected_status
    if expected_component is not None:
        assert expected_component in exc_info.value.changed_components
    assert state.promotions == 0
    assert (
        cleanup_staged_candidate(
            backend, envelope.build_candidate_table(), target=target
        )
        is True
    )
    assert envelope.candidate_table not in state.tables


def test_trusted_policy_prevents_xcom_downgrade_and_detects_policy_change() -> None:
    secret = b'policy-hmac-key'
    trusted_policy = ApprovalPolicy(
        max_row_drop_ratio=0.2,
        require_hmac=True,
        approval_ttl_seconds=600,
    )
    state, backend, target, envelope, _ = _prepare_pg_scenario(
        policy=trusted_policy,
        now=datetime(2026, 3, 1, 0, 0, tzinfo=UTC),
    )
    tampered_env = replace(
        envelope,
        policy=ApprovalPolicy(always_require=False, require_hmac=False),
    )
    ctx_promote = _make_ctx(task_id='orders_promote')

    # With trusted_policy supplied, tampered envelope.policy cannot bypass approval/HMAC.
    with pytest.raises(ApprovalRequiredError):
        revalidate_before_promotion(
            tampered_env,
            dst_backend=backend,
            sql='SELECT id, amount FROM public.src',
            target=target,
            mode=Replace(),
            policy=trusted_policy,
            context=ctx_promote,
            expected_task_id='orders_promote',
            secret_key=secret,
            now=datetime(2026, 3, 1, 0, 1, tzinfo=UTC),
        )

    # A changed trusted policy fails closed with STALE_PLAN (PlanComponent.POLICY).
    stricter_policy = replace(trusted_policy, max_row_drop_ratio=0.1)
    with pytest.raises(StaleApprovalError) as exc_info:
        revalidate_before_promotion(
            envelope,
            dst_backend=backend,
            sql='SELECT id, amount FROM public.src',
            target=target,
            mode=Replace(),
            policy=stricter_policy,
            context=ctx_promote,
            expected_task_id='orders_promote',
            secret_key=secret,
            now=datetime(2026, 3, 1, 0, 1, tzinfo=UTC),
        )
    assert exc_info.value.status is ApprovalStatus.STALE_PLAN
    assert PlanComponent.POLICY in exc_info.value.changed_components
    assert state.promotions == 0


# ---------------------------------------------------------------------------
# 8. Reject, timeout, retry & cleanup idempotency
# ---------------------------------------------------------------------------


def test_reject_and_timeout_outcomes_never_mint_tokens() -> None:
    from airflow.providers.standard.operators.hitl import (  # noqa: PLC0415
        HITLRejectException,
        HITLTimeoutError,
    )

    policy = ApprovalPolicy(
        always_require=True,
        fail_on_reject=False,
        timeout_action='reject',
    )
    _, _, _, envelope, ctx = _prepare_pg_scenario(policy=policy)

    # Reject with fail_on_reject=False returns REJECTED outcome without token.
    op_skip = SQLHITLApprovalOperator(
        task_id='approve_skip',
        envelope=envelope,
        policy=policy,
    )
    assert op_skip.defaults == ['Reject']
    rej_outcome = op_skip.execute_complete(context=ctx, event=_reject_event())
    assert rej_outcome['decision'] == ApprovalDecision.REJECTED.value
    assert rej_outcome['token'] is None
    with pytest.raises(ApprovalRejectedError):
        approval_token_from_hitl_outcome(rej_outcome)

    # Reject with fail_on_reject=True raises HITLRejectException.
    op_fail = SQLHITLApprovalOperator(
        task_id='approve_fail',
        envelope=envelope,
        policy=replace(policy, fail_on_reject=True),
    )
    with pytest.raises(HITLRejectException):
        op_fail.execute_complete(context=ctx, event=_reject_event())

    # Timeout with timeout_action='fail' raises HITLTimeoutError.
    op_timeout = SQLHITLApprovalOperator(
        task_id='approve_timeout',
        envelope=envelope,
        policy=replace(policy, timeout_action='fail'),
    )
    with pytest.raises(HITLTimeoutError):
        op_timeout.execute_complete(context=ctx, event=_timeout_event())

    # Typed error helpers for TIMED_OUT and NOT_REQUIRED outcomes.
    with pytest.raises(ApprovalTimeoutError):
        approval_token_from_hitl_outcome(
            ApprovalOutcome(
                decision=ApprovalDecision.TIMED_OUT,
                requires_approval=True,
                plan_digest='a' * 64,
            )
        )
    with pytest.raises(ApprovalRequiredError):
        approval_token_from_hitl_outcome(
            ApprovalOutcome(
                decision=ApprovalDecision.NOT_REQUIRED,
                requires_approval=False,
                plan_digest='a' * 64,
            )
        )


def test_prepare_and_promote_retries_and_cleanup_idempotency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _FakeWarehouseState(target_rows=100)
    target = Table(conn_id='pg_conn', table_name='public.orders', db_type='postgres')
    policy = ApprovalPolicy(max_row_drop_ratio=0.2, require_hmac=True)
    secret = b'retry-hmac-key'
    sql = 'SELECT id, amount FROM public.src'
    check = pre_publish_check(name='chk_ok', sql='SELECT true')

    # Prepare fails on try 1 (pre-publish check fails and cleans up candidate).
    prep_backend = _FakePGBackend(state, fail_check_once=True)
    with pytest.raises(StagedCheckFailedError):
        prepare_staged_materialization(
            dst_backend=prep_backend,
            sql=sql,
            target=target,
            mode=Replace(),
            policy=policy,
            context=_make_ctx(task_id='orders_prepare', try_number=1),
            pre_publish_checks=[check],
            now=datetime(2026, 3, 1, 0, 0, tzinfo=UTC),
        )
    assert len(state.drop_calls) == 1
    assert set(state.tables) == {'public.orders'}

    # Prepare succeeds on try 2.
    envelope = prepare_staged_materialization(
        dst_backend=prep_backend,
        sql=sql,
        target=target,
        mode=Replace(),
        policy=policy,
        context=_make_ctx(task_id='orders_prepare', try_number=2),
        pre_publish_checks=[check],
        now=datetime(2026, 3, 1, 0, 1, tzinfo=UTC),
    )
    ctx_try1 = _make_ctx(task_id='orders_promote', try_number=1)
    ctx_try2 = _make_ctx(task_id='orders_promote', try_number=2)
    run = RunFreshnessIdentity.from_airflow_context(
        ctx_try1, fallback_task_id='orders_promote'
    )
    token = issue_hitl_approval_token(
        envelope.plan_fingerprint,
        approved_by='alice',
        run_identity=run,
        issued_at=datetime(2026, 3, 1, 0, 2, tzinfo=UTC),
        ttl_seconds=1800,
        secret_key=secret,
        require_hmac=True,
    )

    # Promote fails transiently on try 1 (candidate preserved because cleanup_on_failure=False).
    promo_backend = _FakePGBackend(state, fail_promote_once=True)
    with pytest.raises(RuntimeError, match='transient promotion failure'):
        promote_staged_materialization(
            envelope,
            dst_backend=promo_backend,
            sql=sql,
            target=target,
            mode=Replace(),
            policy=policy,
            approval_token=token,
            context=ctx_try1,
            expected_task_id='orders_promote',
            secret_key=secret,
            now=datetime(2026, 3, 1, 0, 3, tzinfo=UTC),
            cleanup_on_failure=False,
        )
    assert envelope.candidate_table in state.tables
    assert state.promotions == 0

    # Promote succeeds on try 2 with the exact same ApprovalToken (try_number excluded).
    res = promote_staged_materialization(
        envelope,
        dst_backend=promo_backend,
        sql=sql,
        target=target,
        mode=Replace(),
        policy=policy,
        approval_token=token,
        context=ctx_try2,
        expected_task_id='orders_promote',
        secret_key=secret,
        now=datetime(2026, 3, 1, 0, 4, tzinfo=UTC),
    )
    assert res.promoted is True
    assert state.promotions == 1
    assert envelope.candidate_table not in state.tables

    # Idempotent cleanup: calling twice succeeds cleanly.
    import airsql.backends as backends_mod  # noqa: PLC0415

    monkeypatch.setattr(backends_mod, 'resolve_backend', lambda *_: promo_backend)
    assert (
        cleanup_staged_candidate(
            promo_backend, envelope.build_candidate_table(), target=target
        )
        is True
    )
    assert (
        cleanup_staged_candidate(
            promo_backend, envelope.build_candidate_table(), target=target
        )
        is True
    )

    cleanup_op = SQLStagedCleanupOperator(
        task_id='orders_cleanup',
        target=target,
        prepare_task_id='orders_prepare',
    )
    ctx_clean = _make_ctx(
        task_id='orders_cleanup', xcoms={'orders_prepare': envelope.to_dict()}
    )
    assert cleanup_op.execute(ctx_clean) == {'cleaned_up': True, 'skipped': False}
    assert cleanup_op.execute(ctx_clean) == {'cleaned_up': True, 'skipped': False}

    # Upstream prepare pushed None -> skipped cleanly.
    ctx_none = _make_ctx(task_id='orders_cleanup', xcoms={'orders_prepare': None})
    assert cleanup_op.execute(ctx_none) == {'cleaned_up': False, 'skipped': True}

    # Refuses to drop non-staging production table.
    before_drops = list(state.drop_calls)
    with pytest.raises(ValueError, match='Refusing to drop non-staging table'):
        cleanup_staged_candidate(promo_backend, target, target=target)
    assert state.drop_calls == before_drops


# ---------------------------------------------------------------------------
# 9. Real Airflow 3 SQLite DAG E2E (AssetEvent, AssetDagRunQueue, OpenLineage)
# ---------------------------------------------------------------------------

_E2E_DAG_TEMPLATE = """
import contextlib
import json
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import DAG
import airsql.backends as backends_mod
from airsql.approvals import ApprovalPolicy, build_hitl_materialization_tasks
from airsql.decorators import sql
from airsql.modes import Replace
from airsql.table import Table

MARKER_DIR = Path(__MARKER_DIR__)
STATE_FILE = MARKER_DIR / 'state.json'
SECRET_KEY = b'e2e-hitl-hmac-secret-key'


def _load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text(encoding='utf-8'))
    return {'tables': {}, 'promotions': {}, 'drops': []}


def _save_state(state):
    STATE_FILE.write_text(json.dumps(state), encoding='utf-8')


class _StubHITLBackend:
    dialect = 'postgres'

    def session(self):
        return contextlib.nullcontext()

    def capture_target_snapshot(self, target):
        state = _load_state()
        tbl = state['tables'].get(target.table_name)
        if tbl is None:
            return {'exists': True, 'oid': 10, 'relkind': 'r'}
        return {'exists': True, 'oid': tbl['oid'], 'relkind': 'r'}

    def read_scalar(self, query):
        prefix = 'SELECT COUNT(*) FROM '
        if query.startswith(prefix):
            rel = query.removeprefix(prefix).strip()
            state = _load_state()
            tbl = state['tables'].get(rel)
            if tbl is not None:
                return tbl['rows']
            return 100
        return None

    def materialize_staged_candidate(self, sql_text, candidate, *, target, **kw):
        state = _load_state()
        state['tables'].setdefault(target.table_name, {'rows': 100, 'oid': 10})
        state['tables'][candidate.table_name] = {'rows': 40, 'oid': 999}
        _save_state(state)
        return 40, ['id'], ()

    def promote_staged_candidate(self, candidate, target, **kw):
        state = _load_state()
        key = target.table_name
        state['promotions'][key] = state['promotions'].get(key, 0) + 1
        cand_rows = state['tables'][candidate.table_name]['rows']
        state['tables'][key] = {'rows': cand_rows, 'oid': 10}
        _save_state(state)
        return cand_rows

    def drop_table(self, table):
        state = _load_state()
        state['drops'].append(table.table_name)
        state['tables'].pop(table.table_name, None)
        _save_state(state)


backends_mod.resolve_backend = lambda *a, **kw: _StubHITLBackend()


def _make_producer(dag_id, table_name, policy):
    dst = Table(conn_id='pg_hitl', table_name=table_name, db_type='postgres')
    with DAG(dag_id=dag_id, schedule=None, is_paused_upon_creation=False) as dag:
        build_hitl_materialization_tasks(
            task_id_prefix='job',
            sql='SELECT id FROM public.src',
            target=dst,
            mode=Replace(),
            policy=policy,
            secret_key=SECRET_KEY,
            dag=dag,
        )
    with DAG(
        dag_id=f'cons_{dag_id}',
        schedule=[dst.as_asset()],
        is_paused_upon_creation=False,
    ):
        @sql.append(
            output_table=Table(conn_id='pg_hitl', table_name=f'{table_name}_sink'),
            source_conn='pg_hitl',
        )
        def _consume():
            return 'SELECT 1'
        _consume()
    return dst


dst_approve = _make_producer(
    'hitl_approve',
    'public.dst_approve',
    ApprovalPolicy(max_row_drop_ratio=0.2, require_hmac=True, fail_on_reject=False),
)
dst_reject_skip = _make_producer(
    'hitl_reject_skip',
    'public.dst_reject_skip',
    ApprovalPolicy(max_row_drop_ratio=0.2, require_hmac=True, fail_on_reject=False),
)
dst_reject_fail = _make_producer(
    'hitl_reject_fail',
    'public.dst_reject_fail',
    ApprovalPolicy(max_row_drop_ratio=0.2, require_hmac=True, fail_on_reject=True),
)
dst_timeout_fail = _make_producer(
    'hitl_timeout_fail',
    'public.dst_timeout_fail',
    ApprovalPolicy(max_row_drop_ratio=0.2, require_hmac=True, timeout_action='fail'),
)
dst_timeout_reject = _make_producer(
    'hitl_timeout_reject',
    'public.dst_timeout_reject',
    ApprovalPolicy(
        max_row_drop_ratio=0.2,
        require_hmac=True,
        fail_on_reject=False,
        timeout_action='reject',
    ),
)
dst_stale = _make_producer(
    'hitl_stale',
    'public.dst_stale',
    ApprovalPolicy(max_row_drop_ratio=0.2, require_hmac=True, fail_on_reject=False),
)
"""

_E2E_RUNNER_SCRIPT = """
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

dags_dir = Path(sys.argv[1])
marker_dir = Path(sys.argv[2])

from airflow.utils.db import initdb
initdb()
from airflow.dag_processing.bundles.manager import DagBundlesManager
DagBundlesManager().sync_bundles_to_db()
from airflow.dag_processing.dagbag import DagBag, sync_bag_to_db
from airflow.models.asset import AssetDagRunQueue, AssetEvent, AssetModel
from airflow.providers.standard.operators import hitl
from airflow.utils.session import create_session

bag = DagBag(dag_folder=str(dags_dir))
assert not bag.import_errors, bag.import_errors
with create_session() as sess:
    sync_bag_to_db(bag, bundle_name='dags-folder', bundle_version=None, session=sess)
    sess.commit()

ol_facets = {}
import airsql.approvals as approvals_mod
from airsql.approvals import SQLStagedPromoteOperator

approvals_mod.build_openlineage_facets = (
    lambda *, inputs, outputs: {'outputs': [a.uri for a in outputs]}
)
orig_promote_execute = SQLStagedPromoteOperator.execute

def _wrapped_promote_execute(self, context):
    try:
        return orig_promote_execute(self, context)
    finally:
        ol_facets[context['dag'].dag_id] = self.get_openlineage_facets_on_complete()

SQLStagedPromoteOperator.execute = _wrapped_promote_execute

mode_map = {}

def _fake_approval_execute(self, context):
    dag_id = context['dag'].dag_id
    mode = mode_map[dag_id]
    now_dt = datetime.now(UTC)
    if mode == 'approve':
        event = {
            'chosen_options': ['Approve'],
            'params_input': {},
            'responded_at': now_dt,
            'responded_by_user': {'id': 'u1', 'name': 'alice'},
        }
    elif mode == 'reject':
        event = {
            'chosen_options': ['Reject'],
            'params_input': {},
            'responded_at': now_dt,
            'responded_by_user': {'id': 'u2', 'name': 'bob'},
        }
    elif mode == 'timeout_fail':
        event = {'error': 'timeout', 'error_type': 'timeout'}
    elif mode == 'approve_then_drift':
        state_file = marker_dir / 'state.json'
        st = json.loads(state_file.read_text(encoding='utf-8'))
        st['tables']['public.dst_stale']['oid'] = 99999
        state_file.write_text(json.dumps(st), encoding='utf-8')
        event = {
            'chosen_options': ['Approve'],
            'params_input': {},
            'responded_at': now_dt,
            'responded_by_user': {'id': 'u1', 'name': 'alice'},
        }
    else:
        raise AssertionError(mode)
    return self.execute_complete(context=context, event=event)

hitl.ApprovalOperator.execute = _fake_approval_execute

scenarios = [
    ('hitl_approve', 'approve'),
    ('hitl_reject_skip', 'reject'),
    ('hitl_reject_fail', 'reject'),
    ('hitl_timeout_fail', 'timeout_fail'),
    ('hitl_timeout_reject', 'reject'),
    ('hitl_stale', 'approve_then_drift'),
]
states = {}
for dag_id, mode in scenarios:
    mode_map[dag_id] = mode
    dr = bag.dags[dag_id].test()
    states[dag_id] = str(dr.state)

state_data = json.loads((marker_dir / 'state.json').read_text(encoding='utf-8'))
with create_session() as sess:
    ev_rows = (
        sess.query(AssetEvent, AssetModel.uri)
        .join(AssetModel, AssetEvent.asset_id == AssetModel.id)
        .all()
    )
    q_rows = sess.query(AssetDagRunQueue).all()
    events = [
        {'uri': uri, 'extra': e.extra, 'source_dag_id': e.source_dag_id}
        for e, uri in ev_rows
    ]
    queues = [q.target_dag_id for q in q_rows]

print('__HITL_E2E__:' + json.dumps({
    'states': states,
    'promotions': state_data['promotions'],
    'tables': state_data['tables'],
    'drops': state_data['drops'],
    'events': events,
    'queues': queues,
    'ol_facets': ol_facets,
}))
"""


class TestAirflow3HITLApprovalsE2E:
    """Real Airflow 3 SQLite DAG E2E tests for optional HITL approvals."""

    def test_hitl_lifecycle_asset_events_queues_and_openlineage(
        self, tmp_path: Path
    ) -> None:
        dags_dir = tmp_path / 'dags'
        dags_dir.mkdir()
        marker_dir = tmp_path / 'markers'
        marker_dir.mkdir()
        (dags_dir / 'hitl_e2e_dags.py').write_text(
            _E2E_DAG_TEMPLATE.replace('__MARKER_DIR__', repr(str(marker_dir))),
            encoding='utf-8',
        )
        runner_file = tmp_path / 'run_hitl_e2e.py'
        runner_file.write_text(_E2E_RUNNER_SCRIPT, encoding='utf-8')

        env = os.environ.copy()
        env.update({
            'AIRFLOW_HOME': str(tmp_path),
            'AIRFLOW__CORE__DAGS_FOLDER': str(dags_dir),
            'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': f'sqlite:///{tmp_path}/airflow.db',
            'AIRFLOW__CORE__LOAD_EXAMPLES': 'False',
            'AIRFLOW__CORE__UNIT_TEST_MODE': 'True',
        })
        proc = subprocess.run(  # noqa: S603
            [sys.executable, str(runner_file), str(dags_dir), str(marker_dir)],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert proc.returncode == 0, f'Subprocess failed:\n{proc.stderr}\n{proc.stdout}'
        payload_line = next(
            (
                line.removeprefix('__HITL_E2E__:')
                for line in proc.stdout.splitlines()
                if line.startswith('__HITL_E2E__:')
            ),
            None,
        )
        assert payload_line is not None, f'Missing JSON output:\n{proc.stdout}'
        data = json.loads(payload_line)

        assert data['states']['hitl_approve'] == 'success'
        assert data['states']['hitl_reject_fail'] == 'failed'
        assert data['states']['hitl_timeout_fail'] == 'failed'
        assert data['states']['hitl_stale'] == 'failed'

        promotions = data['promotions']
        assert promotions.get('public.dst_approve', 0) == 1
        assert promotions.get('public.dst_reject_skip', 0) == 0
        assert promotions.get('public.dst_reject_fail', 0) == 0
        assert promotions.get('public.dst_timeout_fail', 0) == 0
        assert promotions.get('public.dst_timeout_reject', 0) == 0
        assert promotions.get('public.dst_stale', 0) == 0

        # Every staging candidate table must be cleaned up.
        leftover_candidates = [
            name for name in data['tables'] if '_airsql_stg_' in name
        ]
        assert leftover_candidates == []

        # AssetEvent & AssetDagRunQueue emitted ONLY for approved promotion.
        events = data['events']
        assert len(events) == 1
        assert events[0]['uri'] == 'airsql://database/pg_hitl/public.dst_approve'
        assert events[0]['extra']['operation'] == 'staged_replace'
        assert events[0]['extra']['rows'] == 40
        assert data['queues'] == ['cons_hitl_approve']

        # OpenLineage completion facet emitted ONLY for approved promotion.
        assert data['ol_facets'].get('hitl_approve') == {
            'outputs': ['airsql://database/pg_hitl/public.dst_approve']
        }
        assert data['ol_facets'].get('hitl_stale') is None
        assert data['ol_facets'].get('hitl_reject_skip') is None
        assert data['ol_facets'].get('hitl_reject_fail') is None
        assert data['ol_facets'].get('hitl_timeout_fail') is None
        assert data['ol_facets'].get('hitl_timeout_reject') is None
