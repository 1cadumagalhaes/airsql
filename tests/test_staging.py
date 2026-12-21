"""Unit tests for staging candidate helpers and approval verification (#73)."""

from __future__ import annotations

import contextlib
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest

from airsql.approvals import build_staged_validation_config_for_approval
from airsql.modes import Replace
from airsql.planner.fingerprint import (
    ApprovalStatus,
    ExecutionPlanSpec,
    RunFreshnessIdentity,
    StaleApprovalError,
    create_approval_token,
    fingerprint_execution_plan,
)
from airsql.staging import (
    AttemptStagingIdentity,
    StagedValidationConfig,
    build_candidate_table,
    execute_staged_replace,
    is_staging_candidate_table,
    verify_staged_approval,
)
from airsql.table import Table


def _attempt(token: str = 'abcdef0123456789') -> AttemptStagingIdentity:  # noqa: S107
    return AttemptStagingIdentity(
        dag_id='etl_dag',
        run_id='run_1',
        task_id='load_orders',
        map_index=-1,
        try_number=1,
        nonce='0123456789abcdef',
        token=token,
    )


def _pg_context(
    *,
    dag_id: str = 'etl_dag',
    run_id: str = 'run_1',
    task_id: str = 'load_orders',
    map_index: int = -1,
) -> dict[str, Any]:
    return {
        'dag': type('D', (), {'dag_id': dag_id})(),
        'dag_run': type('R', (), {'run_id': run_id})(),
        'ti': type('T', (), {'task_id': task_id, 'map_index': map_index})(),
    }


def _sample_plan(sql: str = 'SELECT id FROM public.src') -> Any:
    return fingerprint_execution_plan(
        ExecutionPlanSpec(
            sql=sql,
            bindings={'target': 'public.orders'},
            write_mode=Replace(),
        )
    )


class _FakePGStagedBackend:
    dialect = 'postgres'

    def __init__(self) -> None:
        self.promotions = 0
        self.dropped: list[str] = []
        self.materialized: list[str] = []

    def capture_target_snapshot(self, target: Table) -> dict[str, Any]:
        return {'exists': True, 'oid': 101, 'relkind': 'r'}

    def materialize_staged_candidate(
        self,
        sql_text: str,
        candidate: Table,
        **kwargs: Any,
    ) -> tuple[int, list[str], tuple[str, ...]]:
        self.materialized.append(candidate.table_name)
        return 5, ['id'], ()

    def promote_staged_candidate(
        self,
        candidate: Table,
        target: Table,
        **kwargs: Any,
    ) -> int:
        self.promotions += 1
        return int(kwargs.get('staged_rows', 5))

    def drop_table(self, table: Table) -> None:
        self.dropped.append(table.table_name)

    def session(self) -> Any:
        return contextlib.nullcontext()


# ---------------------------------------------------------------------------
# 1. Persistent candidate building
# ---------------------------------------------------------------------------


def test_build_candidate_table_postgres_persistent_and_default() -> None:
    target = Table(conn_id='pg_conn', table_name='public.orders', db_type='postgres')
    att = _attempt()

    # persistent=True without staging_schema lands in target schema, not temp.
    cand_default_schema = build_candidate_table(
        target,
        att,
        dialect='postgres',
        strategy='in_place',
        persistent=True,
    )
    assert cand_default_schema.temporary is False
    assert cand_default_schema.temporary_mode != 'session'
    assert cand_default_schema.table_name == f'public._airsql_stg_orders_{att.token}'

    # persistent=True with staging_schema lands in that schema, not temp.
    cand_stg_schema = build_candidate_table(
        target,
        att,
        dialect='postgres',
        strategy='in_place',
        staging_schema='airsql_stg',
        persistent=True,
    )
    assert cand_stg_schema.temporary is False
    assert cand_stg_schema.table_name == f'airsql_stg._airsql_stg_orders_{att.token}'

    # persistent=False (default) keeps session-scoped temp table behavior.
    cand_ephemeral = build_candidate_table(
        target,
        att,
        dialect='postgres',
        strategy='in_place',
    )
    assert cand_ephemeral.temporary is True
    assert cand_ephemeral.temporary_mode == 'session'
    assert cand_ephemeral.table_name == f'_airsql_stg_orders_{att.token}'


def test_build_candidate_table_bigquery_persistent() -> None:
    target = Table(
        conn_id='bq_conn',
        table_name='proj.analytics.orders',
        project='proj',
        db_type='bigquery',
    )
    att = _attempt()

    cand_same_ds = build_candidate_table(
        target,
        att,
        dialect='bigquery',
        strategy='bigquery_atomic',
        persistent=True,
    )
    assert cand_same_ds.temporary is False
    assert cand_same_ds.table_name == f'proj.analytics._airsql_stg_orders_{att.token}'

    cand_stg_ds = build_candidate_table(
        target,
        att,
        dialect='bigquery',
        strategy='bigquery_atomic',
        staging_dataset='airsql_stg',
        persistent=True,
    )
    assert cand_stg_ds.temporary is False
    assert cand_stg_ds.table_name == f'proj.airsql_stg._airsql_stg_orders_{att.token}'


# ---------------------------------------------------------------------------
# 2. is_staging_candidate_table safety guard
# ---------------------------------------------------------------------------


def test_is_staging_candidate_table_postgres_and_bigquery() -> None:
    pg_target = Table(conn_id='pg_conn', table_name='public.orders', db_type='postgres')
    pg_cand_session = Table(
        conn_id='pg_conn',
        table_name='_airsql_stg_orders_abc',
        temporary=True,
        temporary_mode='session',
        db_type='postgres',
    )
    pg_cand_persist = Table(
        conn_id='pg_conn',
        table_name='airsql_stg._airsql_stg_orders_abc',
        temporary=False,
        db_type='postgres',
    )
    assert is_staging_candidate_table(pg_cand_session, pg_target) is True
    assert is_staging_candidate_table(pg_cand_persist, pg_target) is True
    assert is_staging_candidate_table(pg_target, pg_target) is False

    # Same _airsql_stg_* name as target on same conn & dialect -> rejected.
    pg_same_name_target = Table(
        conn_id='pg_conn',
        table_name='public._airsql_stg_orders_abc',
        db_type='postgres',
    )
    pg_same_name_cand = Table(
        conn_id='pg_conn',
        table_name='PUBLIC._airsql_stg_orders_abc',
        db_type='postgres',
    )
    assert is_staging_candidate_table(pg_same_name_cand, pg_same_name_target) is False

    # Different connection -> allowed.
    pg_other_conn = Table(
        conn_id='pg_other',
        table_name='public._airsql_stg_orders_abc',
        db_type='postgres',
    )
    assert is_staging_candidate_table(pg_other_conn, pg_same_name_target) is True

    bq_target = Table(
        conn_id='bq_conn',
        table_name='proj.ds.orders',
        project='proj',
        db_type='bigquery',
    )
    bq_cand = Table(
        conn_id='bq_conn',
        table_name='proj.ds._airsql_stg_orders_abc',
        project='proj',
        db_type='bigquery',
    )
    assert is_staging_candidate_table(bq_cand, bq_target) is True
    assert is_staging_candidate_table(bq_target, bq_target) is False

    bq_same_name_target = Table(
        conn_id='bq_conn',
        table_name='proj.ds._airsql_stg_orders_abc',
        project='proj',
        db_type='bigquery',
    )
    bq_unqual_cand = Table(
        conn_id='bq_conn',
        table_name='ds._airsql_stg_orders_abc',
        db_type='bigquery',
    )
    assert is_staging_candidate_table(bq_unqual_cand, bq_same_name_target) is False

    # Non-Table objects always rejected.
    for bad in ('public._airsql_stg_orders_abc', None, 123, object()):
        assert is_staging_candidate_table(cast('Any', bad)) is False


# ---------------------------------------------------------------------------
# 3. verify_staged_approval hardened checks
# ---------------------------------------------------------------------------


def test_verify_staged_approval_run_binding_freshness_expiry_and_hmac() -> None:
    plan = _sample_plan()
    secret = b'staging-hmac-key'
    issued = datetime(2026, 2, 1, 10, 0, tzinfo=UTC)
    now = issued + timedelta(minutes=5)
    expires = issued + timedelta(hours=1)
    freshness = {'public.src': '2026-02-01T09:59:00+00:00'}
    run = RunFreshnessIdentity(
        dag_id='etl_dag',
        run_id='run_1',
        task_id='promote_orders',
        map_index=0,
        source_freshness=freshness,
    )
    ctx = _pg_context(task_id='other_task', map_index=0)

    token = create_approval_token(
        plan,
        run_identity=run,
        issued_at=issued,
        expires_at=expires,
        secret_key=secret,
    )
    valid_cfg = StagedValidationConfig(
        plan_fingerprint=plan,
        approval_token=token,
        approval_secret_key=secret,
        approval_now=now,
        require_approval_run_binding=True,
    )
    verification = verify_staged_approval(
        valid_cfg,
        context=ctx,
        expected_task_id='promote_orders',
        source_freshness=freshness,
        require_expiry=True,
    )
    assert verification is not None
    assert verification.status is ApprovalStatus.VALID

    # Unbound token rejected when require_approval_run_binding=True.
    unbound_token = create_approval_token(
        plan,
        run_identity=None,
        issued_at=issued,
        expires_at=expires,
        secret_key=secret,
    )
    with pytest.raises(StaleApprovalError) as exc_info:
        verify_staged_approval(
            StagedValidationConfig(
                plan_fingerprint=plan,
                approval_token=unbound_token,
                approval_secret_key=secret,
                approval_now=now,
                require_approval_run_binding=True,
            ),
            context=ctx,
            expected_task_id='promote_orders',
            source_freshness=freshness,
            require_expiry=True,
        )
    assert exc_info.value.status is ApprovalStatus.RUN_MISMATCH
    assert exc_info.value.verification.reason == 'missing_token_run_identity'

    # Missing airflow context rejected when require_approval_run_binding=True.
    with pytest.raises(StaleApprovalError) as exc_info:
        verify_staged_approval(valid_cfg, context=None, source_freshness=freshness)
    assert exc_info.value.status is ApprovalStatus.RUN_MISMATCH

    # Drifted source freshness rejected.
    with pytest.raises(StaleApprovalError) as exc_info:
        verify_staged_approval(
            valid_cfg,
            context=ctx,
            expected_task_id='promote_orders',
            source_freshness={'public.src': '2026-02-01T11:00:00+00:00'},
            require_expiry=True,
        )
    assert exc_info.value.status is ApprovalStatus.FRESHNESS_MISMATCH

    # Wrong expected_task_id rejected.
    with pytest.raises(StaleApprovalError) as exc_info:
        verify_staged_approval(
            valid_cfg,
            context=ctx,
            expected_task_id='wrong_task',
            source_freshness=freshness,
            require_expiry=True,
        )
    assert exc_info.value.status is ApprovalStatus.RUN_MISMATCH

    # Missing expiry rejected when require_expiry=True.
    no_exp_token = create_approval_token(
        plan,
        run_identity=run,
        issued_at=issued,
        expires_at=None,
        secret_key=secret,
    )
    with pytest.raises(StaleApprovalError) as exc_info:
        verify_staged_approval(
            StagedValidationConfig(
                plan_fingerprint=plan,
                approval_token=no_exp_token,
                approval_secret_key=secret,
                approval_now=now,
                require_approval_run_binding=True,
            ),
            context=ctx,
            expected_task_id='promote_orders',
            source_freshness=freshness,
            require_expiry=True,
        )
    assert exc_info.value.status is ApprovalStatus.INVALID_TOKEN
    assert exc_info.value.verification.reason == 'missing_approval_expiry'

    # Wrong HMAC secret rejected.
    with pytest.raises(StaleApprovalError) as exc_info:
        verify_staged_approval(
            StagedValidationConfig(
                plan_fingerprint=plan,
                approval_token=token,
                approval_secret_key=b'wrong-secret',
                approval_now=now,
                require_approval_run_binding=True,
            ),
            context=ctx,
            expected_task_id='promote_orders',
            source_freshness=freshness,
            require_expiry=True,
        )
    assert exc_info.value.status is ApprovalStatus.INVALID_TOKEN


# ---------------------------------------------------------------------------
# 4. Integration with build_staged_validation_config_for_approval
# ---------------------------------------------------------------------------


def test_build_staged_validation_config_for_approval_with_execute_staged_replace() -> (
    None
):
    target = Table(conn_id='pg_conn', table_name='public.orders', db_type='postgres')
    plan = _sample_plan()
    secret = b'replace-hmac-key'
    issued = datetime(2026, 2, 1, 10, 0, tzinfo=UTC)
    now = issued + timedelta(minutes=2)
    ctx = _pg_context(map_index=-1)
    run = RunFreshnessIdentity.from_airflow_context(ctx)
    token = create_approval_token(
        plan,
        run_identity=run,
        issued_at=issued,
        expires_at=issued + timedelta(hours=1),
        secret_key=secret,
    )

    ok_backend = _FakePGStagedBackend()
    ok_cfg = build_staged_validation_config_for_approval(
        plan,
        approval_token=token,
        secret_key=secret,
        now=now,
        require_run_binding=True,
    )
    res = execute_staged_replace(
        src_backend=ok_backend,
        dst_backend=ok_backend,
        sql='SELECT id FROM public.src',
        target=target,
        mode=Replace(),
        config=ok_cfg,
        context=ctx,
    )
    assert res.promoted is True
    assert res.approval_verification is not None
    assert res.approval_verification.status is ApprovalStatus.VALID
    assert ok_backend.promotions == 1

    # Tampered / stale token fails closed with zero promotions.
    bad_backend = _FakePGStagedBackend()
    bad_cfg = build_staged_validation_config_for_approval(
        plan,
        approval_token={**token.to_dict(), 'token_id': '0' * 64},
        secret_key=secret,
        now=now,
        require_run_binding=True,
    )
    with pytest.raises(StaleApprovalError) as exc_info:
        execute_staged_replace(
            src_backend=bad_backend,
            dst_backend=bad_backend,
            sql='SELECT id FROM public.src',
            target=target,
            mode=Replace(),
            config=bad_cfg,
            context=ctx,
        )
    assert exc_info.value.status is ApprovalStatus.INVALID_TOKEN
    assert bad_backend.promotions == 0
