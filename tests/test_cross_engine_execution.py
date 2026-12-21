"""Offline unit tests for cross-engine execution (#62), federation (#63), and examples."""

from __future__ import annotations

import importlib.util
import math
import socket
import sqlite3
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk import Asset
from airflow.sdk.bases.hook import BaseHook

from airsql import modes
from airsql._lineage import build_openlineage_facets, is_transient_staging_uri
from airsql._recovery import (
    RecoveryPlanMismatchError,
    TaskExecutionIdentity,
    TaskStateCheckpointStore,
)
from airsql.analysis.types import SQLAnalysisError, SQLParseError, TableIdentifier
from airsql.backends.duckdb import DuckDBExecutionPolicy, LocalFileSource
from airsql.decorators import sql
from airsql.operators import SQLReplaceOperator, SQLToTableOperator
from airsql.planner.capabilities import (
    CapabilityState,
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    TransferRouteKind,
)
from airsql.planner.cross_engine import (
    CrossEnginePlanError,
    CrossEnginePlanRequest,
    RemoteCostEstimate,
    SourceCostEstimate,
    plan_cross_engine_sql,
)
from airsql.planner.cross_engine_exec import (
    ActiveStagingRegistry,
    StagedSourceSpec,
    _check_existing_checkpoint,
    _enforce_staged_runtime_limits,
    _save_checkpoint,
    build_attempt_staging_table,
    build_remote_extract_sql,
    enforce_cost_limits,
    execute_cross_engine_materialization,
    rewrite_execution_sql,
)
from airsql.planner.external_tables import (
    ExternalTableFormat,
    ExternalTableKind,
    ExternalTableSpec,
)
from airsql.planner.policies import BoundedLocalPolicy, MovementMode, PlannerPolicy
from airsql.planner.pushdown import SourceOptimizationPlan
from airsql.planner.trino_catalog import TrinoCatalogMapping
from airsql.table import Table

if TYPE_CHECKING:
    from airsql.analysis.types import AnalysisDialect, SchemaCatalogInput

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_DAG_PATH = REPO_ROOT / 'examples' / 'cross_db_join_revenue_dag.py'

PG_SRC = Table(conn_id='pg_src', table_name='public.customers', db_type='postgres')
PG_SRC_2 = Table(conn_id='pg_eu', table_name='public.orders', db_type='postgres')
PG_DST = Table(conn_id='pg_dst', table_name='analytics.joined', db_type='postgres')
BQ_SRC = Table(
    conn_id='bq_src',
    table_name='analytics.orders',
    project='proj-a',
    location='us-central1',
    db_type='bigquery',
)
BQ_SRC_2 = Table(
    conn_id='bq_eu',
    table_name='analytics.events',
    project='proj-b',
    location='eu',
    db_type='bigquery',
)
BQ_DST = Table(
    conn_id='bq_src',
    table_name='analytics.joined',
    project='proj-a',
    location='us-central1',
    db_type='bigquery',
)
BQ_OUT_B = Table(
    conn_id='bq_eu',
    table_name='analytics.joined_eu',
    project='proj-b',
    location='eu',
    db_type='bigquery',
)
UNUSED_PG = Table(conn_id='pg_unused', table_name='public.unused', db_type='postgres')

PG_SRC_CAPS = ConnectorCapabilities(
    conn_id='pg_src', engine=EngineKind.POSTGRES, region='us-central1'
)
PG_SRC_2_CAPS = ConnectorCapabilities(
    conn_id='pg_eu', engine=EngineKind.POSTGRES, region='us-central1'
)
PG_DST_CAPS = ConnectorCapabilities(
    conn_id='pg_dst', engine=EngineKind.POSTGRES, region='us-central1'
)
BQ_SRC_CAPS = ConnectorCapabilities(
    conn_id='bq_src', engine=EngineKind.BIGQUERY, region='us-central1'
)
BQ_SRC_2_CAPS = ConnectorCapabilities(
    conn_id='bq_eu', engine=EngineKind.BIGQUERY, region='eu'
)
UNUSED_PG_CAPS = ConnectorCapabilities(
    conn_id='pg_unused', engine=EngineKind.POSTGRES, region='us-central1'
)

BASE_SCHEMAS: SchemaCatalogInput = {
    'customers': {
        'id': 'bigint',
        'name': 'text',
        'country': 'text',
        'secret_note': 'text',
    },
    'orders': {
        'order_id': 'INT64',
        'customer_id': 'INT64',
        'status': 'STRING',
        'amount': 'NUMERIC',
        'internal_memo': 'STRING',
    },
}

JOIN_SQL = (
    'SELECT c.id, c.name, o.amount '
    'FROM customers c INNER JOIN orders o ON c.id = o.customer_id '
    "WHERE c.country = 'BR' AND o.status = 'paid'"
)

BOUNDED_ALLOW_POLICY = PlannerPolicy(
    movement=MovementMode.ALLOW,
    allow_cross_region=True,
    allow_federation=False,
    allow_staging=False,
    bounded_local=BoundedLocalPolicy(enabled=True, max_rows=100, max_bytes=1024 * 1024),
)

FED_MAPPING = FederationMapping(
    source_conn_id='pg_src',
    target_conn_id='bq_src',
    federation_conn_id='projects/proj-a/locations/us-central1/connections/pg-fed',
    mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
    region='us-central1',
    approved=True,
    read_only=True,
    source_type=FederationSourceType.CLOUD_SQL_POSTGRES,
)


@dataclass
class FakeBackend:
    dialect: str
    conn_id: str
    schema_calls: list[str] = field(default_factory=list)
    executed_sql: list[tuple[str, str, dict[str, Any]]] = field(default_factory=list)
    dropped_tables: list[str] = field(default_factory=list)
    cancelled_jobs: list[tuple[str, str | None, str | None]] = field(
        default_factory=list
    )
    schemas: dict[str, dict[str, str]] = field(default_factory=dict)
    publish_error: Exception | None = None
    publish_rows: int = 2
    raise_on_schema: bool = False

    def get_table_schema(self, table: Table) -> dict[str, str]:
        self.schema_calls.append(table.table_name)
        if self.raise_on_schema:
            raise RuntimeError('schema introspection must not be called')
        return dict(self.schemas.get(table.table_name, {'id': 'int'}))

    def execute_sql_to_table(
        self,
        query: str,
        destination: Table,
        mode: modes.WriteMode,
        **kwargs: Any,
    ) -> modes.OperationSummary:
        self.executed_sql.append((query, str(destination), dict(kwargs)))
        if self.publish_error is not None:
            raise self.publish_error
        _ = mode
        return modes.OperationSummary(
            'execute_sql_to_table',
            0,
            self.publish_rows,
            128,
            0.01,
            None,
            self.dialect,
            dry_run=False,
        )

    def drop_table(self, table: Table) -> None:
        self.dropped_tables.append(str(table))

    def cancel_job(
        self,
        job_id: str,
        *,
        project_id: str | None = None,
        location: str | None = None,
    ) -> None:
        self.cancelled_jobs.append((job_id, project_id, location))


class FakeStateStore:
    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.writes: list[tuple[str, str]] = []
        self.fail_on_phase: str | None = None

    def get(self, key: str) -> Any:
        return self.data.get(key)

    def set(self, key: str, value: Any, retention: Any = None) -> None:
        _ = retention
        phase = value.get('phase') if isinstance(value, dict) else None
        if self.fail_on_phase is not None and phase == self.fail_on_phase:
            raise RuntimeError(f'checkpoint write failed for phase={phase}')
        self.writes.append((key, str(phase)))
        self.data[key] = value

    def delete(self, key: str) -> None:
        self.data.pop(key, None)


def _task_ctx(
    *,
    store: FakeStateStore | None = None,
    dag_id: str = 'dag_xjoin',
    run_id: str = 'run_1',
    task_id: str = 'task_xjoin',
    try_number: int = 1,
) -> dict[str, Any]:
    ctx: dict[str, Any] = {
        'ti': SimpleNamespace(
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=-1,
            try_number=try_number,
        )
    }
    if store is not None:
        ctx['task_state_store'] = store
    return ctx


@pytest.fixture(autouse=True)
def _strict_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            f'offline test must not open connections or sockets: {args!r} {kwargs!r}'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)


def _install_cross_conn_stub(
    monkeypatch: pytest.MonkeyPatch,
    *,
    rows_loaded: int | None = 2,
    bytes_processed: int | None = 64,
    error: Exception | None = None,
) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def _fake_write(
        src_backend: Any,
        dst_backend: Any,
        extract_sql: str,
        staging_table: Table,
        mode: modes.WriteMode,
        *,
        options: Any = None,
        params: Any = None,
        log: Any = None,
    ) -> Any:
        calls.append({
            'src_conn': src_backend.conn_id,
            'dst_conn': dst_backend.conn_id,
            'sql': extract_sql,
            'table': staging_table,
            'mode': mode,
            'options': options,
            'params': params,
            'log': log,
        })
        if error is not None:
            raise error
        return SimpleNamespace(
            operation_type='cross_conn_write',
            rows_extracted=rows_loaded or 0,
            rows_loaded=rows_loaded,
            rows_skipped=0,
            duration_seconds=0.01,
            file_size_mb=None,
            format_used=dst_backend.dialect,
            dry_run=False,
            bytes_processed=bytes_processed,
        )

    def _fake_bq_to_pg_execute(self: Any, context: Any) -> str:
        _ = context
        calls.append({
            'src_conn': self.gcp_conn_id,
            'dst_conn': self.postgres_conn_id,
            'sql': self.sql,
            'table': self.destination_table,
            'mode': 'replace',
            'options': {'transfer_mode': self.transfer_mode},
            'params': None,
            'log': None,
        })
        if error is not None:
            raise error
        self.last_summary = SimpleNamespace(
            rows_loaded=rows_loaded,
            bytes_processed=bytes_processed,
        )
        return str(self.destination_table)

    monkeypatch.setattr(
        'airsql._cross_conn.execute_cross_connection_write', _fake_write
    )
    monkeypatch.setattr(
        'airsql.transfers.bigquery_postgres.BigQueryToPostgresOperator.execute',
        _fake_bq_to_pg_execute,
    )
    return calls


# ---------------------------------------------------------------------------
# 1. All 4 topologies
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    (
        'name',
        'sources',
        'destination',
        'exec_caps',
        'caps_map',
        'authored',
        'exec_d',
        'expected_staged',
    ),
    [
        (
            'pg_bq_to_bq',
            {'customers': PG_SRC, 'orders': BQ_SRC},
            BQ_DST,
            BQ_SRC_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            'postgres',
            'bigquery',
            ['customers'],
        ),
        (
            'bq_pg_to_pg',
            {'customers': PG_SRC, 'orders': BQ_SRC},
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            'postgres',
            'postgres',
            ['customers', 'orders'],
        ),
        (
            'pg_pg_cross_conn',
            {'customers': PG_SRC, 'orders': PG_SRC_2},
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'pg_eu': PG_SRC_2_CAPS, 'pg_dst': PG_DST_CAPS},
            'postgres',
            'postgres',
            ['customers', 'orders'],
        ),
        (
            'bq_bq_cross_conn',
            {'orders': BQ_SRC, 'events': BQ_SRC_2},
            BQ_OUT_B,
            BQ_SRC_2_CAPS,
            {'bq_src': BQ_SRC_CAPS, 'bq_eu': BQ_SRC_2_CAPS},
            'bigquery',
            'bigquery',
            ['orders'],
        ),
    ],
)
def test_all_four_topologies_execute_and_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    sources: dict[str, Table],
    destination: Table,
    exec_caps: ConnectorCapabilities,
    caps_map: dict[str, ConnectorCapabilities],
    authored: str,
    exec_d: str,
    expected_staged: list[str],
) -> None:
    calls = _install_cross_conn_stub(monkeypatch)
    backends = {
        cid: FakeBackend(dialect=caps.engine.value, conn_id=cid)
        for cid, caps in caps_map.items()
    }
    sql_text = (
        'SELECT o.order_id, e.event_id FROM orders o '
        'INNER JOIN events e ON o.order_id = e.order_id'
        if name == 'bq_bq_cross_conn'
        else JOIN_SQL
    )
    schemas: SchemaCatalogInput = (
        {
            'orders': {'order_id': 'INT64', 'extra_o': 'STRING'},
            'events': {'event_id': 'INT64', 'order_id': 'INT64', 'extra_e': 'STRING'},
        }
        if name == 'bq_bq_cross_conn'
        else BASE_SCHEMAS
    )

    result = execute_cross_engine_materialization(
        sql=sql_text,
        sources=sources,
        destination=destination,
        execution_engine=exec_caps,
        mode=modes.Replace(),
        authored_dialect=authored,
        execution_dialect=exec_d,
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=schemas,
        endpoint_capabilities=caps_map,
        backend_resolver=backends.__getitem__,
    )

    assert [s.binding_name for s in result.staged_sources] == expected_staged
    assert len(calls) == len(expected_staged)
    assert len(result.cleaned_staging_tables) == len(expected_staged)
    exec_backend = backends[exec_caps.conn_id]
    assert len(exec_backend.executed_sql) == 1
    assert len(exec_backend.dropped_tables) == len(expected_staged)
    for spec in result.staged_sources:
        assert '_airsql_xjoin_' in spec.staging_table.table_name
        assert spec.staging_table.table_name.split('.')[-1] in result.execution_sql


# ---------------------------------------------------------------------------
# 2. Minimal staging & 3-way join with FEDERATED_READ
# ---------------------------------------------------------------------------


def test_minimal_staging_skips_native_and_unused_sources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_cross_conn_stub(monkeypatch)
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src'),
        'pg_unused': FakeBackend(
            dialect='postgres', conn_id='pg_unused', raise_on_schema=True
        ),
    }

    result = execute_cross_engine_materialization(
        sql=JOIN_SQL,
        sources={
            'customers': PG_SRC,
            'orders': BQ_SRC,
            'unused_tbl': UNUSED_PG,
        },
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        authored_dialect='postgres',
        execution_dialect='bigquery',
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={
            'pg_src': PG_SRC_CAPS,
            'bq_src': BQ_SRC_CAPS,
            'pg_unused': UNUSED_PG_CAPS,
        },
        backend_resolver=backends.__getitem__,
    )

    assert [s.binding_name for s in result.staged_sources] == ['customers']
    assert result.native_sources == ('orders',)
    assert 'unused_tbl' in result.plan.dependencies.unused_sources
    assert len(calls) == 1
    assert all(call['src_conn'] != 'pg_unused' for call in calls)


def test_three_way_join_keeps_federated_external_query_intact_and_unstaged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_cross_conn_stub(monkeypatch)
    pg_extra = Table(conn_id='pg_eu', table_name='public.regions', db_type='postgres')
    pg_extra_caps = ConnectorCapabilities(
        conn_id='pg_eu', engine=EngineKind.POSTGRES, region='us-central1'
    )
    sql_3way = (
        'SELECT c.id, o.amount, r.region_name '
        'FROM customers c '
        'INNER JOIN orders o ON c.id = o.customer_id '
        'INNER JOIN regions r ON c.country = r.code'
    )
    schemas_3way: SchemaCatalogInput = {
        **cast('dict[str, Any]', BASE_SCHEMAS),
        'regions': {'code': 'text', 'region_name': 'text', 'unused_col': 'text'},
    }
    policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_federation=True,
        allow_staging=False,
        bounded_local=BoundedLocalPolicy(enabled=True, max_rows=50, max_bytes=102400),
    )
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'pg_eu': FakeBackend(dialect='postgres', conn_id='pg_eu'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src'),
    }

    result = execute_cross_engine_materialization(
        sql=sql_3way,
        sources={'customers': PG_SRC, 'orders': BQ_SRC, 'regions': pg_extra},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        authored_dialect='bigquery',
        execution_dialect='bigquery',
        planner_policy=policy,
        source_schemas=schemas_3way,
        endpoint_capabilities={
            'pg_src': PG_SRC_CAPS,
            'pg_eu': pg_extra_caps,
            'bq_src': BQ_SRC_CAPS,
        },
        federation_mappings=(FED_MAPPING,),
        backend_resolver=backends.__getitem__,
    )

    assert result.native_sources == ('orders',)
    assert result.federated_sources == ('customers',)
    assert [s.binding_name for s in result.staged_sources] == ['regions']
    assert len(calls) == 1
    assert 'EXTERNAL_QUERY(' in result.execution_sql
    assert '_airsql_xjoin_regions_' in result.execution_sql
    assert '_airsql_xjoin_customers_' not in result.execution_sql


# ---------------------------------------------------------------------------
# 3. Policy / region / cost / row / byte / batch_size / dry_run enforcement
# ---------------------------------------------------------------------------


def test_movement_deny_skips_introspection_and_staging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_cross_conn_stub(monkeypatch)
    backends = {
        'pg_src': FakeBackend(
            dialect='postgres', conn_id='pg_src', raise_on_schema=True
        ),
        'bq_src': FakeBackend(
            dialect='bigquery', conn_id='bq_src', raise_on_schema=True
        ),
    }

    with pytest.raises(CrossEnginePlanError):
        execute_cross_engine_materialization(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            planner_policy=PlannerPolicy(movement=MovementMode.DENY),
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            backend_resolver=backends.__getitem__,
        )

    assert calls == []
    assert backends['pg_src'].schema_calls == []
    assert backends['bq_src'].schema_calls == []


def test_region_mismatch_rejected_when_cross_region_disallowed() -> None:
    policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_cross_region=False,
        allow_federation=False,
        allow_staging=False,
        bounded_local=BoundedLocalPolicy(enabled=True, max_rows=50),
    )
    pg_eu = ConnectorCapabilities(
        conn_id='pg_src', engine=EngineKind.POSTGRES, region='eu-west1'
    )
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            planner_policy=policy,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': pg_eu, 'bq_src': BQ_SRC_CAPS},
        )
    )
    assert not plan.is_allowed
    assert 'region' in plan.explain().lower()


@pytest.mark.parametrize(
    ('kwargs', 'exc_type'),
    [
        ({'max_staged_rows': 0}, ValueError),
        ({'max_staged_rows': -1}, ValueError),
        ({'max_staged_rows': True}, ValueError),
        ({'max_staged_bytes': 0}, ValueError),
        ({'max_staged_bytes': -10}, ValueError),
        ({'max_estimated_cost_usd': 0.0}, ValueError),
        ({'max_estimated_cost_usd': -1.5}, ValueError),
        ({'max_estimated_cost_usd': math.nan}, ValueError),
        ({'max_estimated_cost_usd': math.inf}, ValueError),
        ({'max_estimated_cost_usd': True}, TypeError),
    ],
)
def test_invalid_planner_policy_values_raise(
    kwargs: dict[str, Any], exc_type: type[Exception]
) -> None:
    with pytest.raises(exc_type):
        PlannerPolicy(**kwargs)


@pytest.mark.parametrize(
    ('limit_kwargs', 'estimate_kwargs', 'expected_code'),
    [
        (
            {'max_staged_rows': 10},
            {'total_estimated_rows': 11},
            'staging_row_limit_exceeded',
        ),
        (
            {'max_staged_bytes': 100},
            {'total_estimated_bytes': 101},
            'staging_byte_limit_exceeded',
        ),
        (
            {'max_estimated_cost_usd': 1.0},
            {'total_estimated_cost_usd': 1.25},
            'cost_limit_exceeded',
        ),
    ],
)
def test_enforce_cost_limits_static_rejections(
    limit_kwargs: dict[str, Any],
    estimate_kwargs: dict[str, Any],
    expected_code: str,
) -> None:
    policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_federation=False,
        allow_staging=False,
        bounded_local=BoundedLocalPolicy(enabled=True, max_rows=100),
        **limit_kwargs,
    )
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            planner_policy=policy,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        )
    ).require_allowed()
    estimate = RemoteCostEstimate(
        plan_digest=plan.fingerprint.digest,
        provider='unit_test',
        sources=(
            SourceCostEstimate(
                binding_name='customers',
                conn_id='pg_src',
                estimated_rows=estimate_kwargs.get('total_estimated_rows'),
                estimated_bytes_scanned=estimate_kwargs.get('total_estimated_bytes'),
                estimated_cost_usd=estimate_kwargs.get('total_estimated_cost_usd'),
            ),
        ),
        total_estimated_rows=estimate_kwargs.get('total_estimated_rows'),
        total_estimated_bytes=estimate_kwargs.get('total_estimated_bytes'),
        total_estimated_cost_usd=estimate_kwargs.get('total_estimated_cost_usd'),
    )
    with pytest.raises(CrossEnginePlanError, match=expected_code):
        enforce_cost_limits(plan, estimate, policy)


def test_enforce_cost_limits_rejects_mismatched_digest() -> None:
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            planner_policy=BOUNDED_ALLOW_POLICY,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        )
    ).require_allowed()
    estimate = RemoteCostEstimate(plan_digest='deadbeef' * 8, provider='unit_test')
    with pytest.raises(ValueError, match='plan_digest'):
        enforce_cost_limits(plan, estimate, BOUNDED_ALLOW_POLICY)


@pytest.mark.parametrize(
    ('row_limit', 'rows_staged', 'bytes_staged', 'max_bytes', 'should_fail', 'match'),
    [
        (0, 0, 0, None, False, ''),
        (0, 1, 10, None, True, 'staging_row_limit_exceeded'),
        (5, 6, 10, None, True, 'staging_row_limit_exceeded'),
        (5, 5, 101, 100, True, 'staging_byte_limit_exceeded'),
        (5, None, 10, None, True, 'Could not verify staged row count'),
        (5, 2, None, 100, True, 'Could not verify staged byte count'),
    ],
)
def test_runtime_row_and_byte_limits_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
    row_limit: int,
    rows_staged: int | None,
    bytes_staged: int | None,
    max_bytes: int | None,
    should_fail: bool,
    match: str,
) -> None:
    calls = _install_cross_conn_stub(
        monkeypatch, rows_loaded=rows_staged, bytes_processed=bytes_staged
    )
    policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_federation=False,
        allow_staging=False,
        max_staged_rows=row_limit if row_limit > 0 else None,
        max_staged_bytes=max_bytes,
        bounded_local=BoundedLocalPolicy(
            enabled=True, max_rows=max(row_limit, 1), max_bytes=max_bytes
        ),
    )
    if row_limit == 0:
        # Exercise build_remote_extract_sql directly for LIMIT 1 wrapping.
        binding = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql=JOIN_SQL,
                sources={'customers': PG_SRC, 'orders': BQ_SRC},
                destination=BQ_DST,
                execution_engine=BQ_SRC_CAPS,
                planner_policy=BOUNDED_ALLOW_POLICY,
                schemas=BASE_SCHEMAS,
                endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            )
        ).source_bindings[0]
        extract_sql, *_ = build_remote_extract_sql(
            binding, PG_SRC, (), source_dialect='postgres', row_limit=0
        )
        assert extract_sql.endswith('LIMIT 1')
        # Also verify runtime enforcement with rows_staged=0 vs 1.
        dummy_plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql=JOIN_SQL,
                sources={'customers': PG_SRC, 'orders': BQ_SRC},
                destination=BQ_DST,
                execution_engine=BQ_SRC_CAPS,
                planner_policy=BOUNDED_ALLOW_POLICY,
                schemas=BASE_SCHEMAS,
                endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            )
        )
        if should_fail:
            with pytest.raises(CrossEnginePlanError, match=match):
                _enforce_staged_runtime_limits(
                    binding=binding,
                    policy=policy,
                    plan=dummy_plan,
                    rows_staged=rows_staged,
                    bytes_staged=bytes_staged,
                    row_limit=0,
                )
        else:
            _enforce_staged_runtime_limits(
                binding=binding,
                policy=policy,
                plan=dummy_plan,
                rows_staged=rows_staged,
                bytes_staged=bytes_staged,
                row_limit=0,
            )
        return

    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src'),
    }
    if should_fail:
        with pytest.raises(CrossEnginePlanError, match=match):
            execute_cross_engine_materialization(
                sql=JOIN_SQL,
                sources={'customers': PG_SRC, 'orders': BQ_SRC},
                destination=BQ_DST,
                execution_engine=BQ_SRC_CAPS,
                mode=modes.Replace(),
                planner_policy=policy,
                source_schemas=BASE_SCHEMAS,
                endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
                backend_resolver=backends.__getitem__,
            )
        assert backends['bq_src'].executed_sql == []
        assert len(backends['bq_src'].dropped_tables) == 1
    assert calls[0]['sql'].endswith(f'LIMIT {row_limit + 1}')


@pytest.mark.parametrize('bad_batch_size', [0, -5, True, False])
def test_invalid_batch_size_rejected(bad_batch_size: Any) -> None:
    with pytest.raises(ValueError, match='batch_size'):
        execute_cross_engine_materialization(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            batch_size=bad_batch_size,
        )


def test_dry_run_skips_staging_introspection_and_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_cross_conn_stub(monkeypatch)
    backends = {
        'pg_src': FakeBackend(
            dialect='postgres', conn_id='pg_src', raise_on_schema=True
        ),
        'bq_src': FakeBackend(
            dialect='bigquery', conn_id='bq_src', raise_on_schema=True
        ),
    }

    dry_policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_cross_region=True,
        allow_federation=False,
        allow_staging=False,
        allow_movement_on_dry_run=True,
        bounded_local=BoundedLocalPolicy(
            enabled=True, max_rows=100, max_bytes=1024 * 1024
        ),
    )
    result = execute_cross_engine_materialization(
        sql=JOIN_SQL,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        planner_policy=dry_policy,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        dry_run=True,
        backend_resolver=backends.__getitem__,
    )

    assert result.summary.dry_run is True
    assert result.staged_sources == ()
    assert calls == []
    assert backends['pg_src'].schema_calls == []
    assert backends['bq_src'].executed_sql == []


# ---------------------------------------------------------------------------
# 4. #84 pruning & pushdown + #83 SQL rewriting
# ---------------------------------------------------------------------------


def test_literal_predicate_pushed_at_extract_and_pruned() -> None:
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            authored_dialect='postgres',
            execution_dialect='bigquery',
            planner_policy=BOUNDED_ALLOW_POLICY,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        )
    ).require_allowed()
    binding = next(b for b in plan.source_bindings if b.binding_name == 'customers')
    opts = plan.optimization.sources if plan.optimization is not None else ()
    extract_sql, cols, preds, pushed_at_extract = build_remote_extract_sql(
        binding, PG_SRC, opts, source_dialect='postgres'
    )
    assert pushed_at_extract is True
    assert 'secret_note' not in cols
    assert 'secret_note' not in extract_sql
    assert preds
    assert 'WHERE' in extract_sql


@pytest.mark.parametrize(
    ('param_pred', 'dialect'),
    [
        ('id = %(uid)s', 'postgres'),
        ('id = :uid', 'postgres'),
        ('id = $1', 'postgres'),
        ('id = @uid', 'bigquery'),
    ],
)
def test_parameterized_predicates_not_pushed_at_extract(
    param_pred: str, dialect: AnalysisDialect
) -> None:
    src = PG_SRC if dialect == 'postgres' else BQ_SRC
    table_id = TableIdentifier.from_table(src, dialect=dialect)
    opt = SourceOptimizationPlan(
        source=table_id,
        alias='c',
        binding_name='customers',
        dialect=dialect,
        available_columns=('id', 'name', 'secret_note'),
        projected_columns=('id', 'name'),
        required_columns=('id', 'name'),
        projection_pruned=True,
        projection_reason='pruned',
        pushed_predicates=(param_pred,),
    )
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql='SELECT c.id, c.name FROM customers c',
            sources={'customers': src},
            execution_engine=src.conn_id,
            authored_dialect=dialect,
            execution_dialect=dialect,
            schemas={'customers': {'id': 'int', 'name': 'text', 'secret_note': 'text'}},
            endpoint_capabilities={
                src.conn_id: PG_SRC_CAPS if dialect == 'postgres' else BQ_SRC_CAPS
            },
        )
    )
    binding = plan.source_bindings[0]
    extract_sql, cols, preds, pushed_at_extract = build_remote_extract_sql(
        binding, src, (opt,), source_dialect=dialect
    )
    assert pushed_at_extract is False
    assert preds == ()
    assert 'WHERE' not in extract_sql
    assert cols == ('id', 'name')


def test_parameterized_predicates_forwarded_to_destination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_cross_conn_stub(monkeypatch)
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src'),
    }
    param_sql = (
        'SELECT c.id, c.name, o.amount '
        'FROM customers c INNER JOIN orders o ON c.id = o.customer_id '
        'WHERE c.id = @uid'
    )
    result = execute_cross_engine_materialization(
        sql=param_sql,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        authored_dialect='bigquery',
        execution_dialect='bigquery',
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        params={'uid': 42},
        backend_resolver=backends.__getitem__,
    )
    assert result.staged_sources[0].pushed_at_extract is False
    assert '@uid' not in result.staged_sources[0].extract_sql
    _, _, kwargs = backends['bq_src'].executed_sql[0]
    assert kwargs['params'] == {'uid': 42}


def test_self_join_differing_predicates_falls_back_safely() -> None:
    table_id = TableIdentifier.from_table(PG_SRC, dialect='postgres')
    opt_a = SourceOptimizationPlan(
        source=table_id,
        alias='c1',
        binding_name='customers',
        dialect='postgres',
        available_columns=('id', 'name', 'country', 'secret_note'),
        projected_columns=('id', 'name'),
        required_columns=('id', 'name', 'country'),
        projection_pruned=True,
        projection_reason='pruned',
        pushed_predicates=("country = 'BR'",),
    )
    opt_b = SourceOptimizationPlan(
        source=table_id,
        alias='c2',
        binding_name='customers',
        dialect='postgres',
        available_columns=('id', 'name', 'country', 'secret_note'),
        projected_columns=('id',),
        required_columns=('id', 'country'),
        projection_pruned=True,
        projection_reason='pruned',
        pushed_predicates=("country = 'US'",),
    )
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql='SELECT c1.id FROM customers c1 JOIN customers c2 ON c1.id = c2.id',
            sources={'customers': PG_SRC},
            execution_engine=PG_SRC_CAPS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS},
        )
    )
    extract_sql, cols, preds, pushed_at_extract = build_remote_extract_sql(
        plan.source_bindings[0], PG_SRC, (opt_a, opt_b), source_dialect='postgres'
    )
    assert pushed_at_extract is False
    assert preds == ()
    assert 'WHERE' not in extract_sql
    assert cols == ('id', 'name', 'country')


def test_derived_wrapper_collapsed_vs_preserved_and_cte_rewrite() -> None:
    stage_table = Table(
        conn_id='bq_src',
        table_name='analytics._airsql_xjoin_customers_abc123_1234',
        project='proj-a',
        temporary=True,
        db_type='bigquery',
    )
    spec = StagedSourceSpec(
        binding_name='customers',
        source_table=PG_SRC,
        staging_table=stage_table,
        source_dialect='postgres',
        execution_dialect='bigquery',
        extract_sql="SELECT id, name FROM public.customers WHERE country = 'BR'",
        projected_columns=('id', 'name'),
        pushed_predicates=("country = 'BR'",),
        pushed_at_extract=True,
        selected_route=TransferRouteKind.BOUNDED_LOCAL_FALLBACK,
    )
    # Matching wrapper inside a CTE collapses cleanly and normalizes qualifiers.
    sql_collapse = (
        'WITH cte AS ('
        '  SELECT c.id, c.name FROM ('
        "    SELECT id, name FROM public.customers WHERE country = 'BR'"
        '  ) AS c'
        ') SELECT cte.id, o.amount FROM cte JOIN orders o ON cte.id = o.customer_id'
    )
    plan_collapse = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=sql_collapse,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            authored_dialect='bigquery',
            execution_dialect='bigquery',
            planner_policy=BOUNDED_ALLOW_POLICY,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        )
    )
    rewritten = rewrite_execution_sql(
        plan_collapse,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        staged_specs=(spec,),
        execution_dialect='bigquery',
    )
    assert '_airsql_xjoin_customers_abc123_1234' in rewritten
    assert "WHERE country = 'BR'" not in rewritten

    # Wrapper with a barrier (LIMIT) is preserved, only table ref is rewritten.
    sql_barrier = (
        'SELECT c.id, o.amount FROM ('
        '  SELECT id FROM public.customers LIMIT 5'
        ') AS c JOIN orders o ON c.id = o.customer_id'
    )
    plan_barrier = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=sql_barrier,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            authored_dialect='bigquery',
            execution_dialect='bigquery',
            planner_policy=BOUNDED_ALLOW_POLICY,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        )
    )
    rewritten_barrier = rewrite_execution_sql(
        plan_barrier,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        staged_specs=(spec,),
        execution_dialect='bigquery',
    )
    assert '_airsql_xjoin_customers_abc123_1234' in rewritten_barrier
    assert 'LIMIT 5' in rewritten_barrier


def test_no_raw_sqlglot_exception_or_expression_leak() -> None:
    with pytest.raises(SQLAnalysisError) as exc_info:
        plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT FROM WHERE (((',
                sources={'customers': PG_SRC},
                execution_engine=PG_SRC_CAPS,
            )
        )
    assert isinstance(exc_info.value, SQLParseError)
    assert 'sqlglot' not in type(exc_info.value).__module__

    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            planner_policy=BOUNDED_ALLOW_POLICY,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        )
    )
    for value in plan.to_dict().values():
        assert 'sqlglot' not in type(value).__module__


# ---------------------------------------------------------------------------
# 5. Attempt-scoped staging, idempotent registry & on_kill
# ---------------------------------------------------------------------------


def test_build_attempt_staging_table_naming_pg_and_bq() -> None:
    ident = TaskExecutionIdentity(
        dag_id='dag1', run_id='run1', task_id='t1', map_index=-1, try_number=2
    )
    pg_stage = build_attempt_staging_table(
        'My Customers!',
        execution_conn_id='pg_dst',
        execution_engine=EngineKind.POSTGRES,
        destination=PG_DST,
        sources=(PG_SRC,),
        identity=ident,
        plan_digest='abcdef0123456789',
        nonce='DeadBeef',
    )
    assert pg_stage.temporary is True
    assert pg_stage.table_name.startswith('analytics._airsql_xjoin_my_customers_')
    assert pg_stage.table_name.endswith('_deadbeef')

    bq_stage = build_attempt_staging_table(
        'customers',
        execution_conn_id='bq_src',
        execution_engine=EngineKind.BIGQUERY,
        destination=BQ_DST,
        sources=(BQ_SRC,),
        identity=ident,
        plan_digest='abcdef0123456789',
        nonce='1234abcd',
    )
    assert bq_stage.temporary is True
    assert bq_stage.project == 'proj-a'
    assert bq_stage.location == 'us-central1'
    assert bq_stage.table_name.startswith('analytics._airsql_xjoin_customers_')
    assert bq_stage.table_name.endswith('_1234abcd')


def test_cleanup_on_failure_and_idempotent_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_cross_conn_stub(monkeypatch)
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(
            dialect='bigquery',
            conn_id='bq_src',
            publish_error=RuntimeError('boom publish'),
        ),
    }
    registry = ActiveStagingRegistry()
    with pytest.raises(RuntimeError, match='boom publish'):
        execute_cross_engine_materialization(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            mode=modes.Replace(),
            planner_policy=BOUNDED_ALLOW_POLICY,
            source_schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            staging_registry=registry,
            backend_resolver=backends.__getitem__,
        )

    assert len(backends['bq_src'].dropped_tables) == 1
    assert registry.cleanup_all() == ()
    assert len(backends['bq_src'].dropped_tables) == 1


def test_operator_on_kill_cleans_staging_redacts_secrets_and_cancels_bq_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    op = SQLReplaceOperator(
        task_id='xjoin_kill',
        sql=JOIN_SQL,
        output_table=BQ_DST,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        execution_engine=BQ_SRC_CAPS,
    )
    dropped: list[str] = []
    secret_backend = SimpleNamespace(
        drop_table=lambda _t: (_ for _ in ()).throw(
            RuntimeError('failed with dsn=postgresql://user:supersecret@db/prod')
        )
    )
    ok_backend = SimpleNamespace(drop_table=lambda t: dropped.append(str(t)))
    registry = ActiveStagingRegistry()
    registry.register_table(secret_backend, PG_SRC)
    registry.register_table(ok_backend, BQ_SRC)
    op._active_staging_registry = registry
    op._active_bq_job = ('job-123', 'proj-a', 'us-central1')

    warnings: list[str] = []
    fake_log = SimpleNamespace(
        warning=lambda msg, *args: warnings.append(msg % args if args else msg),
        info=lambda *_a, **_kw: None,
    )
    monkeypatch.setattr(SQLReplaceOperator, 'log', property(lambda _self: fake_log))
    bq_bk = FakeBackend(dialect='bigquery', conn_id='bq_src')
    monkeypatch.setattr('airsql.operators.resolve_backend', lambda *_a, **_kw: bq_bk)

    op.on_kill()

    assert dropped == [str(BQ_SRC)]
    assert bq_bk.cancelled_jobs == [('job-123', 'proj-a', 'us-central1')]
    assert any('supersecret' not in w and '[REDACTED]' in w for w in warnings)
    # Idempotent second kill does not double-drop.
    op.on_kill()
    assert dropped == [str(BQ_SRC)]


# ---------------------------------------------------------------------------
# 6. #56/#86 checkpoint recovery
# ---------------------------------------------------------------------------


def test_checkpoint_completed_skips_republish(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _install_cross_conn_stub(monkeypatch)
    store = FakeStateStore()
    ctx = _task_ctx(store=store)
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src', publish_rows=7),
    }

    first = execute_cross_engine_materialization(
        sql=JOIN_SQL,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        context=ctx,
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        backend_resolver=backends.__getitem__,
    )
    assert first.recovered_from_checkpoint is False
    assert first.summary.rows_loaded == 7

    second = execute_cross_engine_materialization(
        sql=JOIN_SQL,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        context=_task_ctx(store=store, try_number=2),
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        backend_resolver=backends.__getitem__,
    )
    assert second.recovered_from_checkpoint is True
    assert second.summary.rows_loaded == 7
    assert len(calls) == 1
    assert len(backends['bq_src'].executed_sql) == 1


def test_checkpoint_fingerprint_mismatch_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_cross_conn_stub(monkeypatch)
    store = FakeStateStore()
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src'),
    }

    execute_cross_engine_materialization(
        sql=JOIN_SQL,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        context=_task_ctx(store=store),
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        backend_resolver=backends.__getitem__,
    )

    with pytest.raises(RecoveryPlanMismatchError):
        execute_cross_engine_materialization(
            sql=JOIN_SQL.replace("'BR'", "'US'"),
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            mode=modes.Replace(),
            context=_task_ctx(store=store, try_number=2),
            planner_policy=BOUNDED_ALLOW_POLICY,
            source_schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            backend_resolver=backends.__getitem__,
        )


def test_checkpoint_pre_publish_failure_increments_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_cross_conn_stub(monkeypatch, error=RuntimeError('extract boom'))
    store = FakeStateStore()
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src'),
    }
    with pytest.raises(RuntimeError, match='extract boom'):
        execute_cross_engine_materialization(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            mode=modes.Replace(),
            context=_task_ctx(store=store),
            planner_policy=BOUNDED_ALLOW_POLICY,
            source_schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            backend_resolver=backends.__getitem__,
        )
    ckpt = TaskStateCheckpointStore(_task_ctx(store=store)).load('cross_engine_publish')
    assert ckpt is not None
    assert ckpt.phase == 'failed'
    assert ckpt.generation == 0

    _install_cross_conn_stub(monkeypatch)
    execute_cross_engine_materialization(
        sql=JOIN_SQL,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        context=_task_ctx(store=store, try_number=2),
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        backend_resolver=backends.__getitem__,
    )
    ckpt2 = TaskStateCheckpointStore(_task_ctx(store=store)).load(
        'cross_engine_publish'
    )
    assert ckpt2 is not None
    assert ckpt2.phase == 'completed'
    assert ckpt2.generation == 1


@pytest.mark.parametrize('scenario', ['completion_save_error', 'ambiguous_publish'])
def test_checkpoint_preserves_submitted_on_post_submit_error(
    monkeypatch: pytest.MonkeyPatch, scenario: str
) -> None:
    _install_cross_conn_stub(monkeypatch)
    store = FakeStateStore()
    if scenario == 'completion_save_error':
        store.fail_on_phase = 'completed'
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(
            dialect='bigquery',
            conn_id='bq_src',
            publish_error=(
                RuntimeError('network timeout after submit')
                if scenario == 'ambiguous_publish'
                else None
            ),
        ),
    }

    with pytest.raises(RuntimeError):
        execute_cross_engine_materialization(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            mode=modes.Append(),
            context=_task_ctx(store=store),
            planner_policy=BOUNDED_ALLOW_POLICY,
            source_schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            backend_resolver=backends.__getitem__,
        )

    ckpt = TaskStateCheckpointStore(_task_ctx(store=store)).load('cross_engine_publish')
    assert ckpt is not None
    assert ckpt.phase == 'submitted'


@pytest.mark.parametrize(
    ('mode', 'destination', 'exec_caps', 'caps_map', 'durable_flag', 'should_allow'),
    [
        (
            modes.Append(),
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            True,
            False,
        ),
        (
            None,
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            True,
            False,
        ),
        (
            modes.FailIfExists(),
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            True,
            False,
        ),
        (
            modes.Replace(),
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            True,
            True,
        ),
        (
            modes.Merge(conflict_columns=('id',)),
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            True,
            True,
        ),
        (
            modes.DeleteInsert(where="status = 'paid'"),
            PG_DST,
            PG_DST_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            True,
            True,
        ),
        (
            modes.Append(),
            BQ_DST,
            BQ_SRC_CAPS,
            {'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
            True,
            True,
        ),
    ],
)
def test_checkpoint_submitted_retry_idempotency_rules(
    monkeypatch: pytest.MonkeyPatch,
    mode: modes.WriteMode | None,
    destination: Table,
    exec_caps: ConnectorCapabilities,
    caps_map: dict[str, ConnectorCapabilities],
    durable_flag: bool,
    should_allow: bool,
) -> None:
    _install_cross_conn_stub(monkeypatch)
    store = FakeStateStore()
    backends = {
        cid: FakeBackend(
            dialect=caps.engine.value,
            conn_id=cid,
            publish_error=RuntimeError('ambiguous timeout'),
        )
        for cid, caps in caps_map.items()
    }
    with pytest.raises(RuntimeError, match='ambiguous timeout'):
        execute_cross_engine_materialization(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=destination,
            execution_engine=exec_caps,
            mode=mode,
            context=_task_ctx(store=store),
            planner_policy=BOUNDED_ALLOW_POLICY,
            source_schemas=BASE_SCHEMAS,
            endpoint_capabilities=caps_map,
            durable=durable_flag,
            backend_resolver=backends.__getitem__,
        )

    for bk in backends.values():
        bk.publish_error = None

    if should_allow:
        res = execute_cross_engine_materialization(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=destination,
            execution_engine=exec_caps,
            mode=mode,
            context=_task_ctx(store=store, try_number=2),
            planner_policy=BOUNDED_ALLOW_POLICY,
            source_schemas=BASE_SCHEMAS,
            endpoint_capabilities=caps_map,
            durable=durable_flag,
            backend_resolver=backends.__getitem__,
        )
        assert res.recovered_from_checkpoint is False
    else:
        with pytest.raises(CrossEnginePlanError, match='non-idempotent publication'):
            execute_cross_engine_materialization(
                sql=JOIN_SQL,
                sources={'customers': PG_SRC, 'orders': BQ_SRC},
                destination=destination,
                execution_engine=exec_caps,
                mode=mode,
                context=_task_ctx(store=store, try_number=2),
                planner_policy=BOUNDED_ALLOW_POLICY,
                source_schemas=BASE_SCHEMAS,
                endpoint_capabilities=caps_map,
                durable=durable_flag,
                backend_resolver=backends.__getitem__,
            )


def test_checkpoint_submitted_non_durable_bq_helper_blocks_append() -> None:
    store = FakeStateStore()
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=JOIN_SQL,
            sources={'customers': PG_SRC, 'orders': BQ_SRC},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            write_mode=modes.Append(),
            planner_policy=BOUNDED_ALLOW_POLICY,
            schemas=BASE_SCHEMAS,
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        )
    ).require_allowed()
    ckpt_store = TaskStateCheckpointStore(_task_ctx(store=store), durable=True)
    _save_checkpoint(
        ckpt_store,
        TaskExecutionIdentity(
            dag_id='dag_xjoin', run_id='run_1', task_id='task_xjoin', map_index=-1
        ),
        plan,
        phase='submitted',
        generation=0,
    )
    with pytest.raises(CrossEnginePlanError, match='non-idempotent publication'):
        _check_existing_checkpoint(
            ckpt_store, plan, destination=BQ_DST, mode=modes.Append(), durable=False
        )


# ---------------------------------------------------------------------------
# 7. Lineage & operator integration
# ---------------------------------------------------------------------------


def test_transient_staging_uris_filtered_from_openlineage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert is_transient_staging_uri(
        'airsql://bigquery/bq_src/proj-a.analytics._airsql_xjoin_customers_abc_123'
    )
    assert is_transient_staging_uri(
        'airsql://postgres/pg_dst/public._airsql_xstg_orders_123'
    )
    assert not is_transient_staging_uri('airsql://postgres/pg_src/public.customers')

    @dataclass
    class FakeDataset:
        namespace: str
        name: str
        facets: dict[str, Any] = field(default_factory=dict)

    @dataclass
    class FakeLineage:
        inputs: list[FakeDataset]
        outputs: list[FakeDataset]

    monkeypatch.setattr(
        'airsql._lineage._import_openlineage',
        lambda: (FakeDataset, FakeLineage, None, None),
    )

    facets = build_openlineage_facets(
        inputs=[
            PG_SRC.as_asset(),
            BQ_SRC.as_asset(),
            Asset(
                uri='airsql://bigquery/bq_src/proj-a.analytics._airsql_xjoin_customers_a_1'
            ),
            Asset(uri='airsql://postgres/pg_dst/public._airsql_xstg_tmp_1'),
        ],
        outputs=[
            BQ_DST.as_asset(),
            Asset(uri='airsql://bigquery/bq_src/proj-a.analytics._airsql_xjoin_tmp_2'),
        ],
    )
    assert isinstance(facets, FakeLineage)
    assert [d.name for d in facets.inputs] == [
        'public.customers',
        'proj-a.analytics.orders',
    ]
    assert [d.name for d in facets.outputs] == ['proj-a.analytics.joined']


def test_operator_sources_inlets_decorator_and_deferrable_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    op = SQLToTableOperator(
        task_id='xjoin_op',
        sql=JOIN_SQL,
        output_table=BQ_DST,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        execution_engine=BQ_SRC_CAPS,
        authored_dialect='postgres',
        execution_dialect='bigquery',
        planner_policy=BOUNDED_ALLOW_POLICY,
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'bq_src': BQ_SRC_CAPS},
        mode=modes.Replace(),
    )
    inlet_uris = {asset.uri for asset in op.inlets}
    assert inlet_uris == {PG_SRC.as_asset().uri, BQ_SRC.as_asset().uri}

    _install_cross_conn_stub(monkeypatch)
    backends = {
        'pg_src': FakeBackend(dialect='postgres', conn_id='pg_src'),
        'bq_src': FakeBackend(dialect='bigquery', conn_id='bq_src'),
    }
    monkeypatch.setattr(
        'airsql.operators.resolve_backend',
        lambda conn_id, **_kw: backends[conn_id],
    )
    assert op.execute(cast('Any', _task_ctx())) == str(BQ_DST)
    assert op.last_execution_plan is not None
    assert op.last_execution_result is not None
    assert op.last_execution_result.original_source_uris == (
        PG_SRC.as_asset().uri,
        BQ_SRC.as_asset().uri,
    )

    # Decorator @sql.replace exposes sources and cross-engine planning attributes.
    @sql.replace(
        BQ_DST,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        execution_engine=BQ_SRC_CAPS,
        authored_dialect='postgres',
        execution_dialect='bigquery',
    )
    def decorated_task() -> str:
        return JOIN_SQL

    built = decorated_task()
    assert cast('Any', built).operator.sources['customers'] == PG_SRC
    assert cast('Any', built).operator.sources['orders'] == BQ_SRC

    # deferrable=True rejected for non-dry-run cross-connection / PG execution.
    deferrable_cross = SQLReplaceOperator(
        task_id='xjoin_defer_cross',
        sql=JOIN_SQL,
        output_table=BQ_DST,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        deferrable=True,
    )
    with pytest.raises(ValueError, match='deferrable=True'):
        deferrable_cross.execute(cast('Any', _task_ctx()))

    deferrable_pg = SQLReplaceOperator(
        task_id='xjoin_defer_pg',
        sql='SELECT c.id FROM customers c',
        output_table=PG_DST,
        sources={'customers': PG_DST},
        deferrable=True,
    )
    with pytest.raises(ValueError, match='deferrable=True'):
        deferrable_pg.execute(cast('Any', _task_ctx()))


# ---------------------------------------------------------------------------
# 8. Reference join row-for-row comparison
# ---------------------------------------------------------------------------


def _reference_join(
    left: list[dict[str, Any]],
    right: list[dict[str, Any]],
    *,
    left_key: str,
    right_key: str,
    how: str,
) -> list[tuple[Any, ...]]:
    index: dict[Any, list[dict[str, Any]]] = defaultdict(list)
    for row in right:
        key = row[right_key]
        if key is not None:
            index[key].append(row)
    out: list[tuple[Any, ...]] = []
    for lrow in left:
        key = lrow[left_key]
        matches = index.get(key, []) if key is not None else []
        if matches:
            out.extend((lrow['id'], lrow['name'], rrow['amount']) for rrow in matches)
        elif how == 'left':
            out.append((lrow['id'], lrow['name'], None))
    return sorted(out, key=lambda item: tuple((x is None, str(x)) for x in item))


def _quote_sqlite_table(table_name: str) -> str:
    return '.'.join(
        f'"{part.replace(chr(34), chr(34) * 2)}"' for part in table_name.split('.')
    )


class _SQLiteBackend:
    """In-memory SQLite backend that executes real SQL for offline parity tests."""

    dialect = 'postgres'

    def __init__(
        self,
        conn_id: str,
        conn: sqlite3.Connection,
        schemas: dict[str, dict[str, str]],
    ) -> None:
        self.conn_id = conn_id
        self.conn = conn
        self.schemas = schemas

    def get_table_schema(self, table: Table) -> dict[str, str]:
        return dict(self.schemas[table.table_name])

    def execute_sql_to_table(
        self,
        query: str,
        destination: Table,
        mode: modes.WriteMode,
        **kwargs: Any,
    ) -> modes.OperationSummary:
        _ = (mode, kwargs)
        quoted_dst = _quote_sqlite_table(destination.table_name)
        self.conn.execute(f'DROP TABLE IF EXISTS {quoted_dst}')
        self.conn.execute(f'CREATE TABLE {quoted_dst} AS {query}')
        row_count = self.conn.execute(
            f'SELECT COUNT(*) FROM {quoted_dst}'  # noqa: S608
        ).fetchone()[0]
        return modes.OperationSummary(
            'execute_sql_to_table',
            0,
            int(row_count),
            0,
            0.0,
            None,
            self.dialect,
            dry_run=False,
        )

    def drop_table(self, table: Table) -> None:
        self.conn.execute(
            f'DROP TABLE IF EXISTS {_quote_sqlite_table(table.table_name)}'
        )


def _make_sqlite_cross_conn_write(
    extract_calls: list[dict[str, Any]],
) -> Any:
    def _sqlite_cross_conn_write(
        src_backend: Any,
        dst_backend: Any,
        extract_sql: str,
        staging_table: Table,
        mode: modes.WriteMode,
        *,
        options: Any = None,
        params: Any = None,
        log: Any = None,
    ) -> Any:
        _ = (mode, options, params, log)
        cursor = src_backend.conn.execute(extract_sql)
        col_names = [desc[0] for desc in (cursor.description or ())]
        rows = cursor.fetchall()
        quoted_stage = _quote_sqlite_table(staging_table.table_name)
        cols_ddl = ', '.join(
            f'"{col.replace(chr(34), chr(34) * 2)}"' for col in col_names
        )
        dst_backend.conn.execute(f'DROP TABLE IF EXISTS {quoted_stage}')
        dst_backend.conn.execute(f'CREATE TABLE {quoted_stage} ({cols_ddl})')
        if rows:
            placeholders = ', '.join('?' for _ in col_names)
            dst_backend.conn.executemany(
                f'INSERT INTO {quoted_stage} VALUES ({placeholders})',  # noqa: S608
                rows,
            )
        extract_calls.append({
            'src_conn': src_backend.conn_id,
            'dst_conn': dst_backend.conn_id,
            'sql': extract_sql,
            'table': staging_table.table_name,
            'rows_loaded': len(rows),
        })
        return SimpleNamespace(
            operation_type='cross_conn_write',
            rows_extracted=len(rows),
            rows_loaded=len(rows),
            rows_skipped=0,
            duration_seconds=0.0,
            file_size_mb=None,
            format_used=dst_backend.dialect,
            dry_run=False,
            bytes_processed=0,
        )

    return _sqlite_cross_conn_write


def _seed_sqlite_parity_dbs(
    left_rows: list[dict[str, Any]],
    right_rows: list[dict[str, Any]],
) -> tuple[sqlite3.Connection, sqlite3.Connection]:
    src_db = sqlite3.connect(':memory:')
    dst_db = sqlite3.connect(':memory:')
    src_db.execute("ATTACH DATABASE ':memory:' AS public")
    dst_db.execute("ATTACH DATABASE ':memory:' AS public")
    src_db.execute(
        'CREATE TABLE public.customers (id INTEGER, name TEXT, secret_note TEXT)'
    )
    dst_db.execute('CREATE TABLE public.orders (customer_id INTEGER, amount INTEGER)')
    if left_rows:
        src_db.executemany(
            'INSERT INTO public.customers (id, name, secret_note) VALUES (?, ?, ?)',
            [(r['id'], r['name'], r['secret_note']) for r in left_rows],
        )
    if right_rows:
        dst_db.executemany(
            'INSERT INTO public.orders (customer_id, amount) VALUES (?, ?)',
            [(r['customer_id'], r['amount']) for r in right_rows],
        )
    return src_db, dst_db


_PARITY_JOIN_SQL = {
    'inner': (
        'SELECT c.id, c.name, o.amount '
        'FROM customers c INNER JOIN orders o ON c.id = o.customer_id'
    ),
    'left': (
        'SELECT c.id, c.name, o.amount '
        'FROM customers c LEFT JOIN orders o ON c.id = o.customer_id'
    ),
}


@pytest.mark.parametrize(
    ('how', 'left_rows', 'right_rows', 'expected_rows'),
    [
        (
            'inner',
            [
                {'id': 1, 'name': 'alice', 'secret_note': 'x'},
                {'id': 1, 'name': 'alice_dup', 'secret_note': 'y'},
                {'id': None, 'name': 'null_key', 'secret_note': 'z'},
                {'id': 2, 'name': None, 'secret_note': 'w'},
            ],
            [
                {'customer_id': 1, 'amount': 10},
                {'customer_id': 1, 'amount': 20},
                {'customer_id': None, 'amount': 99},
                {'customer_id': 2, 'amount': None},
            ],
            [
                (1, 'alice', 10),
                (1, 'alice', 20),
                (1, 'alice_dup', 10),
                (1, 'alice_dup', 20),
                (2, None, None),
            ],
        ),
        (
            'left',
            [
                {'id': 1, 'name': 'alice', 'secret_note': 'x'},
                {'id': 3, 'name': 'unmatched', 'secret_note': 'y'},
                {'id': None, 'name': 'null_key', 'secret_note': 'z'},
            ],
            [
                {'customer_id': 1, 'amount': 50},
                {'customer_id': None, 'amount': 99},
            ],
            [
                (1, 'alice', 50),
                (3, 'unmatched', None),
                (None, 'null_key', None),
            ],
        ),
        ('inner', [], [{'customer_id': 1, 'amount': 10}], []),
        (
            'left',
            [{'id': 1, 'name': 'alice', 'secret_note': 'x'}],
            [],
            [(1, 'alice', None)],
        ),
        ('left', [], [], []),
    ],
)
def test_reference_join_row_for_row_equivalence(
    monkeypatch: pytest.MonkeyPatch,
    how: str,
    left_rows: list[dict[str, Any]],
    right_rows: list[dict[str, Any]],
    expected_rows: list[tuple[Any, ...]],
) -> None:
    src_db, dst_db = _seed_sqlite_parity_dbs(left_rows, right_rows)
    try:
        extract_calls: list[dict[str, Any]] = []
        monkeypatch.setattr(
            'airsql._cross_conn.execute_cross_connection_write',
            _make_sqlite_cross_conn_write(extract_calls),
        )
        src_backend = _SQLiteBackend(
            'pg_src',
            src_db,
            {
                'public.customers': {
                    'id': 'bigint',
                    'name': 'text',
                    'secret_note': 'text',
                }
            },
        )
        dst_backend = _SQLiteBackend(
            'pg_dst',
            dst_db,
            {
                'public.orders': {
                    'customer_id': 'bigint',
                    'amount': 'bigint',
                }
            },
        )
        backends = {'pg_src': src_backend, 'pg_dst': dst_backend}
        result = execute_cross_engine_materialization(
            sql=_PARITY_JOIN_SQL[how],
            sources={
                'customers': Table(
                    conn_id='pg_src', table_name='public.customers', db_type='postgres'
                ),
                'orders': Table(
                    conn_id='pg_dst', table_name='public.orders', db_type='postgres'
                ),
            },
            destination=Table(
                conn_id='pg_dst',
                table_name='public.customer_orders_out',
                db_type='postgres',
            ),
            execution_engine=PG_DST_CAPS,
            mode=modes.Replace(),
            context=_task_ctx(task_id=f'xjoin_ref_{how}'),
            authored_dialect='postgres',
            execution_dialect='postgres',
            planner_policy=BOUNDED_ALLOW_POLICY,
            source_schemas={
                'customers': {'id': 'bigint', 'name': 'text', 'secret_note': 'text'},
                'orders': {'customer_id': 'bigint', 'amount': 'bigint'},
            },
            endpoint_capabilities={'pg_src': PG_SRC_CAPS, 'pg_dst': PG_DST_CAPS},
            backend_resolver=backends.__getitem__,
            durable=False,
            task_id=f'xjoin_ref_{how}',
        )

        assert len(extract_calls) == 1
        assert 'secret_note' not in extract_calls[0]['sql'].lower()
        assert [s.binding_name for s in result.staged_sources] == ['customers']

        staged_name = result.staged_sources[0].staging_table.table_name.split('.')[-1]
        remaining_stage = dst_db.execute(
            "SELECT name FROM public.sqlite_master WHERE type = 'table' AND name = ?",
            (staged_name,),
        ).fetchall()
        assert remaining_stage == []

        actual = sorted(
            dst_db.execute(
                'SELECT id, name, amount FROM public.customer_orders_out'
            ).fetchall(),
            key=lambda item: tuple((x is None, str(x)) for x in item),
        )
        assert actual == expected_rows
        assert actual == _reference_join(
            left_rows, right_rows, left_key='id', right_key='customer_id', how=how
        )
    finally:
        src_db.close()
        dst_db.close()


# ---------------------------------------------------------------------------
# 9. Example DAG offline validation
# ---------------------------------------------------------------------------


def test_example_dag_lazy_import_in_fresh_process() -> None:
    code = (
        'import importlib.util, sys\n'
        f'spec = importlib.util.spec_from_file_location("ex_dag", {str(EXAMPLE_DAG_PATH)!r})\n'
        'assert spec is not None and spec.loader is not None\n'
        'mod = importlib.util.module_from_spec(spec)\n'
        'spec.loader.exec_module(mod)\n'
        'assert "sqlglot" not in sys.modules\n'
        'print(sorted(mod.dag.task_ids))\n'
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        check=True,
        capture_output=True,
        text=True,
    )
    assert 'staged_customer_revenue' in proc.stdout
    assert 'federated_customer_revenue' in proc.stdout


def test_example_dag_offline_plans_and_explain() -> None:
    spec = importlib.util.spec_from_file_location('ex_dag_plans', EXAMPLE_DAG_PATH)
    assert spec is not None
    assert spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    staged = mod.build_staged_revenue_plan()
    assert staged.is_allowed
    assert staged.moved_sources == ('customers',)
    assert 'placement=staged_move' in staged.explain()
    assert staged.optimization is not None
    assert staged.optimization.metrics.total_pruned_columns > 0
    assert staged.optimization.metrics.predicates_pushed >= 1

    fed_cs = mod.build_federated_cloudsql_revenue_plan()
    assert fed_cs.is_allowed
    assert fed_cs.moved_sources == ()
    assert fed_cs.executable_sql is not None
    assert 'EXTERNAL_QUERY(' in fed_cs.executable_sql
    assert 'cloud_sql_postgres' in fed_cs.explain()

    fed_alloy = mod.build_federated_alloydb_revenue_plan()
    assert fed_alloy.is_allowed
    assert fed_alloy.moved_sources == ()
    assert fed_alloy.executable_sql is not None
    assert 'EXTERNAL_QUERY(' in fed_alloy.executable_sql
    assert 'alloydb_postgres' in fed_alloy.explain()


# ---------------------------------------------------------------------------
# 10. BigQuery temporary external table registry cleanup (#92)
# ---------------------------------------------------------------------------


def test_active_staging_registry_temp_external_drop_and_fallback_idempotent() -> None:
    dropped: list[tuple[str, str | None, str | None]] = []
    ddl_calls: list[tuple[str, str | None, str | None]] = []

    class _DropExtBackend:
        def drop_external_table(
            self,
            table_name: str,
            *,
            location: str | None = None,
            project: str | None = None,
        ) -> None:
            if table_name == '_airsql_ext_fail':
                raise RuntimeError('drop failed token=super-secret-val')
            dropped.append((table_name, location, project))

    class _FallbackDDLBackend:
        def execute_ddl(
            self,
            query: str,
            *,
            location: str | None = None,
            project: str | None = None,
        ) -> None:
            ddl_calls.append((query, location, project))

    warnings: list[str] = []

    class _Log:
        def warning(self, msg: str, *args: object) -> None:
            warnings.append(msg % args if args else msg)

    reg = ActiveStagingRegistry()
    drop_bk = _DropExtBackend()
    fb_bk = _FallbackDDLBackend()
    reg.register_temp_external(
        drop_bk, '_airsql_ext_fail', location='us-central1', project='proj-a'
    )
    reg.register_temp_external(
        drop_bk, '_airsql_ext_ok', location='us-central1', project='proj-a'
    )
    reg.register_temp_external(fb_bk, '_airsql_ext_fb', location='eu', project='proj-b')

    first = reg.cleanup_all(_Log())
    second = reg.cleanup_all(_Log())

    assert first == ('_airsql_ext_ok', '_airsql_ext_fb')
    assert second == ()
    assert dropped == [('_airsql_ext_ok', 'us-central1', 'proj-a')]
    assert ddl_calls == [('DROP TABLE IF EXISTS `_airsql_ext_fb`', 'eu', 'proj-b')]
    assert len(warnings) == 1
    assert 'super-secret-val' not in warnings[0]


@dataclass
class _TempExternalBQBackend(FakeBackend):
    ddl_calls: list[tuple[str, str | None, str | None]] = field(default_factory=list)
    drop_external_calls: list[tuple[str, str | None, str | None]] = field(
        default_factory=list
    )
    events: list[tuple[str, str]] = field(default_factory=list)

    def execute_ddl(
        self,
        query: str,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> modes.OperationSummary:
        self.ddl_calls.append((query, location, project))
        self.events.append(('ddl', query))
        return modes.OperationSummary(
            'execute_ddl', 0, 0, 0, 0.01, None, self.dialect, dry_run=False
        )

    def execute_sql_to_table(
        self,
        query: str,
        destination: Table,
        mode: modes.WriteMode,
        **kwargs: Any,
    ) -> modes.OperationSummary:
        self.events.append(('query', query))
        return super().execute_sql_to_table(query, destination, mode, **kwargs)

    def drop_external_table(
        self,
        table_name: str,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> None:
        self.drop_external_calls.append((table_name, location, project))
        self.events.append(('drop_external', table_name))


def _temp_external_spec() -> ExternalTableSpec:
    return ExternalTableSpec(
        name='analytics.raw_events',
        kind=ExternalTableKind.TEMP_EXTERNAL,
        uris=('gs://lake-bucket/events/*.parquet',),
        source_format=ExternalTableFormat.PARQUET,
        location='us-central1',
        schema={'event_id': 'INT64', 'user_id': 'INT64'},
    )


def _temp_external_source_table() -> Table:
    return Table(
        conn_id='bq_src',
        table_name='analytics.raw_events',
        project='proj-a',
        location='us-central1',
        db_type='bigquery',
    )


def test_execute_cross_engine_temp_external_success_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    load_calls = _install_cross_conn_stub(monkeypatch)
    backend = _TempExternalBQBackend(
        dialect='bigquery', conn_id='bq_src', raise_on_schema=True
    )

    result = execute_cross_engine_materialization(
        sql='SELECT event_id, user_id FROM raw_events',
        sources={'raw_events': _temp_external_source_table()},
        destination=BQ_DST,
        execution_engine=BQ_SRC_CAPS,
        mode=modes.Replace(),
        authored_dialect='bigquery',
        execution_dialect='bigquery',
        planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
        endpoint_capabilities={'bq_src': BQ_SRC_CAPS},
        external_tables={'raw_events': _temp_external_spec()},
        backend_resolver=lambda conn_id: {'bq_src': backend}[conn_id],
    )

    ext_plan = result.plan.source_bindings[0].external_table_plan
    assert ext_plan is not None
    assert ext_plan.temp_table_name is not None
    temp_name = ext_plan.temp_table_name

    assert load_calls == []
    assert result.staged_sources == ()
    assert backend.schema_calls == []
    assert len(backend.ddl_calls) == 1
    assert backend.ddl_calls[0][0].startswith(
        f'CREATE TEMP EXTERNAL TABLE `{temp_name}`'
    )
    assert len(backend.executed_sql) == 1
    assert temp_name in result.execution_sql
    assert temp_name in backend.executed_sql[0][0]
    assert backend.drop_external_calls == [(temp_name, 'us-central1', 'proj-a')]
    assert temp_name in result.cleaned_staging_tables
    assert [kind for kind, _ in backend.events] == ['ddl', 'query', 'drop_external']


def test_execute_cross_engine_temp_external_cleans_up_on_query_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    load_calls = _install_cross_conn_stub(monkeypatch)
    backend = _TempExternalBQBackend(
        dialect='bigquery',
        conn_id='bq_src',
        publish_error=RuntimeError('query boom'),
        raise_on_schema=True,
    )

    with pytest.raises(RuntimeError, match='query boom'):
        execute_cross_engine_materialization(
            sql='SELECT event_id, user_id FROM raw_events',
            sources={'raw_events': _temp_external_source_table()},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            mode=modes.Replace(),
            authored_dialect='bigquery',
            execution_dialect='bigquery',
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
            endpoint_capabilities={'bq_src': BQ_SRC_CAPS},
            external_tables={'raw_events': _temp_external_spec()},
            backend_resolver=lambda conn_id: {'bq_src': backend}[conn_id],
        )

    assert load_calls == []
    assert backend.schema_calls == []
    assert len(backend.ddl_calls) == 1
    assert len(backend.executed_sql) == 1
    assert len(backend.drop_external_calls) == 1
    assert backend.drop_external_calls[0][0].startswith('_airsql_ext_raw_events_')
    assert backend.drop_external_calls[0][1:] == ('us-central1', 'proj-a')
    assert [kind for kind, _ in backend.events] == ['ddl', 'query', 'drop_external']


def test_execute_cross_engine_rejects_read_only_destination_external_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    load_calls = _install_cross_conn_stub(monkeypatch)
    backend = _TempExternalBQBackend(
        dialect='bigquery', conn_id='bq_src', raise_on_schema=True
    )
    read_only_spec = ExternalTableSpec(
        name='analytics.joined',
        kind=ExternalTableKind.STANDARD_EXTERNAL,
        uris=('gs://lake-bucket/out/*.parquet',),
        source_format=ExternalTableFormat.PARQUET,
        location='us-central1',
    )

    with pytest.raises(CrossEnginePlanError, match='read_only_write_target'):
        execute_cross_engine_materialization(
            sql='SELECT event_id, user_id FROM raw_events',
            sources={'raw_events': _temp_external_source_table()},
            destination=BQ_DST,
            execution_engine=BQ_SRC_CAPS,
            mode=modes.Replace(),
            authored_dialect='bigquery',
            execution_dialect='bigquery',
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
            endpoint_capabilities={'bq_src': BQ_SRC_CAPS},
            external_tables={'raw_events': _temp_external_spec()},
            destination_external_table=read_only_spec,
            backend_resolver=lambda conn_id: {'bq_src': backend}[conn_id],
        )

    assert load_calls == []
    assert backend.schema_calls == []
    assert backend.ddl_calls == []
    assert backend.executed_sql == []
    assert backend.drop_external_calls == []


@dataclass
class _ReadOnlyDuckDBBackend(FakeBackend):
    read_calls: list[str] = field(default_factory=list)

    def read_records(
        self,
        query: str,
        *,
        params: dict[str, Any] | None = None,
        as_dict: bool = True,
    ) -> list[dict[str, Any]]:
        _ = (params, as_dict)
        self.read_calls.append(query)
        return [{'id': 1, 'name': 'local'}]


def test_execute_cross_engine_trino_catalog_join_avoids_staging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    load_calls = _install_cross_conn_stub(monkeypatch)
    trino_caps = ConnectorCapabilities(
        conn_id='trino_exec',
        engine=EngineKind.TRINO,
        provider_available=CapabilityState.SUPPORTED,
    )
    trino_dst = Table(
        conn_id='trino_exec', table_name='iceberg.analytics.joined', db_type='trino'
    )
    trino_backend = FakeBackend(
        dialect='trino', conn_id='trino_exec', raise_on_schema=True
    )
    pg_backend = FakeBackend(dialect='postgres', conn_id='pg_src', raise_on_schema=True)
    bq_backend = FakeBackend(dialect='bigquery', conn_id='bq_src', raise_on_schema=True)
    backends = {
        'trino_exec': trino_backend,
        'pg_src': pg_backend,
        'bq_src': bq_backend,
    }

    result = execute_cross_engine_materialization(
        sql=JOIN_SQL,
        sources={'customers': PG_SRC, 'orders': BQ_SRC},
        destination=trino_dst,
        execution_engine=trino_caps,
        mode=modes.Replace(),
        authored_dialect='postgres',
        planner_policy=PlannerPolicy(
            movement=MovementMode.ALLOW,
            allow_federation=True,
            allow_staging=False,
        ),
        source_schemas=BASE_SCHEMAS,
        endpoint_capabilities={
            'pg_src': PG_SRC_CAPS,
            'bq_src': BQ_SRC_CAPS,
            'trino_exec': trino_caps,
        },
        trino_catalogs={
            'customers': TrinoCatalogMapping(
                source_conn_id='pg_src',
                trino_conn_id='trino_exec',
                catalog='pg_cat',
                schema='public',
                table='customers',
            ),
            'orders': TrinoCatalogMapping(
                source_conn_id='bq_src',
                trino_conn_id='trino_exec',
                catalog='bq_cat',
                schema='analytics',
                table='orders',
            ),
        },
        backend_resolver=backends.__getitem__,
    )

    assert load_calls == []
    assert result.staged_sources == ()
    assert result.federated_sources == ('customers', 'orders')
    assert '"pg_cat"."public"."customers"' in result.execution_sql
    assert '"bq_cat"."analytics"."orders"' in result.execution_sql
    assert len(trino_backend.executed_sql) == 1
    assert '"pg_cat"."public"."customers"' in trino_backend.executed_sql[0][0]
    assert '"bq_cat"."analytics"."orders"' in trino_backend.executed_sql[0][0]


def test_execute_cross_engine_local_duckdb_skips_remote_introspection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    load_calls = _install_cross_conn_stub(monkeypatch)
    duck_caps = ConnectorCapabilities(
        conn_id='duck_local',
        engine=EngineKind.DUCKDB,
        provider_available=CapabilityState.SUPPORTED,
    )
    duck_src = Table(conn_id='duck_local', table_name='events', db_type='duckdb')
    duck_backend = _ReadOnlyDuckDBBackend(
        dialect='duckdb', conn_id='duck_local', raise_on_schema=True
    )
    local_file = LocalFileSource(
        name='events',
        paths=(str(tmp_path / 'events.parquet'),),
        file_format='parquet',
    )
    duck_policy = DuckDBExecutionPolicy(
        allowed_directories=(tmp_path,),
        available_os_memory_mb=1024,
    )

    result = execute_cross_engine_materialization(
        sql='SELECT id, name FROM events',
        sources={'events': duck_src},
        destination=None,
        execution_engine=duck_caps,
        planner_policy=PlannerPolicy(
            movement=MovementMode.ALLOW,
            bounded_local=BoundedLocalPolicy(
                enabled=True, max_rows=100, max_bytes=102400
            ),
        ),
        endpoint_capabilities={'duck_local': duck_caps},
        local_file_sources={'events': local_file},
        duckdb_policy=duck_policy,
        backend_resolver=lambda conn_id: {'duck_local': duck_backend}[conn_id],
    )

    assert load_calls == []
    assert result.staged_sources == ()
    assert duck_backend.schema_calls == []
    assert len(duck_backend.read_calls) == 1
    assert result.summary.rows_extracted == 1
