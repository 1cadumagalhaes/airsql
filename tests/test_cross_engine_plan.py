"""Unit tests for offline cross-engine planning and the decorator API (#84, #61)."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk.bases.hook import BaseHook

from airsql import planner, sql
from airsql.analysis.types import SQLAnalysisError, UnsupportedDialectError
from airsql.backends.duckdb import DuckDBExecutionPolicy, LocalFileSource
from airsql.operators import SQLToTableOperator
from airsql.planner.capabilities import (
    CapabilityState,
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    StagingRoute,
    TransferRouteKind,
)
from airsql.planner.cross_engine import (
    AmbiguousSourceBindingError,
    CrossEnginePlanError,
    CrossEnginePlanRequest,
    PlacementKind,
    RemoteCostEstimate,
    SourceCostEstimate,
    UnboundSourceError,
    default_cross_engine_policy,
    estimate_plan_cost,
    plan_cross_engine_sql,
)
from airsql.planner.policies import BoundedLocalPolicy, MovementMode, PlannerPolicy
from airsql.planner.routing import TransferRoutingDecision
from airsql.planner.trino_catalog import TrinoCatalogMapping
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

PG = 'postgres'
BQ = 'bigquery'

PG_ORDERS = Table(conn_id='pg', table_name='public.orders', db_type=PG)
PG_USERS = Table(conn_id='pg', table_name='public.users', db_type=PG)
BQ_EVENTS = Table(
    conn_id='bq',
    table_name='ds.events',
    project='proj',
    location='us-central1',
    db_type=BQ,
)
BQ_OUT = Table(
    conn_id='bq',
    table_name='ds.out',
    project='proj',
    location='us-central1',
    db_type=BQ,
)
PG_OUT = Table(conn_id='pg_out', table_name='public.out', db_type=PG)

PG_CAPS = ConnectorCapabilities(conn_id='pg', engine=EngineKind.POSTGRES)
BQ_CAPS = ConnectorCapabilities(
    conn_id='bq', engine=EngineKind.BIGQUERY, region='us-central1'
)

ORDERS_SQL = 'SELECT id, status FROM orders'
PLANNING_KEYS = (
    'sources',
    'execution_engine',
    'authored_dialect',
    'execution_dialect',
)
PLANNING_KWARGS: dict[str, Any] = {
    'source_conn': 'pg',
    'sources': {'orders': PG_ORDERS},
    'execution_engine': BQ,
    'authored_dialect': PG,
    'execution_dialect': BQ,
}
SQL_WITH_DSN = (
    "SELECT o.id FROM public.orders o WHERE o.dsn = 'postgresql://user:hunter2@host/db'"
)


@pytest.fixture(autouse=True)
def _strict_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """No planning path in this module may open a connection or a socket."""

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            'offline planning must not contact infrastructure '
            f'(args={args!r}, kwargs={kwargs!r})'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)


def build_plan(**overrides: Any) -> Any:
    base: dict[str, Any] = {
        'sql': ORDERS_SQL,
        'sources': {'orders': PG_ORDERS},
        'execution_engine': PG,
    }
    base.update(overrides)
    return plan_cross_engine_sql(CrossEnginePlanRequest(**base))


def _decorator_matrix() -> list[tuple[str, Callable[..., Any]]]:
    # 13 arms = all 12 SQL decorator methods plus the replace(method='truncate')
    # variant, so no decorator can opt out of cross-engine planning.
    return [
        ('query', lambda **kw: sql.query(BQ_OUT, **kw)),
        ('append', lambda **kw: sql.append(BQ_OUT, **kw)),
        ('replace', lambda **kw: sql.replace(BQ_OUT, **kw)),
        ('replace-truncate', lambda **kw: sql.replace(BQ_OUT, method='truncate', **kw)),
        ('truncate', lambda **kw: sql.truncate(BQ_OUT, **kw)),
        ('merge', lambda **kw: sql.merge(BQ_OUT, ['id'], **kw)),
        ('delete-insert', lambda **kw: sql.delete_insert(BQ_OUT, 'id > 0', **kw)),
        ('dataframe', sql.dataframe),
        ('records', sql.records),
        ('scalar', sql.scalar),
        ('check', lambda **kw: sql.check(conn_id='pg', **kw)),
        ('extract-and-load', lambda **kw: sql.extract_and_load(BQ_OUT, **kw)),
        ('extract-and-merge', lambda **kw: sql.extract_and_merge(BQ_OUT, ['id'], **kw)),
    ]


DECORATORS = _decorator_matrix()
DECORATOR_IDS = [name for name, _ in DECORATORS]


def op_of(arg: object) -> Any:
    return cast('Any', arg).operator


def build_op(factory: Callable[..., Any]) -> Any:
    @factory(**PLANNING_KWARGS)
    def _produce_sql() -> str:
        return ORDERS_SQL

    task = _produce_sql()
    return task, op_of(task)


class TestStrictOfflineProof:
    """The suite is armed to fail on any infrastructure contact."""

    def test_fixture_blocks_connections_and_sockets(self) -> None:
        with pytest.raises(AssertionError, match='must not contact'):
            BaseHook.get_connection('pg')
        with pytest.raises(AssertionError, match='must not contact'):
            socket.create_connection(('example.com', 5432))

    def test_default_plan_uses_no_remote_facts(self) -> None:
        plan = build_plan()

        assert plan.remote_facts_used is False
        assert plan.remote_cost_estimated is False
        assert plan.static_cost.remote_cost_estimated is False
        assert plan.optimization is not None
        assert plan.optimization.warnings == ()


class TestDecoratorSurface:
    """Every ``@sql.*`` decorator accepts the same planning metadata."""

    @pytest.mark.parametrize(('name', 'decorator'), DECORATORS, ids=DECORATOR_IDS)
    def test_planning_metadata_is_stored_on_the_operator(
        self, name: str, decorator: Callable[..., Any]
    ) -> None:
        task, op = build_op(decorator)

        assert hasattr(task, 'operator')
        assert dict(op.sources) == {'orders': PG_ORDERS}
        assert op.execution_engine == BQ
        assert op.authored_dialect == PG
        assert op.execution_dialect == BQ
        assert [asset.uri for asset in op.inlets or []] == [PG_ORDERS.as_asset().uri], (
            name
        )

    @pytest.mark.parametrize(('name', 'decorator'), DECORATORS, ids=DECORATOR_IDS)
    def test_planning_metadata_never_leaks_into_templates(
        self, name: str, decorator: Callable[..., Any]
    ) -> None:
        _task, op = build_op(decorator)

        for key in PLANNING_KEYS:
            assert key not in op.template_vars, (name, key)
            assert key not in op.dynamic_params, (name, key)
            assert key not in op.template_fields, (name, key)

    @pytest.mark.parametrize(('name', 'decorator'), DECORATORS, ids=DECORATOR_IDS)
    def test_offline_planning_works_for_every_decorator(
        self, name: str, decorator: Callable[..., Any]
    ) -> None:
        task, op = build_op(decorator)

        from_operator = op.explain(sql=ORDERS_SQL)
        from_task = planner.plan_execution(task, sql=ORDERS_SQL)
        from_request = planner.explain(from_operator)

        assert from_operator.executable_sql == ORDERS_SQL, name
        assert from_task.fingerprint.digest == from_operator.fingerprint.digest
        assert from_request is from_operator
        assert from_operator.remote_facts_used is False

    @pytest.mark.parametrize(('name', 'decorator'), DECORATORS, ids=DECORATOR_IDS)
    def test_definition_dictionary_round_trips_planning_metadata(
        self, name: str, decorator: Callable[..., Any]
    ) -> None:
        _task, op = build_op(decorator)
        payload = op.definition.to_dict()

        assert payload['execution_engine'] == BQ, name
        assert payload['authored_dialect'] == PG
        assert payload['execution_dialect'] == BQ
        assert payload['named_sources'] == [
            {'name': 'orders', 'table': _table_payload(PG_ORDERS)}
        ]
        json.dumps(payload)

    def test_definition_omits_planning_keys_when_unset(self) -> None:
        @sql.dataframe()
        def plain() -> str:
            return ORDERS_SQL

        payload = op_of(plain()).definition.to_dict()

        for key in (
            'named_sources',
            'execution_engine',
            'authored_dialect',
            'execution_dialect',
        ):
            assert key not in payload

    def test_two_sources_produce_two_inlet_assets(self) -> None:
        @sql.query(BQ_OUT, sources={'orders': PG_ORDERS, 'users': PG_USERS})
        def two_sources() -> str:
            return 'SELECT id FROM orders'

        uris = [asset.uri for asset in op_of(two_sources()).inlets]

        assert sorted(uris) == sorted([
            PG_ORDERS.as_asset().uri,
            PG_USERS.as_asset().uri,
        ])

    @pytest.mark.parametrize(
        ('sources', 'error'),
        [
            ({'': PG_ORDERS}, ValueError),
            ({1: PG_ORDERS}, ValueError),
            ({'orders': 'not-a-table'}, TypeError),
            (['orders'], TypeError),
        ],
    )
    def test_named_sources_are_validated_eagerly(
        self, sources: Any, error: type[Exception]
    ) -> None:
        with pytest.raises(error):
            sql.query(BQ_OUT, sources=sources)


class TestCallablePolicy:
    """Offline planning never runs user SQL callables unless opted in."""

    def test_default_policy_does_not_invoke_the_callable(self) -> None:
        calls = {'count': 0}

        @sql.query(
            BQ_OUT, source_conn='pg', sources={'orders': PG_ORDERS}, execution_engine=BQ
        )
        def counted() -> str:
            calls['count'] += 1
            return ORDERS_SQL

        op = op_of(counted())

        with pytest.raises(CrossEnginePlanError, match='allow_callable=False'):
            planner.plan_execution(op)
        assert calls['count'] == 0

    def test_explicit_sql_plans_without_invoking_the_callable(self) -> None:
        calls = {'count': 0}

        @sql.query(
            BQ_OUT, source_conn='pg', sources={'orders': PG_ORDERS}, execution_engine=BQ
        )
        def counted() -> str:
            calls['count'] += 1
            return ORDERS_SQL

        plan = planner.plan_execution(counted(), sql=ORDERS_SQL)

        assert calls['count'] == 0
        assert plan.sql_status == 'static'
        assert plan.executable_sql == ORDERS_SQL

    def test_allow_callable_invokes_the_callable_once(self) -> None:
        calls = {'count': 0}

        @sql.query(
            BQ_OUT, source_conn='pg', sources={'orders': PG_ORDERS}, execution_engine=BQ
        )
        def counted() -> str:
            calls['count'] += 1
            return ORDERS_SQL

        plan = planner.plan_execution(counted(), allow_callable=True)

        assert calls['count'] == 1
        assert plan.sql_status == 'callable'
        assert plan.executable_sql == ORDERS_SQL

    def test_explain_rejects_overrides_on_a_finished_plan(self) -> None:
        plan = build_plan()

        with pytest.raises(ValueError, match='Cannot apply overrides'):
            planner.explain(plan, sql=ORDERS_SQL)


class TestRoutingBackwardCompatibility:
    """``SQLToTableOperator.plan_execution`` still returns a routing decision."""

    def test_returns_transfer_routing_decision(self) -> None:
        op = SQLToTableOperator(
            task_id='t',
            sql='SELECT id FROM public.orders',
            output_table=BQ_OUT,
            source_conn='pg',
            source_capabilities=PG_CAPS,
            target_capabilities=BQ_CAPS,
        )

        decision = op.plan_execution(src_dialect=PG, dst_dialect=BQ)

        assert isinstance(decision, TransferRoutingDecision)
        assert decision.is_allowed is True
        assert isinstance(decision.selected_route, TransferRouteKind)
        assert decision.selected_strategy is not None
        assert decision.will_move_data is True
        assert decision.source_conn_id == 'pg'
        assert decision.destination_conn_id == 'bq'
        assert 'selected_route' in decision.to_dict()
        assert isinstance(decision.explain(), str)


class TestNamedBinding:
    """Named sources bind by physical reference and report their usage."""

    def test_alias_binds_to_declared_source(self) -> None:
        plan = build_plan(sql='SELECT o.id FROM orders AS o')

        binding = plan.source_bindings[0]
        assert binding.binding_name == 'orders'
        assert binding.aliases == ('o',)
        assert binding.sql_references == ('orders',)
        assert binding.occurrence_count == 1
        assert binding.used is True

    def test_cte_is_reported_as_dependency(self) -> None:
        plan = build_plan(sql='WITH c AS (SELECT id FROM orders) SELECT id FROM c')

        assert plan.dependencies.ctes == ('c',)
        assert plan.dependencies.logical_sources == ('orders',)
        assert plan.dependencies.physical_tables == ('public.orders',)

    def test_cte_shadows_physical_source(self) -> None:
        plan = build_plan(
            sql='WITH orders AS (SELECT id FROM public.users) SELECT id FROM orders',
            sources={'orders': PG_ORDERS, 'public.users': PG_USERS},
        )

        by_name = {item.binding_name: item for item in plan.source_bindings}
        assert by_name['orders'].used is False
        assert by_name['orders'].occurrence_count == 0
        assert by_name['public.users'].used is True
        assert plan.dependencies.unused_sources == ('orders',)

    def test_quoted_postgres_identifier_resolves(self) -> None:
        plan = build_plan(
            sql='SELECT o."id" FROM public.orders AS o WHERE o."id" > 1',
            sources={'orders': PG_ORDERS},
            schemas={'public.orders': {'id': 'integer'}},
        )

        assert plan.source_bindings[0].aliases == ('o',)
        assert plan.source_bindings[0].used is True

    def test_quoted_bigquery_three_part_name_resolves(self) -> None:
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT e.id FROM `proj.ds.events` AS e',
                sources={'events': BQ_EVENTS},
                execution_engine=BQ,
            )
        )

        binding = plan.source_bindings[0]
        assert binding.sql_references == ('proj.ds.events',)
        assert binding.aliases == ('e',)
        assert binding.engine.value == BQ

    def test_self_join_counts_every_occurrence(self) -> None:
        plan = build_plan(
            sql='SELECT p.id, c.id FROM orders p JOIN orders c ON p.id = c.parent_id'
        )

        assert len(plan.source_bindings) == 1
        binding = plan.source_bindings[0]
        assert binding.aliases == ('p', 'c')
        assert binding.occurrence_count == 2
        assert binding.used is True

    def test_unused_declared_source_forces_no_movement(self) -> None:
        plan = build_plan(
            sql='SELECT id FROM orders',
            sources={'orders': PG_ORDERS, 'events': BQ_EVENTS},
        )

        by_name = {item.binding_name: item for item in plan.source_bindings}
        assert by_name['events'].used is False
        assert by_name['events'].placement is PlacementKind.IN_PLACE
        assert by_name['events'].movement_required is False
        assert plan.moved_sources == ()

    @pytest.mark.parametrize('dialect', ['snowflake', 'mysql', 'duckdb'])
    def test_unsupported_dialects_raise(self, dialect: str) -> None:
        with pytest.raises(UnsupportedDialectError):
            build_plan(authored_dialect=dialect, execution_dialect=dialect)

    def test_logical_name_colliding_with_physical_name_raises(self) -> None:
        with pytest.raises(AmbiguousSourceBindingError, match='collides'):
            build_plan(
                sql='SELECT id FROM foo',
                sources={
                    'logical_a': Table(
                        conn_id='pg', table_name='public.foo', db_type=PG
                    ),
                    'foo': Table(conn_id='pg', table_name='public.bar', db_type=PG),
                },
            )

    def test_case_colliding_names_raise_in_postgres(self) -> None:
        with pytest.raises(AmbiguousSourceBindingError, match='collide'):
            build_plan(
                sql='SELECT id FROM Orders',
                sources={
                    'Orders': PG_ORDERS,
                    'orders': Table(
                        conn_id='pg', table_name='public.orders2', db_type=PG
                    ),
                },
            )

    def test_unbound_physical_table_raises(self) -> None:
        with pytest.raises(UnboundSourceError, match='not bound'):
            build_plan(sql='SELECT id FROM missing')

    def test_ambiguous_column_raises(self) -> None:
        with pytest.raises(SQLAnalysisError, match='ambiguous'):
            build_plan(
                sql='SELECT id FROM orders o JOIN users u ON o.id = u.id',
                sources={'orders': PG_ORDERS, 'users': PG_USERS},
            )


class TestPolicyAndPlacement:
    """Placement is fail-closed, explicit, and never falls back to pandas."""

    def test_default_policy_denies_cross_engine_reads(self) -> None:
        plan = build_plan(execution_engine=BQ)
        binding = plan.source_bindings[0]

        assert default_cross_engine_policy().movement is MovementMode.DENY
        assert plan.is_allowed is False
        assert binding.placement is PlacementKind.REJECTED
        assert binding.movement_required is False
        assert plan.requires_movement is False
        assert any('movement_denied' in reason for reason in plan.reasons)
        with pytest.raises(CrossEnginePlanError):
            plan.require_allowed()

    def test_allow_without_route_never_falls_back_to_local_pandas(self) -> None:
        plan = build_plan(
            execution_engine=BQ_CAPS,
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
        )
        binding = plan.source_bindings[0]

        assert plan.is_allowed is False
        assert binding.placement is PlacementKind.REJECTED
        assert binding.selected_route is None
        assert plan.requires_movement is False
        assert any('local_execution_disabled' in reason for reason in plan.reasons)

    def test_federated_only_uses_approved_mapping(self) -> None:
        conn_resource = 'projects/proj/locations/us-central1/connections/fed_bq'
        mapping = FederationMapping(
            source_conn_id='pg',
            target_conn_id='bq',
            federation_conn_id=conn_resource,
            mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
            region='us-central1',
        )
        plan = build_plan(
            execution_engine=BQ_CAPS,
            planner_policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            federation_mappings=(mapping,),
        )
        binding = plan.source_bindings[0]

        assert plan.is_allowed is True
        assert binding.placement is PlacementKind.FEDERATED_READ
        assert binding.selected_route is TransferRouteKind.FEDERATED_QUERY
        assert binding.movement_required is False
        assert binding.federation_plan is not None
        assert binding.federation_plan.is_allowed is True
        assert plan.executable_sql is not None
        assert 'EXTERNAL_QUERY(' in plan.executable_sql
        assert plan.requires_movement is False
        assert [item.federation_conn_id for item in binding.federation_mappings] == [
            conn_resource
        ]
        assert plan.dependencies.required_federation_conn_ids == (conn_resource,)

    def test_bare_airflow_conn_id_rejected_without_staging_fallback(self) -> None:
        mapping = FederationMapping(
            source_conn_id='pg',
            target_conn_id='bq',
            federation_conn_id='fed_bq',
            mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
            region='us-central1',
        )
        plan = build_plan(
            execution_engine=BQ_CAPS,
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
            federation_mappings=(mapping,),
            staging_routes=(
                StagingRoute(bucket='shared-bucket', scheme='gs', region='us-central1'),
            ),
        )
        binding = plan.source_bindings[0]

        assert plan.is_allowed is False
        assert binding.placement is PlacementKind.REJECTED
        assert binding.selected_route is None
        assert binding.movement_required is False
        assert binding.federation_plan is not None
        assert binding.federation_plan.is_allowed is False
        assert any(
            rej.code.value == 'invalid_connection_id'
            for rej in binding.federation_plan.rejections
        )
        assert any('invalid_connection_id' in reason for reason in binding.reasons)
        assert any('allow_federation=False' in reason for reason in binding.reasons)
        assert plan.dependencies.required_federation_conn_ids == ()
        assert plan.dependencies.required_staging_buckets == ()

    def test_allow_with_shared_staging_route_moves_the_source(self) -> None:
        plan = build_plan(
            execution_engine=BQ_CAPS,
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
            staging_routes=(
                StagingRoute(bucket='shared-bucket', scheme='gs', region='us-central1'),
            ),
        )
        binding = plan.source_bindings[0]

        assert plan.is_allowed is True
        assert binding.placement is PlacementKind.STAGED_MOVE
        assert binding.selected_route is TransferRouteKind.STAGED_OBJECT_STORAGE
        assert binding.movement_required is True
        assert plan.requires_movement is True
        assert binding.staging_route is not None
        assert binding.staging_route.bucket == 'shared-bucket'
        assert plan.dependencies.required_staging_buckets == ('gs://shared-bucket',)

    def test_same_engine_source_stays_in_place(self) -> None:
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT id FROM events',
                sources={'events': BQ_EVENTS},
                execution_engine=BQ_CAPS,
                planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
            )
        )

        assert plan.is_allowed is True
        assert plan.source_bindings[0].placement is PlacementKind.IN_PLACE
        assert plan.requires_movement is False

    def test_cross_engine_destination_write_is_planned(self) -> None:
        plan = build_plan(
            execution_engine=BQ_CAPS,
            destination=PG_OUT,
            write_mode='append',
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
            staging_routes=(
                StagingRoute(bucket='shared-bucket', scheme='gs', region='us-central1'),
            ),
            endpoint_capabilities={
                'pg_out': ConnectorCapabilities(
                    conn_id='pg_out',
                    engine=EngineKind.POSTGRES,
                    region='us-central1',
                )
            },
        )

        assert plan.destination is not None
        assert plan.destination.placement is PlacementKind.STAGED_MOVE
        assert plan.destination.movement_required is True
        assert plan.requires_movement is True

    def test_read_only_destination_is_rejected(self) -> None:
        plan = build_plan(
            execution_engine=BQ_CAPS,
            destination=BQ_OUT,
            write_mode='append',
            endpoint_capabilities={
                'bq': ConnectorCapabilities(
                    conn_id='bq',
                    engine=EngineKind.BIGQUERY,
                    region='us-central1',
                    read_only=True,
                )
            },
        )

        assert plan.destination is not None
        assert plan.destination.placement is PlacementKind.REJECTED
        assert plan.is_allowed is False
        assert any(
            'read_only_target' in reason
            for reason in (*plan.reasons, *plan.destination.reasons)
        )

    def test_region_mismatch_rejects_staging_route(self) -> None:
        plan = build_plan(
            execution_engine=BQ_CAPS,
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
            staging_routes=(
                StagingRoute(bucket='far-bucket', scheme='gs', region='europe-west1'),
            ),
        )

        assert plan.is_allowed is False
        assert any('region_mismatch' in reason for reason in plan.reasons)


class TestFingerprint:
    """The #86 fingerprint is deterministic and component-addressed."""

    def test_repeated_plans_share_a_digest(self) -> None:
        first = build_plan()
        second = build_plan()

        assert first.fingerprint.digest == second.fingerprint.digest
        assert first.fingerprint.versioned_digest.startswith('v1:')
        assert first.fingerprint.short_digest == first.fingerprint.digest[:32]
        assert len(first.fingerprint.digest) == 64

    def test_fingerprint_covers_every_component(self) -> None:
        plan = build_plan()

        assert set(plan.fingerprint.short_component_digests) == {
            'sql',
            'bindings',
            'schema',
            'policy',
            'engine',
            'write_mode',
            'artifacts',
        }

    @pytest.mark.parametrize(
        'overrides',
        [
            {'sql': 'SELECT id FROM orders'},
            {
                'sources': {
                    'orders': Table(
                        conn_id='pg2', table_name='public.orders', db_type=PG
                    )
                }
            },
            {'schemas': {'public.orders': {'id': 'integer', 'status': 'text'}}},
            {'planner_policy': PlannerPolicy(movement=MovementMode.ALLOW)},
            {'execution_engine': BQ},
            {'write_mode': 'append'},
            {'destination': PG_OUT},
        ],
        ids=[
            'sql',
            'bindings',
            'schema',
            'policy',
            'engine',
            'write_mode',
            'artifacts',
        ],
    )
    def test_fingerprint_changes_with_each_component(
        self, overrides: dict[str, Any]
    ) -> None:
        baseline = build_plan().fingerprint.digest

        assert build_plan(**overrides).fingerprint.digest != baseline


class TestRedactionAndLeakage:
    """Plans keep executable SQL intact while serialized views redact secrets."""

    def test_executable_sql_is_verbatim_while_views_redact(self) -> None:
        plan = build_plan(sql=SQL_WITH_DSN)

        assert plan.original_sql == SQL_WITH_DSN
        assert plan.executable_sql is not None
        assert 'hunter2' in plan.executable_sql

        payload = plan.to_dict()
        rendered = json.dumps(payload)
        assert 'hunter2' not in json.dumps(payload['original_sql'])
        assert 'hunter2' not in json.dumps(payload['executable_sql'])
        assert 'hunter2' not in str(payload)
        assert 'hunter2' not in rendered
        assert 'hunter2' not in plan.explain()
        assert 'hunter2' not in str(plan)

    def test_to_dict_is_json_safe_and_sqlglot_free(self) -> None:
        plan = build_plan(
            schemas={'public.orders': {'id': 'integer', 'status': 'text'}}
        )
        payload = plan.to_dict()

        json.dumps(payload)
        assert 'sqlglot' not in repr(payload).lower()
        assert payload['optimization'] is not None
        assert payload['dialect_guard']['status'] == 'preserved_native'
        assert payload['fingerprint']['digest'] == plan.fingerprint.digest

    def test_dialect_guard_refusal_blocks_the_plan(self) -> None:
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT 1/2',
                sources={'events': BQ_EVENTS},
                execution_engine=BQ,
                authored_dialect=PG,
                execution_dialect=BQ,
            )
        )

        assert plan.is_allowed is False
        assert plan.executable_sql is None
        assert plan.dialect_guard.status.value == 'refused'
        assert any('Dialect guard refused' in reason for reason in plan.reasons)

    def test_importing_the_planner_does_not_import_sqlglot(self) -> None:
        script = 'import airsql.planner, sys; print("sqlglot" in sys.modules)'
        completed = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            capture_output=True,
            text=True,
            check=True,
        )

        assert completed.stdout.strip() == 'False'


class _RecordingEstimator:
    def __init__(self, override_digest: str | None = None) -> None:
        self.calls = 0
        self._override = override_digest

    def estimate(self, plan: Any) -> RemoteCostEstimate:
        self.calls += 1
        return RemoteCostEstimate(
            plan_digest=self._override or plan.fingerprint.digest,
            provider='fake-provider',
            total_estimated_bytes=1024,
            total_estimated_rows=10,
            sources=(
                SourceCostEstimate(
                    binding_name='orders',
                    conn_id='pg',
                    estimated_bytes_scanned=512,
                    estimated_rows=5,
                ),
            ),
        )


class TestEstimatePlanCost:
    """Remote cost estimation is a separate, explicitly invoked opt-in."""

    def test_estimate_is_digest_bound(self) -> None:
        plan = build_plan()
        estimator = _RecordingEstimator()

        estimate = estimate_plan_cost(plan, estimator=estimator)

        assert estimator.calls == 1
        assert estimate.plan_digest == plan.fingerprint.digest
        assert estimate.to_dict()['plan_digest'] == plan.fingerprint.digest
        assert plan.remote_cost_estimated is False

    def test_mismatched_digest_raises(self) -> None:
        plan = build_plan()

        with pytest.raises(ValueError, match='does not match plan fingerprint'):
            estimate_plan_cost(plan, estimator=_RecordingEstimator('0' * 64))

    def test_offline_planning_never_invokes_an_estimator(self) -> None:
        estimator = _RecordingEstimator()

        build_plan()
        build_plan(execution_engine=BQ)
        planner.plan_execution(
            CrossEnginePlanRequest(
                sql=ORDERS_SQL,
                sources={'orders': PG_ORDERS},
                execution_engine=PG,
            )
        )

        assert estimator.calls == 0


def _table_payload(table: Table) -> dict[str, Any]:
    return {
        'conn_id': table.conn_id,
        'table_name': table.table_name,
        'project': table.project,
        'location': table.location,
        'db_type': table.db_type,
        'temporary': table.temporary,
        'temp_schema': table.temp_schema,
        'temporary_mode': table.temporary_mode,
    }


class TestBigQueryExternalTables:
    """Cross-engine planning integration tests for BigQuery external/BigLake (#92)."""

    _BL_CONN = 'projects/proj/locations/us-central1/connections/lake-conn'

    def test_permanent_external_and_biglake_sources_planned_in_place(self) -> None:
        from airsql.planner.external_tables import (  # noqa: PLC0415
            ExternalTableFormat,
            ExternalTableKind,
            ExternalTableSpec,
        )

        ext_spec = ExternalTableSpec(
            name='ds.events',
            kind=ExternalTableKind.BIGLAKE_EXTERNAL,
            uris=('gs://lake-bucket/events/*.parquet',),
            source_format=ExternalTableFormat.PARQUET,
            connection_id=self._BL_CONN,
            location='us-central1',
        )
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT event_id FROM events',
                sources={'events': BQ_EVENTS},
                execution_engine=BQ,
                endpoint_capabilities={'bq': BQ_CAPS},
                external_tables={'events': ext_spec},
            )
        )

        assert plan.is_allowed is True
        binding = plan.source_bindings[0]
        assert binding.placement is PlacementKind.IN_PLACE
        assert binding.selected_route is TransferRouteKind.SAME_ENGINE_SQL
        assert binding.movement_required is False
        assert binding.external_table_plan is not None
        assert binding.external_table_plan.avoids_load_job is True
        assert self._BL_CONN in plan.dependencies.required_federation_conn_ids

    def test_hive_partition_pruning_in_explain_to_dict_and_fingerprint(self) -> None:
        from airsql.planner.external_tables import (  # noqa: PLC0415
            ExternalTableFormat,
            ExternalTableKind,
            ExternalTableSpec,
            HivePartitioningConfig,
            HivePartitionMode,
        )

        spec = ExternalTableSpec(
            name='ds.events',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=('gs://lake-bucket/events/*.parquet',),
            source_format=ExternalTableFormat.PARQUET,
            location='us-central1',
            hive_partitioning=HivePartitioningConfig(
                source_uri_prefix='gs://lake-bucket/events/',
                mode=HivePartitionMode.CUSTOM,
                partition_keys=('dt', 'region'),
                partition_key_types={'dt': 'DATE', 'region': 'STRING'},
            ),
        )
        pruned_plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql="SELECT event_id FROM events WHERE dt >= DATE '2026-01-01'",
                sources={'events': BQ_EVENTS},
                execution_engine=BQ,
                endpoint_capabilities={'bq': BQ_CAPS},
                external_tables={'events': spec},
                schemas={
                    'events': {'event_id': 'INT64', 'dt': 'DATE', 'region': 'STRING'}
                },
            )
        )
        unpruned_plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT event_id FROM events',
                sources={'events': BQ_EVENTS},
                execution_engine=BQ,
                endpoint_capabilities={'bq': BQ_CAPS},
                external_tables={'events': spec},
                schemas={
                    'events': {'event_id': 'INT64', 'dt': 'DATE', 'region': 'STRING'}
                },
            )
        )

        assert pruned_plan.is_allowed is True
        assert 'hive_keys=dt,region' in pruned_plan.explain()
        assert 'hive_pruned=dt' in pruned_plan.explain()
        ext_dict = pruned_plan.to_dict()['source_bindings'][0]['external_table_plan']
        assert ext_dict['hive_pruning']['pruned_partition_keys'] == ['dt']
        assert pruned_plan.fingerprint.digest != unpruned_plan.fingerprint.digest

    def test_temp_external_source_rewrites_executable_sql(self) -> None:
        from airsql.planner.external_tables import (  # noqa: PLC0415
            ExternalTableFormat,
            ExternalTableKind,
            ExternalTableSpec,
        )

        spec = ExternalTableSpec(
            name='ds.events',
            kind=ExternalTableKind.TEMP_EXTERNAL,
            uris=('gs://lake-bucket/events/*.parquet',),
            source_format=ExternalTableFormat.PARQUET,
            location='us-central1',
        )
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT event_id FROM events',
                sources={'events': BQ_EVENTS},
                execution_engine=BQ,
                endpoint_capabilities={'bq': BQ_CAPS},
                external_tables={'events': spec},
            )
        )

        assert plan.is_allowed is True
        ext = plan.source_bindings[0].external_table_plan
        assert ext is not None
        assert ext.is_temporary is True
        assert ext.temp_table_name is not None
        assert ext.create_sql is not None
        assert ext.create_sql.startswith(
            f'CREATE TEMP EXTERNAL TABLE `{ext.temp_table_name}`'
        )
        assert ext.drop_sql == f'DROP TABLE IF EXISTS `{ext.temp_table_name}`'
        assert plan.executable_sql is not None
        assert ext.temp_table_name in plan.executable_sql

    def test_non_bigquery_engine_rejects_bq_external_source(self) -> None:
        from airsql.planner.external_tables import (  # noqa: PLC0415
            ExternalTableFormat,
            ExternalTableKind,
            ExternalTableSpec,
        )

        spec = ExternalTableSpec(
            name='ds.events',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=('gs://lake-bucket/events/*.parquet',),
            source_format=ExternalTableFormat.PARQUET,
            location='us-central1',
        )
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT event_id FROM events',
                sources={'events': BQ_EVENTS},
                execution_engine=PG,
                endpoint_capabilities={'pg': PG_CAPS, 'bq': BQ_CAPS},
                external_tables={'events': spec},
            )
        )

        assert plan.is_allowed is False
        assert plan.source_bindings[0].placement is PlacementKind.REJECTED
        assert any('only be read in place on BigQuery' in r for r in plan.reasons)

    @pytest.mark.parametrize(
        'write_mode',
        [None, 'append', 'replace'],
    )
    @pytest.mark.parametrize(
        ('kind', 'source_format', 'conn_id'),
        [
            ('standard_external', 'parquet', None),
            ('biglake_iceberg_external', 'iceberg', _BL_CONN),
        ],
    )
    def test_destination_external_table_rejects_read_only_targets(
        self,
        kind: str,
        source_format: str,
        conn_id: str | None,
        write_mode: str | None,
    ) -> None:
        from airsql.planner.external_tables import (  # noqa: PLC0415
            ExternalTableKind,
            ExternalTableSpec,
        )

        dst_spec = ExternalTableSpec(
            name='ds.out',
            kind=ExternalTableKind(kind),
            uris=('gs://lake-bucket/out/',),
            source_format=source_format,
            connection_id=conn_id,
            location='us-central1',
        )
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT event_id FROM events',
                sources={'events': BQ_EVENTS},
                destination=BQ_OUT,
                execution_engine=BQ,
                endpoint_capabilities={'bq': BQ_CAPS},
                write_mode=write_mode,
                destination_external_table=dst_spec,
            )
        )

        assert plan.is_allowed is False
        assert plan.destination is not None
        assert plan.destination.placement is PlacementKind.REJECTED
        assert any('read_only_write_target' in r for r in plan.reasons)

    def test_destination_managed_iceberg_allowed(self) -> None:
        from airsql.planner.external_tables import (  # noqa: PLC0415
            ExternalTableFormat,
            ExternalTableKind,
            ExternalTableSpec,
        )

        dst_spec = ExternalTableSpec(
            name='ds.out',
            kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            uris=('gs://lake-bucket/out/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=self._BL_CONN,
            location='us-central1',
        )
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT event_id FROM events',
                sources={'events': BQ_EVENTS},
                destination=BQ_OUT,
                execution_engine=BQ,
                endpoint_capabilities={'bq': BQ_CAPS},
                write_mode='append',
                destination_external_table=dst_spec,
            )
        )

        assert plan.is_allowed is True
        assert plan.destination is not None
        assert plan.destination.external_table_plan is not None
        assert plan.destination.external_table_plan.is_allowed is True


class TestTrinoAndLocalDuckDBPlanning:
    """Offline planning for Trino catalog federation and bounded local DuckDB."""

    def test_trino_catalog_mapping_plans_federated_read_and_rewrites_sql(
        self,
    ) -> None:
        trino_caps = ConnectorCapabilities(
            conn_id='trino',
            engine=EngineKind.TRINO,
            provider_available=CapabilityState.SUPPORTED,
        )
        trino_out = Table(
            conn_id='trino', table_name='iceberg.analytics.joined', db_type='trino'
        )
        mapping_a = TrinoCatalogMapping(
            source_conn_id='pg',
            trino_conn_id='trino',
            catalog='pg_cat',
            schema='public',
            table='orders',
        )
        mapping_b = TrinoCatalogMapping(
            source_conn_id='pg',
            trino_conn_id='trino',
            catalog='pg_alt',
            schema='public',
            table='orders',
        )

        policy = PlannerPolicy(
            movement=MovementMode.FEDERATED_ONLY, allow_federation=True
        )

        plan_a = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql=ORDERS_SQL,
                sources={'orders': PG_ORDERS},
                destination=trino_out,
                execution_engine='trino',
                authored_dialect=PG,
                write_mode='append',
                planner_policy=policy,
                endpoint_capabilities={'pg': PG_CAPS, 'trino': trino_caps},
                trino_catalogs={'orders': mapping_a},
            )
        )
        plan_b = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql=ORDERS_SQL,
                sources={'orders': PG_ORDERS},
                destination=trino_out,
                execution_engine='trino',
                authored_dialect=PG,
                write_mode='append',
                planner_policy=policy,
                endpoint_capabilities={'pg': PG_CAPS, 'trino': trino_caps},
                trino_catalogs={'orders': mapping_b},
            )
        )

        assert plan_a.is_allowed is True
        binding = plan_a.source_bindings[0]
        assert binding.placement is PlacementKind.FEDERATED_READ
        assert binding.movement_required is False
        assert 'trino_catalog_plan' in plan_a.explain()
        assert 'pg_cat' in plan_a.explain()
        assert plan_a.executable_sql is not None
        assert '"pg_cat"."public"."orders"' in plan_a.executable_sql
        assert plan_a.fingerprint.digest != plan_b.fingerprint.digest

    def test_local_duckdb_approved_file_in_place_and_rejections(
        self, tmp_path: Path
    ) -> None:
        duck_caps = ConnectorCapabilities(
            conn_id='duck_local',
            engine=EngineKind.DUCKDB,
            provider_available=CapabilityState.SUPPORTED,
        )
        duck_src = Table(conn_id='duck_local', table_name='events', db_type='duckdb')
        duck_out = Table(conn_id='duck_local', table_name='out', db_type='duckdb')
        local_file = LocalFileSource(
            name='events',
            paths=(str(tmp_path / 'events.parquet'),),
            file_format='parquet',
        )
        duck_policy = DuckDBExecutionPolicy(
            allowed_directories=(tmp_path,),
            available_os_memory_mb=1024,
        )
        planner_policy = PlannerPolicy(
            movement=MovementMode.ALLOW,
            bounded_local=BoundedLocalPolicy(
                enabled=True, max_rows=100, max_bytes=102400
            ),
        )

        ok_plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT id FROM events',
                sources={'events': duck_src},
                execution_engine=duck_caps,
                planner_policy=planner_policy,
                endpoint_capabilities={'duck_local': duck_caps},
                local_file_sources={'events': local_file},
                duckdb_policy=duck_policy,
            )
        )
        assert ok_plan.is_allowed is True
        assert ok_plan.source_bindings[0].placement is PlacementKind.IN_PLACE

        remote_plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT id FROM orders',
                sources={'orders': PG_ORDERS},
                execution_engine=duck_caps,
                authored_dialect=PG,
                planner_policy=planner_policy,
                endpoint_capabilities={'pg': PG_CAPS, 'duck_local': duck_caps},
                duckdb_policy=duck_policy,
            )
        )
        assert remote_plan.is_allowed is False
        assert remote_plan.source_bindings[0].placement is PlacementKind.REJECTED
        assert any(
            'implicit_local_download_forbidden' in reason
            for reason in remote_plan.reasons
        )

        dst_plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT id FROM events',
                sources={'events': duck_src},
                destination=duck_out,
                execution_engine=duck_caps,
                write_mode='append',
                planner_policy=planner_policy,
                endpoint_capabilities={'duck_local': duck_caps},
                local_file_sources={'events': local_file},
                duckdb_policy=duck_policy,
            )
        )
        assert dst_plan.is_allowed is False
        assert dst_plan.destination is not None
        assert dst_plan.destination.placement is PlacementKind.REJECTED
