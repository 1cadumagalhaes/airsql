"""Offline unit tests for BigQuery EXTERNAL_QUERY federation planning (#63)."""

from __future__ import annotations

import json
import socket
import sqlite3
import subprocess
import sys
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk.bases.hook import BaseHook

from airsql.analysis.types import SQLAnalysisError, SQLParseError, TableIdentifier
from airsql.planner.capabilities import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
)
from airsql.planner.cross_engine import (
    CrossEnginePlanRequest,
    PlacementKind,
    SourceBindingPlan,
    plan_cross_engine_sql,
)
from airsql.planner.cross_engine_exec import build_remote_extract_sql
from airsql.planner.federation import (
    FederatedSourcePlan,
    FederationPlanError,
    FederationRejectionCode,
    InvalidFederationConnectionError,
    build_external_query_sql,
    escape_bigquery_string_literal,
    parse_bigquery_connection_id,
    plan_bigquery_federated_source,
    quote_postgres_identifier,
    rewrite_sql_with_external_queries,
    validate_postgres_to_bigquery_type,
)
from airsql.planner.policies import MovementMode, PlannerPolicy
from airsql.planner.pushdown import SourceOptimizationPlan
from airsql.schema import CanonicalType, ColumnSpec, SchemaSpec
from tests.fixtures.federation_fixtures import (
    ALLOYDB_BQ_CONN_DOTTED,
    ALLOYDB_BQ_CONN_RESOURCE,
    ALLOYDB_SOURCE_CONN_ID,
    BQ_STRING_ESCAPE_CASES,
    BQ_TARGET_CONN_ID,
    CLOUDSQL_BQ_CONN_DOTTED,
    CLOUDSQL_BQ_CONN_RESOURCE,
    CLOUDSQL_SOURCE_CONN_ID,
    DEFAULT_REGION,
    DEFAULT_REQUIRED_IAM_ROLES,
    MIXED_CUSTOMER_SCHEMA,
    OTHER_REGION,
    PARITY_DATASET_CASES,
    PG_IDENTIFIER_QUOTE_CASES,
    SAFE_CUSTOMER_SCHEMA,
    SUPPORTED_PG_TO_BQ_TYPES,
    UNSUPPORTED_PG_TO_BQ_TYPES,
    IdentifierQuoteCase,
    StringEscapeCase,
    SupportedTypeCase,
    UnsupportedTypeCase,
    make_alloydb_mapping,
    make_alloydb_source_caps,
    make_bq_target_caps,
    make_bq_target_table,
    make_cloudsql_mapping,
    make_cloudsql_source_caps,
    make_pg_source_table,
    make_staging_route,
)

if TYPE_CHECKING:
    from airsql.table import Table


@pytest.fixture(autouse=True)
def _strict_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forbid network sockets and Airflow connection lookups in all unit tests."""

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            f'offline federation test attempted I/O: args={args!r}, kwargs={kwargs!r}'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)


def _rejection_codes(plan: FederatedSourcePlan) -> set[FederationRejectionCode]:
    return {rej.code for rej in plan.rejections}


def _make_opt_plan(
    *,
    binding_name: str = 'customers',
    table_name: str = 'crm.customers',
    projected_columns: tuple[str, ...] = ('customer_id', 'customer_name'),
    required_columns: tuple[str, ...] | None = None,
    predicate_columns: tuple[str, ...] = (),
    pushed_predicates: tuple[str, ...] = (),
    projection_pruned: bool = True,
    available_columns: tuple[str, ...] = tuple(MIXED_CUSTOMER_SCHEMA),
    projection_reason: str = 'pruned unused columns',
) -> SourceOptimizationPlan:
    return SourceOptimizationPlan(
        source=TableIdentifier.parse(table_name, dialect='postgres'),
        alias='c',
        binding_name=binding_name,
        dialect='postgres',
        available_columns=available_columns,
        projected_columns=projected_columns,
        required_columns=required_columns
        if required_columns is not None
        else projected_columns,
        predicate_columns=predicate_columns,
        projection_pruned=projection_pruned,
        projection_reason=projection_reason,
        pushed_predicates=pushed_predicates,
    )


def test_fixtures_and_federation_keep_sqlglot_lazy() -> None:
    script = (
        'import sys; '
        'import tests.fixtures.federation_fixtures; '
        'import airsql.planner.federation; '
        "assert 'sqlglot' not in sys.modules, 'sqlglot eagerly imported'"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


class TestSourceTypesAndSymmetry:
    """Cloud SQL PostgreSQL and AlloyDB source types and symmetric mismatches."""

    @pytest.mark.parametrize(
        ('source_caps_fn', 'mapping_fn', 'conn_id', 'expected_type'),
        [
            (
                make_cloudsql_source_caps,
                make_cloudsql_mapping,
                CLOUDSQL_SOURCE_CONN_ID,
                FederationSourceType.CLOUD_SQL_POSTGRES,
            ),
            (
                make_alloydb_source_caps,
                make_alloydb_mapping,
                ALLOYDB_SOURCE_CONN_ID,
                FederationSourceType.ALLOYDB_POSTGRES,
            ),
        ],
    )
    def test_explicit_and_inferred_source_types(
        self,
        source_caps_fn: Any,
        mapping_fn: Any,
        conn_id: str,
        expected_type: FederationSourceType,
    ) -> None:
        table = make_pg_source_table(conn_id=conn_id)
        explicit_plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=table,
            source_caps=source_caps_fn(),
            target_caps=make_bq_target_caps(),
            mapping=mapping_fn(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert explicit_plan.is_allowed is True
        assert explicit_plan.source_type is expected_type
        assert explicit_plan.source_type_inferred is False
        assert explicit_plan.external_query_sql is not None
        assert explicit_plan.require_allowed() is explicit_plan

        inferred_plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=table,
            source_caps=source_caps_fn(),
            target_caps=make_bq_target_caps(),
            mapping=mapping_fn(source_type=None),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert inferred_plan.is_allowed is True
        assert inferred_plan.source_type is expected_type
        assert inferred_plan.source_type_inferred is True

    @pytest.mark.parametrize(
        ('source_caps_fn', 'mapping_fn', 'conn_id', 'wrong_type', 'expected_hint'),
        [
            (
                make_alloydb_source_caps,
                make_alloydb_mapping,
                ALLOYDB_SOURCE_CONN_ID,
                FederationSourceType.CLOUD_SQL_POSTGRES,
                'ALLOYDB_POSTGRES',
            ),
            (
                make_cloudsql_source_caps,
                make_cloudsql_mapping,
                CLOUDSQL_SOURCE_CONN_ID,
                FederationSourceType.ALLOYDB_POSTGRES,
                'EngineKind.ALLOYDB',
            ),
        ],
    )
    def test_symmetric_source_type_mismatch_rejected(
        self,
        source_caps_fn: Any,
        mapping_fn: Any,
        conn_id: str,
        wrong_type: FederationSourceType,
        expected_hint: str,
    ) -> None:
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(conn_id=conn_id),
            source_caps=source_caps_fn(),
            target_caps=make_bq_target_caps(),
            mapping=mapping_fn(source_type=wrong_type),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert plan.is_allowed is False
        assert FederationRejectionCode.SOURCE_TYPE_MISMATCH in _rejection_codes(plan)
        mismatch = next(
            r
            for r in plan.rejections
            if r.code is FederationRejectionCode.SOURCE_TYPE_MISMATCH
        )
        assert mismatch.remediation is not None
        assert expected_hint in mismatch.remediation
        with pytest.raises(FederationPlanError):
            plan.require_allowed()


class TestConnectionMappingAndEngines:
    """Explicit BigQuery connection ID parsing, validation, and mapping checks."""

    @pytest.mark.parametrize(
        ('resource_form', 'dotted_form'),
        [
            (CLOUDSQL_BQ_CONN_RESOURCE, CLOUDSQL_BQ_CONN_DOTTED),
            (ALLOYDB_BQ_CONN_RESOURCE, ALLOYDB_BQ_CONN_DOTTED),
        ],
    )
    def test_resource_and_dotted_forms_normalize_identically(
        self,
        resource_form: str,
        dotted_form: str,
    ) -> None:
        from_resource = parse_bigquery_connection_id(resource_form)
        from_dotted = parse_bigquery_connection_id(dotted_form)
        upper_region = parse_bigquery_connection_id(
            dotted_form.replace('us-central1', 'US-CENTRAL1')
        )
        assert from_resource == from_dotted == upper_region
        assert from_resource.resource_name == resource_form
        assert from_resource.normalized_id == dotted_form

    @pytest.mark.parametrize(
        'bad_conn_id',
        [
            '',
            'cloudsql-crm-pg',
            'acme-analytics.cloudsql-crm-pg',
            'a.b.c.d',
            'projects/acme-analytics/connections/cloudsql-crm-pg',
            'projects/acme-analytics/locations/us-central1/connections/c1/extra',
            'projects/acme-analytics/locations/../connections/c1',
            "projects/acme-analytics/locations/us-central1/connections/c1' OR 1=1;--",
            'projects/acme-analytics/locations/us-central1/connections/c1\x00x',
            'projects/acme-analytics/locations/us central1/connections/c1',
            'postgresql://admin:hunter2@db.internal/crm',
            'password=supersecret_value',
            'token=my_secret_token',
        ],
    )
    def test_invalid_connection_ids_rejected_and_redacted(
        self,
        bad_conn_id: str,
    ) -> None:
        with pytest.raises(InvalidFederationConnectionError) as exc_info:
            parse_bigquery_connection_id(bad_conn_id)
        message = str(exc_info.value)
        assert 'hunter2' not in message
        assert 'supersecret_value' not in message
        assert 'my_secret_token' not in message

    def test_airflow_conn_id_reused_as_federation_conn_rejected(self) -> None:
        mapping = make_cloudsql_mapping(federation_conn_id=CLOUDSQL_SOURCE_CONN_ID)
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=mapping,
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert plan.is_allowed is False
        assert FederationRejectionCode.INVALID_CONNECTION_ID in _rejection_codes(plan)

    def test_missing_unapproved_and_unsupported_mechanism(self) -> None:
        base_kwargs: dict[str, Any] = {
            'binding_name': 'customers',
            'source_table': make_pg_source_table(),
            'source_caps': make_cloudsql_source_caps(),
            'target_caps': make_bq_target_caps(),
            'policy': PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            'source_schema': SAFE_CUSTOMER_SCHEMA,
        }
        missing = plan_bigquery_federated_source(**base_kwargs, mapping=None)
        assert FederationRejectionCode.MISSING_MAPPING in _rejection_codes(missing)

        unapproved = plan_bigquery_federated_source(
            **base_kwargs, mapping=make_cloudsql_mapping(approved=False)
        )
        assert FederationRejectionCode.UNAPPROVED_MAPPING in _rejection_codes(
            unapproved
        )

        wrong_mech = plan_bigquery_federated_source(
            **base_kwargs,
            mapping=make_cloudsql_mapping(mechanism=FederationMechanism.POSTGRES_FDW),
        )
        assert FederationRejectionCode.UNSUPPORTED_MECHANISM in _rejection_codes(
            wrong_mech
        )

    def test_unsupported_source_and_target_engines(self) -> None:
        bad_source = plan_bigquery_federated_source(
            binding_name='events',
            source_table=make_bq_target_table(conn_id='bq_src'),
            source_caps=make_bq_target_caps(conn_id='bq_src'),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(source_conn_id='bq_src'),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
        )
        assert FederationRejectionCode.UNSUPPORTED_SOURCE_ENGINE in _rejection_codes(
            bad_source
        )

        bad_target = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_cloudsql_source_caps(conn_id='pg_target'),
            mapping=make_cloudsql_mapping(target_conn_id='pg_target'),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
        )
        assert FederationRejectionCode.UNSUPPORTED_TARGET_ENGINE in _rejection_codes(
            bad_target
        )


class TestIamAndPolicyFailClosed:
    """No IAM provisioning and no silent policy fallback to staging."""

    def test_provisions_iam_always_false_and_roles_declared(self) -> None:
        with pytest.raises(ValueError, match='never provisions IAM'):
            FederatedSourcePlan(
                is_allowed=True,
                binding_name='customers',
                source_table=make_pg_source_table(),
                source_conn_id=CLOUDSQL_SOURCE_CONN_ID,
                target_conn_id=BQ_TARGET_CONN_ID,
                provisions_iam=True,
            )

        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert plan.provisions_iam is False
        assert plan.required_iam_roles == DEFAULT_REQUIRED_IAM_ROLES

    def test_policy_denied_when_federation_disabled_or_movement_deny(self) -> None:
        denied_flag = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.ALLOW, allow_federation=False),
        )
        assert FederationRejectionCode.POLICY_DENIED in _rejection_codes(denied_flag)

        denied_mode = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.DENY),
        )
        assert FederationRejectionCode.POLICY_DENIED in _rejection_codes(denied_mode)

    @pytest.mark.parametrize(
        ('mapping_override', 'expected_code'),
        [
            (
                make_cloudsql_mapping(federation_conn_id='bare_conn'),
                'invalid_connection_id',
            ),
            (
                make_cloudsql_mapping(approved=False),
                'unapproved_mapping',
            ),
            (
                make_cloudsql_mapping(
                    source_type=FederationSourceType.ALLOYDB_POSTGRES
                ),
                'source_type_mismatch',
            ),
        ],
    )
    def test_rejected_federation_never_silently_switches_to_staging(
        self,
        mapping_override: FederationMapping,
        expected_code: str,
    ) -> None:
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT customer_id FROM customers',
                sources={'customers': make_pg_source_table()},
                execution_engine=ConnectorCapabilities(
                    conn_id=BQ_TARGET_CONN_ID,
                    engine=EngineKind.BIGQUERY,
                    region=DEFAULT_REGION,
                ),
                endpoint_capabilities={
                    CLOUDSQL_SOURCE_CONN_ID: ConnectorCapabilities(
                        conn_id=CLOUDSQL_SOURCE_CONN_ID,
                        engine=EngineKind.POSTGRES,
                        region=DEFAULT_REGION,
                    ),
                },
                planner_policy=PlannerPolicy(
                    movement=MovementMode.ALLOW,
                    allow_federation=True,
                ),
                federation_mappings=(mapping_override,),
                staging_routes=(make_staging_route(),),
                schemas={'customers': SAFE_CUSTOMER_SCHEMA},
            )
        )
        binding = plan.source_bindings[0]
        assert plan.is_allowed is False
        assert binding.placement is PlacementKind.REJECTED
        assert binding.selected_route is None
        assert plan.dependencies.required_staging_buckets == ()
        assert any(expected_code in r for r in binding.reasons)
        assert any('allow_federation=False' in r for r in binding.reasons)

    def test_explicit_allow_federation_false_allows_staging(self) -> None:
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT customer_id FROM customers',
                sources={'customers': make_pg_source_table()},
                execution_engine=ConnectorCapabilities(
                    conn_id=BQ_TARGET_CONN_ID,
                    engine=EngineKind.BIGQUERY,
                    region=DEFAULT_REGION,
                ),
                endpoint_capabilities={
                    CLOUDSQL_SOURCE_CONN_ID: ConnectorCapabilities(
                        conn_id=CLOUDSQL_SOURCE_CONN_ID,
                        engine=EngineKind.POSTGRES,
                        region=DEFAULT_REGION,
                    ),
                },
                planner_policy=PlannerPolicy(
                    movement=MovementMode.ALLOW,
                    allow_federation=False,
                ),
                federation_mappings=(make_cloudsql_mapping(),),
                staging_routes=(make_staging_route(),),
                schemas={'customers': SAFE_CUSTOMER_SCHEMA},
            )
        )
        binding = plan.source_bindings[0]
        assert plan.is_allowed is True
        assert binding.placement is PlacementKind.STAGED_MOVE
        assert binding.movement_required is True
        assert binding.staging_route is not None
        assert plan.dependencies.required_staging_buckets == (
            'gs://acme-analytics-staging',
        )


class TestRegionChecks:
    """Same-region, normalization, mandatory co-location, and unknown region rules."""

    def test_same_region_and_normalization_pass(self) -> None:
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(region='  US-CENTRAL1 '),
            target_caps=make_bq_target_caps(region='US-CENTRAL1'),
            mapping=make_cloudsql_mapping(region='Us-Central1'),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert plan.is_allowed is True
        assert not plan.rejections

    def test_source_target_mismatch_respects_allow_cross_region(self) -> None:
        blocked = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(region=OTHER_REGION),
            target_caps=make_bq_target_caps(region=DEFAULT_REGION),
            mapping=make_cloudsql_mapping(region=DEFAULT_REGION),
            policy=PlannerPolicy(
                movement=MovementMode.FEDERATED_ONLY, allow_cross_region=False
            ),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert blocked.is_allowed is False
        assert FederationRejectionCode.REGION_MISMATCH in _rejection_codes(blocked)

        allowed = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(region=OTHER_REGION),
            target_caps=make_bq_target_caps(region=DEFAULT_REGION),
            mapping=make_cloudsql_mapping(region=DEFAULT_REGION),
            policy=PlannerPolicy(
                movement=MovementMode.FEDERATED_ONLY, allow_cross_region=True
            ),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert allowed.is_allowed is True

    def test_connection_mismatch_with_target_or_mapping_always_rejected(self) -> None:
        conn_vs_target = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(region=DEFAULT_REGION),
            target_caps=make_bq_target_caps(region=OTHER_REGION),
            mapping=make_cloudsql_mapping(region=DEFAULT_REGION),
            policy=PlannerPolicy(
                movement=MovementMode.FEDERATED_ONLY, allow_cross_region=True
            ),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert conn_vs_target.is_allowed is False
        assert any(r.subject == 'connection:target' for r in conn_vs_target.rejections)

        conn_vs_mapping = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(region=DEFAULT_REGION),
            target_caps=make_bq_target_caps(region=DEFAULT_REGION),
            mapping=make_cloudsql_mapping(region=OTHER_REGION),
            policy=PlannerPolicy(
                movement=MovementMode.FEDERATED_ONLY, allow_cross_region=True
            ),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert conn_vs_mapping.is_allowed is False
        assert any(
            r.subject == 'connection:mapping' for r in conn_vs_mapping.rejections
        )

    def test_unknown_region_warns_by_default_and_rejects_when_required(self) -> None:
        warned = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(region=DEFAULT_REGION),
            target_caps=make_bq_target_caps(region=None),
            mapping=make_cloudsql_mapping(region=DEFAULT_REGION),
            policy=PlannerPolicy(
                movement=MovementMode.FEDERATED_ONLY, require_known_region=False
            ),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert warned.is_allowed is True
        assert any('Target BigQuery region is unknown' in w for w in warned.warnings)

        rejected = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(region=DEFAULT_REGION),
            target_caps=make_bq_target_caps(region=None),
            mapping=make_cloudsql_mapping(region=None),
            policy=PlannerPolicy(
                movement=MovementMode.FEDERATED_ONLY, require_known_region=True
            ),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        assert rejected.is_allowed is False
        subjects = {
            r.subject
            for r in rejected.rejections
            if r.code is FederationRejectionCode.UNKNOWN_REGION
        }
        assert {'target', 'mapping'}.issubset(subjects)


class TestPostgresToBigQueryTypes:
    """PG->BQ type compatibility matrix, pruning interaction, and strict schema."""

    @pytest.mark.parametrize('case', SUPPORTED_PG_TO_BQ_TYPES, ids=lambda c: c.pg_type)
    def test_supported_types(self, case: SupportedTypeCase) -> None:
        bq_type, reason, warning = validate_postgres_to_bigquery_type(case.pg_type)
        assert bq_type == case.expected_bq_type
        assert reason is None
        if case.expects_warning:
            assert warning is not None
        else:
            assert warning is None

    @pytest.mark.parametrize(
        'case', UNSUPPORTED_PG_TO_BQ_TYPES, ids=lambda c: c.pg_type or 'empty'
    )
    def test_unsupported_types_fail_closed(self, case: UnsupportedTypeCase) -> None:
        bq_type, reason, warning = validate_postgres_to_bigquery_type(case.pg_type)
        assert bq_type is None
        assert warning is None
        assert reason is not None
        assert case.reason_hint.lower() in reason.lower()

    def test_pruned_unsupported_column_allowed_but_selected_or_star_rejected(
        self,
    ) -> None:
        pruned_ok = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=MIXED_CUSTOMER_SCHEMA,
            optimization_plans=(
                _make_opt_plan(projected_columns=('customer_id', 'metadata')),
            ),
        )
        assert pruned_ok.is_allowed is True
        assert any('metadata' in w for w in pruned_ok.warnings)
        assert 'last_ip' not in (pruned_ok.remote_sql or '')

        selected_bad = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=MIXED_CUSTOMER_SCHEMA,
            optimization_plans=(
                _make_opt_plan(projected_columns=('customer_id', 'last_ip')),
            ),
        )
        assert selected_bad.is_allowed is False
        assert FederationRejectionCode.UNSUPPORTED_TYPE in _rejection_codes(
            selected_bad
        )

        star_bad = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=MIXED_CUSTOMER_SCHEMA,
            optimization_plans=(),
        )
        assert star_bad.is_allowed is False
        assert FederationRejectionCode.UNSUPPORTED_TYPE in _rejection_codes(star_bad)

    def test_strict_type_validation_and_schemaspec_input(self) -> None:
        unknown_strict = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=None,
            strict_type_validation=True,
        )
        assert unknown_strict.is_allowed is False
        assert FederationRejectionCode.UNKNOWN_SCHEMA in _rejection_codes(
            unknown_strict
        )

        missing_col = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema={'customer_id': 'integer'},
            optimization_plans=(
                _make_opt_plan(projected_columns=('customer_id', 'region')),
            ),
            strict_type_validation=True,
        )
        assert missing_col.is_allowed is False
        assert FederationRejectionCode.UNKNOWN_SCHEMA in _rejection_codes(missing_col)

        spec = SchemaSpec(
            columns=(
                ColumnSpec(
                    name='id', canonical_type=CanonicalType.INT64, raw_type='bigint'
                ),
                ColumnSpec(
                    name='note', canonical_type=CanonicalType.STRING, raw_type='text'
                ),
            )
        )
        spec_plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=spec,
            strict_type_validation=True,
        )
        assert spec_plan.is_allowed is True
        assert [c.bigquery_type for c in spec_plan.column_type_checks] == [
            'INT64',
            'STRING',
        ]


class TestQuotingSafetyAndRewriting:
    """Identifier quoting, literal escaping, SQL guards, and AST rewriting."""

    @pytest.mark.parametrize('case', PG_IDENTIFIER_QUOTE_CASES)
    def test_quote_postgres_identifier(self, case: IdentifierQuoteCase) -> None:
        assert (
            quote_postgres_identifier(case.identifier, force_quote=case.force_quote)
            == case.expected_quoted
        )

    def test_quote_postgres_identifier_rejects_empty_and_nul(self) -> None:
        with pytest.raises(ValueError, match='non-empty'):
            quote_postgres_identifier('')
        with pytest.raises(ValueError, match='NUL'):
            quote_postgres_identifier('bad\x00col')

    @pytest.mark.parametrize('case', BQ_STRING_ESCAPE_CASES)
    def test_escape_bigquery_string_literal(self, case: StringEscapeCase) -> None:
        assert escape_bigquery_string_literal(case.raw) == case.expected_literal

    def test_escape_bigquery_string_literal_rejects_bad_input(self) -> None:
        with pytest.raises(TypeError, match='string'):
            escape_bigquery_string_literal(cast('Any', 123))
        with pytest.raises(ValueError, match='NUL'):
            escape_bigquery_string_literal('abc\x00def')

    @pytest.mark.parametrize(
        'unsafe_sql',
        [
            '',
            'SELECT 1; SELECT 2',
            'DROP TABLE crm.customers',
            'DELETE FROM crm.customers WHERE id = 1',
            'SELECT 1\x00FROM crm.customers',
            'SELECT * FROM crm.customers WHERE',
        ],
    )
    def test_build_external_query_sql_guards_unsafe_sql(self, unsafe_sql: str) -> None:
        with pytest.raises(ValueError):
            build_external_query_sql(CLOUDSQL_BQ_CONN_RESOURCE, unsafe_sql)

    def test_build_external_query_sql_redacts_secrets_on_error(self) -> None:
        with pytest.raises(ValueError) as exc_info:
            build_external_query_sql(
                CLOUDSQL_BQ_CONN_RESOURCE,
                'DROP TABLE crm.customers -- password=top_secret_pw',
            )
        assert 'top_secret_pw' not in str(exc_info.value)

    @pytest.mark.parametrize(
        ('source_caps_fn', 'mapping_fn', 'conn_id', 'expected_conn_resource'),
        [
            (
                make_cloudsql_source_caps,
                make_cloudsql_mapping,
                CLOUDSQL_SOURCE_CONN_ID,
                CLOUDSQL_BQ_CONN_RESOURCE,
            ),
            (
                make_alloydb_source_caps,
                make_alloydb_mapping,
                ALLOYDB_SOURCE_CONN_ID,
                ALLOYDB_BQ_CONN_RESOURCE,
            ),
        ],
    )
    def test_external_query_multi_predicate_and_escaping(
        self,
        source_caps_fn: Any,
        mapping_fn: Any,
        conn_id: str,
        expected_conn_resource: str,
    ) -> None:
        opt = _make_opt_plan(
            projected_columns=('customer_id', 'customer_name'),
            predicate_columns=('customer_name', 'region'),
            pushed_predicates=("customer_name = 'O''Reilly'", "region = 'us'"),
        )
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(
                conn_id=conn_id, table_name='crm."order-items"'
            ),
            source_caps=source_caps_fn(),
            target_caps=make_bq_target_caps(),
            mapping=mapping_fn(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
            optimization_plans=(opt,),
        )
        assert plan.is_allowed is True
        assert plan.remote_sql is not None
        assert 'crm."order-items"' in plan.remote_sql
        assert "(customer_name = 'O''Reilly') AND (region = 'us')" in plan.remote_sql
        assert plan.external_query_sql is not None
        assert f"EXTERNAL_QUERY('{expected_conn_resource}', " in plan.external_query_sql
        assert "O\\'\\'Reilly" in plan.external_query_sql

    def test_parameterized_predicate_retained_literal_collapsed(self) -> None:
        opt = _make_opt_plan(
            projected_columns=('customer_id', 'customer_name'),
            predicate_columns=('region', 'lifetime_value'),
            pushed_predicates=(
                "region = 'us'",
                'lifetime_value >= %(min_ltv)s',
            ),
        )
        table = make_pg_source_table()
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=table,
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
            optimization_plans=(opt,),
        )
        assert plan.is_allowed is True
        assert plan.pushed_predicates == ("region = 'us'",)
        assert plan.retained_predicates == ('lifetime_value >= %(min_ltv)s',)
        assert 'lifetime_value' in plan.projected_columns
        assert plan.remote_sql is not None
        assert '%(min_ltv)s' not in plan.remote_sql

        # Subquery with ONLY pushed literal predicate collapses into EXTERNAL_QUERY AS alias
        collapsible_sql = (
            'SELECT c.customer_id FROM '
            "(SELECT customer_id FROM crm.customers WHERE region = 'us') AS c"
        )
        collapsed = rewrite_sql_with_external_queries(
            collapsible_sql,
            {'customers': plan},
            sources={'customers': table},
        )
        assert isinstance(collapsed, str)
        assert 'EXTERNAL_QUERY(' in collapsed
        assert 'SELECT customer_id FROM' not in collapsed

        # Subquery with retained parameterized predicate keeps WHERE on BigQuery side
        retained_sql = (
            'SELECT c.customer_id FROM '
            '(SELECT customer_id, lifetime_value FROM crm.customers '
            "WHERE region = 'us' AND lifetime_value >= @min_ltv) AS c"
        )
        kept = rewrite_sql_with_external_queries(
            retained_sql,
            {'customers': plan},
            sources={'customers': table},
        )
        assert 'EXTERNAL_QUERY(' in kept
        assert '@min_ltv' in kept

    def test_cte_local_table_and_aliases_preserved(self) -> None:
        pg_table = make_pg_source_table()
        bq_local = make_bq_target_table(table_name='analytics.local_campaigns')
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=pg_table,
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        sql = (
            'WITH customers AS (SELECT 1 AS customer_id) '
            'SELECT c.customer_id, l.campaign_id '
            'FROM crm.customers AS c '
            'JOIN analytics.local_campaigns AS l ON c.customer_id = l.customer_id '
            'JOIN customers AS cte_c ON cte_c.customer_id = c.customer_id'
        )
        rewritten = rewrite_sql_with_external_queries(
            sql,
            {'customers': plan},
            sources={'customers': pg_table, 'local_campaigns': bq_local},
        )
        assert rewritten.count('EXTERNAL_QUERY(') == 1
        assert 'analytics.local_campaigns AS l' in rewritten
        assert 'WITH customers AS (SELECT 1 AS customer_id)' in rewritten
        assert 'JOIN customers AS cte_c' in rewritten

    def test_no_sqlglot_exception_leakage(self) -> None:
        pg_table = make_pg_source_table()
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=pg_table,
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
        )
        with pytest.raises((SQLAnalysisError, SQLParseError, ValueError)) as exc_info:
            rewrite_sql_with_external_queries(
                'SELECT FROM WHERE (((',
                {'customers': plan},
                sources={'customers': pg_table},
            )
        assert not type(exc_info.value).__module__.startswith('sqlglot')


class TestExplainRedactionFingerprintAndParity:
    """explain(), to_dict(), secret redaction, fingerprinting, and #62/#63 parity."""

    def test_explain_to_dict_and_secret_redaction(self) -> None:
        secret_pred = "note = 'postgresql://svc:super_secret_pw@db/prod'"  # noqa: S105
        opt = _make_opt_plan(
            projected_columns=('customer_id', 'customer_name'),
            pushed_predicates=(secret_pred,),
        )
        plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=make_pg_source_table(),
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
            optimization_plans=(opt,),
        )
        explained = plan.explain()
        payload = plan.to_dict()
        serialized = json.dumps(payload)

        assert 'ALLOWED' in explained
        assert 'super_secret_pw' not in explained
        assert 'super_secret_pw' not in serialized
        assert payload['provisions_iam'] is False
        assert payload['required_iam_roles'] == list(DEFAULT_REQUIRED_IAM_ROLES)

    def test_plan_fingerprint_sensitive_to_source_type_conn_and_policy(self) -> None:
        pg_src = make_pg_source_table(conn_id=CLOUDSQL_SOURCE_CONN_ID)
        alloy_src = make_pg_source_table(conn_id=ALLOYDB_SOURCE_CONN_ID)

        def _plan(
            src: Table,
            engine: EngineKind,
            mapping: FederationMapping,
            *,
            allow_federation: bool = True,
        ) -> Any:
            return plan_cross_engine_sql(
                CrossEnginePlanRequest(
                    sql='SELECT customer_id, customer_name FROM customers',
                    sources={'customers': src},
                    execution_engine=ConnectorCapabilities(
                        conn_id=BQ_TARGET_CONN_ID,
                        engine=EngineKind.BIGQUERY,
                        region=DEFAULT_REGION,
                    ),
                    endpoint_capabilities={
                        src.conn_id: ConnectorCapabilities(
                            conn_id=src.conn_id,
                            engine=engine,
                            region=DEFAULT_REGION,
                        ),
                    },
                    planner_policy=PlannerPolicy(
                        movement=MovementMode.ALLOW,
                        allow_federation=allow_federation,
                    ),
                    federation_mappings=(mapping,),
                    staging_routes=(make_staging_route(),),
                    schemas={'customers': SAFE_CUSTOMER_SCHEMA},
                )
            )

        cloudsql_plan = _plan(pg_src, EngineKind.POSTGRES, make_cloudsql_mapping())
        alloydb_plan = _plan(alloy_src, EngineKind.ALLOYDB, make_alloydb_mapping())
        alt_conn_plan = _plan(
            pg_src,
            EngineKind.POSTGRES,
            make_cloudsql_mapping(federation_conn_id=CLOUDSQL_BQ_CONN_DOTTED),
        )
        alt_id_plan = _plan(
            pg_src,
            EngineKind.POSTGRES,
            make_cloudsql_mapping(
                federation_conn_id='projects/acme-analytics/locations/us-central1/connections/cloudsql-crm-alt'
            ),
        )
        staging_plan = _plan(
            pg_src,
            EngineKind.POSTGRES,
            make_cloudsql_mapping(),
            allow_federation=False,
        )

        # Fingerprint changes with source_type, connection ID, and policy.
        # Note: cross_engine.py currently hashes raw federation_mappings strings,
        # so dotted vs resource forms of the same connection also diverge.
        assert cloudsql_plan.fingerprint.digest != alt_conn_plan.fingerprint.digest
        assert cloudsql_plan.fingerprint.digest != alloydb_plan.fingerprint.digest
        assert cloudsql_plan.fingerprint.digest != alt_id_plan.fingerprint.digest
        assert cloudsql_plan.fingerprint.digest != staging_plan.fingerprint.digest

    @pytest.mark.parametrize(('dataset_name', 'rows'), PARITY_DATASET_CASES)
    def test_row_for_row_parity_staging_vs_federation_offline(
        self,
        dataset_name: str,
        rows: tuple[tuple[Any, ...], ...],
    ) -> None:
        _ = dataset_name
        table = make_pg_source_table(table_name='crm.customers')
        opt = _make_opt_plan(
            projected_columns=('customer_id', 'customer_name', 'lifetime_value'),
            predicate_columns=('region',),
            pushed_predicates=("region = 'us'",),
        )
        binding = SourceBindingPlan(
            binding_name='customers',
            table_name=table.table_name,
            conn_id=table.conn_id,
            engine=EngineKind.POSTGRES,
            dialect='postgres',
            placement=PlacementKind.STAGED_MOVE,
        )
        stage_sql, _, _, pushed = build_remote_extract_sql(
            binding, table, (opt,), source_dialect='postgres'
        )
        fed_plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=table,
            source_caps=make_cloudsql_source_caps(),
            target_caps=make_bq_target_caps(),
            mapping=make_cloudsql_mapping(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
            optimization_plans=(opt,),
        )
        assert pushed is True
        assert fed_plan.is_allowed is True
        assert fed_plan.remote_sql is not None

        with sqlite3.connect(':memory:') as conn:
            conn.execute("ATTACH DATABASE ':memory:' AS crm")
            conn.execute(
                'CREATE TABLE crm.customers ('
                'customer_id INTEGER, customer_name TEXT, region TEXT, lifetime_value REAL'
                ')'
            )
            conn.executemany(
                'INSERT INTO crm.customers VALUES (?, ?, ?, ?)',
                rows,
            )
            stage_rows = conn.execute(stage_sql).fetchall()
            fed_rows = conn.execute(fed_plan.remote_sql).fetchall()
        assert fed_rows == stage_rows
