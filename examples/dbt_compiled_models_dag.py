"""Example Airflow 3 DAGs built from compiled dbt manifest artifacts (#52, #68).

Demonstrates two offline-inspectable AirSQL dbt patterns using the bundled
test fixtures with zero warehouse, network, subprocess, ``dbt``, ``cosmos``,
or ``sqlglot`` imports at module import time:

1. Same-engine dbt project (``dbt_compiled_models_example``): builds native
   ``DbtViewModelOperator`` (``stg_orders``) and ``DbtTableModelOperator``
   (``fct_customer_orders``) tasks directly from a validated compiled manifest
   with runtime SHA-256 verification and canonical Asset inlets/outlets.
2. Cross-engine dbt model (``dbt_cross_engine_revenue_example``): binds
   PostgreSQL ``public.customers`` and BigQuery ``analytics.orders`` to the
   compiled ``fct_customer_revenue`` model and exposes pure offline planner
   helpers for both staged (#62) and federated Cloud SQL (#63) plans.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from airflow.sdk import DAG

from airsql import Table
from airsql.dbt import (
    DbtBuildConfig,
    DbtCrossEngineModelConfig,
    build_dbt_tasks,
    load_dbt_project,
    plan_dbt_cross_engine_model,
)
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
)

if TYPE_CHECKING:
    from airsql.analysis.types import SchemaCatalogInput
    from airsql.planner import SQLExecutionPlan

_FIXTURES_ROOT = Path(__file__).resolve().parent.parent / 'tests' / 'fixtures'
DBT_PROJECT_ROOT = _FIXTURES_ROOT / 'dbt_project'
DBT_CROSS_ENGINE_ROOT = DBT_PROJECT_ROOT / 'cross_engine'

CROSS_ENGINE_MODEL_ID = 'model.airsql_cross.fct_customer_revenue'

PG_CUSTOMERS = Table(
    conn_id='pg_crm',
    table_name='public.customers',
    db_type='postgres',
)
BQ_ORDERS = Table(
    conn_id='bq_analytics',
    table_name='analytics.orders',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
BQ_CUSTOMER_REVENUE = Table(
    conn_id='bq_analytics',
    table_name='analytics.fct_customer_revenue',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

STAGING_ROUTE = StagingRoute(
    bucket='example-airsql-staging',
    scheme='gs',
    region='us-central1',
    formats=('parquet',),
    conn_id='bq_analytics',
)

PG_CAPS = ConnectorCapabilities(
    conn_id='pg_crm',
    engine=EngineKind.POSTGRES,
    region='us-central1',
)
BQ_CAPS = ConnectorCapabilities(
    conn_id='bq_analytics',
    engine=EngineKind.BIGQUERY,
    region='us-central1',
)

CLOUD_SQL_FEDERATION = FederationMapping(
    source_conn_id='pg_crm',
    target_conn_id='bq_analytics',
    federation_conn_id=(
        'projects/example-analytics/locations/us-central1/connections/cloudsql-crm'
    ),
    mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
    region='us-central1',
    approved=True,
    read_only=True,
    source_type=FederationSourceType.CLOUD_SQL_POSTGRES,
)

SOURCE_SCHEMAS: SchemaCatalogInput = {
    'source.airsql_cross.crm.customers': {
        'customer_id': 'bigint',
        'segment': 'text',
        'country': 'text',
        'email': 'text',
        'phone': 'text',
        'internal_notes': 'text',
    },
    'source.airsql_cross.analytics.orders': {
        'order_id': 'INT64',
        'customer_id': 'INT64',
        'status': 'STRING',
        'amount_usd': 'NUMERIC',
        'shipping_address': 'STRING',
        'promo_code': 'STRING',
    },
}

STAGED_POLICY = PlannerPolicy(
    movement=MovementMode.ALLOW,
    allow_federation=False,
    allow_staging=True,
    allow_cross_region=False,
    require_same_region_staging=True,
    max_staged_rows=500_000,
    max_staged_bytes=256 * 1024 * 1024,
)

FEDERATED_POLICY = PlannerPolicy(
    movement=MovementMode.FEDERATED_ONLY,
    allow_federation=True,
    allow_staging=False,
    allow_cross_region=False,
)

_CROSS_ENGINE_SOURCE_BINDINGS = {
    'source.airsql_cross.crm.customers': PG_CUSTOMERS,
    'source.airsql_cross.analytics.orders': BQ_ORDERS,
}


def _cross_engine_build_config(
    *,
    planner_policy: PlannerPolicy,
    staging_routes: tuple[StagingRoute, ...] = (),
    federation_mappings: tuple[FederationMapping, ...] = (),
) -> DbtBuildConfig:
    """Construct the cross-engine dbt build config for the bundled fixture."""
    return DbtBuildConfig(
        conn_id='bq_analytics',
        project='example-analytics',
        location='us-central1',
        verify_artifacts_at_runtime=True,
        cross_engine_models={
            CROSS_ENGINE_MODEL_ID: DbtCrossEngineModelConfig(
                execution_engine=BQ_CAPS,
                source_bindings=_CROSS_ENGINE_SOURCE_BINDINGS,
                destination=BQ_CUSTOMER_REVENUE,
                authored_dialect='bigquery',
                execution_dialect='bigquery',
                planner_policy=planner_policy,
                source_schemas=SOURCE_SCHEMAS,
                endpoint_capabilities={
                    'pg_crm': PG_CAPS,
                    'bq_analytics': BQ_CAPS,
                },
                staging_routes=staging_routes,
                federation_mappings=federation_mappings,
            ),
        },
    )


def build_cross_engine_dbt_staged_plan() -> SQLExecutionPlan:
    """Build an offline #62 staged cross-engine plan for ``fct_customer_revenue``."""
    loaded = load_dbt_project(DBT_CROSS_ENGINE_ROOT)
    config = _cross_engine_build_config(
        planner_policy=STAGED_POLICY,
        staging_routes=(STAGING_ROUTE,),
    )
    return plan_dbt_cross_engine_model(loaded, CROSS_ENGINE_MODEL_ID, config=config)


def build_cross_engine_dbt_federated_plan() -> SQLExecutionPlan:
    """Build an offline #63 federated Cloud SQL plan for ``fct_customer_revenue``."""
    loaded = load_dbt_project(DBT_CROSS_ENGINE_ROOT)
    config = _cross_engine_build_config(
        planner_policy=FEDERATED_POLICY,
        federation_mappings=(CLOUD_SQL_FEDERATION,),
    )
    return plan_dbt_cross_engine_model(loaded, CROSS_ENGINE_MODEL_ID, config=config)


with DAG(
    dag_id='dbt_compiled_models_example',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule='@daily',
    catchup=False,
    tags=['airsql', 'dbt', 'example'],
) as dbt_compiled_models_dag:
    dbt_task_graph = build_dbt_tasks(
        DBT_PROJECT_ROOT,
        config=DbtBuildConfig(
            conn_id='pg_analytics',
            verify_artifacts_at_runtime=True,
        ),
        dag=dbt_compiled_models_dag,
    )
    _ = dbt_task_graph

with DAG(
    dag_id='dbt_cross_engine_revenue_example',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule='@daily',
    catchup=False,
    tags=['airsql', 'dbt', 'cross-db', 'example'],
) as dbt_cross_engine_revenue_dag:
    cross_engine_dbt_graph = build_dbt_tasks(
        DBT_CROSS_ENGINE_ROOT,
        config=_cross_engine_build_config(
            planner_policy=STAGED_POLICY,
            staging_routes=(STAGING_ROUTE,),
        ),
        dag=dbt_cross_engine_revenue_dag,
    )
    _ = cross_engine_dbt_graph
