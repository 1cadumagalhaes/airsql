"""Example Airflow 3 DAG for cross-database joins (#62) and federation (#63).

Demonstrates three offline-inspectable AirSQL planning patterns with zero
database, network, or Airflow metadata I/O at import time:

1. Staged cross-DB join (#62): PostgreSQL ``public.customers`` joined with
   BigQuery ``analytics.orders`` into BigQuery ``analytics.customer_revenue``
   with explicit ``PlannerPolicy(movement=MovementMode.ALLOW)``,
   ``StagingRoute``, ``ConnectorCapabilities``, and schemas enabling
   projection pruning and predicate pushdown (#84).
2. Federated Cloud SQL join (#63): the same join using an approved
   ``BIGQUERY_EXTERNAL_QUERY`` ``FederationMapping`` with
   ``MovementMode.FEDERATED_ONLY`` so no permanent staging is required.
3. Federated AlloyDB helper (#63): pure factory returning an offline
   ``SQLExecutionPlan`` pairing ``EngineKind.ALLOYDB`` with
   ``FederationSourceType.ALLOYDB_POSTGRES``.

``sqlglot`` is never imported at module import time; it is loaded lazily by
AirSQL only when a planning helper is called.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from airflow.sdk import DAG

from airsql import Table
from airsql.decorators import sql
from airsql.operators import SQLReplaceOperator
from airsql.planner import (
    ConnectorCapabilities,
    CrossEnginePlanRequest,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
    plan_cross_engine_sql,
)

if TYPE_CHECKING:
    from airsql.analysis.types import SchemaCatalogInput
    from airsql.planner import SQLExecutionPlan

PG_CUSTOMERS = Table(
    conn_id='pg_crm',
    table_name='public.customers',
    db_type='postgres',
)
ALLOYDB_CUSTOMERS = Table(
    conn_id='alloydb_crm',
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
BQ_CUSTOMER_REVENUE_STAGED = Table(
    conn_id='bq_analytics',
    table_name='analytics.customer_revenue',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
BQ_CUSTOMER_REVENUE_FEDERATED = Table(
    conn_id='bq_analytics',
    table_name='analytics.customer_revenue_federated',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

REVENUE_SQL = """
SELECT
    c.customer_id,
    c.segment,
    SUM(o.amount_usd) AS total_revenue_usd,
    COUNT(*) AS order_count
FROM customers AS c
INNER JOIN orders AS o
    ON c.customer_id = o.customer_id
WHERE c.country = 'BR'
  AND o.status = 'paid'
GROUP BY c.customer_id, c.segment
""".strip()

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
ALLOYDB_CAPS = ConnectorCapabilities(
    conn_id='alloydb_crm',
    engine=EngineKind.ALLOYDB,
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

ALLOYDB_FEDERATION = FederationMapping(
    source_conn_id='alloydb_crm',
    target_conn_id='bq_analytics',
    federation_conn_id=(
        'projects/example-analytics/locations/us-central1/connections/alloydb-crm'
    ),
    mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
    region='us-central1',
    approved=True,
    read_only=True,
    source_type=FederationSourceType.ALLOYDB_POSTGRES,
)

SOURCE_SCHEMAS: SchemaCatalogInput = {
    'customers': {
        'customer_id': 'bigint',
        'segment': 'text',
        'country': 'text',
        'email': 'text',
        'phone': 'text',
        'internal_notes': 'text',
    },
    'orders': {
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


def build_staged_revenue_plan() -> SQLExecutionPlan:
    """Build an offline #62 staged cross-DB join execution plan."""
    return plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=REVENUE_SQL,
            sources={'customers': PG_CUSTOMERS, 'orders': BQ_ORDERS},
            destination=BQ_CUSTOMER_REVENUE_STAGED,
            execution_engine=BQ_CAPS,
            authored_dialect='postgres',
            execution_dialect='bigquery',
            write_mode='replace',
            planner_policy=STAGED_POLICY,
            schemas=SOURCE_SCHEMAS,
            endpoint_capabilities={'pg_crm': PG_CAPS, 'bq_analytics': BQ_CAPS},
            staging_routes=(STAGING_ROUTE,),
        )
    )


def build_federated_cloudsql_revenue_plan() -> SQLExecutionPlan:
    """Build an offline #63 BigQuery EXTERNAL_QUERY plan for Cloud SQL PostgreSQL."""
    return plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=REVENUE_SQL,
            sources={'customers': PG_CUSTOMERS, 'orders': BQ_ORDERS},
            destination=BQ_CUSTOMER_REVENUE_FEDERATED,
            execution_engine=BQ_CAPS,
            authored_dialect='bigquery',
            execution_dialect='bigquery',
            write_mode='replace',
            planner_policy=FEDERATED_POLICY,
            schemas=SOURCE_SCHEMAS,
            endpoint_capabilities={'pg_crm': PG_CAPS, 'bq_analytics': BQ_CAPS},
            federation_mappings=(CLOUD_SQL_FEDERATION,),
        )
    )


def build_federated_alloydb_revenue_plan(
    *,
    federation_conn_id: str = ALLOYDB_FEDERATION.federation_conn_id,
    region: str = 'us-central1',
) -> SQLExecutionPlan:
    """Build an offline #63 BigQuery EXTERNAL_QUERY plan for AlloyDB PostgreSQL."""
    alloydb_caps = ConnectorCapabilities(
        conn_id='alloydb_crm',
        engine=EngineKind.ALLOYDB,
        region=region,
    )
    bq_caps = ConnectorCapabilities(
        conn_id='bq_analytics',
        engine=EngineKind.BIGQUERY,
        region=region,
    )
    mapping = FederationMapping(
        source_conn_id='alloydb_crm',
        target_conn_id='bq_analytics',
        federation_conn_id=federation_conn_id,
        mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
        region=region,
        approved=True,
        read_only=True,
        source_type=FederationSourceType.ALLOYDB_POSTGRES,
    )
    return plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=REVENUE_SQL,
            sources={'customers': ALLOYDB_CUSTOMERS, 'orders': BQ_ORDERS},
            destination=BQ_CUSTOMER_REVENUE_FEDERATED,
            execution_engine=bq_caps,
            authored_dialect='bigquery',
            execution_dialect='bigquery',
            write_mode='replace',
            planner_policy=FEDERATED_POLICY,
            schemas=SOURCE_SCHEMAS,
            endpoint_capabilities={
                'alloydb_crm': alloydb_caps,
                'bq_analytics': bq_caps,
            },
            federation_mappings=(mapping,),
        )
    )


with DAG(
    dag_id='cross_db_join_revenue_example',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule='@daily',
    catchup=False,
    tags=['airsql', 'cross-db', 'federation', 'example'],
) as dag:
    staged_customer_revenue = SQLReplaceOperator(
        task_id='staged_customer_revenue',
        sql=REVENUE_SQL,
        output_table=BQ_CUSTOMER_REVENUE_STAGED,
        sources={'customers': PG_CUSTOMERS, 'orders': BQ_ORDERS},
        execution_engine=BQ_CAPS,
        authored_dialect='postgres',
        execution_dialect='bigquery',
        planner_policy=STAGED_POLICY,
        source_schemas=SOURCE_SCHEMAS,
        endpoint_capabilities={'pg_crm': PG_CAPS, 'bq_analytics': BQ_CAPS},
        staging_routes=(STAGING_ROUTE,),
    )

    @sql.replace(
        BQ_CUSTOMER_REVENUE_FEDERATED,
        sources={'customers': PG_CUSTOMERS, 'orders': BQ_ORDERS},
        execution_engine=BQ_CAPS,
        authored_dialect='bigquery',
        execution_dialect='bigquery',
        planner_policy=FEDERATED_POLICY,
        source_schemas=SOURCE_SCHEMAS,
        endpoint_capabilities={'pg_crm': PG_CAPS, 'bq_analytics': BQ_CAPS},
        federation_mappings=(CLOUD_SQL_FEDERATION,),
    )
    def federated_customer_revenue() -> str:
        """Return SQL executed on BigQuery using Cloud SQL EXTERNAL_QUERY."""
        return REVENUE_SQL

    federated_customer_revenue_task = federated_customer_revenue()
    _ = (staged_customer_revenue, federated_customer_revenue_task)
