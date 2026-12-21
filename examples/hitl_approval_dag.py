"""Example Airflow 3 DAG with optional HITL approval before replace (#73).

Demonstrates an offline-inspectable AirSQL staged materialization workflow
with zero database, network, or optional-extra imports at DAG parse time:

1. ``SQLStagedPrepareOperator`` materializes into a persistent ``_airsql_stg_*``
   table in ``airsql_staging``, evaluates opt-in ``ApprovalPolicy`` thresholds,
   and closes all database connections before pausing.
2. ``SQLHITLApprovalOperator`` pauses in Airflow 3 Required Actions only when
   at least one risk rule fires, displaying a secret-redacted Markdown review
   plan and minting an HMAC-SHA256, run-bound ``ApprovalToken`` upon approval.
3. ``SQLStagedPromoteOperator`` revalidates live schema, row counts, and plan
   digest before promoting the candidate and emitting Asset/OpenLineage events.
4. ``SQLStagedCleanupOperator`` runs as a teardown task (``TriggerRule.ALL_DONE``)
   to remove any leftover staging table on rejection, timeout, or failure.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Final

from airflow.sdk import DAG, TaskGroup

from airsql import Table
from airsql.approvals import ApprovalPolicy, build_hitl_materialization_tasks
from airsql.modes import Replace

ORDERS_TARGET: Final[Table] = Table(
    conn_id='analytics_pg',
    table_name='analytics.orders',
    db_type='postgres',
)

APPROVAL_POLICY: Final[ApprovalPolicy] = ApprovalPolicy(
    require_on_destructive_schema=True,
    max_row_drop_ratio=0.2,
    max_bytes_billed=10 * 1024**3,
    approval_ttl_seconds=3600,
    response_timeout_seconds=3600,
    timeout_action='fail',
    require_hmac=True,
    require_run_binding=True,
)

ORDERS_SQL: Final[str] = """
SELECT
    order_id,
    customer_id,
    status,
    total_amount_cents,
    updated_at
FROM raw.orders
WHERE updated_at >= '{{ data_interval_start.isoformat() }}'
""".strip()

with (
    DAG(
        dag_id='hitl_approval_materialization_example',
        schedule='@daily',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=False,
        tags=['airsql', 'hitl', 'approvals', 'example'],
    ) as dag,
    TaskGroup('orders_hitl') as orders_group,
):
    orders_hitl = build_hitl_materialization_tasks(
        task_id_prefix='orders',
        sql=ORDERS_SQL,
        target=ORDERS_TARGET,
        mode=Replace(),
        policy=APPROVAL_POLICY,
        staging_schema='airsql_staging',
        secret_key_env='AIRSQL_APPROVAL_HMAC_KEY',  # noqa: S106
        assigned_users=[{'id': 'data-lead', 'name': 'Data Engineering Lead'}],
        dag=dag,
        task_group=orders_group,
    )
