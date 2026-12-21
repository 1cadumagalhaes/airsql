"""Example Airflow 3 DAGs for asset partition keys (#47) and alignment (#65).

Demonstrates two offline-importable AirSQL partition-alignment patterns with
zero database, network, or Airflow metadata I/O at import time:

1. Matching daily sources (``align_daily_assets``): aligns
   ``DAILY_ORDERS`` and ``DAILY_PAYMENTS`` onto the same daily partition key so
   ``daily_reconciliation_dag`` never mixes day *D* from one source with day
   *D+1* from another.
2. Hourly-to-daily rollup (``align_hourly_to_daily_rollup``): rolls up
   ``HOURLY_EVENTS`` into daily windows and requires all 24 hourly partitions
   (``WaitForAll()`` by default; override with ``min_hours`` or
   ``max_missing_hours`` to configure ``MinimumCount`` tolerance) plus matching
   daily ``DAILY_ORDERS`` partitions before firing ``daily_events_rollup_dag``.

Operational semantics:
- **Late events:** join or create their own partition's Asset Partitioned
  Dag Run (APDR) independently of newer days, without blocking or corrupting
  unrelated partitions.
- **Missing events:** keep the APDR pending without publishing a downstream
  result unless ``MinimumCount`` tolerance is configured via ``min_hours`` or
  ``max_missing_hours``.
- **Duplicate events:** deduplicated per distinct source key while the APDR is
  pending; re-emitting a key after consumption starts a fresh alignment or
  backfill cycle.

Notes:
- ``asset_partition_key`` is a logical Airflow asset event partition key,
  distinct from physical table partitioning (``partition_by``).
- Requires Apache Airflow >= 3.4.0 (``apache-airflow-task-sdk >= 1.4.0``).
- Preserves canonical ``airsql://database/<conn_id>/<fq_table>`` asset URIs.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG

from airsql import Table
from airsql.decorators import sql
from airsql.partitions import (
    align_daily_assets,
    align_hourly_to_daily_rollup,
    daily_partition_schedule,
    extract_partition_key,
    hourly_partition_schedule,
)

DAILY_ORDERS = Table(
    conn_id='pg_analytics',
    table_name='analytics.daily_orders',
    db_type='postgres',
)
DAILY_PAYMENTS = Table(
    conn_id='pg_analytics',
    table_name='analytics.daily_payments',
    db_type='postgres',
)
DAILY_RECONCILIATION = Table(
    conn_id='pg_analytics',
    table_name='analytics.daily_reconciliation',
    db_type='postgres',
)
HOURLY_EVENTS = Table(
    conn_id='bq_analytics',
    table_name='analytics.hourly_events',
    project='example-analytics',
    location='US',
    db_type='bigquery',
)
DAILY_EVENTS_ROLLUP = Table(
    conn_id='bq_analytics',
    table_name='analytics.daily_events_rollup',
    project='example-analytics',
    location='US',
    db_type='bigquery',
)

with DAG(
    dag_id='example_daily_orders_producer',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=daily_partition_schedule(),
    catchup=False,
    tags=['airsql', 'partitions', 'example'],
) as daily_orders_dag:

    @sql.merge(
        DAILY_ORDERS,
        conflict_columns=['order_date', 'order_id'],
        asset_partition_key=extract_partition_key,
    )
    def load_daily_orders() -> str:
        """Load orders for the active daily partition."""
        return """
        SELECT
            order_id,
            CAST('{{ partition_key }}' AS DATE) AS order_date,
            amount_usd
        FROM analytics.raw_orders
        WHERE order_date = CAST('{{ partition_key }}' AS DATE)
        """

    _ = load_daily_orders()

with DAG(
    dag_id='example_daily_payments_producer',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=daily_partition_schedule(),
    catchup=False,
    tags=['airsql', 'partitions', 'example'],
) as daily_payments_dag:

    @sql.merge(
        DAILY_PAYMENTS,
        conflict_columns=['payment_date', 'payment_id'],
        asset_partition_key=extract_partition_key,
    )
    def load_daily_payments() -> str:
        """Load payments for the active daily partition."""
        return """
        SELECT
            payment_id,
            order_id,
            CAST('{{ partition_key }}' AS DATE) AS payment_date,
            settled_usd
        FROM analytics.raw_payments
        WHERE payment_date = CAST('{{ partition_key }}' AS DATE)
        """

    _ = load_daily_payments()

with DAG(
    dag_id='example_daily_reconciliation_consumer',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=align_daily_assets([DAILY_ORDERS, DAILY_PAYMENTS]),
    catchup=False,
    tags=['airsql', 'partitions', 'alignment', 'example'],
) as daily_reconciliation_dag:

    @sql.replace(
        DAILY_RECONCILIATION,
        source_table=[DAILY_ORDERS, DAILY_PAYMENTS],
        asset_partition_key=extract_partition_key,
    )
    def reconcile_daily_totals() -> str:
        """Reconcile matching daily orders and payments partitions."""
        return """
        SELECT
            o.order_date AS reconciliation_date,
            COUNT(DISTINCT o.order_id) AS order_count,
            COALESCE(SUM(o.amount_usd), 0) AS ordered_usd,
            COALESCE(SUM(p.settled_usd), 0) AS settled_usd
        FROM analytics.daily_orders AS o
        LEFT JOIN analytics.daily_payments AS p
            ON o.order_id = p.order_id
           AND p.payment_date = CAST('{{ partition_key }}' AS DATE)
        WHERE o.order_date = CAST('{{ partition_key }}' AS DATE)
        GROUP BY o.order_date
        """

    _ = reconcile_daily_totals()

with DAG(
    dag_id='example_hourly_events_producer',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=hourly_partition_schedule(),
    catchup=False,
    tags=['airsql', 'partitions', 'example'],
) as hourly_events_dag:

    @sql.append(
        HOURLY_EVENTS,
        asset_partition_key=extract_partition_key,
    )
    def load_hourly_events() -> str:
        """Append events for the active hourly partition."""
        return """
        SELECT
            event_id,
            TIMESTAMP('{{ partition_key }}') AS event_hour,
            event_type
        FROM `example-analytics.analytics.raw_events`
        WHERE TIMESTAMP_TRUNC(event_ts, HOUR) = TIMESTAMP('{{ partition_key }}')
        """

    _ = load_hourly_events()

with DAG(
    dag_id='example_daily_events_rollup_consumer',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=align_hourly_to_daily_rollup(
        hourly_sources=[HOURLY_EVENTS],
        daily_sources=[DAILY_ORDERS],
    ),
    catchup=False,
    tags=['airsql', 'partitions', 'alignment', 'example'],
) as daily_events_rollup_dag:

    @sql.replace(
        DAILY_EVENTS_ROLLUP,
        source_table=[HOURLY_EVENTS, DAILY_ORDERS],
        asset_partition_key=extract_partition_key,
    )
    def rollup_daily_events() -> str:
        """Aggregate 24 hourly event partitions alongside daily orders."""
        return """
        SELECT
            DATE('{{ partition_key }}') AS event_date,
            COUNT(*) AS event_count
        FROM `example-analytics.analytics.hourly_events`
        WHERE DATE(event_hour) = DATE('{{ partition_key }}')
        GROUP BY event_date
        """

    _ = rollup_daily_events()
