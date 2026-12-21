"""Example Airflow 3 DAG combining pre-load file checks and quality rules (#49, #71).

Demonstrates an offline-inspectable AirSQL pipeline with zero eager imports of
``datafusion`` or ``pyarrow`` at DAG parse time:

1. Pre-load file quality gate via ``@sql.check(file_sources=...)`` executing
   full-source checks over a staged Parquet file in DataFusion before load.
2. ``@sql.load`` gated on the pre-load file check.
3. Post-load reusable quality rules via ``@sql.check.not_null`` and
   ``@sql.check.freshness`` targeting the loaded PostgreSQL table.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import DAG, ObjectStoragePath

from airsql import Table, sql

STAGING_DIR = '/opt/airflow/data/staging'
STAGED_ORDERS_PATH = ObjectStoragePath(
    'file:///opt/airflow/data/staging/orders_{{ ds }}.parquet'
)
STAGED_ORDERS_TABLE = Table(
    conn_id='analytics_pg',
    table_name='analytics.orders',
    db_type='postgres',
)

with DAG(
    dag_id='file_check_preload_example',
    schedule='@daily',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'file-check', 'datafusion', 'quality-rules'],
) as dag:

    @sql.check(
        file_sources={'staged_orders': STAGED_ORDERS_PATH},
        allowed_directories=[STAGING_DIR],
    )
    def validate_staged_orders() -> str:
        """Gate loading on full-source Parquet data quality assertions."""
        return """
        WITH summary AS (
            SELECT
                COUNT(*) AS row_count,
                COALESCE(SUM(CASE WHEN amount < 0 THEN 1 ELSE 0 END), 0) AS neg_amounts,
                COALESCE(
                    SUM(CASE WHEN order_id IS NULL OR customer_id IS NULL THEN 1 ELSE 0 END),
                    0
                ) AS null_keys
            FROM staged_orders
        ),
        dups AS (
            SELECT COUNT(*) AS dup_keys
            FROM (
                SELECT order_id
                FROM staged_orders
                WHERE order_id IS NOT NULL
                GROUP BY order_id
                HAVING COUNT(*) > 1
            ) t
        )
        SELECT
            summary.row_count > 0
            AND summary.neg_amounts = 0
            AND summary.null_keys = 0
            AND dups.dup_keys = 0 AS passed
        FROM summary
        CROSS JOIN dups
        """

    @sql.load(
        output_table=STAGED_ORDERS_TABLE,
        path=STAGED_ORDERS_PATH,
    )
    def load_orders() -> None:
        """Load validated Parquet orders into PostgreSQL."""

    @sql.check.not_null(
        table=STAGED_ORDERS_TABLE,
        columns=['order_id', 'customer_id'],
        allow_empty=False,
    )
    def check_orders_not_null() -> None:
        """Verify key columns contain no NULL values after load."""

    @sql.check.freshness(
        table=STAGED_ORDERS_TABLE,
        timestamp_column='updated_at',
        max_age=timedelta(hours=2),
    )
    def check_orders_freshness() -> None:
        """Verify loaded order timestamps are within the freshness SLA."""

    (
        validate_staged_orders()
        >> load_orders()
        >> [check_orders_not_null(), check_orders_freshness()]
    )
