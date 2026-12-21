---
icon: lucide/code
description: "Complete Airflow DAG examples: query operations, cross-database transfers and data quality checks."
---

# Examples

Complete workflow examples demonstrating AirSQL on Apache Airflow 3.

## End-to-End Analytics Pipeline

This DAG combines `@sql.merge`, `@sql.check`, `PostgresToBigQueryOperator`, and `BigQuerySqlSensor`:

```python
from airflow.sdk import dag

from airsql import Table, sql
from airsql.sensors import BigQuerySqlSensor
from airsql.transfers import PostgresToBigQueryOperator


@dag(schedule='@daily')
def daily_orders_pipeline():
    orders_silver = Table(conn_id='postgres_conn', table_name='analytics.orders_silver')

    @sql.merge(
        output_table=orders_silver,
        source_conn='postgres_conn',
        conflict_columns=['order_id'],
        update_columns=['status', 'total_amount', 'updated_at'],
        update_where='TARGET.updated_at < EXCLUDED.updated_at',
    )
    def merge_orders():
        return """
        SELECT order_id, status, total_amount, updated_at
        FROM staging.orders
        WHERE updated_at >= '{{ data_interval_start }}'
        """

    @sql.check(source_conn='postgres_conn', source_table=orders_silver)
    def verify_orders():
        return 'SELECT COUNT(*) > 0 FROM analytics.orders_silver'

    sync_to_bq = PostgresToBigQueryOperator(
        task_id='sync_orders_to_bq',
        postgres_conn_id='postgres_conn',
        source_project_dataset_table='analytics.orders_silver',
        destination_project_dataset_table='my-project.analytics.orders',
        gcs_bucket='data-staging-bucket',
        partition_by='updated_at',
        cluster_fields=['status'],
    )

    confirm_bq = BigQuerySqlSensor(
        task_id='confirm_bq_orders',
        conn_id='bigquery_default',
        sql='SELECT COUNT(*) > 0 FROM `my-project.analytics.orders`',
        maximum_bytes_billed=100_000_000,
        deferrable=True,
    )

    merge_orders() >> verify_orders() >> sync_to_bq >> confirm_bq


daily_orders_pipeline()
```

## File-Based Parquet Pipeline (`@sql.export` and `@sql.load`)

This DAG streams SQL query results into sharded Parquet files with `@sql.export`, passes only a compact XCom path reference to `@sql.load`, and also demonstrates an explicit glob-path load where the decorated function body is not invoked:

```python
from airflow.sdk import ObjectStoragePath, dag

from airsql import Table, sql


@dag(schedule='@daily')
def parquet_file_pipeline():
    orders_src = Table(conn_id='postgres_conn', table_name='public.orders')
    orders_dst = Table(
        conn_id='bigquery_default', table_name='my-project.analytics.orders'
    )
    archive_dst = Table(
        conn_id='bigquery_default', table_name='my-project.analytics.orders_archive'
    )

    @sql.export(
        path=ObjectStoragePath('s3://analytics-staging/orders/{{ ds }}/orders.parquet'),
        source_conn='postgres_conn',
        source_table=orders_src,
        storage_conn_id='aws_default',
        batch_size=50_000,
        max_rows_per_file=250_000,
    )
    def export_orders():
        return """
        SELECT order_id, status, total_amount, updated_at
        FROM public.orders
        WHERE updated_at >= '{{ ds }}'
          AND updated_at < '{{ tomorrow_ds }}'
        """

    @sql.load(output_table=orders_dst, if_exists='replace')
    def load_orders(export_ref):
        return export_ref

    @sql.load(
        output_table=archive_dst,
        path=ObjectStoragePath(
            's3://analytics-staging/orders/{{ ds }}/manual-*.parquet'
        ),
        storage_conn_id='aws_default',
        if_exists='append',
    )
    def load_manual_archive():
        pass

    orders_ref = export_orders()
    load_orders(orders_ref)
    load_manual_archive()


parquet_file_pipeline()
```

## SQLMesh Compiled Models

[`examples/sqlmesh_compiled_models_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/sqlmesh_compiled_models_dag.py) demonstrates consuming a versioned `airsql_sqlmesh_contract_v1` artifact (`tests/fixtures/sqlmesh_project/exported/sqlmesh_contract.json`) in Apache Airflow 3 with zero `sqlmesh`, `sqlglot`, or database I/O at DAG-parse time:

- Maps the SQLMesh `postgres_analytics` gateway to Airflow connection `pg_analytics` via `gateway_connections`.
- Uses `build_sqlmesh_tasks` and `SQLMeshBuildOptions(operator_kwargs={'retries': 2})` inside a `TaskGroup` to instantiate native `SQLMeshModelOperator` (`SQLReplaceOperator`) tasks for `analytics.stg_orders` and `analytics.daily_customer_revenue`.
- Exposes SQLMesh-managed `analytics.customer_segments` strictly as a read-only input relation and wires canonical AirSQL `Asset` URIs (`airsql://database/<conn_id>/<fq_table>`).

See the [SQLMesh Guide](../usage/sqlmesh.md) for the CI export and Airflow 3 DAG workflow, and the [SQLMesh Interoperability Contract](../architecture/sqlmesh-interop.md) for schema, ownership, and parity rules.

## More Resources

- [Getting Started](../getting-started.md) for installation and first tasks
- [Query Guide](../usage/query/index.md) for all `@sql.*` decorators
- [Sensors Guide](../usage/sensors/index.md) for PostgreSQL and BigQuery sensors
- [Transfers Guide](../usage/transfers/index.md) for GCS-staged and multi-transfer pipelines
- [SQLMesh Guide](../usage/sqlmesh.md) for isolated CI contract export and Airflow 3 DAG integration
- [SQLMesh Interoperability Contract](../architecture/sqlmesh-interop.md) for schema, ownership boundaries, and fail-closed parity rules
- [API Reference](../reference/index.md) for detailed class and method signatures
