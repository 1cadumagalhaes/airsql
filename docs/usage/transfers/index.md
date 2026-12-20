---
icon: lucide/arrow-right-left
description: "Move data between PostgreSQL, BigQuery and Google Cloud Storage — four routes, one operator each."
---

# Transfer Operators Guide

AirSQL provides operators for transferring data between different systems, particularly BigQuery, PostgreSQL, and Google Cloud Storage.

## Overview

Transfer operators handle ETL workflows with built-in validation, automatic format conversion, and error handling.

## Available Operators

| Operator | Source | Destination | Description |
|----------|--------|-------------|-------------|
| [`BigQueryToPostgresOperator`](bigquery-to-postgres.md) | BigQuery | PostgreSQL | Transfer via GCS |
| [`PostgresToBigQueryOperator`](postgres-to-bigquery.md) | PostgreSQL | BigQuery | Transfer via GCS |
| [`PostgresToGCSOperator`](postgres-to-gcs.md) | PostgreSQL | GCS | Export to files |
| [`GCSToPostgresOperator`](gcs-to-postgres.md) | GCS | PostgreSQL | Import from files |
| [`MultiTransferOperator`](#multitransferoperator) | Mixed | Mixed | Batch heterogeneous transfers in one task |
| [`BigQueryCopyTableOperator`](bigquery-copy-load.md) | BigQuery | BigQuery | Direct BigQuery-to-BigQuery table copy |
| [`BigQueryLoadRecordsOperator`](bigquery-copy-load.md) | Records / GCS | BigQuery | Load Python records or GCS URIs into BigQuery |

## Quick Example

```python
from airsql.transfers import PostgresToBigQueryOperator

transfer = PostgresToBigQueryOperator(
    task_id='export_to_bq',
    sql='SELECT * FROM orders WHERE date = {{ ds }}',
    destination_project_dataset_table='my-project.staging.orders',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
)
```

## Common Features

### Dry Run Mode

All transfer operators support dry run mode:

```python
transfer = PostgresToBigQueryOperator(
    task_id='test_transfer',
    sql='SELECT * FROM large_table',
    destination_project_dataset_table='project.staging.data',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    dry_run=True,
)
```

### Automatic Cleanup & Attempt-Scoped Staging

When `gcs_temp_path` is omitted, staging routes write to an attempt-scoped path (`temp/<route>/<dag_id>/<task_id>/<run_id>/map_<map_index>/try_<try_number>/data.<ext>`) and clean up temporary GCS files automatically when `cleanup_temp_files=True`:

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer',
    source_project_dataset_table='project.dataset.table',
    destination_table='staging.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    cleanup_temp_files=True,
)
```

### Error Handling

Built-in retry logic:

```python
from datetime import timedelta

transfer = PostgresToGCSOperator(
    task_id='export',
    sql='SELECT * FROM data',
    postgres_conn_id='postgres_default',
    bucket_name='export-bucket',
    object_name='data.csv',
    retries=3,
    retry_delay=timedelta(minutes=5),
)
```

### Supported Formats, Assets, and Helpers

- **Supported formats**: `parquet`, `csv`, and `jsonl` (Avro is not supported and is rejected).
- **Asset & OpenLineage emission**: `emit_asset=True` (default) populates Airflow `inlets`/`outlets` and OpenLineage facets.
- **Incremental predicates**: Use `lookback_where(column, lookback_days=..., start_date=..., end_date=..., dialect=...)` from `airsql.transfers` to build safe incremental `where` filters for PostgreSQL or BigQuery.
- **Batch & BigQuery-native operators**: Use [`MultiTransferOperator`](#multitransferoperator) to run a batch of heterogeneous transfers in one task with checkpointing, optional bounded concurrency, and `on_item_failure='fail_fast' | 'continue'`; use `BigQueryCopyTableOperator` for direct BigQuery table copies and `BigQueryLoadRecordsOperator` to load in-memory records or GCS URIs directly into BigQuery.

## MultiTransferOperator

`MultiTransferOperator` runs a batch of heterogeneous transfers (`bigquery_to_postgres`, `postgres_to_bigquery`, `gcs_to_postgres`, `postgres_to_gcs`) in a single Airflow task. Shared defaults are passed as keyword arguments and applied to every item whose direction accepts them; per-item values override the shared defaults.

### Batch Usage

```python
from airsql.transfers import MultiTransferOperator

batch = MultiTransferOperator(
    task_id='nightly_transfers',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-bucket',
    on_item_failure='continue',
    dry_run=False,
    max_workers=1,
    durable=True,
    non_idempotent_retry_policy='fail',
    transfers=[
        {
            'direction': 'bigquery_to_postgres',
            'item_id': 'orders_bq_to_pg',
            'source_project_dataset_table': 'project.analytics.orders_{{ ds_nodash }}',
            'destination_table': 'warehouse.orders',
            'emit_asset': False,
        },
        {
            'direction': 'postgres_to_bigquery',
            'item_id': 'customers_pg_to_bq',
            'sql': "SELECT * FROM warehouse.customers WHERE date = '{{ ds }}'",
            'destination_project_dataset_table': 'project.staging.customers_{{ ds_nodash }}',
            'postgres_conn_id': 'postgres_reporting',
        },
        {
            'direction': 'gcs_to_postgres',
            'item_id': 'rates_gcs_to_pg',
            'bucket_name': 'source-bucket',
            'object_name': 'rates/{{ ds_nodash }}.csv',
            'target_table_name': 'warehouse.rates',
            'replace': True,
        },
        {
            'direction': 'postgres_to_gcs',
            'item_id': 'audit_pg_to_gcs',
            'sql': "SELECT * FROM warehouse.audit WHERE date = '{{ ds }}'",
            'bucket_name': 'export-bucket',
            'object_name': 'audit/{{ ds_nodash }}.csv',
        },
    ],
)
```

- **Static list only**: `transfers` must be a non-empty static sequence of mappings. An `XComArg` is rejected at parse time.
- **Parse-time and runtime validation**: unknown shared or per-item keys raise at parse time. `direction` must be one of the four routes, and optional `item_id` must be a unique string of up to 64 characters matching `[A-Za-z0-9._-]+`. After template rendering, runtime validation rejects duplicate normalized PostgreSQL, BigQuery, or GCS destinations, duplicate normalized `gcs_temp_path` values, and cross-kind GCS write collisions in the same bucket before any item runs.
- **Automatic per-item staging**: staging routes (`bigquery_to_postgres`, `postgres_to_bigquery`) without an explicit `gcs_temp_path` receive an automatic per-item attempt-scoped `gcs_temp_path`, so items do not overwrite each other's temporary files.
- **Per-item templating**: Jinja template fields in each item (SQL, table names, object names, and so on) are rendered individually with the task context.
- **Assets and lineage**: `emit_asset=True` (default) aggregates and deduplicates child `inlets`/`outlets` and OpenLineage facets across the batch. Explicit `inlets`/`outlets` on the task are preserved.
- **Result schema**: the task returns (and exposes via XCom) a list in input order where each item contains `index`, `item_id`, `direction`, `task_id`, `destination`, `status`, `duration_seconds`, `dry_run`, `rows_loaded`, `summary`, `result`, and `error`, plus `reason` on `'skipped'`. With `on_item_failure='continue'`, failures are collected until the batch ends, results are pushed to the `multi_transfer_results` XCom key before an aggregated `RuntimeError` is raised; `'fail_fast'` aborts on the first failure and raises the child exception.

### Operational Caveats

- Retry, alerting, and SLA granularity become per task instance rather than per table: the batch is one Airflow task.
- Airflow emits `Asset` `outlet_events` only when the whole task succeeds, so a partially successful batch writes data without firing asset events.
- One long task runs under a single `execution_timeout`, worker heartbeat, and restart boundary.
- Best suited for many narrow tables; keep large or wide tables as individual tasks.
- Non-idempotent `append` / `WRITE_APPEND` semantics emit parse-time warnings and fail closed on ambiguous retry unless configured explicitly.

### Checkpointing and Recovery

- `durable=True` (default) persists bounded checkpoints in the Airflow `>= 3.3` `task_state_store`, keyed by task identity (excluding `try_number`, and isolating `map_index` for dynamic task mapping), item identity (auto-derived or explicit `item_id`), and the rendered plan fingerprint.
- Completed items are restored without replaying. No row payloads or secrets are persisted: error/reason/scalar results are bounded and credential patterns are redacted, and non-scalar results are omitted.
- Plan changes on retry raise `CheckpointPlanMismatchError` without mutating stored checkpoints. Avoid putting `{{ try_number }}` inside an explicit `gcs_temp_path` when checkpoints are enabled, because it changes the rendered plan fingerprint on every retry; omit `gcs_temp_path` to use automatic attempt-scoped staging, which is excluded from the fingerprint.
- Deferred child resumption (`execute_complete`) resumes deferred children on a fresh worker while preserving prior completed items (and prior failed items under `on_item_failure='continue'`); it requires an active `task_state_store` when resuming past item 0.
- `non_idempotent_retry_policy='fail' | 'replay' | 'skip'` controls retries for non-idempotent items. The default `'fail'` raises `AmbiguousNonIdempotentRetryError` when a non-idempotent `append` / `WRITE_APPEND` item stopped in `preparing`, `failed`, or unresumed `deferred`; `'replay'` re-runs with a duplicate warning, and `'skip'` marks the item skipped with a reason.
- Behavior degrades gracefully when `durable=False`, `task_state_store` is absent, or Airflow is `< 3.3`; items simply execute without durable resume.

### Bounded Concurrency

- Sequential execution is the default (`max_workers=1`) for compatibility. Opt in with `max_workers=N` (a positive `int`, for example `max_workers=4`).
- Each item uses isolated child operator instances, hooks, DB connections, and staging paths. Duplicate destinations and same-bucket GCS write collisions are rejected before item 0 starts.
- Airflow ownership stays strictly on the coordinator thread: template rendering, `task_state_store` checkpoints, XCom pushes, callbacks, and asset publication. Worker threads receive an immutable read-only context proxy (`MappingProxyType`) stripped of live `ti`/`task_state_store`/`outlet_events` handles, and child `_render_hints` are scrubbed of live handles.
- Results are returned in input order regardless of completion order. `fail_fast`, `continue`, cooperative `on_kill()` cancellation (sequential and concurrent), and `BaseException` drain in-flight work and checkpoint committed items so retries never replay committed items.
- Unsupported deferral is rejected: `deferrable=True` combined with `max_workers > 1` raises `ValueError` before starting; use `max_workers=1` for deferrable items.

### Pool and Connection Budgets

- One `MultiTransferOperator` task instance with `max_workers=W` holds 1 Airflow task slot by default (set `pool_slots=W` so the Airflow pool accounts for concurrent DB slots) while opening up to `W` simultaneous DB connections and `W` concurrent streaming buffers (`~W × single-transfer working set`).
- Sizing rule: `concurrent_tasks × max_workers <= database / PgBouncer connection budget`. For PostgreSQL, reserve headroom under `max_connections` and account for other DAG workloads.

### Measured 30-Transfer PostgreSQL 16 Benchmark

Workload and environment: 30 independent `gcs_to_postgres` tables × 2,000 rows each (60,000 rows total, CSV, `replace=True`), in-memory `FakeGCSStore`, PostgreSQL 16.16 (`postgres:16-alpine` container), Python 3.12.16, 2 vCPUs, 1 warmup + 3 timed runs per configuration in isolated subprocesses, connection count tracked via `PostgresHook.get_conn`.

| Configuration | Wall median (s) | Wall min–max (s) | Peak PG conns | Tracemalloc median (MiB) | Subprocess `ru_maxrss` (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `serial_baseline_gcs_op` (30 sequential `GCSToPostgresOperator`) | 2.0684 | 1.5667–2.7220 | 1 | 0.126 (0.125–0.129) | 209.69 |
| `MultiTransferOperator(max_workers=1)` | 2.4401 | 2.1858–2.6506 | 1 | 0.700 (0.695–0.725) | 211.39 |
| `threaded_baseline_max_workers_4` (`ThreadPoolExecutor(max_workers=4)`) | 2.4942 | 1.6630–2.5817 | 4 | 0.340 (0.337–0.348) | 217.61 |
| `MultiTransferOperator(max_workers=4)` | 2.3442 | 2.0181–2.3918 | 4 | 0.698 (0.697–0.745) | 212.50 |

On this local 2-vCPU container with in-memory GCS (zero remote network latency) and `n=3` runs, wall-time intervals overlap across configurations and local CPU/GIL contention limits speedup. We cannot attribute the small median difference between serial and `max_workers=1` solely to checkpointing, and `max_workers=4` is not faster than serial in this local in-memory workload. This benchmark does **not** promise a fixed speedup. What it proves is the strict connection cap (`1` vs `4`), concurrent overlap matching an equivalent raw-threaded baseline (`2.3442 s` vs `2.4942 s`), and bounded Python heap overhead (`~0.70 MiB` traced vs `~210–218 MiB` process RSS baseline). Actual throughput depends on remote GCS/BigQuery/database I/O latency and available connection budgets.

## Transfer Patterns

### Full Pipeline: PostgreSQL to BigQuery

```python
from airflow.sdk import dag
from airsql.transfers import PostgresToBigQueryOperator
from airsql.sensors import BigQuerySqlSensor


@dag(schedule='@daily')
def etl_pipeline():

    export = PostgresToBigQueryOperator(
        task_id='export_to_bq',
        sql='SELECT * FROM source WHERE date = {{ ds }}',
        destination_project_dataset_table='project.staging.data_{{ ds_nodash }}',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = BigQuerySqlSensor(
        task_id='validate_data',
        sql='SELECT COUNT(*) > 0 FROM project.staging.data_{{ ds_nodash }}',
        conn_id='bigquery_default',
    )

    export >> validate


etl_pipeline()
```

### Full Pipeline: BigQuery to PostgreSQL

```python
from airflow.sdk import dag
from airsql.transfers import BigQueryToPostgresOperator
from airsql.sensors import PostgresSqlSensor


@dag(schedule='@daily')
def bq_to_pg_pipeline():

    transfer = BigQueryToPostgresOperator(
        task_id='bq_to_pg',
        source_project_dataset_table='project.analytics.data_{{ ds_nodash }}',
        destination_table='warehouse.daily_data',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = PostgresSqlSensor(
        task_id='validate_transfer',
        sql='SELECT COUNT(*) > 0 FROM warehouse.daily_data WHERE date = {{ ds }}',
        conn_id='postgres_default',
    )

    transfer >> validate


bq_to_pg_pipeline()
```