---
description: "PostgreSQL to BigQuery through GCS staging, with format handling and BigQuery type detection."
---

# PostgreSQL to BigQuery

Transfer data from PostgreSQL to BigQuery via Google Cloud Storage with automatic format handling and schema detection.

## Operator Usage

```python
from airsql.transfers import PostgresToBigQueryOperator

transfer = PostgresToBigQueryOperator(
    task_id='pg_to_bq_export',
    sql='SELECT * FROM analytics.monthly_report',
    destination_project_dataset_table='my-project.analytics.monthly_reports',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-export-bucket',
)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `sql` | `str` | Yes* | SQL query to extract data |
| `source_project_dataset_table` | `str` | Yes* | Source table (alternative to `sql`) |
| `where` | `str` | No | Optional `WHERE` filter applied to `source_project_dataset_table` |
| `destination_project_dataset_table` | `str` | Yes | BigQuery destination (`project.dataset.table`) |
| `postgres_conn_id` | `str` | Yes | PostgreSQL connection ID |
| `gcp_conn_id` | `str` | No | GCP connection ID (default: `'google_cloud_default'`) |
| `gcs_bucket` | `str` | Yes | GCS bucket for staging |
| `gcs_temp_path` | `str` | No | GCS path for temp files (defaults to attempt-scoped `temp/postgres_to_bq/{dag_id}/{task_id}/{run_id}/map_{map_index}/try_{try_number}/run_{nonce}/data.<ext>`) |
| `export_format` | `str` | No | Format: `csv`, `jsonl`, or `parquet` (default: `'csv'`; Avro is unsupported) |
| `schema_filename` | `str` | No | Path for BigQuery schema JSON |
| `schema_overrides` | `Mapping[str, str]` | No | Override inferred BigQuery types by field name |
| `batch_size` | `int` | No | Rows per batch/chunk (default: `50000`) |
| `pandas_chunksize` | `int` | No | Alias overriding `batch_size` when provided |
| `shard_size_mb` | `float` | No | Maximum uploaded shard size when chunked extraction is enabled |
| `use_copy` | `bool` | No | Use PostgreSQL `COPY` for streaming (default: `True`) |
| `use_temp_file` | `bool` | No | Use temp file instead of in-memory streaming (default: `False`) |
| `check_source_exists` | `bool` | No | Validate source exists before extracting (default: `True`) |
| `source_table_check_sql` | `str` | No | Custom SQL query used when checking source existence |
| `write_disposition` | `str` | No | `WRITE_TRUNCATE` or `WRITE_APPEND` (default: `'WRITE_TRUNCATE'`) |
| `create_disposition` | `str` | No | `CREATE_IF_NEEDED` or `CREATE_NEVER` (default: `'CREATE_IF_NEEDED'`) |
| `create_if_empty` | `bool` | No | Create empty BigQuery table if 0 rows extracted (default: `False`) |
| `partition_by` | `str` | No | Partition column for BigQuery |
| `partition_type` | `str` | No | `DAY`, `HOUR`, `MONTH`, `YEAR` (default: `'DAY'`) |
| `cluster_fields` | `Sequence[str]` | No | Clustering fields |
| `dataset_location` | `str \| None` | No | BigQuery dataset and `GCSToBigQueryOperator` load job location (resolved: `dataset_location` / `location` → connection `extra.location` → `'us-central1'`) |
| `location` | `str \| None` | No | Alias for `dataset_location` (helpful with `MultiTransferOperator` shared defaults) |
| `normalize_types` | `bool` | No | Normalize `timestamp` → `TIMESTAMP`, `numeric`/`decimal` → `FLOAT64`, `json`/`jsonb` → `STRING` (default: `False`) |
| `emit_asset` | `bool` | No | Emit Airflow Asset `inlets`/`outlets` (default: `True`) |
| `cleanup_temp_files` | `bool` | No | Clean up staged GCS files (default: `True`) |
| `dry_run` | `bool` | No | Simulate without writing (default: `False`) |
| `deferrable` | `bool` | No | Release the Airflow worker slot using `BigQueryInsertJobTrigger` (default: `False`) |
| `durable` | `bool` | No | Enable Airflow 3.3+ task-state-store checkpointing and deterministic job reconciliation (default: `True`) |
| `poll_interval` | `float` | No | Trigger polling interval in seconds when `deferrable=True` (default: `4.0`) |
| `cancel_on_kill` | `bool` | No | Cancel the active BigQuery load job on kill or timeout (default: `True`) |
| `job_timeout_ms` | `int \| None` | No | BigQuery load job timeout in milliseconds (default: `None`) |

*Either `sql` or `source_project_dataset_table` is required. `dataset_location` (or its alias `location`) is resolved (`dataset_location` / `location` → connection `extra.location` → `'us-central1'`) and passed to both dataset creation and the delegated `GCSToBigQueryOperator`.

**Templated fields (`template_fields`)**: `sql`, `where`, `source_project_dataset_table`, `destination_table`, `gcs_temp_path`, `schema_filename`, `source_table_check_sql`, `write_disposition`.

## Examples

### Basic Export

```python
export = PostgresToBigQueryOperator(
    task_id='export_orders',
    sql='SELECT * FROM orders WHERE created_at >= CURRENT_DATE',
    destination_project_dataset_table='my-project.staging.orders',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
)
```

### Using Source Table

```python
export = PostgresToBigQueryOperator(
    task_id='export_table',
    source_project_dataset_table='public.users',
    destination_project_dataset_table='my-project.staging.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
)
```

### With Partitioning

```python
export = PostgresToBigQueryOperator(
    task_id='export_partitioned',
    sql='SELECT * FROM events',
    destination_project_dataset_table='my-project.analytics.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    partition_by='event_date',
    partition_type='DAY',
    cluster_fields=['user_id', 'event_type'],
)
```

### Incremental Load

```python
export = PostgresToBigQueryOperator(
    task_id='incremental_export',
    sql="""
        SELECT * FROM transactions 
        WHERE created_at >= '{{ ds }}' 
          AND created_at < '{{ tomorrow_ds }}'
    """,
    destination_project_dataset_table='my-project.analytics.transactions',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    write_disposition='WRITE_APPEND',
)
```

### Large Dataset with Streaming

Use `use_copy=True` to stream PostgreSQL extraction through `COPY` instead of
materializing each chunk as a pandas DataFrame. This is the preferred path for
large exports where extraction memory is the bottleneck.

```python
export = PostgresToBigQueryOperator(
    task_id='large_export',
    sql='SELECT * FROM huge_table',
    destination_project_dataset_table='my-project.staging.large_table',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    use_copy=True,
    pandas_chunksize=50000,
)
```

### JSONL Format with Schema

```python
export = PostgresToBigQueryOperator(
    task_id='jsonl_export',
    sql='SELECT * FROM events WHERE date = {{ ds }}',
    destination_project_dataset_table='my-project.staging.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    export_format='jsonl',
    schema_filename='schemas/events.json',
)
```

### Schema Overrides

Use `schema_overrides` when the PostgreSQL query exposes a field as one type but
the destination BigQuery table expects another. This is common with expressions,
JSON extraction, or casts that PostgreSQL reports as `text` while the destination
field is numeric.

```python
export = PostgresToBigQueryOperator(
    task_id='stream_snapshots_to_bq',
    sql="""
        SELECT
            id,
            NULLIF(metadata->>'chat_slow_mode_wait_time', '')::bigint
                AS chat_slow_mode_wait_time,
            captured_at
        FROM public.stream_snapshots
    """,
    destination_project_dataset_table='my-project.retize_twitch.stream_snapshots',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    use_copy=True,
    schema_overrides={
        'chat_slow_mode_wait_time': 'INTEGER',
    },
)
```

Overrides are applied after schema inference and work with both COPY-based and
pandas/pyarrow-based schema generation.

### Custom GCS Path

```python
export = PostgresToBigQueryOperator(
    task_id='custom_path_export',
    sql='SELECT * FROM data',
    destination_project_dataset_table='my-project.staging.data',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    gcs_temp_path='exports/{{ ds }}/data.csv',
)
```

### Dry Run

```python
export = PostgresToBigQueryOperator(
    task_id='test_export',
    sql='SELECT * FROM large_table LIMIT 1000000',
    destination_project_dataset_table='my-project.staging.test',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    dry_run=True,
)
```

## How It Works

1. Validates source data exists (optional)
2. Detects JSON columns and selects format
3. Exports PostgreSQL data to GCS (CSV/JSONL)
4. Generates BigQuery schema automatically
5. Loads data from GCS to BigQuery
6. Cleans up temporary GCS files

## Deferrable Execution, Checkpoints, and Staging Protection

`PostgresToBigQueryOperator` can release the Airflow worker while the BigQuery load job runs remotely. The outer operator owns PostgreSQL-to-GCS staging (keeping native synchronous `PostgresToGCSOperator(..., create_only=True)` `COPY`/shard streaming), BigQuery load submission (`client.load_table_from_uri`), deferral (`BigQueryInsertJobTrigger` via `execute_complete`), job-state probing, cancellation (`on_kill`), and generation-bound cleanup of data shards and schema JSON.

- **Checkpoints**: primitive-only checkpoints are persisted under the `transfer` and `bq_load` phase keys (tracking stages `pg_staged`, `bq_load_pending`, `bq_load_committed`, `completed`, `failed`).
- **Live job verification**: the operator checks live BigQuery job state before deleting staging, acting on trigger error events, or raising timeout on an already-succeeded load job, preventing duplicate `WRITE_APPEND` writes.
- **Active-job protection**: staging is preserved while a load job remains active (`cancel_on_kill=False`, a cancel error, or an async cancel that is not yet terminal).
- **Retries**: a retry after `pg_staged` verifies live GCS object generations and skips PostgreSQL re-extraction when the staged objects are valid.
- **Synchronous paths**: zero-row exports remain synchronous and never defer. `dry_run=True` never defers or writes checkpoints, and the legacy synchronous fallback runs when `deferrable=False`, `task_state_store` is inactive, and `job_timeout_ms is None`.

```python
export = PostgresToBigQueryOperator(
    task_id='deferrable_pg_to_bq',
    sql='SELECT * FROM analytics.monthly_report',
    destination_project_dataset_table='my-project.analytics.monthly_reports',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-export-bucket',
    deferrable=True,
    durable=True,
    poll_interval=4.0,
    cancel_on_kill=True,
    job_timeout_ms=600_000,
)
```

## Format Selection

| Format | Use Case | JSON Support |
|--------|----------|--------------|
| `csv` | Simple data, smaller files | No |
| `jsonl` | JSON/JSONB columns, nested data | Yes |

JSON columns are automatically detected and format is switched to JSONL.

If you set `export_format='jsonl'`, prefer a matching `gcs_temp_path` suffix such
as `data.jsonl`. BigQuery uses the configured source format for parsing, but a
matching path makes staged files and generated schema files easier to inspect.

## Partitioning

Partition large tables for better query performance:

```python
export = PostgresToBigQueryOperator(
    task_id='partitioned_export',
    sql='SELECT *, DATE(created_at) as event_date FROM events',
    destination_project_dataset_table='my-project.analytics.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    partition_by='event_date',
    partition_type='DAY',
    cluster_fields=['user_id'],
)
```

## Chunked Exports

For large datasets, use chunked exports:

```python
export = PostgresToBigQueryOperator(
    task_id='chunked_export',
    sql='SELECT * FROM very_large_table',
    destination_project_dataset_table='my-project.staging.large',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    pandas_chunksize=100000,
)
```

For the lowest extraction memory footprint, combine chunking with `use_copy=True`
when the query is compatible with PostgreSQL `COPY TO STDOUT`.

## Timestamp & Type Mapping

By default (`normalize_types=False`), AirSQL preserves exact types: PostgreSQL `timestamptz` maps to BigQuery `TIMESTAMP`, `timestamp` maps to `DATETIME`, `int8`/`bigint` map to `BIGINT`, and `numeric`/`decimal` map to `NUMERIC`. Set `normalize_types=True` to coerce `timestamp` → `TIMESTAMP`, `numeric`/`decimal` → `FLOAT64`, and `json`/`jsonb` → `STRING`.

If you need UTC wall-clock values from an expression, cast explicitly in SQL:

```sql
created_at AT TIME ZONE 'UTC' AS created_at
```
