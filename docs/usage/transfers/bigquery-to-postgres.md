---
description: "BigQuery to PostgreSQL through GCS staging, with schema detection, validation and cleanup handled for you."
---

# BigQuery to PostgreSQL

Transfer data from BigQuery to PostgreSQL via Google Cloud Storage with automatic validation and cleanup.

## Operator Usage

```python
from airsql.transfers import BigQueryToPostgresOperator

transfer = BigQueryToPostgresOperator(
    task_id='bq_to_pg_transfer',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='staging.users',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-export-bucket',
)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `source_project_dataset_table` | `str` | Yes* | BigQuery table (`project.dataset.table` or `dataset.table`) |
| `sql` | `str` | Yes* | Custom BigQuery SQL query (alternative to `source_project_dataset_table`) |
| `where` | `str` | No | Optional `WHERE` filter applied to `source_project_dataset_table` |
| `destination_table` | `str` | Yes | PostgreSQL table (`schema.table`) |
| `postgres_conn_id` | `str` | Yes | PostgreSQL connection ID |
| `gcp_conn_id` | `str` | No | GCP connection ID (default: `'google_cloud_default'`) |
| `gcs_bucket` | `str` | Yes | GCS bucket for temporary staging |
| `gcs_temp_path` | `str` | No | GCS path for temp files (defaults to attempt-scoped `temp/bq_to_postgres/{dag_id}/{task_id}/{run_id}/map_{map_index}/try_{try_number}/run_{nonce}/data.<ext>`) |
| `export_format` | `str` | No | Format: `parquet`, `csv`, `jsonl` (default: `'parquet'`; Avro is unsupported) |
| `conflict_columns` | `Sequence[str]` | No | Columns for upsert conflict resolution |
| `replace` | `bool` | No | Replace table content (default: `True`; legacy `TRUNCATE` when `replace_mode` is `None` or `'truncate'`) |
| `replace_mode` | `Literal['truncate', 'reader_safe'] \| None` | No | Full snapshot replace strategy (keyword-only; default: `None` → `'truncate'`; requires `replace=True`) |
| `replace_writer_lock` | `Literal['serialize', 'fail_fast'] \| None` | No | Concurrent-writer handling for `replace_mode='reader_safe'` (keyword-only; default: `None` → `'serialize'`) |
| `allow_empty_snapshot` | `bool \| None` | No | Allow a valid empty source to clear the destination in `replace_mode='reader_safe'` (keyword-only; default: `None` → `True`) |
| `delete_where` | `str` | No | SQL `WHERE` predicate for delete-insert strategy |
| `partition_column` | `str` | No | Column for day-bucket partition swap (`DATE`, `TIMESTAMP`, `TIMESTAMPTZ`) |
| `create_if_empty` | `bool` | No | Create empty table if source empty (default: `False`) |
| `create_if_missing` | `bool` | No | Create table if missing (default: `False`) |
| `evolve_schema` | `bool` | No | Add missing columns to existing destination table (default: `False`) |
| `primary_key` | `Sequence[str]` | No | Primary key columns when creating destination table |
| `update_where` | `str` | No | Optional `WHERE` predicate on `ON CONFLICT DO UPDATE` |
| `lock_timeout` | `int \| str` | No | PostgreSQL `lock_timeout` for the session |
| `statement_timeout` | `int \| str` | No | PostgreSQL `statement_timeout` for the session |
| `grant_table_privileges` | `bool` | No | Opt-in grant `ALL` privileges to `PUBLIC` (default: `False`) |
| `check_source_exists` | `bool` | No | Validate source exists (default: `True`) |
| `source_table_check_sql` | `str` | No | Custom SQL query used when checking source existence |
| `auto_detect_json_columns` | `bool` | No | Auto-detect JSON columns and switch Parquet to JSONL (default: `True`) |
| `postgres_type_overrides` | `Mapping[str, str]` | No | Per-column PostgreSQL type hints used when creating destination tables |
| `batch_size` | `int` | No | Rows read and loaded per batch by the delegated GCS import (default: `50000`) |
| `maximum_bytes_billed` | `int` | No | Maximum bytes billed cap for `sql`/`where` BigQuery `EXPORT DATA` jobs |
| `location` | `str` | No | BigQuery location forwarded to sensor, schema dry-run, and export/extract jobs (resolved: `location` → connection `extra.location` → `'us-central1'`) |
| `emit_asset` | `bool` | No | Emit Airflow Asset `inlets`/`outlets` (default: `True`) |
| `cleanup_temp_files` | `bool` | No | Clean up GCS temp files (default: `True`) |
| `dry_run` | `bool` | No | Simulate without writing (default: `False`) |
| `deferrable` | `bool` | No | Release the Airflow worker slot using `BigQueryInsertJobTrigger` (default: `False`) |
| `durable` | `bool` | No | Enable Airflow 3.3+ task-state-store checkpointing and deterministic job reconciliation (default: `True`) |
| `poll_interval` | `float` | No | Trigger polling interval in seconds when `deferrable=True` (default: `4.0`) |
| `cancel_on_kill` | `bool` | No | Cancel the active BigQuery export job on kill or timeout (default: `True`) |
| `job_timeout_ms` | `int \| None` | No | BigQuery export job timeout in milliseconds (default: `None`) |

*Provide either `source_project_dataset_table` or `sql`. Default type mapping preserves precision: `INT64`/`INTEGER` → `BIGINT`, `NUMERIC`/`BIGNUMERIC` → `NUMERIC`, `DATETIME` → `TIMESTAMP`, and `TIMESTAMP` → `TIMESTAMPTZ`.

**Templated fields (`template_fields`)**: `source_table`, `destination_table`, `gcs_temp_path`, `sql`, `where`, `delete_where`, `update_where`, `source_table_check_sql`.

## Examples

### Basic Transfer

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_users',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
)
```

### With Upsert

```python
transfer = BigQueryToPostgresOperator(
    task_id='upsert_users',
    source_project_dataset_table='my-project.staging.user_updates',
    destination_table='public.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    conflict_columns=['id'],
    replace=False,
)
```

### Incremental Daily Load

```python
transfer = BigQueryToPostgresOperator(
    task_id='daily_load',
    source_project_dataset_table='my-project.analytics.events_{{ ds_nodash }}',
    destination_table='staging.daily_events',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    replace=True,
)
```

### CSV Format

```python
transfer = BigQueryToPostgresOperator(
    task_id='csv_transfer',
    source_project_dataset_table='my-project.dataset.table',
    destination_table='warehouse.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    export_format='csv',
)
```

### Create Table If Missing

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_with_create',
    source_project_dataset_table='my-project.dataset.new_table',
    destination_table='staging.new_table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    create_if_empty=True,
)
```

### Override PostgreSQL Types

Use `postgres_type_overrides` when inferred table creation needs an explicit
PostgreSQL type for specific columns.

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_with_type_hints',
    source_project_dataset_table='my-project.dataset.accounts',
    destination_table='staging.accounts',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    create_if_missing=True,
    postgres_type_overrides={
        'followers_count': 'BIGINT',
        'account_views_count': 'BIGINT',
    },
)
```

### Custom GCS Path

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_custom_path',
    source_project_dataset_table='my-project.dataset.table',
    destination_table='warehouse.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    gcs_temp_path='custom/path/data.parquet',
)
```

### Skip Source Validation

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_no_check',
    source_project_dataset_table='my-project.dataset.table',
    destination_table='warehouse.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    check_source_exists=False,
)
```

### Dry Run

```python
transfer = BigQueryToPostgresOperator(
    task_id='test_transfer',
    source_project_dataset_table='my-project.dataset.large_table',
    destination_table='warehouse.large_table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    dry_run=True,
)
```

## How It Works

1. Validates source table has data (optional)
2. Detects JSON columns and selects appropriate format
3. Exports BigQuery data to GCS (Parquet/CSV/JSONL)
4. Downloads from GCS and loads into PostgreSQL
5. Cleans up temporary GCS files

Every execution is isolated under a unique `run_{nonce}` prefix and exported with `overwrite=false` — including when `gcs_temp_path` is explicitly provided — ensuring concurrent staging runs never share or overwrite each other.

## Deferrable Execution, Checkpoints, and Staging Protection

`BigQueryToPostgresOperator` can release the Airflow worker while the BigQuery export job runs remotely. The outer operator owns job submission, waiting, deferral (`BigQueryInsertJobTrigger` via `execute_complete`), validation, cancellation (`on_kill`), and generation-bound GCS cleanup.

- **Checkpoints**: primitive-only phase checkpoints are persisted under the `transfer` and `bq_export` phase keys in the Airflow 3.3+ `task_state_store` (tracking stages `bq_export_pending`, `bq_export_done`, `pg_load_committed`, `completed`, `failed`).
- **Staging protection**: deferring via `TaskDeferred` never deletes staging files prematurely. Generation-bound receipts use `if_generation_match` during cleanup so other attempts' objects or overwritten generations are never deleted.
- **Retries**: a retry after `pg_load_committed` skips re-export and the PostgreSQL reload (no duplicate committed writes) and finishes idempotent cleanup. A retry after `bq_export_done` verifies live GCS object generations before loading directly into PostgreSQL.
- **Preserved behavior**: native streaming and `replace_mode='reader_safe'` semantics are preserved across defer and resume.
- **Synchronous fallbacks**: the legacy synchronous path runs when `deferrable=False`, `task_state_store` is inactive, and `job_timeout_ms is None`. `dry_run=True` never defers or writes checkpoints.

```python
transfer = BigQueryToPostgresOperator(
    task_id='deferrable_bq_to_pg',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-export-bucket',
    deferrable=True,
    durable=True,
    poll_interval=4.0,
    cancel_on_kill=True,
    job_timeout_ms=600_000,
)
```

## JSON Column Handling

JSON/JSONB columns are automatically detected and handled:

```python
# If BigQuery has JSON columns, format automatically switches to JSONL
transfer = BigQueryToPostgresOperator(
    task_id='json_transfer',
    source_project_dataset_table='project.dataset.events',
    destination_table='warehouse.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    auto_detect_json_columns=True,
)
```

## Reader-Safe Full Snapshot Replacement

Set `replace_mode='reader_safe'` to replace the full destination snapshot without `TRUNCATE`, `AccessExclusiveLock`, or destination DDL. Readers keep querying the previous snapshot while the new one loads, and rows swap atomically in a single transaction.

Because `replace` defaults to `True` on `BigQueryToPostgresOperator`, `replace_mode='reader_safe'` works directly without repeating `replace=True`:

```python
transfer = BigQueryToPostgresOperator(
    task_id='replace_users_reader_safe',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    replace_mode='reader_safe',
)
```

### Migration and Legacy Flags

| Flags | Behavior | Migration target |
|-------|----------|------------------|
| `replace=True` (default) / `replace=True, replace_mode='truncate'` | `LoadReplace()` (`TRUNCATE`, `AccessExclusiveLock`, unchanged) | Add `replace_mode='reader_safe'` |
| `replace=False` | `LoadAppend()` (unchanged) | No change |
| `replace=True, replace_mode='reader_safe'` | `LoadReaderSafeReplace` (no `AccessExclusiveLock`, no destination DDL) | Target state |
| `replace_mode` with `replace=False` | `ValueError` | Keep `replace=True` (or omit it) with `replace_mode` |
| `replace_writer_lock` / `allow_empty_snapshot` without `replace_mode='reader_safe'` | `ValueError` | Only pass them with `replace_mode='reader_safe'` |
| `replace_mode='reader_safe'` + `conflict_columns` / `delete_where` / `partition_column` | `ValueError` (mutually exclusive) | Choose one strategy |

For BigQuery specifically:

- Set `check_source_exists=False` when valid empty BigQuery snapshots should replace the destination to 0 rows, instead of waiting on or failing the source existence sensor. Pair with `allow_empty_snapshot=True` (default).
- `BigQueryToPostgresOperator` forwards `source_schema` automatically for empty JSONL validation.
- No destination DDL flags are allowed with `replace_mode='reader_safe'`: `create_if_missing`, `create_if_empty`, and `evolve_schema` raise `ValueError`.

See [GCS to PostgreSQL](gcs-to-postgres.md#reader-safe-full-snapshot-replacement) for full FK, trigger, and sequence semantics, writer locking (`serialize` vs `fail_fast`), the empty vs missing input matrix, and the PostgreSQL 16 benchmark summary. Headline numbers on a 20,000-row table under concurrent readers: `AccessExclusiveLock` `0.0 ms` vs `497.3 ms`, reader max latency `24.6 ms` vs `498.9 ms`, dead tuples `20,000` vs `0`, and WAL `5.95 MiB` vs `3.86 MiB` (reader-safe vs legacy `TRUNCATE`).

## Merge/Upsert Mode

Use conflict columns for upsert:

```python
transfer = BigQueryToPostgresOperator(
    task_id='merge_data',
    source_project_dataset_table='project.staging.updates',
    destination_table='public.products',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    conflict_columns=['sku'],
    replace=False,
)
```
