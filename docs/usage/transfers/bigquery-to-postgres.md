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
| `gcs_bucket` | `str` | Yes* | GCS bucket for temporary staging; required when `transfer_mode='gcs_staging'` (default), optional when `transfer_mode='direct_arrow'` |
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
| `deferrable` | `bool` | No | Release the Airflow worker slot using `BigQueryInsertJobTrigger` (default: `False`); rejected with `transfer_mode='direct_arrow'` |
| `durable` | `bool` | No | Enable Airflow 3.3+ task-state-store checkpointing and deterministic job reconciliation (default: `True`) |
| `poll_interval` | `float` | No | Trigger polling interval in seconds when `deferrable=True` (default: `4.0`) |
| `cancel_on_kill` | `bool` | No | Cancel the active BigQuery export job on kill or timeout (default: `True`) |
| `job_timeout_ms` | `int \| None` | No | BigQuery export job timeout in milliseconds (default: `None`) |
| `transfer_mode` | `Literal['gcs_staging', 'direct_arrow']` | No | Transfer path (keyword-only; default: `'gcs_staging'`). `'direct_arrow'` streams typed Arrow batches from BigQuery Storage Read into PostgreSQL `COPY` without GCS staging |
| `selected_fields` | `Sequence[str] \| None` | No | Column subset to read in direct Arrow mode (keyword-only; default: `None` reads all columns) |
| `snapshot_time` | `datetime \| None` | No | Timezone-aware BigQuery snapshot timestamp for direct Arrow table reads (keyword-only; default: `None`; cannot combine with `sql`) |
| `max_stream_count` | `int` | No | BigQuery Storage Read stream count (keyword-only; default: `0` lets BigQuery choose) |
| `arrow_compression` | `Literal['uncompressed', 'lz4', 'zstd']` | No | Arrow serialization compression for direct Storage Read sessions (keyword-only; default: `'lz4'`) |
| `copy_format` | `Literal['csv', 'binary', 'adbc', 'auto']` | No | PostgreSQL `COPY` format (keyword-only; default: `'csv'`; `'auto'` prefers ADBC then CSV) |
| `parallel_copy_workers` | `int` | No | Parallel PostgreSQL COPY connections through an `UNLOGGED` staging table (keyword-only; default: `1`; values `> 1` use staging) |
| `max_queue_batches` | `int` | No | Maximum Arrow batches buffered in the bounded backpressure queue (keyword-only; default: `8`) |
| `max_queue_bytes` | `int` | No | Maximum Arrow payload bytes buffered in the bounded backpressure queue (keyword-only; default: `64 * 1024 * 1024`, 64 MiB) |
| `allow_query_fallback` | `bool` | No | Fall back to a BigQuery query job destination temp table when direct Storage Read is unsupported (keyword-only; default: `True`; requires `snapshot_time is None`) |
| `schema_contract` | `SchemaContract \| None` | No | Schema contract enforced while streaming Arrow batches (keyword-only; default: `None`) |

*Provide either `source_project_dataset_table` or `sql`. For `gcs_bucket`, required when `transfer_mode='gcs_staging'` (default) and optional when `transfer_mode='direct_arrow'`. Default type mapping preserves precision: `INT64`/`INTEGER` → `BIGINT`, `NUMERIC`/`BIGNUMERIC` → `NUMERIC`, `DATETIME` → `TIMESTAMP`, and `TIMESTAMP` → `TIMESTAMPTZ`.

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

## Direct Arrow Streaming (`transfer_mode='direct_arrow'`)

Set `transfer_mode='direct_arrow'` to stream typed Arrow `RecordBatch`es directly from the BigQuery Storage Read API into PostgreSQL `COPY` through a bounded backpressure queue. This path skips GCS staging, avoids full pandas materialization, and never returns row batches in XCom. `transfer_mode='gcs_staging'` remains the default.

### Direct Arrow Examples

#### Direct Physical Table Read

```python
from datetime import UTC, datetime

from airsql.transfers import BigQueryToPostgresOperator

transfer = BigQueryToPostgresOperator(
    task_id='bq_direct_table',
    transfer_mode='direct_arrow',
    source_project_dataset_table='my-project.analytics.events',
    destination_table='staging.events',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    selected_fields=['event_id', 'user_id', 'created_at'],
    where='created_at >= TIMESTAMP("2026-01-01")',
    snapshot_time=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
    arrow_compression='lz4',
    copy_format='csv',
)
```

`snapshot_time` must be timezone-aware and is only valid for table reads; combining it with `sql` raises `ValueError`.

#### SQL Query or View via Destination Temp Table

```python
from airsql.transfers import BigQueryToPostgresOperator

transfer = BigQueryToPostgresOperator(
    task_id='bq_direct_query',
    transfer_mode='direct_arrow',
    sql='SELECT id, name, updated_at FROM `my-project.analytics.latest_users`',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    allow_query_fallback=True,
)
```

A `sql=` read runs a BigQuery query job and reads its destination temp table. The same temp-table fallback handles views, materialized views, external/BigLake tables, and wildcard tables passed through `source_project_dataset_table` when `allow_query_fallback=True` and `snapshot_time is None`.

#### Reader-Safe Snapshot Replace

```python
from airsql.transfers import BigQueryToPostgresOperator

transfer = BigQueryToPostgresOperator(
    task_id='bq_direct_reader_safe',
    transfer_mode='direct_arrow',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    replace_mode='reader_safe',
    copy_format='auto',
)
```

`replace` defaults to `True`, so `replace_mode='reader_safe'` works without restating it. Direct Arrow uses the same `LoadReaderSafeReplace` semantics as the GCS path, including its no-target-DDL rules.

#### Multi-Connection Parallel COPY into `UNLOGGED` Staging

```python
from airsql.transfers import BigQueryToPostgresOperator

transfer = BigQueryToPostgresOperator(
    task_id='bq_direct_parallel_copy',
    transfer_mode='direct_arrow',
    source_project_dataset_table='my-project.analytics.user_updates',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    conflict_columns=['user_id'],
    replace=False,
    copy_format='csv',
    parallel_copy_workers=4,
    max_queue_batches=16,
    max_queue_bytes=128 * 1024 * 1024,
)
```

With `parallel_copy_workers > 1`, psycopg `COPY` workers load into a per-load `UNLOGGED` staging table that is merged and dropped in the same flow. `max_queue_batches` and `max_queue_bytes` bound in-flight Arrow buffers shared by the producer and workers. For `LoadUpsert`, the producer assigns each row a monotonically increasing `_airsql_seq` before partitioning batches across workers, so merge order is deterministic and the last source row wins even when worker completion order varies.

#### Standalone Arrow Reader to PostgreSQL COPY

```python
from airsql import modes
from airsql.transfers import (
    BigQueryStorageArrowReader,
    BigQueryStorageReadConfig,
    PostgresArrowCopyWriter,
    load_arrow_to_postgres,
)

# One-call streaming load from any ArrowBatchReader.
reader = BigQueryStorageArrowReader(
    'google_cloud_default',
    table='my-project.analytics.events',
    config=BigQueryStorageReadConfig(
        selected_fields=('id', 'payload'),
        row_restriction='id > 0',
    ),
)
reader.open()
summary = load_arrow_to_postgres(
    'postgres_default',
    'staging.events',
    reader,
    strategy=modes.LoadAppend(),
    schema=reader.schema,
    source_schema=reader.bq_schema,
    copy_format='auto',
)

# Writer API for pushing batches from any Arrow reader yourself.
reader = BigQueryStorageArrowReader(
    'google_cloud_default',
    sql='SELECT id, payload FROM `my-project.analytics.events`',
    config=BigQueryStorageReadConfig(allow_query_fallback=True),
)
reader.open()
writer = PostgresArrowCopyWriter(
    'postgres_default',
    'staging.events',
    schema=reader.schema,
    source_schema=reader.bq_schema,
    strategy=modes.LoadAppend(),
    copy_format='csv',
)
try:
    for batch in reader.iter_batches():
        writer.write_batch(batch)
    writer.finalize()
except BaseException as exc:
    writer.abort(exc)
    raise
finally:
    writer.close()
    reader.close()
```

`load_arrow_to_postgres` accepts either an iterable of `pyarrow.RecordBatch` objects or an `ArrowBatchReader` (a reader with `schema`, `iter_batches()`, `cancel()`, and `close()`). `PostgresArrowCopyWriter` supports `copy_format='csv'` and `'binary'` (and maps `'auto'` to `'csv'`); use `load_arrow_to_postgres` for `'adbc'`.

### IAM Permissions and Limitations

- Direct Arrow mode reuses the `BigQueryHook` credentials from `gcp_conn_id`, including Airflow connection configuration and impersonation through `get_credentials()` and `get_client_options()` for the Storage Read client, and `get_client()` for query-fallback jobs.
- In addition to table read permissions, callers need `bigquery.readSessionUser` (`roles/bigquery.readSessionUser`) for the BigQuery Storage Read API. Missing permission raises `BigQueryStoragePermissionError`.
- Direct Storage Read sessions apply to physical tables. Views, materialized views, external/BigLake tables, and wildcard tables raise `BigQueryStorageUnsupportedTableError` unless `allow_query_fallback=True` and `snapshot_time is None`, in which case AirSQL materializes the result through a BigQuery query job destination temp table.
- `deferrable=True` is rejected with `transfer_mode='direct_arrow'` (`ValueError`).
- `copy_format='adbc'` requires the optional `adbc-driver-postgresql` package plus a PostgreSQL connection URI; explicitly requesting it when the package is absent raises `ImportError`.

### `copy_format` Selection and `auto` Policy

- `'csv'` (default): psycopg3 `COPY ... FORMAT CSV` using the PyArrow C++ CSV writer (`pyarrow.csv.write_csv`).
- `'binary'`: psycopg3 `COPY ... FORMAT BINARY` with Python-side row packing. It is accurate but much slower than CSV; do not select it for throughput.
- `'adbc'`: PostgreSQL ADBC driver ingest (`cur.adbc_ingest`), requiring `adbc-driver-postgresql`.
- `'auto'` selects `'adbc'` only when all of these hold: `adbc-driver-postgresql` is installed, the schema uses exact-width supported primitives (`int16`→`int2`, `int32`→`int4`, `int64`→`int8`, `float32`→`float4`, `float64`→`float8`, plus matching supported bool/text/binary/date/time/timestamp columns), a PostgreSQL URI is available from the hook, and `parallel_copy_workers == 1`. Otherwise `'auto'` selects `'csv'`; it never selects Python-packed `'binary'`. When `parallel_copy_workers > 1`, `'auto'` resolves to `'csv'`.
- `'adbc'` with any strategy other than `LoadAppend` (for example replace or reader-safe replace) loads through an `UNLOGGED` staging table before finalizing into the target.

### BigQuery Arrow to PostgreSQL Type Mapping

| BigQuery type | Arrow representation | PostgreSQL target | Notes |
|---------------|----------------------|-------------------|-------|
| `INT64` | `int64` | `BIGINT` | Exact integer range; nulls preserved. |
| `FLOAT64` | `float64` | `DOUBLE PRECISION` | Preserves `NaN`, positive/negative infinity, and nulls. |
| `BOOL` | `bool` | `BOOLEAN` | Nulls preserved. |
| `STRING` | `string` / `large_string` | `TEXT` | UTF-8 text; empty strings distinguish from nulls in CSV COPY. |
| `BYTES` | `binary` / `large_binary` / `fixed_size_binary` | `BYTEA` | Encoded as PostgreSQL hex bytea (`\x...`). |
| `NUMERIC` | `decimal128` | `NUMERIC` | Precision and scale preserved. |
| `BIGNUMERIC` | `decimal256` | `NUMERIC` | High-precision value preserved as decimal text during load. |
| `JSON` | `google:sqlType:json` extension | `JSONB` | JSON structure preserved; nulls preserved. |
| `GEOGRAPHY` | `google:sqlType:geography` extension / WKT string | `TEXT` | WKT text is preserved; no PostGIS geometry conversion is performed. |
| `TIMESTAMP` | timezone-aware `timestamp('us', tz=...)` | `TIMESTAMPTZ` | UTC instant preserved. |
| `DATETIME` | naive `timestamp('us')` | `TIMESTAMP` | Naive wall-clock timestamp preserved. |
| `DATE` | `date32` | `DATE` | Nulls preserved. |
| `TIME` | `time64('us')` | `TIME` | Microsecond precision preserved. |
| `ARRAY` / `REPEATED` | `list` / `large_list` / `fixed_size_list` | `T[]` for existing array columns; `JSONB` for auto-created list columns | Nested arrays serialize as JSON; PostgreSQL array columns receive array literals. |
| `STRUCT` / `RECORD` | `struct` | `JSONB` | Nested struct values are serialized losslessly as JSON. |

Nulls are preserved across every mapped type, and all-null columns/batches are accepted. Empty BigQuery results produce zero batches and complete as a 0-row load (subject to the selected replacement/creation strategy, including `create_if_empty` and reader-safe empty snapshot rules). `schema_contract` validates the streamed Arrow schema against the target using `SchemaContract` rules (compatible, strict, or evolving, plus casts and type overrides) and raises `SchemaContractError` on contract violations; schema drift within a stream can also raise `ArrowSchemaDriftError`.

### PostgreSQL 16 Benchmarks and Memory Scaling

Measured throughput, CPU time, and peak Python memory for 200,000 rows in 10k-row pre-materialized Arrow batches against a 6-column primitive table on `postgres:16-alpine`:

| Configuration | Wall time | Throughput | CPU time | Peak Python memory |
|---------------|-----------|------------|----------|--------------------|
| `adbc-driver-postgresql` (`copy_format='adbc'`, append) | `0.4308 s` | `464,289.8 rows/s` | `0.2329 s` | `0.85 MiB` |
| `adbc-driver-postgresql` (`copy_format='adbc'`, replace via `UNLOGGED` staging) | `0.6306 s` | `317,166.6 rows/s` | `0.1812 s` | `0.02 MiB` |
| psycopg3 `COPY FORMAT CSV` (`pyarrow.csv.write_csv`, 1 worker) | `0.6953 s` | `287,632.8 rows/s` | `0.3265 s` | `1.73 MiB` |
| GCS Parquet staging + load (in-memory fake GCS, excluding BigQuery extract/network) | `0.7401 s` | `270,227.5 rows/s` | `0.4228 s` | `7.83 MiB` |
| GCS Parquet load-only | `0.788 s` | `253,805.9 rows/s` | `0.3541 s` | `4.77 MiB` |
| psycopg3 `COPY FORMAT CSV` (4 workers via `UNLOGGED` staging) | `0.9822 s` | `203,630.1 rows/s` | `0.3834 s` | `6.25 MiB` |
| psycopg3 `COPY FORMAT BINARY` (Python packing, 1 worker) | `11.9556 s` | `16,728.6 rows/s` | `11.7487 s` | `4.78 MiB` |
| psycopg3 `COPY FORMAT BINARY` (Python packing, 4 workers) | `12.5612 s` | `15,922.0 rows/s` | `11.6105 s` | `16.51 MiB` |

Fresh-process RSS scaling (`5,000`-row batches, `csv` 1 worker, PostgreSQL 16):

| Rows | RSS | Peak Python memory | Wall time |
|------|-----|--------------------|-----------|
| `50,000` | `417.43 MiB` | `24.60 MiB` | `1.656 s` |
| `150,000` | `417.43 MiB` | `24.60 MiB` | `3.855 s` |
| `300,000` | `417.43 MiB` | `24.62 MiB` | `5.539 s` |

Unit `tracemalloc` bounded-queue scaling (`tests/test_arrow_streaming.py`, `2,000`-row batches):

| Rows | Peak queued bytes | Peak traced bytes |
|------|-------------------|-------------------|
| `20,000` | `68,000 B` | `141,608 B` |
| `80,000` | `68,000 B` | `141,576 B` |
| `200,000` | `68,000 B` | `141,416 B` (`ratio_200k_to_20k = 0.999`) |

These results drive the `auto` policy: prefer `adbc` for exact-width primitive schemas with a URI and one worker, otherwise use `csv` (the PyArrow C++ CSV writer was roughly 17× faster than Python-packed `binary` on PostgreSQL 16), and never pick Python-packed `binary` by default. Fresh-process RSS stays flat from 50k through 300k rows and peak queued bytes stay constant from 20k through 200k rows, confirming bounded-memory streaming. Parallel COPY helps overlap network and remote I/O latency; on a single-host synthetic write path, extra workers add staging and contention overhead (for example 4-worker CSV `0.9822 s` vs 1-worker CSV `0.6953 s`, and 4-worker binary `12.5612 s` vs 1-worker binary `11.9556 s`).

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
