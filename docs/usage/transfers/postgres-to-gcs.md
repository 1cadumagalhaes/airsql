---
description: "Export a PostgreSQL query to Google Cloud Storage as CSV or JSONL via PostgreSQL COPY, sharded if needed."
---

# PostgreSQL to GCS

Export data from PostgreSQL directly to Google Cloud Storage in CSV or JSONL format using PostgreSQL `COPY`.

## Operator Usage

```python
from airsql.transfers import PostgresToGCSOperator

export = PostgresToGCSOperator(
    task_id='pg_to_gcs_export',
    sql='SELECT * FROM reports.large_dataset',
    postgres_conn_id='postgres_default',
    bucket_name='backup-bucket',
    object_name='exports/{{ ds_nodash }}/report.csv',
    gcp_conn_id='google_cloud_default',
)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `postgres_conn_id` | `str` | Yes | PostgreSQL connection ID |
| `bucket_name` | `str \| None` | No* | GCS bucket name (legacy alias: `bucket`; mutually exclusive with `destination_path`) |
| `object_name` | `str \| None` | No* | GCS object path (legacy alias: `filename`; mutually exclusive with `destination_path`) |
| `destination_path` | `ObjectStoragePath \| str \| Path \| None` | No* | Portable destination file path (templated; mutually exclusive with `bucket_name`/`object_name`) |
| `sql` | `str` | Yes** | SQL query to extract data |
| `source_table` | `str` | Yes** | Source table name (alternative to `sql`) |
| `where` | `str` | No | Optional `WHERE` filter when using `source_table` |
| `gcp_conn_id` | `str` | No | GCP connection ID (default: `'google_cloud_default'`) |
| `storage_conn_id` | `str \| None` | No | Airflow connection ID resolved lazily at runtime for `destination_path`/`schema_path` when not embedded |
| `export_format` | `str` | No | `csv` or `jsonl` (default: `'csv'`; streamed via PostgreSQL `COPY`) |
| `schema_filename` | `str` | No | Path for BigQuery schema JSON (mutually exclusive with `schema_path`) |
| `schema_path` | `ObjectStoragePath \| str \| Path \| None` | No | Portable path for BigQuery schema JSON (templated; mutually exclusive with `schema_filename`) |
| `schema_overrides` | `Mapping[str, str]` | No | Override inferred BigQuery types by column name |
| `batch_size` | `int` | No | Rows per batch/chunk (default: `50000`) |
| `pandas_chunksize` | `int` | No | Alias overriding `batch_size` when provided |
| `shard_size_mb` | `float` | No | Maximum uploaded shard size when chunked extraction is enabled |
| `use_copy` | `bool` | No | Use PostgreSQL `COPY` for streaming (default: `True`) |
| `use_temp_file` | `bool` | No | Use temp file instead of in-memory streaming (default: `False`) |
| `include_header` | `bool` | No | Include CSV header row (default: `True`) |
| `delimiter` | `str` | No | CSV delimiter character (default: `','`) |
| `quote` | `str` | No | CSV quote character (default: `'"'`) |
| `escape` | `str` | No | CSV escape character (default: `'"'`) |
| `null` | `str` | No | CSV NULL representation (default: `''`) |
| `normalize_types` | `bool` | No | Normalize `timestamp`, `numeric`, and `json`/`jsonb` types in generated schema (default: `False`) |
| `emit_asset` | `bool` | No | Emit Airflow Asset `inlets`/`outlets` (default: `True`) |
| `dry_run` | `bool` | No | Simulate without writing (default: `False`) |
| `create_only` | `bool` | No | Create GCS objects with generation-match `if_generation_match=0` instead of overwriting existing objects (default: `False`) |

*Provide either `destination_path` (must point to a file, not a directory) or both `bucket_name` and `object_name`.

**Provide either `sql` or `source_table`.

## Portable Paths with `ObjectStoragePath`

`airsql.File` remains for SQL templates, while `airflow.sdk.ObjectStoragePath` is the portable boundary for transfer file I/O. Pass `destination_path` (and optionally `schema_path`) to stream exports to local filesystems, S3, Azure, in-memory filesystems, or GCS. Legacy `bucket_name`/`object_name` remain fully supported for GCS.

### Examples

```python
from airflow.sdk import ObjectStoragePath
from airsql.transfers import PostgresToGCSOperator

# Local filesystem
local_export = PostgresToGCSOperator(
    task_id='pg_to_local',
    sql='SELECT * FROM users',
    postgres_conn_id='postgres_default',
    destination_path=ObjectStoragePath('file:///data/exports/users.csv'),
)

# S3 with Airflow conn_id and Jinja templating (resolved at runtime)
s3_export = PostgresToGCSOperator(
    task_id='pg_to_s3',
    sql='SELECT * FROM events',
    postgres_conn_id='postgres_default',
    destination_path='s3://analytics-bucket/events/{{ ds }}/data.jsonl',
    schema_path='s3://analytics-bucket/schemas/{{ ds }}/events.json',
    storage_conn_id='aws_default',
    export_format='jsonl',
)

# GCS (keeps native GCSHook when no custom fsspec filesystem is attached)
gcs_export = PostgresToGCSOperator(
    task_id='pg_to_gcs_path',
    sql='SELECT * FROM reports.daily',
    postgres_conn_id='postgres_default',
    destination_path=ObjectStoragePath('gs://backup-bucket/reports/{{ ds }}/daily.csv'),
    gcp_conn_id='google_cloud_default',
    create_only=True,
)
```

When using `destination_path`, `execute()` returns the real destination URI (`file://...`, `s3://...`, `gs://...`). For `last_uploaded_objects`, keys are real destination URIs (mapped to durable scalar preconditions) on portable `ObjectStoragePath` adapter destinations (`file://`, `s3://`, `abfs://`, or custom attached filesystems), and GCS object names (mapped to GCS generations) when routed through native GCS.

### Supported URI Schemes and Provider Extras

| Scheme(s) | Provider & Filesystem | Install / Extra |
|-----------|-----------------------|-----------------|
| `file` | Built-in `fsspec` (`LocalFileSystem`) | No extra cloud provider required |
| `gs`, `gcs` | `apache-airflow-providers-google` + `gcsfs` | `uv add "airsql[google]"` (or `pip install "airsql[google]"`) — native GCS hook & BigQuery URI load |
| `s3`, `s3a` | `apache-airflow-providers-amazon` + `s3fs` | `uv add apache-airflow-providers-amazon s3fs` (or `pip install "apache-airflow-providers-amazon[s3fs]"`) |
| `abfs`, `abfss`, `wasb`, `wasbs`, `az` | `apache-airflow-providers-microsoft-azure` + `adlfs` | `uv add apache-airflow-providers-microsoft-azure adlfs` (or `pip install "apache-airflow-providers-microsoft-azure" adlfs`) |
| `memory` | Built-in `fsspec` (`MemoryFileSystem`) | Register via `airflow.sdk.io.attach('memory', fs=MemoryFileSystem())` |

If a required provider or filesystem package is missing at runtime, AirSQL raises `MissingStorageProviderError` (a subclass of `ImportError`) with the install command. Embedded `conn_id@` authorities are stripped at DAG-parse time and resolved lazily at runtime; schemeless, relative, or pure-template `destination_path` strings skip automatic `Asset` outlet inference at parse time to avoid resolving the host CWD.

## Examples

### CSV Export

```python
export = PostgresToGCSOperator(
    task_id='csv_export',
    sql='SELECT * FROM users',
    postgres_conn_id='postgres_default',
    bucket='data-lake',
    filename='exports/users/{{ ds }}/users.csv',
    export_format='csv',
)
```

### JSONL Export

```python
export = PostgresToGCSOperator(
    task_id='jsonl_export',
    sql='SELECT * FROM events WHERE date = {{ ds }}',
    postgres_conn_id='postgres_default',
    bucket='data-lake',
    filename='events/{{ ds }}.jsonl',
    export_format='jsonl',
)
```

### Large Dataset Streaming

```python
export = PostgresToGCSOperator(
    task_id='streaming_export',
    sql='SELECT * FROM huge_table',
    postgres_conn_id='postgres_default',
    bucket='data-lake',
    filename='huge_table/export.jsonl',
    export_format='jsonl',
    use_copy=True,
)
```

### With Schema File

```python
export = PostgresToGCSOperator(
    task_id='export_with_schema',
    sql='SELECT * FROM analytics.metrics',
    postgres_conn_id='postgres_default',
    bucket='data-lake',
    filename='metrics/{{ ds }}.jsonl',
    export_format='jsonl',
    schema_filename='schemas/metrics.json',
)
```

### Chunked Export

```python
export = PostgresToGCSOperator(
    task_id='chunked_export',
    sql='SELECT * FROM large_table',
    postgres_conn_id='postgres_default',
    bucket='data-lake',
    filename='large_table/data.csv',
    export_format='csv',
    pandas_chunksize=50000,
)
```

### Custom CSV Options

```python
export = PostgresToGCSOperator(
    task_id='custom_csv',
    sql='SELECT * FROM products',
    postgres_conn_id='postgres_default',
    bucket_name='exports',
    object_name='products.csv',
    export_format='csv',
    delimiter='|',
    include_header=True,
)
```

### Dry Run

```python
export = PostgresToGCSOperator(
    task_id='test_export',
    sql='SELECT * FROM large_table LIMIT 1000000',
    postgres_conn_id='postgres_default',
    bucket='test-bucket',
    filename='test/data.csv',
    dry_run=True,
)
```

## How It Works

1. Executes SQL query against PostgreSQL
2. Streams results to GCS in chunks via PostgreSQL `COPY` (`csv` or `jsonl`)
3. Generates BigQuery-compatible schema (optional)
4. Cleans up temporary files

## Staging and Generation-Bound Cleanup

`PostgresToGCSOperator` remains synchronous streaming for active PostgreSQL `COPY` I/O and is not deferrable.

- **Native GCS (`create_only=True`)**: objects are created with `if_generation_match=0`, failing instead of overwriting an existing object; `PostgresToBigQueryOperator` enables this when staging composite transfers. After execution, `last_uploaded_objects` records each uploaded object name and its GCS generation so composite outer operators can perform generation-bound cleanup (for portable non-GCS or custom-attached `destination_path` destinations, keys are real destination URIs).
- **Portable write safety (non-GCS / custom `fsspec`)**:
  - **Direct streaming, no atomic rename**: writes stream directly to the destination path without staging-and-rename.
  - **`create_only=True` precondition**: local `file://` paths open exclusively (`'xb'`); remote non-native filesystems run a **non-atomic** pre-existence check (`FileExistsError` if already present) before opening `'wb'`.
  - **Ownership-verified interrupted-write cleanup**: each write tracks an `ObjectOwnershipToken` (byte count, SHA-256, inode for `file://`, and provider generation/version/ETag when exposed). Aborted or interrupted writes are deleted only when `created_by_attempt=True` and the live object still matches that token—never deleting pre-existing objects or objects owned by another attempt.
  - **Overwrite (`create_only=False`) abort caveat**: interrupting an overwrite never deletes the pre-existing object, though non-resumable filesystems may leave partial bytes.

## Format Selection

| Format | Use Case | JSON Support |
|--------|----------|--------------|
| `csv` | Simple data, smaller files | No |
| `jsonl` | JSON columns, nested data | Yes |

## JSON Columns

For tables with JSON/JSONB columns, set `export_format='jsonl'` explicitly:

```python
export = PostgresToGCSOperator(
    task_id='json_export',
    sql='SELECT id, data::jsonb as data FROM events',
    postgres_conn_id='postgres_default',
    bucket='data-lake',
    filename='events.jsonl',
    export_format='jsonl',
)
```

## Incremental Exports

```python
export = PostgresToGCSOperator(
    task_id='incremental_export',
    sql="""
        SELECT * FROM orders 
        WHERE created_at >= '{{ ds }}' 
          AND created_at < '{{ tomorrow_ds }}'
    """,
    postgres_conn_id='postgres_default',
    bucket='daily-exports',
    filename='orders/{{ ds }}.csv',
)
```

## Archive Pattern

```python
export = PostgresToGCSOperator(
    task_id='archive_old_data',
    sql="""
        SELECT * FROM transactions 
        WHERE created_at < '{{ macros.ds_add(ds, -365) }}'
    """,
    postgres_conn_id='postgres_default',
    bucket='archive-bucket',
    filename='historical/{{ ds_nodash }}.jsonl',
    export_format='jsonl',
)
```
