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
| `bucket_name` | `str` | Yes | GCS bucket name (legacy alias: `bucket`) |
| `object_name` | `str` | Yes | GCS object path (legacy alias: `filename`) |
| `sql` | `str` | Yes* | SQL query to extract data |
| `source_table` | `str` | Yes* | Source table name (alternative to `sql`) |
| `where` | `str` | No | Optional `WHERE` filter when using `source_table` |
| `gcp_conn_id` | `str` | No | GCP connection ID (default: `'google_cloud_default'`) |
| `export_format` | `str` | No | `csv` or `jsonl` (default: `'csv'`; streamed via PostgreSQL `COPY`) |
| `schema_filename` | `str` | No | Path for BigQuery schema JSON |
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

*Provide either `sql` or `source_table`.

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

`PostgresToGCSOperator` remains synchronous streaming for active PostgreSQL `COPY` I/O and is not deferrable. Set `create_only=True` to create objects with generation-match `if_generation_match=0`, failing instead of overwriting an existing object; `PostgresToBigQueryOperator` enables this when staging composite transfers. After execution, `last_uploaded_objects` records each uploaded object name and its GCS generation so composite outer operators can perform generation-bound cleanup.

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
