---
description: "@sql.extract_and_load copies a query's result from one connection into a table on another, in one task."
---

# Extract and Load

The `@sql.extract_and_load` decorator combines SQL extraction and streaming loading into a single TaskFlow-compatible task. Results stream across connections in bounded Arrow batches and publish to the destination table without materializing a pandas DataFrame.

## Usage

```python
from airsql import sql, Table


@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_summary'),
    source_conn='bigquery_conn',
    if_exists='replace',
)
def extract_daily_summary():
    return """
    SELECT
        DATE(created_at) as summary_date,
        COUNT(*) as total_records,
        AVG(amount) as avg_amount
    FROM transactions
    WHERE DATE(created_at) = '{{ ds }}'
    GROUP BY 1
    """


load_task = extract_daily_summary()
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `output_table` | `Table` | Yes | Destination table reference |
| `source_conn` | `str` | Yes | Connection ID for source database |
| `if_exists` | `str` | No | Behavior: 'append', 'replace', 'fail', 'truncate' |
| `timestamp_column` | `str` | No | Column to populate with current timestamp |
| `sql_file` | `str` | No | Path to SQL file |
| `dry_run` | `bool` | No | If True, simulate without writing |
| `batch_size` | `int` | No | Rows fetched per streaming batch (keyword-only; default `50_000`) |
| `staging_path` | `StoragePathLike \| None` | No | Jinja-templated optional object-storage staging location (keyword-only) |
| `staging_routes` | `Sequence[StagingRoute]` | No | Configured object-storage staging routes (keyword-only; default `()`) |
| `planner_policy` | `PlannerPolicy \| None` | No | Override execution routing policy (keyword-only) |
| `source_capabilities` | `ConnectorCapabilities \| None` | No | Declared source capability overrides (keyword-only) |
| `target_capabilities` | `ConnectorCapabilities \| None` | No | Declared target capability overrides (keyword-only) |
| `schema_contract` | `SchemaContract \| None` | No | Schema contract for validation or additive evolution (keyword-only) |
| `estimated_rows` | `int \| None` | No | Estimated source row count for routing decisions (keyword-only) |
| `estimated_bytes` | `int \| None` | No | Estimated source size in bytes for routing decisions (keyword-only) |
| `**template_vars` | `Any` | No | Variables passed to Jinja template |

## Examples

### Cross-Database Loading

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.events'),
    source_conn='bigquery_conn',
    if_exists='replace',
)
def sync_events():
    return """
    SELECT *
    FROM analytics.events
    WHERE DATE(event_time) = '{{ ds }}'
    """
```

### Append Daily Data

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='archive.all_orders'),
    source_conn='postgres_staging',
    if_exists='append',
)
def archive_orders():
    return """
    SELECT * FROM orders
    WHERE created_at >= '{{ ds }}'
      AND created_at < '{{ tomorrow_ds }}'
    """
```

### With Timestamp Tracking

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='audit.sync_log'),
    source_conn='bigquery_conn',
    if_exists='append',
    timestamp_column='loaded_at',
)
def log_sync():
    return """
    SELECT
        table_name,
        row_count,
        CURRENT_TIMESTAMP() as sync_time
    FROM metadata.table_stats
    """
```

### Using SQL Files

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='reports.complex_report'),
    source_conn='bigquery_conn',
    sql_file='sql/complex_report.sql',
    if_exists='replace',
)
def generate_report(report_date):
    pass
```

### With Template Variables

```python
@sql.extract_and_load(
    output_table=Table(
        conn_id='postgres_conn', table_name='reports.{{ region }}_metrics'
    ),
    source_conn='bigquery_conn',
    if_exists='replace',
    region='us-west',
)
def regional_metrics(date_filter):
    return """
    SELECT * FROM metrics
    WHERE region = '{{ region }}'
      AND date = '{{ date_filter }}'
    """
```

### Dry Run Mode

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='test.preview'),
    source_conn='bigquery_conn',
    dry_run=True,
)
def preview_data():
    return 'SELECT * FROM large_table LIMIT 1000'
```

## How It Works

1. Extracts data from the source database using the SQL query
2. Streams bounded PyArrow record batches (`batch_size` rows per batch, default `50_000`) without loading the full result into a pandas DataFrame
3. Stages the batches and publishes them to the destination table in a single logical write
4. Returns a summary string with row count

When `source_conn` and `output_table.conn_id` differ, the operator routes the write automatically; see [Automatic Cross-Connection Strategy Routing](index.md#automatic-cross-connection-strategy-routing).

### Bounded Cross-Connection Streaming (#41)

Cross-connection writes (`source_conn != output_table.conn_id`) stream with bounded memory instead of building a full DataFrame:

- **Source readers**: PostgreSQL reads through a read-only connection with a server-side named cursor (`fetchmany(batch_size)`); BigQuery reads paged Arrow record batches (`to_arrow_iterable`) sliced to `batch_size`, never calling `.to_dataframe()`.
- **PostgreSQL target**: Batches load into a `TEMP` staging table (`ON COMMIT DROP`) with `COPY ... FROM STDIN` per batch, then publish atomically inside one transaction. Any mid-stream failure rolls back the transaction and drops the staging table; the destination is left untouched.
- **BigQuery target**: Batches load from Parquet into an attempt-scoped staging table (`<dst>_airsql_stg_<hex>`), then publish once with `copy_table`, `MERGE`, or transactional DML. On first load the staging table receives a 24-hour `expires` timestamp so an orphaned table self-expires; the staging table is deleted in a `finally` block, and a failed cleanup logs a warning without masking the original error.
- **Staged single logical publish**: All modes (`append`, `replace`, `truncate`, `merge`, `fail`, `delete_insert`) stream into staging first and update the target only after all batches are read.

`SQLToTableOperator` and the table-writing decorators (including `@sql.extract_and_load` and `@sql.extract_and_merge`) accept these keyword-only cross-connection options: `batch_size`, `staging_path`, `staging_routes`, `planner_policy`, `source_capabilities`, `target_capabilities`, `schema_contract`, `estimated_rows`, and `estimated_bytes`.

#### Fresh-Process PostgreSQL 16 Peak RSS Scaling

Measured in a single representative run using fresh Python subprocesses against PostgreSQL 16.16 with `batch_size=5_000` and `payload_bytes_per_row=495.4` (up to 200,000 rows, roughly 99 MB of raw payload). Absolute values vary run-to-run. `VmHWM` from `/proc/self/status` is reported as the primary peak RSS metric because Linux `fork+exec` inherits the parent `pytest` process's `ru_maxrss`, making subprocess `ru_maxrss` unsuitable for measuring child-only memory growth.

| Rows | `VmHWM` (MiB) | Wall time (s) |
| ---: | ---: | ---: |
| 10,000 | 290.87 | 0.867 |
| 50,000 | 305.09 | 4.461 |
| 200,000 | 296.95 | 6.469 |

Across a 20x row increase (10,000 to 200,000 rows), peak RSS grows by only `+6.08 MiB` (`1.021x`), staying roughly flat (bounded by `batch_size`).

## TaskFlow Integration

This decorator is TaskFlow-compatible and can be used in dependencies:

```python
from airflow.sdk import dag
from airsql import sql, Table


@dag(schedule='@daily')
def my_dag():

    @sql.extract_and_load(
        output_table=Table(conn_id='postgres_conn', table_name='staging.raw_data'),
        source_conn='bigquery_conn',
        if_exists='replace',
    )
    def extract_raw():
        return "SELECT * FROM source WHERE date = '{{ ds }}'"

    @sql.query(
        output_table=Table(conn_id='postgres_conn', table_name='reports.final'),
        source_conn='postgres_conn',
    )
    def process(raw_data):
        return f'SELECT * FROM {raw_data} WHERE valid = true'

    raw_data = extract_raw()
    process(raw_data)


my_dag()
```

## File-Based Pipelines (`@sql.export` and `@sql.load`)

Use `@sql.export` and `@sql.load` to move large SQL query results between separate Airflow tasks through Parquet files instead of XCom or in-memory DataFrames.

### When to Choose `@sql.export` + `@sql.load`

| Pattern | Best For | Memory & XCom Profile |
|---------|----------|-----------------------|
| `@sql.export` + `@sql.load` | Large cross-database or multi-task pipelines on `file://`, `gs://`, `s3://`, `abfs://`, or `memory://` | Bounded O(`batch_size`) streaming memory; **zero rows in XCom** (works on Airflow's default XCom backend) |
| `@sql.extract_and_load` | Simpler single-task SQL-to-table copy when decoupling extract and load retries is not needed | Single task streaming bounded Arrow batches with staged publish; no pandas DataFrame |
| `@sql.dataframe` | Small or medium datasets needing Python/pandas transformation before loading | Materializes the full DataFrame in memory and passes it via XCom |

### Quick Example

```python
from airflow.sdk import ObjectStoragePath
from airsql import Table, sql

orders_src = Table(conn_id='postgres_conn', table_name='public.orders')
orders_dst = Table(conn_id='bigquery_default', table_name='my-project.analytics.orders')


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
```

### `@sql.export` Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `path` | `StoragePathLike` | Required | Destination URI, glob/sharded pattern, local path, or `ObjectStoragePath`. Supports Jinja templates. |
| `source_conn` | `str \| None` | `None` | Source database connection ID (inferred from a single `source_table` when omitted). |
| `sql_file` | `str \| None` | `None` | Path to a `.sql` file (with or without suffix). |
| `source_table` | `Table \| Sequence[Table] \| None` | `None` | Optional source table(s) for lineage inlets and default `source_conn` inference. |
| `storage_conn_id` | `str \| None` | `None` | Airflow connection ID for remote object storage authentication (keyword-only). |
| `batch_size` | `int` | `50_000` | Rows fetched per streaming batch (keyword-only). |
| `max_rows_per_file` | `int \| None` | `None` | Optional maximum rows per Parquet shard (keyword-only). |
| `shard_size_mb` | `float \| None` | `None` | Optional approximate size limit per Parquet shard in MiB (keyword-only). |
| `compression` | `str \| None` | `'snappy'` | Parquet codec: `'snappy'`, `'zstd'`, `'gzip'`, `'brotli'`, `'lz4'`, `'none'`, or `None` (keyword-only). |
| `dry_run` | `bool` | `False` | Validate query metadata without writing any Parquet objects (keyword-only). |
| `**template_vars` | `object` | — | Jinja variables, Airflow operator kwargs (`task_id`, `retries`, `outlets`), or execution options (`query_params`, `location`). |

### `@sql.load` Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `output_table` | `Table` | Required | Destination PostgreSQL or BigQuery `Table`. |
| `path` | `Any` | `None` | Parquet source (export ref dict, `ObjectStoragePath`, URI, glob, sequence of paths, or `XComArg`). When provided explicitly on the decorator, the decorated function body is **not** invoked (consistent with `sql_file=`). |
| `if_exists` | `str` | `'append'` | Write mode: `'append'`, `'replace'`, `'truncate'`, or `'fail'` (keyword-only). |
| `storage_conn_id` | `str \| None` | `None` | Airflow connection ID for remote object storage authentication (keyword-only). |
| `batch_size` | `int` | `50_000` | Rows streamed per write batch (keyword-only). |
| `create_if_missing` | `bool` | `True` | Create `output_table` when it does not exist (keyword-only). |
| `create_if_empty` | `bool` | `True` | Create `output_table` even when input Parquet files have zero rows (keyword-only). |
| `evolve_schema` | `bool` | `False` | Allow additive schema evolution when loading into an existing table (keyword-only). |
| `timestamp_column` | `str \| None` | `None` | Optional load timestamp column populated with the current UTC timestamp (keyword-only). |
| `dry_run` | `bool` | `False` | Validate options and source reference without reading files or writing rows (keyword-only). |
| `**extra_kwargs` | `object` | — | Airflow operator kwargs (`task_id`, `retries`, `pool`, `inlets`, `outlets`), execution options (`location`, `lock_timeout`, `statement_timeout`, `job_timeout_ms`, `priority`, `maximum_bytes_billed`), or template variables. |

### XCom Path Reference and Multi-Shard Representation

`@sql.export` returns a compact, JSON-native dictionary suitable for Airflow's default XCom backend (~200–350 bytes, O(1) regardless of row or shard count):

```json
{
  "kind": "airsql.parquet_export",
  "version": 1,
  "format": "parquet",
  "path": "s3://analytics-staging/orders/2026-01-15/orders-a1b2c3d4e5f6-*.parquet",
  "sharded": true,
  "shard_count": 3,
  "row_count": 620000,
  "empty": false,
  "storage_conn_id": "aws_default",
  "dry_run": false
}
```

- `path` is always a clean URI without an embedded `conn_id@` prefix; `storage_conn_id` is carried separately.
- **Single-file mode** writes directly to the target URI when neither `max_rows_per_file` nor `shard_size_mb` is set and `path` neither ends with `'/'` nor contains `'*'`.
- **Sharded mode** is triggered by `max_rows_per_file`, `shard_size_mb`, a trailing `'/'` directory prefix, or a `'*'` glob template:
  - Each attempt uses a fresh random tag (`<tag>`), writing `<stem>-<tag>-00000.parquet`, `<stem>-<tag>-00001.parquet`, … (or `part-<tag>-00000.parquet` for trailing `'/'`, or replacing `'*'` with `<tag>-00000`).
  - The returned reference stores the attempt-scoped glob (`<stem>-<tag>-*.parquet`), preserving lexicographical write order.
  - On load, `@sql.load` expands the glob and verifies that the matched file count equals `shard_count` before touching the destination table.
- **Explicit inputs accepted by `@sql.load`**: an `@sql.export` reference dict, `ObjectStoragePath`, URI string, `pathlib.Path`, glob string, or a non-empty sequence of paths. A bare directory path ending with `'/'` is rejected—pass a concrete file or a `/*.parquet` glob instead.

### `if_exists` Semantics (`append`, `replace`, `truncate`, `fail`)

| Mode | PostgreSQL (single transaction via Arrow→CSV `COPY FROM STDIN`) | BigQuery |
|------|-------------------------------------------------------------------|----------|
| `append` | Validates compatibility (or evolves schema when `evolve_schema=True`), creates missing table if allowed, and appends rows via `COPY`. | `WRITE_APPEND` (adds `ALLOW_FIELD_ADDITION` when `evolve_schema=True`). |
| `replace` | Executes `DROP TABLE IF EXISTS` and `CREATE TABLE`, then loads rows inside the same transaction. | `WRITE_TRUNCATE` (replaces table contents and schema from Parquet). |
| `truncate` | Validates compatibility **before** executing `TRUNCATE TABLE`, then reloads rows inside the same transaction. | `WRITE_TRUNCATE`. |
| `fail` | Raises `ValueError` if target exists; otherwise creates and loads it. | Raises `ValueError` if target exists; otherwise uses `WRITE_EMPTY`. |

BigQuery execution paths:

- **Native GCS fast path**: When all shards are `gs://`/`gcs://` without a custom attached filesystem and `timestamp_column` is `None`, AirSQL calls `load_table_from_uri` directly.
- **Single-shard stream**: A single non-GCS shard (or GCS with a custom attached filesystem or `timestamp_column`) streams through `load_table_from_file`.
- **Multi-shard staged atomic load**: Multiple shards outside the native GCS fast path (non-GCS paths, custom attached filesystems, or when `timestamp_column` is set) load into a temporary staging table (`<dst>_airsql_stg_<hex>`), optionally evolve the destination schema, atomically `copy_table` into the destination, and delete the staging table in a `finally` block.

### Empty Results Behavior Matrix

On 0 rows, `@sql.export` always writes **1 valid, schema-preserving 0-row Parquet file** with `empty=True`, `row_count=0`, and `shard_count=1`.

When `@sql.load` receives a 0-row Parquet input:

| `if_exists` | Existing Table | Missing Table (`create_if_empty=True`, `create_if_missing=True`) | Missing Table (`create_if_empty=False`, `create_if_missing=True`) | Missing Table (`create_if_missing=False`) |
|-------------|----------------|------------------------------------------------------------------|-------------------------------------------------------------------|-------------------------------------------|
| `append` | No-op (leaves existing rows untouched; PG still validates schema compatibility first, raising `ValueError` on incompatible types) | Creates empty table (PG: `CREATE TABLE`; BQ: load job) | Skips create/load (returns 0) | PG: raises `ValueError`; BQ: skips when `create_if_empty=False`, else `CREATE_NEVER` fails job |
| `replace` | **Replaces** populated table with 0 rows (PG: drop+recreate; BQ: `WRITE_TRUNCATE`) | Creates empty table | PG: drops if exists / skips create; BQ: skips job | PG: drops if exists / creates when `create_if_empty=True`; BQ: skips when `create_if_empty=False`, else `CREATE_NEVER` |
| `truncate` | **Truncates** populated table to 0 rows (PG: `TRUNCATE TABLE`; BQ: `WRITE_TRUNCATE`) | Creates empty table | Skips create/load (returns 0) | PG: raises `ValueError`; BQ: skips when `create_if_empty=False`, else `CREATE_NEVER` |
| `fail` | Raises `ValueError` | Creates empty table | Skips create/load (returns 0) | PG: ignores `create_if_missing` (creates if `create_if_empty=True`, otherwise skips); BQ: skips when `create_if_empty=False`, else `CREATE_NEVER` fails job |

A dry-run export reference (`dry_run=True`) is rejected by non-dry-run `@sql.load` to prevent accidentally loading nonexistent files.

### Schema and Type Fidelity

- **Nullability**: Preserves `NULL` values across every column type.
- **Exact decimals**: Uses Arrow `decimal128` / `decimal256` (never downcast to float). For unconstrained PostgreSQL `NUMERIC` columns, scale is inferred from the first batch with a minimum scale of `9`; if a later batch exceeds the fixed precision/scale, export raises `ValueError` advising an explicit `CAST(... AS NUMERIC(p, s))` in the query.
- **Temporal types**: Preserves timezone-aware `TIMESTAMPTZ` / `TIMESTAMP` in UTC, naive `TIMESTAMP` / `DATETIME` without a timezone offset, `DATE`, and `TIME`.
- **Binary, JSON, and arrays**: Preserves `BYTEA`, `JSON` / `JSONB` (note: on PostgreSQL, `if_exists='replace'` creates a new `TEXT` column for JSON payloads; keep an existing `JSONB` column using `truncate` or `append`), and BigQuery `REPEATED` arrays.
- **Schema evolution and safety**: `evolve_schema=True` runs `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` on PostgreSQL and sets `ALLOW_FIELD_ADDITION` on BigQuery (for `append`). On PostgreSQL, incompatible column types are rejected **before** `TRUNCATE TABLE` runs.

### Retry Behavior

- **`@sql.export`**: On mid-export failure, AirSQL cleans up all attempt-owned shards using ownership tokens while leaving pre-existing unrelated files intact. Sharded retries generate a fresh per-attempt nonce so orphaned shards from crashed attempts are never mixed into the retry result. Single-file retries overwrite cleanly.
- **`@sql.load`**:
  - `replace` and `truncate` are idempotent across retries (single PostgreSQL transaction rollback; atomic BigQuery load or staging + `copy_table`).
  - `append` rolls back partial failures before commit, but post-commit retries of `append` are **not deduplicated**. Use `replace`/`truncate` or a downstream `@sql.merge` when strict retry idempotency is required.
  - `fail` deterministically rejects retries once the target table has been committed.

### Storage Schemes and Extras

- Install `airsql[dataframe]` (`pyarrow`) for Parquet reading and writing.
- Local `file://` paths work out of the box.
- Cloud schemes (`gs://`, `s3://`, `abfs://`) resolve lazily via Airflow `ObjectStoragePath` providers without importing cloud SDKs at DAG parse time.

## Related Operations

- [`@sql.extract_and_merge`](extract-and-merge.md) - Extract and merge/upsert
- [`@sql.query`](query.md) - Execute SQL and write to table
- [`@sql.load_dataframe`](load-dataframe.md) - Load DataFrame directly