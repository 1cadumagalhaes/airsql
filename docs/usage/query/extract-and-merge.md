---
description: "@sql.extract_and_merge makes the same cross-connection hop, merged into the destination instead of replaced."
---

# Extract and Merge

The `@sql.extract_and_merge` decorator combines SQL extraction and streaming merge into a single TaskFlow-compatible task. Results stream across connections in bounded Arrow batches and merge directly into the destination table without materializing a pandas DataFrame.

## Usage

```python
from airsql import sql, Table


@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    source_conn='bigquery_conn',
)
def sync_users():
    return """
    SELECT id, name, email, updated_at
    FROM staging_users
    WHERE processed = true
    """


merge_task = sync_users()
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `output_table` | `Table` | Yes | Destination table reference |
| `conflict_columns` | `List[str]` | Yes | Columns for conflict detection |
| `update_columns` | `List[str]` | No | Columns to update (default: all non-conflict) |
| `source_conn` | `str` | Yes | Connection ID for source database |
| `timestamp_column` | `str` | No | Column to populate with current timestamp |
| `sql_file` | `str` | No | Path to SQL file |
| `update_where` | `str` | No | Optional `DO UPDATE ... WHERE` predicate to filter updates |
| `dry_run` | `bool` | No | If True, simulate without writing |
| `batch_size` | `int` | No | Rows fetched per streaming batch (keyword-only; default `50_000`) |
| `staging_path` | `StoragePathLike \| None` | No | Jinja-templated optional object-storage staging location (keyword-only) |
| `staging_routes` | `Sequence[StagingRoute]` | No | Configured object-storage staging routes (keyword-only; default `()`) |
| `planner_policy` | `PlannerPolicy \| None` | No | Override execution routing policy (keyword-only) |
| `schema_contract` | `SchemaContract \| None` | No | Schema contract for validation or additive evolution (keyword-only) |
| `source_capabilities` | `ConnectorCapabilities \| None` | No | Declared source capability overrides (keyword-only) |
| `target_capabilities` | `ConnectorCapabilities \| None` | No | Declared target capability overrides (keyword-only) |
| `estimated_rows` | `int \| None` | No | Estimated source row count for routing decisions (keyword-only) |
| `estimated_bytes` | `int \| None` | No | Estimated source size in bytes for routing decisions (keyword-only) |
| `**template_vars` | `Any` | No | Variables passed to Jinja template |

## Examples

### Single Column Conflict

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='inventory.products'),
    conflict_columns=['sku'],
    source_conn='bigquery_conn',
)
def sync_products():
    return """
    SELECT sku, name, quantity, price
    FROM product_updates
    WHERE DATE(updated_at) = '{{ ds }}'
    """
```

### Composite Key Conflict

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_metrics'),
    conflict_columns=['metric_date', 'metric_name'],
    update_columns=['metric_value'],
    source_conn='bigquery_conn',
)
def update_daily_metrics():
    return """
    SELECT
        metric_date,
        metric_name,
        metric_value
    FROM metrics_source
    WHERE metric_date = '{{ ds }}'
    """
```

### Selective Column Update

Only update specific columns on conflict:

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['user_id', 'event_date'],
    update_columns=['event_count', 'last_updated'],
    source_conn='bigquery_conn',
)
def merge_user_events():
    return """
    SELECT
        user_id,
        event_date,
        COUNT(*) as event_count,
        CURRENT_TIMESTAMP() as last_updated
    FROM raw_events
    WHERE event_date = '{{ ds }}'
    GROUP BY user_id, event_date
    """
```

### With Timestamp Tracking

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='audit.change_log'),
    conflict_columns=['change_id'],
    timestamp_column='loaded_at',
    source_conn='bigquery_conn',
)
def sync_changes():
    return """
    SELECT change_id, entity, action
    FROM change_events
    WHERE processed = false
    """
```

### Using SQL Files

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    sql_file='sql/user_merge.sql',
    source_conn='bigquery_conn',
)
def merge_users(run_date):
    pass
```

### Dry Run Mode

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='test.preview'),
    conflict_columns=['id'],
    source_conn='bigquery_conn',
    dry_run=True,
)
def preview_merge():
    return 'SELECT * FROM updates LIMIT 100'
```

## How It Works

1. Extracts data from the source database using SQL
2. Streams bounded PyArrow record batches (`batch_size` rows per batch, default `50_000`) without loading the full result into a pandas DataFrame
3. Stages the batches and performs the merge/upsert in one logical publish:
   - If conflict columns match: UPDATE specified columns
   - If no match: INSERT new row
4. Returns the destination table reference as a string

When `source_conn` and `output_table.conn_id` differ, the operator routes the write automatically; see [Automatic Cross-Connection Strategy Routing](index.md#automatic-cross-connection-strategy-routing).

### Bounded Multi-Batch Staged Merge (#41)

Cross-connection merges stream batches into staging and deduplicate them before touching the target:

- **Last-row-wins deduplication**: Each staged row receives a monotonically increasing `_airsql_seq` value across batches. Before the upsert, duplicate keys are collapsed to the last row seen:
  - PostgreSQL: `SELECT DISTINCT ON (conflict_columns) ... ORDER BY conflict_columns, _airsql_seq DESC`
  - BigQuery: `QUALIFY ROW_NUMBER() OVER (PARTITION BY conflict_columns ORDER BY _airsql_seq DESC) = 1`
- **Reserved column**: `_airsql_seq` is reserved for merge staging. Source query results containing `_airsql_seq` and existing target tables with an `_airsql_seq` column are rejected with `ValueError`.
- **`pre_truncate`**: Available on `@sql.merge`, `SQLMergeOperator`, and `modes.Merge` (`@sql.extract_and_merge` has no `pre_truncate` parameter). When enabled, the target is truncated inside the same transaction before the merge. With a 0-row source, `pre_truncate=True` raises `ValueError` (`Refusing to pre_truncate target with 0 rows in source`) instead of wiping the target.
- **Schema evolution**: With `schema_contract=SchemaContract.evolve()`, new source columns are added to PostgreSQL via `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` and to BigQuery via schema update before merge. An empty source skips target `ADD COLUMN` entirely. When columns are being added, any `conflict_columns` missing from the existing target table raise `ValueError` before staging; `conflict_columns` must already exist on the target table.
- **Atomic rollback and cleanup**: PostgreSQL stages into a `TEMP` table (`ON COMMIT DROP`) and merges in one transaction, rolling back on any mid-stream failure. BigQuery loads batches into an attempt-scoped staging table (`<dst>_airsql_stg_<hex>` with a 24-hour `expires` safety net), publishes once, and deletes the staging table in a `finally` block (logging a warning if cleanup fails).

`SQLToTableOperator` and the table-writing decorators (including `@sql.extract_and_merge`) accept these keyword-only options: `batch_size`, `staging_path`, `staging_routes`, `planner_policy`, `source_capabilities`, `target_capabilities`, `schema_contract`, `estimated_rows`, and `estimated_bytes`.

## TaskFlow Integration

```python
from airflow.sdk import dag
from airsql import sql, Table


@dag(schedule='@daily')
def my_dag():

    @sql.extract_and_merge(
        output_table=Table(conn_id='postgres_conn', table_name='warehouse.dimensions'),
        conflict_columns=['dim_id'],
        source_conn='bigquery_conn',
    )
    def sync_dimensions():
        return "SELECT * FROM dim_updates WHERE date = '{{ ds }}'"

    @sql.query(
        output_table=Table(conn_id='postgres_conn', table_name='reports.fact_table'),
        source_conn='postgres_conn',
    )
    def process_facts():
        return "SELECT * FROM source_facts WHERE date = '{{ ds }}'"

    dimensions = sync_dimensions()
    facts = process_facts()
    facts.set_upstream(dimensions)


my_dag()
```

## Related Operations

- [`@sql.extract_and_load`](extract-and-load.md) - Extract and load (no merge)
- [`@sql.merge`](merge.md) - Merge SQL query results
- [`@sql.merge_dataframe`](merge-dataframe.md) - Merge DataFrame directly