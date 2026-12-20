---
description: "@sql.replace swaps the target table's contents in one step, keeping the schema you already have."
---

# Replace Table

The `@sql.replace` decorator and `SQLReplaceOperator` execute SQL and completely replace the destination table content. For PostgreSQL targets, `reader_safe` mode replaces the contents of an existing table in one transaction without dropping or recreating it, so concurrent readers never observe zero rows.

## Operator Usage

```python
from airsql.operators import SQLReplaceOperator
from airsql import Table

replace_task = SQLReplaceOperator(
    task_id='refresh_daily_report',
    sql='SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)

replace_task.execute(context)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str` | Yes | SQL query to execute |
| `output_table` | `Table` | Yes | Destination table reference |
| `source_conn` | `str` | Yes | Connection ID for the source database |
| `replace_mode` | `Literal['truncate', 'reader_safe'] \| None` | No | Operator only: `None` (default `replace`), `'truncate'`, or `'reader_safe'` (keyword-only) |
| `replace_writer_lock` | `Literal['serialize', 'fail_fast']` | No | Operator only: advisory writer lock for `replace_mode='reader_safe'` (default `'serialize'`; keyword-only) |
| `allow_empty_snapshot` | `bool` | No | Operator only: allow a valid empty snapshot to replace with 0 rows in `reader_safe` mode (default `True`; keyword-only) |
| `method` | `str` | No | Decorator only: `'replace'` (default), `'truncate'`, or `'reader_safe'` |
| `writer_lock` | `Literal['serialize', 'fail_fast']` | No | Decorator only: advisory writer lock for `method='reader_safe'` (default `'serialize'`; keyword-only) |
| `allow_empty_snapshot` | `bool` | No | Decorator only: allow a valid empty snapshot to replace with 0 rows for `method='reader_safe'` (default `True`; keyword-only) |
| `batch_size` | `int` | No | Rows fetched per streaming batch (keyword-only; default `50_000`) |
| `staging_path` | `StoragePathLike \| None` | No | Jinja-templated optional object-storage staging location (keyword-only) |
| `staging_routes` | `Sequence[StagingRoute]` | No | Configured object-storage staging routes (keyword-only; default `()`) |
| `planner_policy` | `PlannerPolicy \| None` | No | Override execution routing policy (keyword-only) |
| `source_capabilities` | `ConnectorCapabilities \| None` | No | Declared source capability overrides (keyword-only) |
| `target_capabilities` | `ConnectorCapabilities \| None` | No | Declared target capability overrides (keyword-only) |
| `schema_contract` | `SchemaContract \| None` | No | Schema contract for validation or additive evolution (keyword-only) |
| `estimated_rows` | `int \| None` | No | Estimated source row count for routing decisions (keyword-only) |
| `estimated_bytes` | `int \| None` | No | Estimated source size in bytes for routing decisions (keyword-only) |
| `dry_run_flag` | `bool` | No | If True, simulate without writing |
| `dynamic_params` | `dict` | No | Parameters for dynamic task mapping |

## Decorator Usage

```python
from airsql import sql, Table


@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)
def refresh_daily_report():
    return """
    SELECT DATE(created_at) as date, COUNT(*) as total
    FROM orders
    GROUP BY DATE(created_at)
    """


report_task = refresh_daily_report()
```

## Examples

### Cache Refresh

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='cache.active_users_cache'),
    source_conn='postgres_conn',
)
def refresh_user_cache():
    return """
    SELECT id, name, email, last_login
    FROM users 
    WHERE last_login > CURRENT_DATE - INTERVAL '30 days'
    """
```

### Materialized View Replacement

```python
@sql.replace(
    output_table=Table(
        conn_id='bigquery_conn', table_name='reporting.mart_user_metrics'
    ),
    source_conn='bigquery_conn',
)
def rebuild_user_metrics():
    return """
    SELECT 
        user_id,
        COUNT(*) as total_orders,
        SUM(amount) as total_spent,
        MAX(order_date) as last_order_date
    FROM orders
    GROUP BY user_id
    """
```

### Cross-Database Replacement

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.external_data'),
    source_conn='bigquery_conn',
)
def sync_from_bigquery(source_table):
    return f'SELECT * FROM {{ source_table }}'


task = sync_from_bigquery(
    source_table=Table(conn_id='bigquery_conn', table_name='analytics.user_scores')
)
```

### Date-Partitioned Refresh

```python
@sql.replace(
    output_table=Table(
        conn_id='postgres_conn', table_name='reports.current_month_summary'
    ),
    source_conn='postgres_conn',
)
def monthly_summary():
    return """
    SELECT 
        DATE_TRUNC('month', created_at) as month,
        COUNT(*) as total_orders,
        SUM(amount) as revenue
    FROM orders
    WHERE created_at >= DATE_TRUNC('month', CURRENT_DATE)
    GROUP BY 1
    """
```

### Using SQL Files

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.kpi_dashboard'),
    source_conn='postgres_conn',
    sql_file='sql/kpi_dashboard.sql',
)
def refresh_kpis(report_date):
    pass
```

### Reader-Safe Replace (`reader_safe`)

Use `method='reader_safe'` on `@sql.replace` or `replace_mode='reader_safe'` on `SQLReplaceOperator` to replace an existing PostgreSQL table without reader-visible gaps:

```python
from airsql import sql, Table


@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='bigquery_conn',
    method='reader_safe',
    writer_lock='serialize',
    allow_empty_snapshot=True,
)
def refresh_daily_report():
    return 'SELECT date, total FROM analytics.daily_summary_stage'
```

```python
from airsql.operators import SQLReplaceOperator
from airsql import Table

replace_task = SQLReplaceOperator(
    task_id='refresh_daily_report',
    sql='SELECT date, total FROM analytics.daily_summary_stage',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='bigquery_conn',
    replace_mode='reader_safe',
    replace_writer_lock='fail_fast',
    allow_empty_snapshot=False,
)
```

**PostgreSQL semantics**: `reader_safe` requires the target table to already exist as a regular or partitioned table (`relkind` `r` or `p`). AirSQL stages the streamed batches into a `TEMP` table (`ON COMMIT DROP`), acquires a transaction-scoped advisory lock keyed to the target table OID, then applies `DELETE` and `INSERT ... SELECT` to the existing live table inside one transaction. Because the operation never runs `DROP`, `CREATE`, or `TRUNCATE` on the target and keeps the same table OID, indexes, constraints, grants, and partitions are preserved. Concurrent readers keep seeing the previous committed snapshot until commit and never observe 0 rows (`AccessExclusiveLock` is not taken).

- `writer_lock='serialize'` (decorator) / `replace_writer_lock='serialize'` (operator), default, waits on `pg_advisory_xact_lock` when another `reader_safe` replace is running against the same table.
- `writer_lock='fail_fast'` (`replace_writer_lock='fail_fast'`) uses `pg_try_advisory_xact_lock` and raises `ConcurrentSnapshotReplaceError` immediately instead of waiting (before streaming I/O).
- `allow_empty_snapshot=True` (default) treats a valid 0-row snapshot as a complete replacement to 0 rows. `allow_empty_snapshot=False` raises `ValueError` instead of wiping the target.
- Non-default `writer_lock` or `allow_empty_snapshot` values are rejected with `ValueError` on `@sql.replace` unless `method='reader_safe'`.
- Target DDL is refused: the target table must exist before a `reader_safe` replace, and schema contracts are evaluated with target DDL disabled.

**BigQuery**: `reader_safe` is fail-closed. Both same-connection and cross-connection writes targeting BigQuery raise `ValueError` (`reader_safe replace is not supported for BigQuery targets`), and automatic routing refuses to select a strategy for `reader_safe` toward BigQuery. It is never silently downgraded to a destructive replace.

## Replace vs Truncate

| Operation | Behavior | Use Case |
|-----------|----------|----------|
| `replace` | Drops table and recreates with new data | Schema might change; complete refresh |
| `truncate` | Truncates table, preserves structure | Same schema; just new data |
| `reader_safe` | PostgreSQL only: stages a snapshot and replaces the contents of the existing table inside one transaction (same OID, no DDL, advisory writer lock) | Complete refresh of an existing table without readers observing 0 rows and without losing dependent objects |

The `replace` operation:

1. Drops the existing table completely
2. Creates a new table with the query results
3. Does NOT preserve indexes, constraints, or defaults

## Behavior

1. Executes the SQL query against the source database
2. Streams results in bounded Arrow batches (cross-connection writes) without materializing a pandas DataFrame
3. Publishes to the target table according to the mode:
   - `replace`: drops and recreates the table with the result schema and data
   - `truncate`: truncates the table and reloads it inside a transaction
   - `reader_safe`: stages the snapshot and replaces the existing PostgreSQL table's rows inside one transaction
4. Returns the table reference as a string

## Important Notes

- Default `replace` **drops and recreates** the table - all indexes, constraints, and defaults are lost
- Use `@sql.truncate` or `method='reader_safe'` if you want to preserve table structure; `reader_safe` additionally avoids an observable empty table for concurrent readers
- `reader_safe` is supported on PostgreSQL targets only; BigQuery targets fail closed with `ValueError`
- The operation is atomic - either complete success or no changes

## Related Operations

- [`@sql.truncate`](truncate.md) - Truncate while preserving structure
- [`@sql.query`](query.md) - Append mode with optional pre-truncate
- [`@sql.append`](append.md) - Add to existing data