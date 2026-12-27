---
description: "@sql.merge upserts a query's rows on conflict columns, with the update list you declare."
---

# Merge/Upsert

The `@sql.merge` decorator and `SQLMergeOperator` execute SQL and merge (upsert) results into a table, updating existing rows or inserting new ones based on conflict columns.

## Operator Usage

```python
from airsql.operators import SQLMergeOperator
from airsql import Table

merge_task = SQLMergeOperator(
    task_id='upsert_users',
    sql='SELECT id, name, email, updated_at FROM staging_users',
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    update_columns=['name', 'email', 'updated_at'],
    source_conn='postgres_conn',
    pre_truncate=False,
)

merge_task.execute(context)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str` | Yes | SQL query to execute |
| `output_table` | `Table` | Yes | Destination table reference |
| `conflict_columns` | `List[str]` | Yes | Columns for conflict detection (ON clause) |
| `update_columns` | `List[str]` | No | Columns to update on conflict (default: all non-conflict) |
| `source_conn` | `str` | Yes | Connection ID for the source database |
| `pre_truncate` | `bool` | No | If True, truncate before merge |
| `dry_run_flag` | `bool` | No | If True, simulate without writing |
| `dynamic_params` | `dict` | No | Parameters for dynamic task mapping |

## Decorator Usage

```python
from airsql import sql, Table


@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    source_conn='postgres_conn',
)
def upsert_users():
    return 'SELECT id, name, email, updated_at FROM staging_users'


merge_task = upsert_users()
```

## Examples

### Single Column Conflict

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.products'),
    conflict_columns=['sku'],
    source_conn='postgres_conn',
)
def sync_products():
    return """
    SELECT sku, name, price, updated_at
    FROM staging_products
    """
```

### Composite Key Conflict

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_metrics'),
    conflict_columns=['metric_date', 'metric_name'],
    source_conn='postgres_conn',
)
def update_metrics():
    return """
    SELECT 
        metric_date,
        metric_name,
        metric_value,
        updated_at
    FROM raw_metrics
    """
```

### Selective Column Update

Only update specific columns on conflict:

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    update_columns=['name', 'email', 'last_login'],
    source_conn='postgres_conn',
)
def update_user_profiles():
    return """
    SELECT id, name, email, last_login, created_at
    FROM user_updates
    """
```

### Pre-Truncate Before Merge

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='reporting.current_state'),
    conflict_columns=['entity_id'],
    pre_truncate=True,
    source_conn='postgres_conn',
)
def rebuild_current_state():
    return """
    SELECT entity_id, state_value, updated_at
    FROM entity_snapshot
    WHERE is_current = true
    """
```

### Merge from BigQuery

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.synced_data'),
    conflict_columns=['id'],
    source_conn='bigquery_conn',
)
def merge_from_bigquery(source_table):
    return 'SELECT * FROM {{ source_table }}'


task = merge_from_bigquery(
    source_table=Table(conn_id='bigquery_conn', table_name='analytics.export_data')
)
```

### Using SQL Files

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['user_id', 'event_date'],
    update_columns=['event_count', 'last_updated'],
    source_conn='postgres_conn',
    update_where='TARGET.last_updated < EXCLUDED.last_updated',
    sql_file='sql/user_events_merge.sql',
)
def merge_user_events(run_date):
    pass
```

## How Merge Works

1. Executes the SQL query to get the source data
2. Loads results into a pandas DataFrame
3. Inserts rows with backend-specific upsert semantics
4. Returns the table reference as a string

For PostgreSQL targets, AirSQL uses `INSERT ... ON CONFLICT ... DO UPDATE` and
converts pandas, NumPy, and PyArrow scalar values to native Python values before
executing the merge. Existing rows are only updated when selected values are
different, using an `IS DISTINCT FROM` guard to avoid no-op physical updates.

### PostgreSQL Example (Generated SQL)

```sql
INSERT INTO users (id, name, email, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT (id) 
DO UPDATE SET 
    name = EXCLUDED.name,
    email = EXCLUDED.email,
    updated_at = EXCLUDED.updated_at
WHERE (users.name, users.email, users.updated_at)
IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.email, EXCLUDED.updated_at)
```

This reduces WAL, dead tuples, and index churn for large merges where many rows
already contain the same values.

## Use Cases

| Scenario | Conflict Columns | Update Columns |
|----------|-----------------|----------------|
| User sync | `user_id` | All except `created_at` |
| Daily metrics | `date`, `metric_name` | `value` only |
| Product inventory | `sku` | `quantity`, `price` |
| Event deduplication | `event_id` | None (insert only) |

## Temporary Tables

Temporary tables are automatically dropped after merge:

```python
temp_table = Table(conn_id='postgres_conn', table_name='temp.staging', temporary=True)


@sql.merge(
    output_table=temp_table,
    conflict_columns=['id'],
    source_conn='postgres_conn',
)
def process_batch():
    return 'SELECT * FROM batch_data'
```

## Slowly Changing Dimension Type 2 (SCD2)

Use `@sql.query(output_table=..., mode=modes.SCD2(...))`,
`SQLQueryOperator(..., mode=modes.SCD2(...))`,
`SQLToTableOperator(..., mode=modes.SCD2(...))`, or call
`PostgresBackend.execute_sql_to_table(..., mode=modes.SCD2(...))` or
`BigQueryBackend.execute_sql_to_table(..., mode=modes.SCD2(...))` directly to
maintain Slowly Changing Dimension Type 2 history declaratively without writing
custom `MERGE` scripts.

> **Operator, decorator & backend entrypoints**
>
> There is intentionally **no `@sql.scd2` decorator**; invoke `modes.SCD2(...)`
> via `@sql.query(output_table=..., mode=modes.SCD2(...))`,
> `SQLQueryOperator(..., mode=modes.SCD2(...))`,
> `SQLToTableOperator(..., mode=modes.SCD2(...))`, or directly via
> `execute_sql_to_table(...)` on `PostgresBackend` / `BigQueryBackend`.
> `PostgresBackend.write_dataframe` and
> `BigQueryBackend.write_dataframe` reject `modes.SCD2` with `TypeError`, while
> `TrinoBackend` and `DuckDBBackend` fail closed with `ValueError` on both
> `execute_sql_to_table` and `write_dataframe`.

### Declarative Usage

With `@sql.query(..., mode=modes.SCD2(...))`:

```python
from airsql import Table, modes, sql


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.dim_customers'),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('segment', 'email'),
        effective_at_column='updated_at',
        duplicate_key_policy='deduplicate_latest',
        late_arrival_policy='error',
    ),
)
def build_dim_customers():
    return """
    SELECT customer_id, segment, email, updated_at
    FROM staging.customers
    """
```

Or with `SQLToTableOperator` (or `SQLQueryOperator`):

```python
from datetime import UTC, datetime

from airsql import Table, modes
from airsql.operators import SQLToTableOperator

scd2_task = SQLToTableOperator(
    task_id='build_dim_customers',
    sql="""
        SELECT customer_id, segment, email, updated_at
        FROM staging.customers
    """,
    output_table=Table(conn_id='postgres_conn', table_name='analytics.dim_customers'),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('segment', 'email'),
        effective_at_column='updated_at',
        duplicate_key_policy='deduplicate_latest',
        late_arrival_policy='error',
    ),
)
```

For batch-level timestamps (or direct backend calls without an operator):

```python
from datetime import UTC, datetime

from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

backend = PostgresBackend(conn_id='postgres_conn')
summary = backend.execute_sql_to_table(
    'SELECT customer_id, segment, email FROM staging.customers',
    Table(conn_id='postgres_conn', table_name='analytics.dim_customers'),
    mode=modes.SCD2(
        business_keys=('customer_id',),
        effective_at=datetime(2026, 1, 15, 0, 0, 0, tzinfo=UTC),
    ),
)
```

Replace `PostgresBackend` with `BigQueryBackend` from
`airsql.backends.bigquery` for BigQuery targets.

### Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `business_keys` | `tuple[str, ...]` | *(required)* | Non-empty sequence of key columns identifying an entity; cannot overlap `tracked_columns` or history columns. `NULL` keys raise `SCD2ValidationError`. |
| `tracked_columns` | `tuple[str, ...] \| None` | `None` | Columns compared with `IS DISTINCT FROM`. When `None`, defaults to all resolved data columns except `business_keys`, `effective_at_column`, and `deduplicate_order_by`. |
| `valid_from_column` | `str` | `'valid_from'` | History column storing the inclusive version start timestamp. |
| `valid_to_column` | `str` | `'valid_to'` | History column storing the exclusive version end timestamp. |
| `open_valid_to` | `datetime \| str \| None` | `None` | Value written to `valid_to_column` for open/current rows (`NULL` by default, or a timezone-aware `datetime` / ISO-8601 string with explicit offset or `Z`, normalized to UTC). Must be strictly later than `effective_at`. |
| `is_current_column` | `str \| None` | `'is_current'` | Boolean current-row indicator column (`BOOLEAN NOT NULL` on PostgreSQL initial load; `TRUE`/`FALSE` on BigQuery). Set to `None` to omit the flag column. |
| `effective_at` | `datetime \| str \| None` | `None` | Batch-level effective timestamp (timezone-aware `datetime` or ISO-8601 string with offset/`Z`, normalized to UTC). Mutually exclusive with `effective_at_column`; defaults at runtime to current UTC (`datetime.now(UTC)`) when both are `None`. |
| `effective_at_column` | `str \| None` | `None` | Source column providing per-row effective timestamps (cast to `TIMESTAMPTZ` / `TIMESTAMP`). Mutually exclusive with `effective_at`; cannot collide with `business_keys`, `tracked_columns`, `valid_to_column`, or `is_current_column`. |
| `duplicate_key_policy` | `'error' \| 'deduplicate_latest'` | `'error'` | `'error'` raises `SCD2DuplicateKeyError` on duplicate `business_keys` in a batch; `'deduplicate_latest'` keeps one row per key via `ROW_NUMBER()` ordered by `deduplicate_order_by` (or `effective_at_column`) `DESC NULLS LAST` (include tie-breaking columns for deterministic winner selection). |
| `late_arrival_policy` | `'error' \| 'ignore'` | `'error'` | `'error'` raises `SCD2LateArrivalError` on out-of-order or conflicting rows; `'ignore'` drops late rows while applying valid rows in the same batch. |
| `deduplicate_order_by` | `tuple[str, ...] \| None` | `None` | Ordering columns (`DESC NULLS LAST`) used when `duplicate_key_policy='deduplicate_latest'`. Required unless `effective_at_column` is set (used automatically when `deduplicate_order_by` is `None`). Include enough columns to uniquely break ties because winner selection among tied rows is unspecified by SQL. |

### Validity Intervals and Current-Row Semantics

- **Half-open intervals**: each version spans `[valid_from, valid_to)` (`valid_from` inclusive, `valid_to` exclusive). When a tracked column changes, the prior current row is closed with `valid_to = effective_at` (and `is_current = FALSE` when enabled) and the new version opens with `valid_from = effective_at`.
- **Open-row representation**: `open_valid_to=None` (default) writes `NULL` to `valid_to_column` for open rows; configuring a UTC sentinel such as `'9999-12-31T23:59:59Z'` writes that timestamp instead.
- **Optional `is_current_column`**: set `is_current_column=None` to omit the boolean flag column. Current-row matching then falls back to `valid_to IS NULL` (or `valid_to IS NOT DISTINCT FROM open_valid_to` when a sentinel is configured).
- **Deterministic UTC timestamps**: `effective_at` and `open_valid_to` must be timezone-aware and are normalized to UTC ISO-8601; `effective_at_column` values are cast explicitly to `TIMESTAMPTZ` (PostgreSQL) or `TIMESTAMP` (BigQuery).
- **Control column exclusion**: source-only control columns (`effective_at_column` and `deduplicate_order_by`) are excluded from newly created target schemas and from auto-resolved `tracked_columns` unless explicitly tracked (for `deduplicate_order_by`, via `tracked_columns` or `business_keys`).

### Null-Safe Change Detection

AirSQL compares each column in `tracked_columns` using `IS DISTINCT FROM`:

- `NULL -> value` and `value -> NULL` transitions open a new version and close the prior current row.
- `NULL -> NULL`, equal values, and changes solely in untracked columns are treated as unchanged no-ops.
- Existing target `business_keys` absent from the incoming source batch remain untouched.

### Duplicate Keys and Late-Arrival Policies

- **`duplicate_key_policy`**:
  - `'error'` (default): fails with `SCD2DuplicateKeyError` and rolls back whenever the source batch contains more than one row for the same business key.
  - `'deduplicate_latest'`: orders duplicate rows per business key by `deduplicate_order_by` (or `effective_at_column` when `deduplicate_order_by` is `None`) `DESC NULLS LAST` using `ROW_NUMBER() OVER (PARTITION BY <business_keys> ORDER BY <order_cols> DESC NULLS LAST)` and keeps `rn = 1`. Requires either `effective_at_column` or `deduplicate_order_by`. Include enough ordering columns to uniquely break ties for deterministic selection, because winner selection among tied rows with identical ordering keys is unspecified by SQL.
- **`late_arrival_policy`**:
  - `'error'` (default): raises `SCD2LateArrivalError` and rolls back if any staged row has `effective_at < valid_from` of the current row, overlaps any closed `[valid_from, valid_to)` history interval (`effective_at < valid_from` or `effective_at < valid_to`), or has `effective_at = valid_from` with different tracked values.
  - `'ignore'`: filters those late or conflicting rows out of the staged batch while still applying valid rows in the same batch.

### Idempotent Replay and Failure Recovery

- Re-running identical input with the same `effective_at` (or `effective_at_column`) evaluates every matching row as unchanged and performs an idempotent no-op without creating duplicate versions.
- Any validation or execution failure (`SCD2ValidationError`, `SCD2DuplicateKeyError`, `SCD2LateArrivalError`, or database constraint errors) rolls back atomically, leaving zero partially closed rows and preserving non-overlapping `[valid_from, valid_to)` intervals with exactly one current row per business key.

### Native Warehouse Execution and Engine Support

- **PostgreSQL (`PostgresBackend`)**: executes in a single transaction using `ON COMMIT DROP` temporary staging tables, acquires `LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE` for incremental loads, and executes the close `UPDATE` before the new-version `INSERT` so partial unique indexes (such as `WHERE is_current`) and `BIGSERIAL` surrogate keys work cleanly.
- **BigQuery (`BigQueryBackend`)**: runs a native SQL script that validates source constraints before an atomic `CREATE TABLE ... AS SELECT` on initial load (preserving `partition_by`, `partition_type`, and `cluster_by`), and wraps incremental `MERGE` execution in `BEGIN ... BEGIN TRANSACTION; ... COMMIT TRANSACTION; EXCEPTION WHEN ERROR THEN ROLLBACK TRANSACTION; RAISE; END;`, translating `AIRSQL_SCD2_*` error markers into typed `SCD2Error` exceptions.
- **Trino & DuckDB**: fail closed with an actionable `ValueError` on both `execute_sql_to_table` and `write_dataframe` (`'scd2'` is unsupported by `TrinoBackend` and `DuckDBBackend`; use `PostgresBackend` or `BigQueryBackend`). On PostgreSQL and BigQuery, `PostgresBackend.write_dataframe` and `BigQueryBackend.write_dataframe` reject `modes.SCD2` with `TypeError`.

## Related Operations

- [`@sql.query`](query.md) - Write results to table
- [`@sql.append`](append.md) - Append without conflict detection
- [`@sql.merge_dataframe`](merge-dataframe.md) - Merge DataFrame directly
