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
| `checks` | `CheckInput \| Sequence[CheckInput] \| None` | No | Pre-publish validation checks run against the isolated candidate before promotion (keyword-only) |
| `post_publish_checks` | `CheckInput \| Sequence[CheckInput] \| None` | No | Explicit opt-in post-publish checks run strictly after promotion against the live target (keyword-only) |
| `publication_strategy` | `Literal['auto', 'in_place', 'swap']` | No | Staged promotion strategy (keyword-only; default `'auto'`). `'swap'` is opt-in for PostgreSQL `Replace(truncate=False, reader_safe=False)` only |
| `staging_schema` | `str \| None` | No | Optional PostgreSQL schema for staged candidate tables (keyword-only; no dot) |
| `staging_dataset` | `str \| None` | No | Optional BigQuery dataset (`dataset` or `project.dataset`) for staged candidate tables (keyword-only) |
| `validation_timeout` | `float \| None` | No | Positive finite overall deadline in seconds across staged checks (keyword-only) |
| `approval_token` | `ApprovalTokenInput` | No | Optional `#86` `ApprovalToken`, mapping, or 1-arg/2-arg callable resolver verified before promotion (keyword-only) |
| `approval_secret_key` | `bytes \| None` | No | Optional non-empty HMAC secret key for verifying `approval_token` (keyword-only) |
| `staged_validation` | `StagedValidationConfig \| None` | No | Full staged validation configuration object; cannot be combined with individual staged kwargs (keyword-only) |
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

## Staged Validation Before Publishing

`@sql.replace` and `SQLReplaceOperator` support staged candidate validation so you can materialize a replacement into an isolated candidate table, run data-quality checks against that candidate, optionally verify an execution approval token, and promote to the live target only when every gate passes. No new `@sql.*` decorator is added; reuse your existing [`@sql.check`](check.md) definitions uncalled or wrap checks with `pre_publish_check`, `post_publish_check`, and `StagedValidationConfig` from `airsql.staging`.

```python
from airsql import Table, sql
from airsql.staging import (
    StagedValidationConfig,
    post_publish_check,
    pre_publish_check,
)

target = Table(conn_id='postgres_conn', table_name='reports.daily_summary')


@sql.check(conn_id='postgres_conn', timeout_seconds=30.0)
def check_non_empty():
    return 'SELECT COUNT(*) > 0 FROM reports.daily_summary'


@sql.check(conn_id='postgres_conn', timeout_seconds=15.0)
def check_live_row_count():
    return 'SELECT COUNT(*) > 0 FROM {{ table }}'


@sql.replace(
    output_table=target,
    source_conn='postgres_conn',
    checks=[check_non_empty],
    post_publish_checks=[check_live_row_count],
    validation_timeout=60.0,
)
def refresh_daily_summary():
    return """
    SELECT DATE(created_at) AS date, COUNT(*) AS total
    FROM orders
    GROUP BY 1
    """
```

For full control (such as `cleanup_on_failure`, `approval_now`, `plan_fingerprint`, `require_approval_run_binding`, `allow_empty_snapshot`, or `writer_lock`), pass a single `StagedValidationConfig` instance instead of individual staged keyword arguments:

```python
config = StagedValidationConfig(
    pre_publish_checks=(pre_publish_check(check_non_empty),),
    post_publish_checks=(
        post_publish_check(
            name='live_not_empty',
            sql='SELECT COUNT(*) > 0 FROM {{ table }}',
        ),
    ),
    publication_strategy='auto',
    staging_schema='staging',
    validation_timeout=60.0,
    cleanup_on_failure=True,
)


@sql.replace(
    output_table=target,
    source_conn='postgres_conn',
    staged_validation=config,
)
def refresh_daily_summary_with_config():
    return 'SELECT DATE(created_at) AS date, COUNT(*) AS total FROM orders GROUP BY 1'
```

You can pass an uncalled `@sql.check` task decorator, a `SQLCheckOperator` instance, a `StagedCheck`, or a plain callable returning a SQL `str` or `airsql.File` (and `sql_file` checks are supported as well). Checks must target the same connection as `output_table`.

### Virtual-to-Physical Relation Mapping

During the `pre_publish` phase, AirSQL binds references to the destination table onto the attempt-isolated candidate relation:

- **Template & callable bindings**: `{{ table }}`, `{{ target }}`, `{{ target_table }}`, and `{{ source_table }}` (when not overridden) resolve to the candidate table in `pre_publish` and to the live target in `post_publish`. In `pre_publish`, `{{ candidate }}` and `{{ candidate_table }}` also point to the candidate table. `Table` values nested in `template_vars`, `source_table`, or `File.variables` are rebound automatically, and both `File` objects and `sql_file` paths are supported.
- **SQL rewriting (`sqlglot` + core-safe fallback)**: When `sqlglot` is installed, AirSQL performs AST-scoped table rewriting via `rewrite_sql_tables`, passing explicit `pg_temp` for PostgreSQL session-temp candidates and avoiding a forced `'public'` default for unqualified or non-`public` targets. Without `sqlglot`, a core-safe lexer fallback rewrites matching target references while preserving CTE names, string literals, dollar-quoted strings, comments (including nested PostgreSQL block comments), and implicit aliases.

### Explicit `post_publish_checks` Separation

`post_publish_checks` is an explicit opt-in phase that executes strictly after candidate promotion against the live target table:

- **No silent phase mixing**: Passing a `post_publish_check(...)` into `checks=` or a `pre_publish_check(...)` into `post_publish_checks=` raises `ValueError`. Attempting to override a check's phase via `pre_publish_check(..., phase='post_publish')` or vice versa also raises `ValueError`.
- **Failure semantics after promotion**: A post-publish failure (`StagedCheckFailedError`), timeout (`StagedCheckTimeoutError`), or unexpected exception (wrapped in `StagedValidationError`) never rolls back the already-committed live target. Instead, the exception preserves `promoted=True`, attaches `publish_result` (also recorded on `op.last_staged_result`), and suppresses auto-outlets so downstream assets are not marked updated.

### Attempt Isolation & Cleanup

Each execution derives an `AttemptStagingIdentity` from `(dag_id, run_id, task_id, map_index, try_number)` combined with a fresh random nonce, hashed into a 16-character token:

- **Bounded names**: PostgreSQL candidate tables use `_airsql_stg_<slug>_<token>` (slug capped at 28 characters, keeping the identifier at most 57 bytes, strictly `<= 63` bytes). Swap backups use `_airsql_bak_<12-hex>` (24 bytes, strictly `<= 63` bytes). BigQuery candidates use `_airsql_stg_<slug>_<token>` (slug capped at 48 characters) in `staging_dataset` or the target dataset.
- **Guaranteed cleanup**: Candidate tables are cleaned up on success, check failure (`StagedCheckFailedError`), timeout (`StagedCheckTimeoutError`), stale approval (`StaleApprovalError`), or concurrent conflict (`ConcurrentSnapshotReplaceError`). Uncommitted PostgreSQL session-temp candidates are dropped automatically on rollback. Cleanup failures warn without masking the primary error, and all error messages, check results, and logs pass through secret redaction.

### PostgreSQL Stable Relation Identity

- **`'auto'`, `'in_place'`, and `method='reader_safe'`**: When the target exists (or `method='reader_safe'` / `method='truncate'`), AirSQL keeps the target's relation identity—preserving table OID, dependent views, foreign keys, grants, and indexes—by promoting inside a transaction under the advisory writer lock without imposing `ALTER TABLE RENAME` swaps. For `method='truncate'` (with `reader_safe=False`), it executes `TRUNCATE TABLE ... RESTART IDENTITY` followed by `INSERT ... SELECT`; otherwise it performs snapshot `DELETE` + `INSERT ... SELECT`. Concurrent writer contention with `writer_lock='fail_fast'` or target OID drift raises `ConcurrentSnapshotReplaceError`.
- **Opt-in `publication_strategy='swap'`**: Available only for `Replace(truncate=False, reader_safe=False)` (rejected with `ValueError` for `reader_safe=True` or `truncate=True`). Swap materializes the candidate with the full new schema (`project_to_target=False`), verifies the target OID under lock, swaps via rename, and drops the backup table without `CASCADE` so dependent objects cannot be silently destroyed.

### BigQuery Staged Replace

- **Candidate materialization**: Materializes into an attempt-isolated BigQuery candidate table while preserving `partition_by`, `partition_type`, `cluster_by`, `location`, and `schema_fields`.
- **Strict schema contract**: Evaluates `SchemaContract` with `allow_target_ddl=False`, rejecting additive columns (`SchemaContractError`) and incompatible diffs before touching the live target.
- **Optimistic concurrency & atomic promotion**: Captures target `exists`, `etag`, `modified`, and `created` before validation and re-checks them right before promotion, raising `ConcurrentSnapshotReplaceError` on concurrent drift. Promotion uses an atomic `WRITE_TRUNCATE` copy job (`cl.copy_table`).
- **Timeout cancellation**: Timed-out BigQuery check jobs are cancelled best-effort (`job.cancel()`) before raising `StagedCheckTimeoutError`.

### Optional Approval Gate (`#86`)

You can gate promotion on an `#86` `ApprovalToken` verified against the execution's `ExecutionPlanFingerprint` after `pre_publish` checks pass and before touching the live target:

- Pass `approval_token` as an `ApprovalToken`, mapping, or callable resolver accepting either 1 argument (`plan`) or 2 arguments (`plan, context`).
- Pass `approval_secret_key` as non-empty `bytes` when verifying HMAC-signed tokens.
- Verification failures raise `StaleApprovalError` before promotion, clean up the candidate, and suppress auto-outlets.

### Logical `Asset` Preservation & Zero-False-Update Guarantees

- AirSQL emits the logical asset `airsql://database/<conn_id>/<fq_table>` and records write metrics strictly **after** validation and promotion succeed (and after `post_publish_checks` pass, if configured).
- Attempt-isolated candidate relations are never emitted as Airflow assets.
- On any failure, contract rejection, timeout, stale approval, concurrent conflict, or post-publish failure, auto-outlets remain suppressed so downstream asset-aware DAGs are never falsely triggered.

### Fail-Closed Guards

Staged validation fails closed on unsupported configurations:

- `deferrable=True` raises `ValueError` with staged validation.
- Cross-engine `sources=...` execution raises `ValueError` with staged validation.
- Non-`Replace` write modes (`Append`, `Merge`, `DeleteInsert`, `FailIfExists`, `ExecuteDDL`) raise `ValueError`.
- Unsupported dialects (such as Trino or DuckDB) raise `ValueError` (only `postgres` and `bigquery` are supported).
- Combining `staged_validation=` with any individual staged keyword argument (`checks`, `post_publish_checks`, `publication_strategy`, `staging_schema`, `staging_dataset`, `validation_timeout`, `approval_token`, `approval_secret_key`) raises `ValueError`.
- `publication_strategy='swap'` with `reader_safe=True` or `truncate=True` raises `ValueError`.
- `dry_run=True` / `dry_run_flag=True` stays on the dry-run path without creating staging candidates or running staged checks.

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

- [`@sql.check`](check.md) - Data quality checks (reusable inside staged replacements)
- [`@sql.truncate`](truncate.md) - Truncate while preserving structure
- [`@sql.query`](query.md) - Append mode with optional pre-truncate
- [`@sql.append`](append.md) - Add to existing data
