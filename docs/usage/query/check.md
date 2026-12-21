---
description: "@sql.check turns a SQL condition into a data-quality gate: the task fails when the query says so."
---

# Data Quality Checks

The `@sql.check` decorator and `SQLCheckOperator` execute SQL data quality checks that pass if all returned values are truthy. Both share the same logical definition (`op.definition` / `op.inspect_static()`) and accept inline SQL, a `File` object, or `sql_file` resolved lazily at task runtime.

## Operator Usage

```python
from airsql.operators import SQLCheckOperator

check_task = SQLCheckOperator(
    task_id='check_no_nulls',
    sql='SELECT COUNT(*) = 0 FROM users WHERE id IS NULL',
    source_conn='postgres_conn',
    retries=2,
)

check_task.execute(context)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str \| File` | No | SQL check query or `File` reference, read lazily at runtime (required unless `sql_file` is provided) |
| `sql_file` | `str \| Path` | No | Path to a SQL file read lazily at runtime (alternative to `sql`) |
| `source_conn` | `str` | Conditional | Connection ID for the database (required for database checks; omit when using `file_sources`) |
| `retries` | `int` | No | Number of retries (default: 1) |
| `conn_id` | `str` | No | Alternative connection parameter |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters forwarded to query execution |
| `location` | `str` | No | BigQuery job location (resolved: `location` → `hook_params['location']` → matching input `Table.location` → connection `extra.location` → `'us-central1'`) |
| `maximum_bytes_billed` | `int` | No | BigQuery maximum bytes billed cap |
| `lock_timeout` | `int \| str` | No | PostgreSQL session `lock_timeout` |
| `statement_timeout` | `int \| str` | No | PostgreSQL session `statement_timeout` |
| `timeout_seconds` | `float \| None` | No | Positive finite timeout in seconds (keyword-only); derives tightest PostgreSQL `statement_timeout` and BigQuery `job_timeout_ms`, routing PostgreSQL checks through `PostgresBackend` |
| `file_sources` | `Mapping[str, Any]` | No | Named local or `ObjectStoragePath` sources for DataFusion file checks (keyword-only; mutually exclusive with `conn_id`/`source_conn` and `deferrable=True`) |
| `file_check_policy` | `FileCheckPolicy` | No | Bounded execution policy for DataFusion file checks (keyword-only; requires `file_sources`) |
| `allowed_directories` | `Sequence[str \| Path]` | No | Approved local directory roots for local file checks (keyword-only; requires `file_sources`) |
| `storage_conn_id` | `str` | No | Default Airflow connection ID for remote object-storage file sources (keyword-only; requires `file_sources`) |

## Decorator Usage

```python
from airsql import sql


@sql.check(conn_id='postgres_conn')
def check_no_nulls():
    return 'SELECT COUNT(*) = 0 FROM users WHERE id IS NULL'


check_task = check_no_nulls()
```

Calling the decorated function returns an Airflow `XComArg` wrapping a `SQLCheckOperator` (use `.operator` to inspect the wrapped operator). The function body or `sql_file` is evaluated once per task attempt at runtime, never during DAG parsing; the function may return a SQL string or an `airsql.File`.

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `conn_id` | `str` | No | Connection ID for the database |
| `source_conn` | `str` | No | Alternative connection parameter |
| `sql_file` | `str` | No | Path to a SQL file read lazily at runtime |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters forwarded to query execution |
| `location` | `str` | No | BigQuery job location (resolved: `location` → matching input `Table.location` → connection `extra.location` → `'us-central1'`) |
| `maximum_bytes_billed` | `int` | No | BigQuery maximum bytes billed cap |
| `lock_timeout` | `int \| str` | No | PostgreSQL session `lock_timeout` |
| `statement_timeout` | `int \| str` | No | PostgreSQL session `statement_timeout` |
| `timeout_seconds` | `float \| None` | No | Positive finite timeout in seconds (keyword-only); derives tightest PostgreSQL `statement_timeout` and BigQuery `job_timeout_ms`, routing PostgreSQL checks through `PostgresBackend` |
| `file_sources` | `Mapping[str, Any]` | No | Named local or `ObjectStoragePath` sources for DataFusion file checks (keyword-only; mutually exclusive with `conn_id`/`source_conn` and `deferrable=True`) |
| `file_check_policy` | `FileCheckPolicy` | No | Bounded execution policy for DataFusion file checks (keyword-only; requires `file_sources`) |
| `allowed_directories` | `Sequence[str \| Path]` | No | Approved local directory roots for local file checks (keyword-only; requires `file_sources`) |
| `storage_conn_id` | `str` | No | Default Airflow connection ID for remote object-storage file sources (keyword-only; requires `file_sources`) |
| `**template_vars` | `Any` | No | Variables passed to Jinja template |

## Examples

### Null Check

```python
@sql.check(conn_id='postgres_conn')
def test_no_null_ids():
    return 'SELECT COUNT(*) = 0 FROM users WHERE id IS NULL'
```

### Row Count Check

```python
@sql.check(conn_id='postgres_conn')
def test_has_data():
    return "SELECT COUNT(*) > 0 FROM daily_data WHERE date = '{{ ds }}'"
```

### Data Range Check

```python
@sql.check(conn_id='bigquery_conn')
def test_value_range():
    return """
    SELECT COUNT(*) = 0 
    FROM metrics 
    WHERE value < 0 OR value > 1000
    """
```

### Uniqueness Check

```python
@sql.check(conn_id='postgres_conn')
def test_unique_emails():
    return """
    SELECT COUNT(*) = COUNT(DISTINCT email)
    FROM users
    """
```

### Referential Integrity Check

```python
@sql.check(conn_id='postgres_conn')
def test_foreign_keys():
    return """
    SELECT COUNT(*) = 0
    FROM orders o
    LEFT JOIN users u ON o.user_id = u.id
    WHERE u.id IS NULL
    """
```

### Multiple Checks

```python
@sql.check(conn_id='postgres_conn')
def test_data_quality():
    return """
    SELECT 
        (SELECT COUNT(*) > 0 FROM users) as has_users,
        (SELECT COUNT(*) = 0 FROM users WHERE email IS NULL) as no_null_emails,
        (SELECT COUNT(*) = COUNT(DISTINCT email) FROM users) as unique_emails
    """
```

### Using Table References

```python
from airsql import sql, Table


@sql.check(conn_id='postgres_conn')
def test_table_quality(table):
    return f"""
    SELECT COUNT(*) = 0 
    FROM {{ table }} 
    WHERE id IS NULL OR created_at IS NULL
    """


check = test_table_quality(
    table=Table(conn_id='postgres_conn', table_name='public.orders')
)
```

### Using SQL Files

```python
@sql.check(conn_id='postgres_conn', sql_file='checks/daily_quality_check.sql')
def daily_quality_check(date_param):
    pass
```

### With Template Variables

```python
@sql.check(conn_id='bigquery_conn', min_rows=1000)
def test_min_rows(date_filter):
    return """
    SELECT COUNT(*) >= {{ min_rows }}
    FROM events
    WHERE DATE(event_time) = '{{ date_filter }}'
    """
```

## dbt Test Compatibility

AirSQL checks are compatible with dbt test patterns:

### Not Null Test

```python
@sql.check(conn_id='postgres_conn')
def test_id_not_null(table):
    return 'SELECT COUNT(*) = 0 FROM {{ table }} WHERE id IS NULL'
```

### Unique Test

```python
@sql.check(conn_id='postgres_conn')
def test_id_unique(table):
    return 'SELECT COUNT(*) = COUNT(DISTINCT id) FROM {{ table }}'
```

### Accepted Values Test

```python
@sql.check(conn_id='postgres_conn')
def test_status_values(table):
    return """
    SELECT COUNT(*) = 0 
    FROM {{ table }} 
    WHERE status NOT IN ('active', 'inactive', 'pending')
    """
```

## Behavior

The check passes when:
1. The query returns at least one row
2. All values in the returned row(s) are truthy (evaluate to `True` in Python)

The check fails when:
1. The query returns no rows
2. Any value in the returned row(s) is falsy (`0`, `NULL`, `FALSE`, empty string)

## Airflow 3 Backends & Template Fields

- **BigQuery (`google_cloud_platform`)**: `SQLCheckOperator` and `@sql.check` natively support `google_cloud_platform` BigQuery connections on Airflow 3 without calling `get_pandas_df`, and forward `location`, `query_params`, `job_timeout_ms`, `timeout_seconds`, and `maximum_bytes_billed`. BigQuery location resolves in order: `location` → `hook_params['location']` → matching input `Table.location` (from `source_table` or table arguments) → Airflow connection `extra.location` → `'us-central1'`; conflicting input table locations warn and fall back to the connection/default.
- **PostgreSQL**: Supports `lock_timeout`, `statement_timeout`, and `timeout_seconds` per check session. Setting any of these routes execution through `PostgresBackend`; when `timeout_seconds` is set, the tightest timeout between `timeout_seconds` and `statement_timeout` is applied.
- **`template_fields`**: `sql`, `conn_id`, `database`, `hook_params`, `parameters`, `template_vars`, `query_params`.

## Reusable SQL Quality Rules (`@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness` & `airsql.checks`)

AirSQL provides built-in reusable rule decorators as methods on `sql.check` (`@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness`) alongside the `airsql.checks` rule factories (`not_null`, `unique`, `freshness`). Because these live on the `sql.check` namespace, the top-level `@sql.*` decorator count remains **17** and zero `SQLCheckOperator` boilerplate is needed.

### Decorator-First Examples

```python
from datetime import timedelta

from airsql import Table, sql

orders = Table(conn_id='postgres_conn', table_name='analytics.orders')
customers = Table(conn_id='bigquery_conn', table_name='core.customers')


# 1. Single- and multi-column not-null checks
@sql.check.not_null(table=orders, columns='order_id')
def check_order_id_present() -> None:
    pass


@sql.check.not_null(
    table=orders,
    columns=['order_id', 'customer_id'],
    where="status != 'cancelled'",
)
def check_order_keys_not_null() -> None:
    pass


# 2. Single-column and composite-key uniqueness checks
@sql.check.unique(table=customers, columns='email')
def check_unique_email() -> None:
    pass


@sql.check.unique(
    table=orders,
    columns=['tenant_id', 'external_order_id'],
    allow_nulls=True,
)
def check_unique_tenant_order() -> None:
    pass


# 3. Freshness check with timedelta SLA and IANA column timezone
@sql.check.freshness(
    table=orders,
    timestamp_column='updated_at',
    max_age=timedelta(hours=2),
    column_timezone='America/Sao_Paulo',
)
def check_orders_freshness() -> None:
    pass
```

For custom domain assertions, keep using `@sql.check` with `query_params` parameter binding, or return `airsql.checks` factory objects (`not_null`, `unique`, `freshness`) dynamically:

```python
from airsql import checks, sql


@sql.check(
    conn_id='postgres_conn',
    query_params={'min_amount': 0},
)
def check_non_negative_totals():
    return """
    SELECT COUNT(*) = 0
    FROM analytics.orders
    WHERE amount < %(min_amount)s
    """


@sql.check(conn_id='postgres_conn')
def check_dynamic_rule(table, column: str):
    return checks.not_null(table, column)
```

### Dynamic Task Mapping (`.expand(...)`) and Downstream Blocking

Rule-decorated tasks support Airflow 3 dynamic task mapping and gate downstream tasks with standard `>>` dependencies:

```python
@sql.check.not_null(table=orders)
def check_required_column(columns: str) -> None:
    pass


# Option 1: map directly over @sql.check.not_null
null_gates = check_required_column.expand(
    columns=['order_id', 'customer_id', 'created_at']
)


# Option 2: map over @sql.check returning airsql.checks.not_null(...)
@sql.check(conn_id='postgres_conn')
def check_col(column: str):
    return checks.not_null(orders, column)


mapped_checks = check_col.expand(column=['order_id', 'customer_id'])

# Downstream tasks stay blocked if any mapped check fails
[null_gates, mapped_checks, check_orders_freshness()] >> publish_task
```

### Quality Rule Semantics

| Rule / Aspect | Default | Behavior and Options |
|---|---|---|
| `not_null` (`NotNullRule`) | `allow_empty=False` | Fails if any `NULL` appears in any column in `columns`. Does not expose `allow_nulls`. |
| `unique` (`UniqueRule`) — nulls | `allow_nulls=False` | With `allow_nulls=False`, any `NULL` in any key column fails. With `allow_nulls=True`, rows with `NULL` keys are ignored (SQL `UNIQUE` semantics) while non-null duplicate key combinations still fail. |
| `freshness` (`FreshnessRule`) — nulls | `allow_nulls=False` | With `allow_nulls=False`, any `NULL` timestamp fails. With `allow_nulls=True`, `NULL` rows are ignored when computing `MAX(timestamp_column)`; a non-empty table where all timestamps are `NULL` still fails. |
| Empty-table behavior (`allow_empty`) | `allow_empty=False` | Explicit default across all three rules: an empty table or empty `where` slice **fails** by default so truncated or empty loads are caught. Set `allow_empty=True` to let empty tables/slices pass. |
| `max_age` (`FreshnessRule`) | Required positive `timedelta` | Must satisfy `max_age > timedelta(0)` (raises `ValueError` otherwise). |
| `reference_time` (`FreshnessRule`) | `None` (engine UTC) | Rejects naive `datetime` objects (`ValueError`), normalizes timezone-aware `datetime` values to UTC, and defaults to engine UTC `CURRENT_TIMESTAMP` (PostgreSQL) / `CURRENT_TIMESTAMP()` (BigQuery). |
| `column_timezone` (`FreshnessRule`) | `None` (UTC-aware column) | Validated IANA timezone via `zoneinfo.ZoneInfo`. Converts naive timestamp columns (`(col AT TIME ZONE '<tz>')` on PostgreSQL, `TIMESTAMP(col, '<tz>')` on BigQuery); `None` compares UTC-aware `TIMESTAMPTZ` / `TIMESTAMP` directly. |

## Reusing `@sql.check` in Staged Replacements

You can pass an uncalled `@sql.check`, `@sql.check.not_null`, `@sql.check.unique`, or `@sql.check.freshness` function directly into `@sql.replace` (or `SQLReplaceOperator`) without adding any new `@sql.*` decorator (the decorator count remains 17):

```python
from datetime import timedelta

from airsql import Table, sql
from airsql.staging import post_publish_check

target = Table(conn_id='postgres_conn', table_name='reports.daily_summary')


@sql.check.not_null(table=target, columns=['date', 'total'])
def check_summary_not_null() -> None:
    pass


@sql.check.freshness(
    table=target,
    timestamp_column='date',
    max_age=timedelta(days=2),
)
def check_summary_freshness() -> None:
    pass


@sql.replace(
    output_table=target,
    source_conn='postgres_conn',
    checks=[check_summary_not_null],
    post_publish_checks=[
        check_summary_freshness,
        post_publish_check(
            name='live_check',
            sql='SELECT COUNT(*) > 0 FROM {{ table }}',
        ),
    ],
)
def refresh_daily_summary():
    return 'SELECT DATE(created_at) AS date, COUNT(*) AS total FROM orders GROUP BY 1'
```

### Pre-Publish Staged Validation vs. Post-Publish Checks

| Dimension | Pre-Publish Staged Validation (`checks=[...]`, `#88`) | Post-Publish Live Checks (`post_publish_checks=[...]` or downstream `@sql.check`) |
|---|---|---|
| Execution target | Attempt-isolated candidate table **before** promotion | Already-published live target table **after** commit |
| Failure effect on live table | Aborts promotion; bad data never reaches downstream readers | Does **not** roll back the committed table; blocks downstream tasks / alerts |
| Auto-outlet behavior on failure | Suppressed | Suppressed on `post_publish_checks` failure; downstream `@sql.check` blocks subsequent tasks |
| Typical use case | Structural/data invariants (`not_null`, `unique`, row counts, ranges) | Live SLA, freshness, and post-promotion monitoring assertions |

- **`airsql.staging` helpers**: Use `pre_publish_check(...)` and `post_publish_check(...)` to declare check phases explicitly or override per-check options when building a `StagedValidationConfig`. Phase mixing between `checks` and `post_publish_checks` raises `ValueError`.

See [`replace.md`](replace.md#staged-validation-before-publishing) for attempt isolation, cleanup, PostgreSQL/BigQuery promotion semantics, approval gates, and fail-closed guards.

## Validating Object-Storage Files (`@sql.check` + `airsql[datafusion]`)

`@sql.check` and `SQLCheckOperator` can evaluate read-only SQL checks directly over local files and `ObjectStoragePath` URIs (`file://`, `gs://`, `s3://`, `abfs://`, etc.) using Apache DataFusion.

### Installation and Lazy Import Guarantee

```bash
uv add "airsql[datafusion]"
# or
pip install "airsql[datafusion]"
```

`datafusion` is strictly optional (never installed in core or `default` profiles) and is imported lazily at task execution time — never during DAG parsing. If `airsql[datafusion]` is missing when a file check executes, AirSQL raises `MissingExtraError` with install instructions.

### Parameters & Execution Policy

- **`file_sources`**: `Mapping[str, FileCheckSource | ObjectStoragePath | str | Path]` mapping SQL table aliases to file inputs (`parquet`, `csv`, `json`, `avro` — inferred from suffix/directory or declared via `FileCheckSource(..., file_format=...)`).
- **`allowed_directories`**: `Sequence[str | Path]` approved local root directories enforced by `validate_approved_path()`.
- **`file_check_policy`**: `FileCheckPolicy` configuring memory (`memory_limit_mb=256`), spill cap (`max_spill_mb=512`), `threads=2`, `spill_parent_dir`, `spill_poll_interval_seconds=0.025`, `available_os_memory_mb`, `enforce_os_headroom=True`, `allow_remote_object_stores=True`, `parquet_pruning=True`, and `strict_single_column=False`.
- **`storage_conn_id`**: Default Airflow connection ID for remote object-storage sources (overridden per source via `FileCheckSource(path=..., conn_id=...)`).
- **`last_file_check_stats`**: `FileCheckExecutionStats` populated on `SQLCheckOperator` (`.operator.last_file_check_stats`) after execution.
- **Mutual exclusion**: `file_sources` cannot be combined with database `conn_id`/`source_conn` (`ValueError`) or `deferrable=True` (`ValueError`). Passing `file_check_policy`, `allowed_directories`, or `storage_conn_id` without `file_sources` also raises `ValueError`.

### Full-Source Evaluation, Security, and Resource Guards (ADR `#87`)

- **Full-source evaluation (no 100-row sampling):** DataFusion evaluates the SQL check across the entire dataset — violations past row 100 are always caught. Bulk materialization is explicitly out of scope (`BulkMaterializationError`); query results are bounded to `.limit(2)` solely for ambiguity detection.
- **Read-only `SQLOptions`:** DataFusion runs with `with_allow_ddl(False)`, `with_allow_dml(False)`, and `with_allow_statements(False)`, rejecting DDL, DML, and multi-statement SQL.
- **Path confinement (`validate_approved_path`):** Rejects null bytes, glob metacharacters (`*`, `?`, `[`, `]`), path traversal / unapproved local roots outside `allowed_directories`, and non-empty `file://` hosts.
- **Bounded memory & spill cleanup:** Configures `fair_spill_pool` to `memory_limit_mb`, isolates temporary spill files inside a per-attempt `SpillDirectoryGuard` with deterministic `finally` cleanup, and runs an external spill-directory monitor raising `SpillCapExceededError` if `max_spill_mb` is exceeded.
- **OS memory headroom (ADR `#87`):** `validate_datafusion_os_headroom()` enforces `+160–270 MiB` OS headroom above `memory_limit_mb` (raising `ValueError` below `+160 MiB` when `enforce_os_headroom=True`, or emitting `ResourceWarning` under `enforce_os_headroom=False` or below `+270 MiB`).
- **Remote object-store integration:** On `apache-airflow-providers-common-sql >= 3.2.0`, remote stores (`gs://`, `s3://`, `abfs://`) register natively via Common SQL's DataFusion `ObjectStore` integration; on `1.31.0`, AirSQL falls back to bounded chunked staging inside the guarded spill directory.

### Check Result Semantics

File checks follow the same pass/fail truthiness semantics as database `@sql.check`, plus strict ambiguity guards:

| Query Result | Outcome |
|---|---|
| Single truthy value or single row with all truthy columns | **Pass** |
| Falsy value (`False`, `0`, `0.0`, `Decimal('0')`, `''`) | **Fail** (`AirflowException`) |
| `NULL` (`None`) or `NaN` (`float('nan')`, `Decimal('NaN')`) | **Fail** (`AirflowException`) |
| Empty result set (`0` rows) | **Fail** (`AirflowException`: `... returned zero rows`) |
| Ambiguous multi-row result (`> 1` rows) | **Fail** (`AirflowException`: `Ambiguous check result...`) on file checks; never bulk-materialized |
| Multi-column single row with `FileCheckPolicy(strict_single_column=True)` | **Fail** (`AirflowException`: `Ambiguous check result...`) |

### Pre-Load File Validation DAG Example

See [`examples/file_check_preload_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/file_check_preload_dag.py) for a complete pre-load Parquet gate followed by `@sql.load` and post-load quality rules:

```python
from datetime import UTC, datetime, timedelta

from airflow.sdk import DAG, ObjectStoragePath

from airsql import Table, sql

STAGING_DIR = '/opt/airflow/data/staging'
STAGED_ORDERS_PATH = ObjectStoragePath(
    'file:///opt/airflow/data/staging/orders_{{ ds }}.parquet'
)
STAGED_ORDERS_TABLE = Table(
    conn_id='analytics_pg',
    table_name='analytics.orders',
    db_type='postgres',
)

with DAG(
    dag_id='file_check_preload_example',
    schedule='@daily',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'file-check', 'datafusion', 'quality-rules'],
) as dag:

    @sql.check(
        file_sources={'staged_orders': STAGED_ORDERS_PATH},
        allowed_directories=[STAGING_DIR],
    )
    def validate_staged_orders() -> str:
        """Gate loading on full-source Parquet data quality assertions."""
        return """
        WITH summary AS (
            SELECT
                COUNT(*) AS row_count,
                COALESCE(SUM(CASE WHEN amount < 0 THEN 1 ELSE 0 END), 0) AS neg_amounts,
                COALESCE(
                    SUM(CASE WHEN order_id IS NULL OR customer_id IS NULL THEN 1 ELSE 0 END),
                    0
                ) AS null_keys
            FROM staged_orders
        ),
        dups AS (
            SELECT COUNT(*) AS dup_keys
            FROM (
                SELECT order_id
                FROM staged_orders
                WHERE order_id IS NOT NULL
                GROUP BY order_id
                HAVING COUNT(*) > 1
            ) t
        )
        SELECT
            summary.row_count > 0
            AND summary.neg_amounts = 0
            AND summary.null_keys = 0
            AND dups.dup_keys = 0 AS passed
        FROM summary
        CROSS JOIN dups
        """

    @sql.load(
        output_table=STAGED_ORDERS_TABLE,
        path=STAGED_ORDERS_PATH,
    )
    def load_orders() -> None:
        """Load validated Parquet orders into PostgreSQL."""

    @sql.check.not_null(
        table=STAGED_ORDERS_TABLE,
        columns=['order_id', 'customer_id'],
        allow_empty=False,
    )
    def check_orders_not_null() -> None:
        """Verify key columns contain no NULL values after load."""

    @sql.check.freshness(
        table=STAGED_ORDERS_TABLE,
        timestamp_column='updated_at',
        max_age=timedelta(hours=2),
    )
    def check_orders_freshness() -> None:
        """Verify loaded order timestamps are within the freshness SLA."""

    (
        validate_staged_orders()
        >> load_orders()
        >> [check_orders_not_null(), check_orders_freshness()]
    )
```

## Retries

Add retry logic for transient issues by passing Airflow kwargs to `@sql.check(...)`:

```python
from datetime import timedelta


@sql.check(
    conn_id='postgres_conn',
    retries=3,
    retry_delay=timedelta(minutes=5),
)
def check_with_retry():
    return 'SELECT COUNT(*) > 0 FROM late_arriving_data'


check_task = check_with_retry()
```

You can also override task kwargs per call with `.override(...)`, for example `check_with_retry.override(retries=3, retry_delay=timedelta(minutes=5))()`. Since the decorated function returns an `XComArg`, use `check_task.operator` (not attribute mutation) when you need to inspect or adjust the wrapped operator.

## Related Operations

- [`@sql.replace`](replace.md) - Staged validation before publishing with reusable `@sql.check` checks
- Sensors for monitoring data availability: [Sensors Guide](../sensors/index.md)
