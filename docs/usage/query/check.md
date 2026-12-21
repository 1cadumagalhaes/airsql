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
| `source_conn` | `str` | Yes | Connection ID for the database |
| `retries` | `int` | No | Number of retries (default: 1) |
| `conn_id` | `str` | No | Alternative connection parameter |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters forwarded to query execution |
| `location` | `str` | No | BigQuery job location (resolved: `location` → `hook_params['location']` → matching input `Table.location` → connection `extra.location` → `'us-central1'`) |
| `maximum_bytes_billed` | `int` | No | BigQuery maximum bytes billed cap |
| `lock_timeout` | `int \| str` | No | PostgreSQL session `lock_timeout` |
| `statement_timeout` | `int \| str` | No | PostgreSQL session `statement_timeout` |
| `timeout_seconds` | `float \| None` | No | Positive finite timeout in seconds (keyword-only); derives tightest PostgreSQL `statement_timeout` and BigQuery `job_timeout_ms`, routing PostgreSQL checks through `PostgresBackend` |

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

## Reusing `@sql.check` in Staged Replacements

You can pass an uncalled `@sql.check` directly into `@sql.replace` (or `SQLReplaceOperator`) without adding any new `@sql.*` decorator (the decorator count remains 17):

```python
from airsql import Table, sql
from airsql.staging import post_publish_check, pre_publish_check


@sql.check(conn_id='postgres_conn', timeout_seconds=30.0)
def check_non_empty():
    return 'SELECT COUNT(*) > 0 FROM reports.daily_summary'


@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    checks=[check_non_empty],
    post_publish_checks=[
        post_publish_check(
            name='live_check',
            sql='SELECT COUNT(*) > 0 FROM {{ table }}',
        )
    ],
)
def refresh_daily_summary():
    return 'SELECT DATE(created_at) AS date, COUNT(*) AS total FROM orders GROUP BY 1'
```

- **`checks=[...]` (pre-publish)**: Rebinds target references and `{{ table }}` / `{{ candidate }}` onto an attempt-isolated candidate table before the live target is modified.
- **`post_publish_checks=[...]` (post-publish)**: Explicit opt-in checks executed strictly after promotion against the live target. Phase mixing raises `ValueError`.
- **`airsql.staging` helpers**: Use `pre_publish_check(...)` and `post_publish_check(...)` to declare check phases explicitly or override per-check options when building a `StagedValidationConfig`.

See [`replace.md`](replace.md#staged-validation-before-publishing) for attempt isolation, cleanup, PostgreSQL/BigQuery promotion semantics, approval gates, and fail-closed guards.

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
