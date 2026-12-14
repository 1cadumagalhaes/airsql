---
description: "@sql.scalar executes a SQL query and returns a single scalar value without pandas overhead."
---

# Return Scalar

The `@sql.scalar` decorator and `SQLScalarOperator` execute SQL queries and return the first column of the first row (or `None` if no rows are returned) without constructing a pandas DataFrame.

## Operator Usage

```python
from airsql.operators import SQLScalarOperator

scalar_task = SQLScalarOperator(
    task_id='count_active_users',
    sql='SELECT COUNT(*) FROM users WHERE active = true',
    source_conn='postgres_conn',
)

total = scalar_task.execute(context)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str` | Yes | SQL query to execute |
| `source_conn` | `str` | Yes | Connection ID for the source database |
| `source_table` | `Table \| Sequence[Table]` | No | Source table(s) for Airflow Asset `inlets` and lineage |
| `location` | `str` | No | BigQuery job location (resolved: `Table.location` / `location` → connection `extra.location` → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters passed to the query |
| `lock_timeout` | `int \| str` | No | PostgreSQL session `lock_timeout` |
| `statement_timeout` | `int \| str` | No | PostgreSQL session `statement_timeout` |
| `job_timeout_ms` | `int` | No | BigQuery job timeout in milliseconds |
| `priority` | `'INTERACTIVE' \| 'BATCH'` | No | BigQuery query job priority |
| `maximum_bytes_billed` | `int` | No | BigQuery maximum bytes billed cap |
| `dynamic_params` | `dict` | No | Parameters for dynamic task mapping |

## Decorator Usage

```python
from airsql import sql


@sql.scalar(source_conn='bigquery_conn', location='US')
def max_event_date():
    return 'SELECT MAX(event_date) FROM analytics.events'


scalar_task = max_event_date()
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `source_conn` | `str` | No | Connection ID for the source database |
| `sql_file` | `str` | No | Path to SQL file |
| `source_table` | `Table \| Sequence[Table]` | No | Source table(s) for Airflow Asset `inlets` and lineage |
| `location` | `str` | No | BigQuery job location (resolved: `Table.location` / `location` → connection `extra.location` → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters passed to the query |
| `**template_vars` | `Any` | No | Variables passed to Jinja template |

## Examples

### Parameterized Watermark Lookup

```python
from airsql import sql, Table


@sql.scalar(
    source_conn='bigquery_conn',
    query_params={'env': 'prod'},
)
def latest_watermark(events_table):
    return """
    SELECT MAX(updated_at)
    FROM {{ events_table }}
    WHERE env = @env
    """


task = latest_watermark(
    events_table=Table(
        conn_id='bigquery_conn',
        table_name='analytics.events',
        location='EU',
    )
)
```

## Important Notes

- Returns `None` when the query yields an empty result set
- For BigQuery connections, location resolves in order: `Table.location` / `location` → Airflow connection `extra.location` → `'us-central1'`
- **`template_fields`**: `sql`, `template_vars`, `query_params`
