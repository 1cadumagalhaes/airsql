---
description: "@sql.records executes a SQL query and returns rows as dicts or tuples without pandas overhead."
---

# Return Records

The `@sql.records` decorator and `SQLRecordsOperator` execute SQL queries and return rows as `list[dict[str, Any]]` (or `list[tuple[Any, ...]]` when `as_dict=False`) without constructing a pandas DataFrame.

## Operator Usage

```python
from airsql.operators import SQLRecordsOperator

records_task = SQLRecordsOperator(
    task_id='get_active_users',
    sql='SELECT id, email FROM users WHERE active = true',
    source_conn='postgres_conn',
    as_dict=True,
)

rows = records_task.execute(context)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str` | Yes | SQL query to execute |
| `source_conn` | `str` | Yes | Connection ID for the source database |
| `as_dict` | `bool` | No | Return `dict` rows instead of `tuple` rows (default: `True`) |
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


@sql.records(source_conn='postgres_conn', as_dict=True)
def get_active_users():
    return 'SELECT id, email FROM users WHERE active = true'


records_task = get_active_users()
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `source_conn` | `str` | No | Connection ID for the source database |
| `sql_file` | `str` | No | Path to SQL file |
| `as_dict` | `bool` | No | Return `dict` rows instead of `tuple` rows (default: `True`) |
| `source_table` | `Table \| Sequence[Table]` | No | Source table(s) for Airflow Asset `inlets` and lineage |
| `location` | `str` | No | BigQuery job location (resolved: `Table.location` / `location` → connection `extra.location` → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters passed to the query |
| `**template_vars` | `Any` | No | Variables passed to Jinja template |

## Examples

### BigQuery Records with Table Reference

```python
from airsql import sql, Table


@sql.records(source_conn='bigquery_conn', location='EU')
def fetch_recent_events(events_table):
    return """
    SELECT id, event_type
    FROM {{ events_table }}
    WHERE DATE(event_time) = '{{ ds }}'
    """


task = fetch_recent_events(
    events_table=Table(
        conn_id='bigquery_conn',
        table_name='analytics.events',
        location='EU',
    )
)
```

## Important Notes

- Avoids pandas/PyArrow conversion overhead for lightweight TaskFlow payloads
- For BigQuery connections, location resolves in order: `Table.location` / `location` → Airflow connection `extra.location` → `'us-central1'`
- **`template_fields`**: `sql`, `template_vars`, `query_params`
