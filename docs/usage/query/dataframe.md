---
description: "@sql.dataframe runs a query and hands a pandas DataFrame to the next task in the DAG."
---

# Return DataFrame

The `@sql.dataframe` decorator and `SQLDataFrameOperator` execute SQL queries and return the results as a pandas DataFrame.

## Operator Usage

```python
from airsql.operators import SQLDataFrameOperator

df_task = SQLDataFrameOperator(
    task_id='get_active_users',
    sql='SELECT * FROM users WHERE active = true',
    source_conn='postgres_conn',
)

df_task.execute(context)
```

The decorator and direct operator share the same logical definition (`op.definition` / `op.inspect_static()`); `SQLDataFrameOperator` also accepts `sql_file=...` or `sql=File(...)`, read lazily at task runtime.

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str \| File` | No | SQL query to execute or `File` reference read lazily at runtime (required unless `sql_file` is provided) |
| `sql_file` | `str \| Path` | No | Path to a SQL file read lazily at runtime (alternative to `sql`) |
| `source_conn` | `str` | Yes | Connection ID for the source database |
| `location` | `str` | No | BigQuery job location (resolved: `location` → matching input `Table.location` → connection `extra.location` → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters passed to the query |
| `dynamic_params` | `dict` | No | Parameters for dynamic task mapping |

## Decorator Usage

```python
from airsql import sql


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


df_task = get_active_users()
```

Calling the decorated function returns an Airflow `XComArg` wrapping a `SQLDataFrameOperator`. The function body or `sql_file` is evaluated once per task attempt at runtime, never during DAG parsing; the function may return a SQL string or an `airsql.File`.

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `source_conn` | `str` | No | Connection ID for simple queries |
| `sql_file` | `str` | No | Path to SQL file read lazily at runtime |
| `location` | `str` | No | BigQuery job location (resolved: `location` → matching input `Table.location` → connection `extra.location` → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | No | Bind parameters passed to the query |
| `**template_vars` | `Any` | No | Variables passed to Jinja template |

## Examples

### Basic DataFrame Query

```python
from airsql import sql


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


# Use in DAG
with DAG('example_dag', ...) as dag:
    df_task = get_active_users()
```

### Query with Table References

```python
from airsql import sql, Table


@sql.dataframe
def analyze_user_behavior(users_table, events_table):
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(e.event_id) as event_count
    FROM {{ users_table }} u
    LEFT JOIN {{ events_table }} e ON u.id = e.user_id
    GROUP BY u.id, u.name
    """


# Use with different database tables
analysis = analyze_user_behavior(
    users_table=Table(conn_id='postgres_conn', table_name='public.users'),
    events_table=Table(conn_id='bigquery_conn', table_name='analytics.user_events'),
)
```

### Using SQL Files

```python
@sql.dataframe(source_conn='postgres_conn', sql_file='queries/complex_analysis.sql')
def complex_analysis(start_date, end_date):
    pass
```

### Using in TaskFlow API

```python
from airflow.sdk import dag, task
from airsql import sql


@dag(schedule='@daily')
def my_dag():

    @sql.dataframe(source_conn='postgres_conn')
    def extract_users():
        return "SELECT * FROM users WHERE created_at >= '{{ ds }}'"

    @task
    def process_users(df):
        return df.groupby('region').size().to_dict()

    @task
    def save_results(results):
        print(f'Users by region: {results}')

    users_df = extract_users()
    processed = process_users(users_df)
    save_results(processed)


my_dag()
```

### Cross-Database Queries

```python
@sql.dataframe
def compare_databases(source_a, source_b):
    return """
    WITH a_data AS (
        SELECT 'source_a' as source, COUNT(*) as count FROM {{ source_a }}
    ),
    b_data AS (
        SELECT 'source_b' as source, COUNT(*) as count FROM {{ source_b }}
    )
    SELECT * FROM a_data
    UNION ALL
    SELECT * FROM b_data
    """


result = compare_databases(
    source_a=Table(conn_id='postgres_prod', table_name='public.orders'),
    source_b=Table(conn_id='postgres_staging', table_name='public.orders'),
)
```

## Returns

`@sql.dataframe` returns an Airflow `XComArg` wrapping `SQLDataFrameOperator`, which produces a `pandas.DataFrame` containing the query results at runtime.

## Important Notes

- The `source_conn` parameter is required for queries without table parameters
- When using table parameters, the connection is inferred from the `Table` references
- For BigQuery connections, location resolves in order: explicit `location` → matching input `Table.location` (from `source_table` or table arguments; conflicting locations warn and fall back) → Airflow connection `extra.location` → `'us-central1'`
- `SQLDataFrameOperator` supports `sql_file` and `sql=File(...)` with lazy runtime resolution; `inspect_static()` reports `sql_status='file'` before execution
- The DataFrame uses PyArrow as the dtype backend for better performance
- Results are not cached; each execution runs the query fresh