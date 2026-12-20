---
icon: lucide/lightbulb
description: "Tables, connections, decorators and SQL files — the four pieces every AirSQL DAG is built from."
---

# Core Concepts

Understanding the fundamental concepts of AirSQL is essential for effective usage.

## Tables

The `Table` class is central to AirSQL's approach to database interactions. Unlike traditional approaches that use plain string table names, AirSQL's `Table` objects encapsulate both the table reference and connection information.

### Basic Table Usage

```python
from airsql import Table

# Simple table reference
users_table = Table(conn_id='postgres_conn', table_name='public.users')

# BigQuery table with advanced configuration
analytics_table = Table(
    conn_id='bigquery_conn',
    table_name='analytics.user_events',
    project='my-gcp-project',
    partition_by='event_date',
    cluster_by=['user_id', 'event_type'],
    location='US',
)
```

### Table Properties

Tables can represent various database objects:

- Regular tables
- Views
- Temporary tables (`temporary=True`, with `temporary_mode='schema'` using `temp_schema` by default, or `temporary_mode='session'` for session-scoped PostgreSQL temporary tables)
- Partitioned tables (BigQuery `partition_by`/`partition_type` and PostgreSQL `postgres_partition_by`/`postgres_partition_type`)
- Sharded tables

Every `Table` also builds an Airflow `Asset` via `.as_asset()` / `.get_asset_uri()` using the unified URI format `airsql://{dialect}/{conn_id}/{fq_table}`.

### Cross-Database References

Pass `Table` objects as template variables or `source_table` to reference tables cleanly in SQL and emit Airflow `inlets`/`outlets`:

```python
@sql.dataframe(source_conn='postgres_conn')
def summarize_users(postgres_users):
    return """
    SELECT
        u.id,
        u.name
    FROM {{ postgres_users }} u
    WHERE u.active = true
    """


# Usage in DAG
summary = summarize_users(
    postgres_users=Table(conn_id='postgres_conn', table_name='public.users'),
)
```

For moving query results across different connections, use `@sql.extract_and_load`, `@sql.extract_and_merge`, or the GCS-staged [transfer operators](usage/transfers/index.md).

## Files and Templates

AirSQL uses `File` objects for managing SQL files with Jinja templating support.

### File Locations

SQL files can be located in several places:

- Absolute paths
- Relative to the calling DAG's directory
- In configured search paths (`dags/git_sql`, `sql/`, `dags/sql`)

### Template Variables

Templates can use variables from:

- Function arguments
- Explicitly provided template variables
- Runtime context

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    sql_file='queries/daily_report.sql',
    region='us-west',  # Available in template as {{ region }}
    environment='production',
)
def daily_report(date_param):  # Available in template as {{ date_param }}
    # Variables passed to template:
    # - date_param (from function argument)
    # - region (from decorator)
    # - environment (from decorator)
    pass
```

## Connections

AirSQL leverages Airflow's connection management system. Define connections in the Airflow UI or configuration files.

### Supported Databases

Currently supported database backends:

- PostgreSQL
- BigQuery
- Google Cloud Storage (for transfers)

### Connection Configuration

Connections should be configured with appropriate credentials for each database type. AirSQL automatically detects the connection type based on the `conn_type` field.

## Logical Transformation Definitions

Both `@sql.*` decorators and direct operators share an immutable logical model from `airsql.definition`. `op.definition` (or `get_sql_definition(target)` for operators, `XComArg`s, and decorator stubs) returns a frozen `SQLTransformationDefinition` describing:

- `operation` (`write`, `ddl`, `dataframe`, `records`, `scalar`, or `check`)
- `provider`: `StaticSQL` (inline SQL), `SQLFileSource` (lazy SQL file), or `CallableSQL` (callable evaluated at runtime)
- `source_conn`, deduplicated `inputs` (`TableInput` entries), and `output`
- `write_mode` (`Append`, `Replace`, `Merge`, etc.), `policy` (`ExecutionPolicy`), `timestamp_column`, and `as_dict`
- sorted `parameter_names` (names only, never parameter values)

`to_dict()` is JSON-safe and excludes Airflow operator kwargs, secret/parameter values, host-resolution paths (`caller_dir`/`search_dirs`), and connection lookups. `inspect_static()` (or `inspect_static(target)`) returns a `StaticSQLInspection` without loading files or connections: inline SQL reports `sql_status='static'` with `is_resolved=True` (plus `has_templates`), while SQL files report `sql_status='file'` and dynamic callables report `sql_status='unresolved'`; both stay `is_resolved=False` and include an `unresolved_reason`.

```python
from airsql.definition import get_sql_definition, inspect_static
from airsql.operators import SQLQueryOperator

op = SQLQueryOperator(task_id='load', sql='SELECT 1', source_conn='postgres_conn')
get_sql_definition(op) is op.definition  # True
inspect_static(op).sql_status  # 'static'
```

## Decorators vs Direct Operators

AirSQL provides two ways to create operators:

1. **Decorators** - Higher-level, Pythonic approach
2. **Direct Operators** - Lower-level, explicit class instantiation

### Decorator Approach

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
def create_summary():
    return 'SELECT COUNT(*) as total FROM orders'
```

### Direct Operator Approach

```python
from airsql.operators import SQLQueryOperator
from airsql import Table

summary_task = SQLQueryOperator(
    task_id='create_summary',
    sql='SELECT COUNT(*) as total FROM orders',
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
```

The decorator approach is recommended for most use cases as it provides a cleaner syntax and handles many common patterns automatically.

All 13 SQL decorators (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.check`, `@sql.extract_and_load`, and `@sql.extract_and_merge`) run their callable once per task attempt at runtime, never during DAG parsing. They render Jinja in a single pass and natively support `.expand(...)`, `.partial(...).expand(...)`, `.override(...)`, and `XComArg` inputs. Calling a decorated function returns an Airflow `XComArg` wrapping the AirSQL operator; use `.operator` when you need the underlying operator.

Direct operators share the same logical definition (`op.definition` / `op.inspect_static()`) and support `sql_file` and `File` lazily at runtime.

## Dynamic Task Mapping

All `@sql.*` SQL decorators are TaskFlow-backed and support `.expand(...)`, `.partial(...).expand(...)`, `.override(...)`, and `XComArg` inputs directly. Direct operators (such as `SQLQueryOperator`) support `.partial(...).expand(...)` as well as `dynamic_params`:

```python
@sql.dataframe(source_conn='postgres_conn')
def regional_summary(region):
    return f"SELECT COUNT(*) as total FROM orders WHERE region = '{region}'"


# Dynamic mapping
regions = ['us-east', 'us-west', 'eu-central']
tasks = regional_summary.expand(region=regions)
```

Each mapped task instance evaluates its decorated callable at runtime, creating multiple task instances dynamically based on input data.

## Migration Notes

If you are upgrading from a release where decorators returned operators eagerly, review these behavior changes.

### 1. Decorators return `XComArg`

`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, and `@sql.check` now return an Airflow `XComArg` (matching `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.extract_and_load`, and `@sql.extract_and_merge`). Use `.operator` on the returned value to inspect the wrapped operator when needed. `@sql.load_dataframe` and `@sql.merge_dataframe` continue returning `DataFrameLoadOperator` and `DataFrameMergeOperator`, with lazy `dataframe_callable` execution.

### 2. SQL runs at task attempt time

SQL-producing callables and `sql_file` reads execute at task attempt runtime (once per attempt), never during DAG parsing. Side effects or validation errors inside decorated functions now run at task execution time (and again on retries).

### 3. Configure operator attributes via arguments

Pass Airflow kwargs (`retries`, `retry_delay`, `task_id`, `pool`, etc.) directly to `@sql.*(...)` or via `.override(...)` instead of mutating attributes on the returned object.

### 4. Reserved Airflow context parameter names

Per Airflow's `DecoratedOperator`, parameters named after Airflow context keys (e.g., `ds`, `ti`, `params`) cannot declare non-`None` defaults on decorated functions.

## Security & Execution Model

### SQL Trust Boundary

Raw SQL predicates (`where`, `delete_where`, `update_where`) are trusted DAG-authored SQL fragments rather than end-user inputs. By contrast, `lookback_where` restricts templated date and timestamp macros to an explicit allowlist (`ds`, `prev_ds`, `next_ds`, `yesterday_ds`, `tomorrow_ds`, `ds_nodash`, `prev_ds_nodash`, `next_ds_nodash`, `ts`, `ts_nodash`, `logical_date`, `data_interval_start`, `data_interval_end`, and `macros.ds_add(ds, <offset>)`).

### Cross-Database Memory Considerations

Cross-database `@sql.*` decorators (such as `@sql.extract_and_load` and `@sql.extract_and_merge`) materialize intermediate query results as pandas DataFrames in worker memory. For large datasets, prefer GCS-staged transfer operators (`BigQueryToPostgresOperator` and `PostgresToBigQueryOperator`).