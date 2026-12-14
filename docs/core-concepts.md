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

## Dynamic Task Mapping

TaskFlow-backed decorators (`@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.extract_and_load`, `@sql.extract_and_merge`) support `.expand(...)` directly. Direct operators (such as `SQLQueryOperator`) support `.partial(...).expand(...)` as well as `dynamic_params`:

```python
@sql.dataframe(source_conn='postgres_conn')
def regional_summary(region):
    return f"SELECT COUNT(*) as total FROM orders WHERE region = '{region}'"


# Dynamic mapping
regions = ['us-east', 'us-west', 'eu-central']
tasks = regional_summary.expand(region=regions)
```

This enables creating multiple task instances dynamically based on input data.

## Security & Execution Model

### SQL Trust Boundary

Raw SQL predicates (`where`, `delete_where`, `update_where`) are trusted DAG-authored SQL fragments rather than end-user inputs. By contrast, `lookback_where` restricts templated date and timestamp macros to an explicit allowlist (`ds`, `prev_ds`, `next_ds`, `yesterday_ds`, `tomorrow_ds`, `ds_nodash`, `prev_ds_nodash`, `next_ds_nodash`, `ts`, `ts_nodash`, `logical_date`, `data_interval_start`, `data_interval_end`, and `macros.ds_add(ds, <offset>)`).

### Cross-Database Memory Considerations

Cross-database `@sql.*` decorators (such as `@sql.extract_and_load` and `@sql.extract_and_merge`) materialize intermediate query results as pandas DataFrames in worker memory. For large datasets, prefer GCS-staged transfer operators (`BigQueryToPostgresOperator` and `PostgresToBigQueryOperator`).