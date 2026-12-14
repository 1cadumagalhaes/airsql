---
icon: lucide/play
description: "Install AirSQL with uv or pip and write your first decorated query task against PostgreSQL or BigQuery."
---

# Getting Started with AirSQL

AirSQL requires **Apache Airflow 3** (`>= 3.0.0`) and **Python ≥ 3.12**. Airflow 2.x is unsupported.

## Installation

Install AirSQL using uv:

```bash
uv add airsql
```

Or with pip:

```bash
pip install airsql
```

To enable OpenLineage facet emission (`get_openlineage_facets_on_start` / `get_openlineage_facets_on_complete`), install the optional `openlineage` extra:

```bash
uv add "airsql[openlineage]"
# or: pip install "airsql[openlineage]"
```

## Basic Concepts

AirSQL provides a decorator-based approach to SQL operations in Airflow. The main components are:

1. **Tables** - Database table references with connection information
2. **Decorators** - Python decorators that create Airflow operators
3. **Files** - SQL file handling with Jinja templating

## First Example

Here's a simple example to get you started:

```python
from airsql import sql, Table


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


# Use in DAG
df_task = get_active_users()
```

## Table References

Tables are the primary way to reference database tables in AirSQL:

```python
from airsql import Table

# Simple table reference
table = Table(conn_id='postgres_conn', table_name='users.active_users')

# BigQuery table with advanced options
bq_table = Table(
    conn_id='bigquery_conn',
    table_name='analytics.user_events',
    project='my-project',
    partition_by='event_date',
    cluster_by=['user_id', 'event_type'],
)
```

## Next Steps

- Learn about [query operations](usage/query/index.md)
- Explore [sensor usage](usage/sensors/index.md)
- Understand [data transfer options](usage/transfers/index.md)
- Check out [complete examples](examples/index.md)
