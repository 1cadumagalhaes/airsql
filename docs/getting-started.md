---
icon: lucide/play
description: "Install AirSQL with uv or pip and write your first decorated query task against PostgreSQL or BigQuery."
---

# Getting Started with AirSQL

AirSQL requires **Apache Airflow 3** (`>= 3.3.1`, with `apache-airflow-task-sdk >= 1.3.1`) and **Python ≥ 3.12**. Airflow 2.x is unsupported. Every verified version and documented incompatibility lives in the [Compatibility Matrix](compatibility.md).

## Installation

Install AirSQL using uv:

```bash
uv add airsql
```

Or with pip:

```bash
pip install airsql
```

### Composable Extras

AirSQL splits provider, DataFrame, and lineage integrations into composable extras declared in `pyproject.toml`:

| Extra | Declared constraints | Purpose |
| --- | --- | --- |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` | PostgreSQL backend, sensor, and transfer SQL support (`sqlalchemy` is retained for `PostgresHook.get_sqlalchemy_engine()` and integration tooling). |
| `bigquery` (alias: `google`) | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` | BigQuery/GCS backend, sensors, and transfers (`db-dtypes` is required for `BigQueryBackend.read_dataframe()` alongside the `dataframe` extra). |
| `dataframe` (alias: `pandas`) | `pandas>=3.0.1`, `pyarrow>=23.0.1` | DataFrame operators (`@sql.dataframe`, `DataFrameLoadOperator`, `DataFrameMergeOperator`), Arrow dtype normalization, and Arrow/Parquet/CSV staging in transfers. |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` | Optional OpenLineage facet emission (`get_openlineage_facets_on_start` / `get_openlineage_facets_on_complete`). |
| `analysis` | `sqlglot>=30.40.0` | Optional scoped SQL binding, physical table rewriting, and column lineage (`airsql.analysis`). Loaded lazily so `import airsql` never imports `sqlglot`. |
| `all` | Deduplicated union of `postgres`, `bigquery`, `dataframe`, `openlineage`, and `analysis` | Full-feature environments. |

Install only what your DAGs need:

```bash
# Single provider
uv add "airsql[postgres]"
uv add "airsql[bigquery]"

# Combined extras
uv add "airsql[postgres,dataframe]"
uv add "airsql[postgres,bigquery,dataframe]"

# OpenLineage facet emission
uv add "airsql[openlineage]"

# Scoped SQL analysis (SQLGlot adapter)
uv add "airsql[analysis]"

# Full bundle
uv add "airsql[all]"
```

Or with pip:

```bash
# Single provider
pip install "airsql[postgres]"
pip install "airsql[bigquery]"

# Combined extras
pip install "airsql[postgres,dataframe]"
pip install "airsql[postgres,bigquery,dataframe]"

# OpenLineage facet emission
pip install "airsql[openlineage]"

# Scoped SQL analysis (SQLGlot adapter)
pip install "airsql[analysis]"

# Full bundle
pip install "airsql[all]"
```

### `0.20.x` Compatibility Period & `1.0.0` Migration Boundary

- **During `0.20.x`**, bare `pip install airsql` / `uv add airsql` keeps all existing default dependencies installed so existing DAGs do not break in a minor release.
- **Starting in `1.0.0`**, bare `airsql` installs only the minimal core: `apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5`, and `minijinja>=3.1.0`. Provider, DataFrame, OpenLineage, and SQL analysis integrations become strictly opt-in extras.

Prepare your project for `1.0.0` by declaring the extras your DAGs use:

```bash
# uv: replace the bare dependency with explicit extras
uv remove airsql
uv add "airsql[postgres,dataframe]"

# pip
pip uninstall airsql
pip install "airsql[postgres,dataframe]"
```

AirSQL uses lazy imports throughout the core. If an uninstalled extra is used at runtime, it raises an actionable `MissingExtraError` (a subclass of `ImportError`) naming the missing package, the extra, and the exact install commands. DAG parsing, `op.definition.to_dict()`, and `op.inspect_static()` do not import optional providers or DataFrame libraries.

### Local Engines & Optional Tooling Boundary

Future local SQL engines (for example, DuckDB planned for `0.24`) and external or optional tooling will follow the same opt-in extra convention rather than bloating the minimal core. AirSQL does not declare unimplemented placeholder extras.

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
- Confirm your versions in the [Compatibility Matrix](compatibility.md)
