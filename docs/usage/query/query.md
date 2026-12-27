---
description: "@sql.query creates a destination table from a query — no DDL to write, no operator boilerplate."
---

# Query to Table

The `@sql.query` decorator and `SQLQueryOperator` execute SQL and write results to a destination table.

## Operator Usage

```python
from airsql.operators import SQLQueryOperator
from airsql import Table

query_task = SQLQueryOperator(
    task_id='create_daily_report',
    sql='SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    pre_truncate=False,
)

query_task.execute(context)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str` | Yes | SQL query to execute |
| `output_table` | `Table` | Yes | Destination table reference |
| `source_conn` | `str` | Yes | Connection ID for the source database |
| `dry_run_flag` | `bool` | No | If True, simulate without writing |
| `pre_truncate` | `bool` | No | If True, truncate destination before writing |
| `mode` | `modes.WriteMode \| None` | No | Optional keyword-only write mode (default: `None`, using `modes.Append()`, or `modes.Replace(truncate=True)` when `pre_truncate=True`; e.g., `modes.SCD2`, `modes.DeleteInsert`, `modes.Replace`, `modes.Merge`). Mutually exclusive with `pre_truncate=True` (`ValueError`); non-`WriteMode` values raise `TypeError` |
| `dynamic_params` | `dict` | No | Parameters for dynamic task mapping |

## Decorator Usage

```python
from airsql import sql, Table


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)
def create_daily_report():
    return """
    SELECT DATE(created_at) as date, SUM(amount) as total
    FROM orders
    GROUP BY DATE(created_at)
    """


report_task = create_daily_report()
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `output_table` | `Table` | Yes | Destination table reference |
| `source_conn` | `str` | Yes | Connection ID for the source database |
| `sql_file` | `str` | No | Path to SQL file |
| `dry_run` | `bool` | No | If True, simulate without writing |
| `pre_truncate` | `bool` | No | If True, truncate before writing |
| `mode` | `modes.WriteMode \| None` | No | Optional keyword-only write mode (default: `None`, using `modes.Append()`, or `modes.Replace(truncate=True)` when `pre_truncate=True`; e.g., `modes.SCD2`, `modes.DeleteInsert`, `modes.Replace`, `modes.Merge`). Mutually exclusive with `pre_truncate=True` (`ValueError`); non-`WriteMode` values raise `TypeError` |
| `**template_vars` | `Any` | No | Variables passed to Jinja template |

## Examples

### Basic Query

```python
from airsql import sql, Table


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.user_stats'),
    source_conn='postgres_conn',
)
def get_user_statistics():
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(o.id) as order_count,
        SUM(o.amount) as total_spent
    FROM users u
    LEFT JOIN orders o ON u.id = o.user_id
    GROUP BY u.id, u.name
    """
```

### Query with Table References

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.cross_db_analysis'),
    source_conn='postgres_conn',
)
def analyze_cross_source(users_table, orders_table):
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(o.id) as order_count
    FROM {{ users_table }} u
    LEFT JOIN {{ orders_table }} o ON u.id = o.user_id
    GROUP BY u.id, u.name
    """


task = analyze_cross_source(
    users_table=Table(conn_id='postgres_conn', table_name='public.users'),
    orders_table=Table(conn_id='bigquery_conn', table_name='analytics.orders'),
)
```

### Cross-Database Joins with `sources={...}` (`#62` & `#63`)

For planner-guarded cross-database joins, bind logical SQL names with `sources={...}` on `SQLReplaceOperator` or `@sql.replace` (as well as other `SQLToTableOperator` subclasses and `@sql.*` decorators). Use explicit staging (`#62`) or approved BigQuery `EXTERNAL_QUERY` federation (`#63`) for Cloud SQL PostgreSQL and AlloyDB:

```python
from airsql import Table, sql
from airsql.operators import SQLReplaceOperator
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
)

pg_customers = Table(
    conn_id='pg_crm', table_name='public.customers', db_type='postgres'
)
bq_orders = Table(
    conn_id='bq_analytics',
    table_name='analytics.orders',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
bq_caps = ConnectorCapabilities(
    conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
)
pg_caps = ConnectorCapabilities(
    conn_id='pg_crm', engine=EngineKind.POSTGRES, region='us-central1'
)
revenue_sql = """
    SELECT c.customer_id, c.segment, SUM(o.amount_usd) AS total_revenue_usd
    FROM customers AS c
    INNER JOIN orders AS o ON c.customer_id = o.customer_id
    WHERE c.country = 'BR' AND o.status = 'paid'
    GROUP BY c.customer_id, c.segment
"""

# Minimal staging (#62): stages only remote PG source into _airsql_xjoin_* table
staged_task = SQLReplaceOperator(
    task_id='staged_customer_revenue',
    sql=revenue_sql,
    output_table=Table(
        conn_id='bq_analytics',
        table_name='analytics.customer_revenue',
        project='example-analytics',
        location='us-central1',
        db_type='bigquery',
    ),
    sources={'customers': pg_customers, 'orders': bq_orders},
    execution_engine=bq_caps,
    authored_dialect='postgres',
    execution_dialect='bigquery',
    planner_policy=PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_federation=False,
        allow_staging=True,
        max_staged_rows=500_000,
    ),
    endpoint_capabilities={'pg_crm': pg_caps, 'bq_analytics': bq_caps},
    staging_routes=(
        StagingRoute(
            bucket='example-airsql-staging',
            scheme='gs',
            region='us-central1',
            formats=('parquet',),
            conn_id='bq_analytics',
        ),
    ),
)


# BigQuery EXTERNAL_QUERY federation (#63): Cloud SQL (or ALLOYDB_POSTGRES + EngineKind.ALLOYDB)
@sql.replace(
    Table(
        conn_id='bq_analytics',
        table_name='analytics.customer_revenue_federated',
        project='example-analytics',
        location='us-central1',
        db_type='bigquery',
    ),
    sources={'customers': pg_customers, 'orders': bq_orders},
    execution_engine=bq_caps,
    authored_dialect='bigquery',
    execution_dialect='bigquery',
    planner_policy=PlannerPolicy(
        movement=MovementMode.FEDERATED_ONLY,
        allow_federation=True,
        allow_staging=False,
    ),
    endpoint_capabilities={'pg_crm': pg_caps, 'bq_analytics': bq_caps},
    federation_mappings=(
        FederationMapping(
            source_conn_id='pg_crm',
            target_conn_id='bq_analytics',
            federation_conn_id=(
                'projects/example-analytics/locations/us-central1/connections/cloudsql-crm'
            ),
            mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
            region='us-central1',
            approved=True,
            read_only=True,
            source_type=FederationSourceType.CLOUD_SQL_POSTGRES,
        ),
    ),
)
def federated_customer_revenue() -> str:
    return revenue_sql
```

See `examples/cross_db_join_revenue_dag.py` for the full offline-inspectable DAG (including AlloyDB), the [Query Guide section](index.md#cross-database-joins-and-bigquery-federation), and the [Planner API Reference](../../reference/planner.md).

### Using SQL Files

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.monthly_summary'),
    source_conn='postgres_conn',
    sql_file='queries/monthly_report.sql',
)
def monthly_report(start_date, end_date):
    pass
```

### Pre-Truncate Before Writing

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='cache.user_cache'),
    source_conn='postgres_conn',
    pre_truncate=True,
)
def refresh_user_cache():
    return """
    SELECT id, name, email, last_login
    FROM users 
    WHERE last_login > CURRENT_DATE - INTERVAL '30 days'
    """
```

### Explicit Write Modes (`mode=`)

Pass keyword-only `mode` to select a write strategy explicitly — including declarative SCD2 with `modes.SCD2`, as well as `modes.DeleteInsert`, `modes.Replace`, and `modes.Merge` (`mode` is mutually exclusive with `pre_truncate=True`, raising `ValueError`; non-`WriteMode` values raise `TypeError`):

```python
from airsql import Table, modes, sql


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.dim_customers'),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('segment', 'email'),
        effective_at_column='updated_at',
    ),
)
def build_dim_customers():
    return """
    SELECT customer_id, segment, email, updated_at
    FROM staging.customers
    """
```

See [Slowly Changing Dimension Type 2 (SCD2)](merge.md#slowly-changing-dimension-type-2-scd2) for full `modes.SCD2` parameters and backend support.

### Dry Run Mode

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.test_report'),
    source_conn='postgres_conn',
    dry_run=True,
)
def test_query():
    return 'SELECT * FROM large_table LIMIT 1000000'
```

### Jinja Templating

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.custom_report'),
    source_conn='postgres_conn',
    region='us-west',
)
def custom_report(date_filter, status_filter):
    return """
    SELECT *
    FROM orders 
    WHERE created_at >= '{{ date_filter }}'
      AND status = '{{ status_filter }}'
      AND region = '{{ region }}'
    """
```

## Behavior

1. Resolves the write mode from `mode` when provided (defaulting to `modes.Append()` when `mode=None` and `pre_truncate=False`, or `modes.Replace(truncate=True)` when `pre_truncate=True`; combining `mode` with `pre_truncate=True` raises `ValueError`, and non-`WriteMode` values raise `TypeError`)
2. Executes the SQL query against the source database (or runs the native warehouse strategy for modes such as `modes.SCD2`, `modes.DeleteInsert`, `modes.Replace`, and `modes.Merge`)
3. Writes results to the output table according to the resolved `WriteMode`
4. Returns the table reference as a string

## Related Operations

- [`@sql.append`](append.md) - Append to existing table (no truncation)
- [`@sql.replace`](replace.md) - Replace entire table content
- [`@sql.truncate`](truncate.md) - Truncate table structure preserved