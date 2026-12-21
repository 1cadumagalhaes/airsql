---
icon: lucide/replace
description: "Migrate Astronomer astro-sdk DAGs to AirSQL on Apache Airflow 3 with complete decorator, Table, File, check, write-mode, cleanup, and cross-DB mappings."
---

# Migrating from `astro-sdk` to AirSQL

Astronomer deprecated `astro-sdk` in **May 2025**. AirSQL was built specifically for **Apache Airflow 3 Task SDK (`airflow.sdk`)** as a decorator-first successor that preserves existing PostgreSQL indexes, foreign keys, grants, and constraints instead of dropping and recreating tables on every write.

If you have existing `astro-sdk` pipelines running on Airflow 2.x, upgrade your runtime to **Apache Airflow `>= 3.3.1`** and **Python `>= 3.12`** first — see the [Compatibility Matrix](../compatibility.md).

## Key Architectural Differences

| Area | `astro-sdk` | AirSQL (`airflow.sdk`) |
| --- | --- | --- |
| Airflow target | Airflow 2.x (deprecated May 2025) | Airflow 3 Task SDK (`>= 3.3.1`, Python `>= 3.12`) |
| Table identity | `astro.sql.table.Table(name=..., conn_id=..., metadata=Metadata(...))` | `airsql.Table(conn_id=..., table_name=..., project=..., location=..., db_type=...)` |
| Data files | `astro.files.File` | `airflow.sdk.ObjectStoragePath` + `@sql.export` / `@sql.load` (`airsql.File` is for **SQL template files**!) |
| Lineage URIs | Custom Astro datasets | Canonical Airflow 3 `Asset` URIs: `airsql://database/<conn_id>/<fq_table>` |
| Index / FK preservation | Frequently lost on replace/recreate | Preserved via `method='reader_safe'`, `truncate=True`, and in-place staged validation |
| Optional dependencies | Heavy bundled extras | Modular extras (`postgres`, `bigquery`, `dataframe`, `polars`, `duckdb`, `datafusion`, `trino`, `analysis`, `openlineage`) |

!!! warning "`astro.files.File` is NOT `airsql.File`"
    - **`airsql.File`** represents a **SQL query file** with MiniJinja/Jinja templating (passed to `sql=File('sql/query.sql')` or `sql_file=`).
    - For **data staging files** (Parquet, CSV, JSONL on local disk, GCS, S3, or Azure Blob), use **`airflow.sdk.ObjectStoragePath`** together with [`@sql.export` / `@sql.load`](../usage/query/extract-and-load.md).

## Complete API Mapping

### Decorators

| `astro-sdk` | AirSQL Equivalent | Notes |
| --- | --- | --- |
| `@aql.transform` | `@sql.query` or `@sql.replace` | Use `@sql.query` for general table writes or `@sql.replace` (with `method='reader_safe'` on PostgreSQL) to replace contents while preserving indexes/FKs. |
| `@aql.transform_file` | `@sql.query(sql_file=...)` / `@sql.replace(sql_file=...)` | `sql_file` and `airsql.File` are read lazily at task runtime, never during DAG parsing. |
| `@aql.dataframe` | `@sql.dataframe` | Returns `pandas.DataFrame` by default (`df_type='pandas'`); optional `df_type='polars'` via `airsql[polars]`. |
| `@aql.raw_sql` | `@sql.ddl` | Executes DDL or arbitrary SQL without materializing a destination table. |
| `@aql.run_raw_sql` | `@sql.ddl` | Same as above; pass `source_conn=` or an `output_table=` reference. |
| `aql.append` | `@sql.append` | Appends rows to the destination table. |
| `aql.merge` | `@sql.merge` | Upserts with `conflict_columns`, `update_columns`, and optional `update_where`. |
| `aql.truncate` | `@sql.truncate` | Truncates the destination table. |
| `aql.check_column` / `aql.check_table` | `@sql.check`, `@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness` | Supports database checks, pre-load DataFusion `file_sources=...`, and staged pre-publish validation. |
| `aql.load_file` | `@sql.load` / `GCSToPostgresOperator` / `BigQueryLoadRecordsOperator` | Streams Parquet/CSV/JSONL from `ObjectStoragePath` or GCS. |
| `aql.export_to_file` / `aql.export_file` | `@sql.export` / `PostgresToGCSOperator` | Streams SQL results to single or sharded Parquet/CSV/JSONL files. |
| `aql.cleanup()` | `Table(temporary=True, temporary_mode='schema' \| 'session')` | Automatic operator cleanup in `'schema'` mode; PostgreSQL automatic drop in `'session'` mode. |

### Write Modes

| `astro-sdk` Pattern | AirSQL Equivalent |
| --- | --- |
| `append` | `@sql.append` or `modes.Append()` |
| `merge` (`target_conflict_columns`, `columns`, `if_conflicts`) | `@sql.merge(conflict_columns=..., update_columns=..., update_where=...)` or `modes.Merge(...)` |
| `replace` (default `DROP`/`CREATE`) | `@sql.replace` (`method='replace'`, `'truncate'`, or `'reader_safe'` on PostgreSQL) |
| `truncate` | `@sql.truncate` or `modes.Replace(truncate=True)` |
| Delete-and-insert partition reload | `@sql.delete_insert(output_table=..., delete_where=...)` or `modes.DeleteInsert(...)` |
| Slowly Changing Dimension Type 2 | `SQLToTableOperator(..., mode=modes.SCD2(...))` or `backend.execute_sql_to_table(..., mode=modes.SCD2(...))` *(no `@sql.scd2` decorator)* |

## Before / After Migration Examples

### 1. Tables & Metadata → `airsql.Table` + Canonical Asset URIs

```python
# Before (astro-sdk)
from astro import sql as aql
from astro.sql.table import Metadata, Table as AstroTable

raw_orders = AstroTable(
    name='orders',
    conn_id='postgres_conn',
    metadata=Metadata(database='warehouse', schema='raw'),
)
bq_orders = AstroTable(
    name='orders',
    conn_id='bigquery_conn',
    metadata=Metadata(database='my-gcp-project', schema='analytics'),
)

# After (AirSQL)
from airsql import Table

raw_orders = Table(
    conn_id='postgres_conn',
    table_name='raw.orders',
    db_type='postgres',
)
bq_orders = Table(
    conn_id='bigquery_conn',
    table_name='analytics.orders',
    project='my-gcp-project',
    location='US',
    db_type='bigquery',
)

# Canonical Airflow 3 Asset URIs (computed offline, zero connection lookups)
# raw_orders.get_asset_uri() -> 'airsql://database/postgres_conn/raw.orders'
# bq_orders.get_asset_uri()  -> 'airsql://database/bigquery_conn/my-gcp-project.analytics.orders'
orders_asset = raw_orders.as_asset()
```

### 2. Transform, Transform File, DataFrame & Raw SQL

```python
# Before (astro-sdk)
@aql.transform
def daily_revenue(orders_table: AstroTable):
    return 'SELECT order_date, SUM(amount) AS total FROM {{orders_table}} GROUP BY 1'


@aql.transform_file(file_path='sql/daily_revenue.sql')
def daily_revenue_from_file(orders_table: AstroTable):
    pass


@aql.dataframe
def summarize_df(orders_table: AstroTable):
    return 'SELECT order_date, SUM(amount) AS total FROM {{orders_table}} GROUP BY 1'


@aql.run_raw_sql
def create_index(target_table: AstroTable):
    return 'CREATE INDEX IF NOT EXISTS idx_orders_date ON {{target_table}} (order_date)'
```

```python
# After (AirSQL)
from airsql import Table, sql

revenue_table = Table(conn_id='postgres_conn', table_name='analytics.daily_revenue')


# Use method='reader_safe' on existing PostgreSQL tables to preserve indexes, FKs & grants
@sql.replace(
    output_table=revenue_table, source_conn='postgres_conn', method='reader_safe'
)
def daily_revenue(orders_table):
    return 'SELECT order_date, SUM(amount) AS total FROM {{ orders_table }} GROUP BY 1'


@sql.replace(
    output_table=revenue_table,
    source_conn='postgres_conn',
    sql_file='sql/daily_revenue.sql',
)
def daily_revenue_from_file(orders_table):
    pass


@sql.dataframe(source_conn='postgres_conn')
def summarize_df(orders_table):
    return 'SELECT order_date, SUM(amount) AS total FROM {{ orders_table }} GROUP BY 1'


@sql.ddl(output_table=revenue_table, source_conn='postgres_conn')
def create_index():
    return (
        'CREATE INDEX IF NOT EXISTS idx_orders_date '
        'ON analytics.daily_revenue (order_date)'
    )
```

### 3. Data Quality Checks & Pre-Load File Validation

```python
# Before (astro-sdk)
aql.check_column(
    dataset=orders_table,
    column_mapping={'order_id': {'null_check': {'equal_to': 0}}},
)
aql.check_table(
    dataset=orders_table,
    checks={'row_count': {'check_statement': 'COUNT(*) > 0'}},
)
```

```python
# After (AirSQL)
from datetime import timedelta

from airflow.sdk import ObjectStoragePath
from airsql import Table, sql

orders = Table(conn_id='postgres_conn', table_name='analytics.orders')


# 1. Built-in reusable rule decorators
@sql.check.not_null(table=orders, columns='order_id')
def check_order_id():
    pass


@sql.check.unique(table=orders, columns=['tenant_id', 'order_id'])
def check_unique_orders():
    pass


@sql.check.freshness(
    table=orders,
    timestamp_column='updated_at',
    max_age=timedelta(hours=2),
)
def check_orders_freshness():
    pass


# 2. Custom SQL check (and reusable uncalled inside @sql.replace(..., checks=[...]))
@sql.check(source_conn='postgres_conn', source_table=orders)
def check_positive_rows():
    return 'SELECT COUNT(*) > 0 FROM analytics.orders'


# 3. Pre-load file validation over ObjectStoragePath (requires airsql[datafusion])
@sql.check(
    file_sources={
        'orders': ObjectStoragePath('file:///var/data/incoming/orders.parquet')
    },
    allowed_directories=['/var/data/incoming'],
)
def check_incoming_file():
    return 'SELECT COUNT(*) = 0 FROM orders WHERE amount < 0'
```

See [Data Quality Checks](../usage/query/check.md) and [Replace — Staged Validation](../usage/query/replace.md#staged-validation-before-publishing).

### 4. Merge, Delete-Insert & SCD2

```python
# Before (astro-sdk)
aql.merge(
    target_table=dim_users,
    source_table=stg_users,
    target_conflict_columns=['user_id'],
    columns=['user_id', 'email', 'updated_at'],
    if_conflicts='update',
)
```

```python
# After (AirSQL)
from airsql import Table, modes, sql
from airsql.operators import SQLToTableOperator

dim_users = Table(conn_id='postgres_conn', table_name='analytics.dim_users')


@sql.merge(
    output_table=dim_users,
    source_conn='postgres_conn',
    conflict_columns=['user_id'],
    update_columns=['email', 'updated_at'],
    update_where='TARGET.updated_at < EXCLUDED.updated_at',
)
def merge_users():
    return 'SELECT user_id, email, updated_at FROM staging.users'


@sql.delete_insert(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_orders'),
    source_conn='postgres_conn',
    delete_where="order_date = '{{ ds }}'",
)
def reload_day():
    return "SELECT * FROM staging.orders WHERE order_date = '{{ ds }}'"


# Declarative SCD2 (no @sql.scd2 decorator — use SQLToTableOperator or backend.execute_sql_to_table)
dim_customers_scd2 = SQLToTableOperator(
    task_id='build_dim_customers_scd2',
    sql='SELECT customer_id, segment, email, updated_at FROM staging.customers',
    output_table=Table(conn_id='postgres_conn', table_name='analytics.dim_customers'),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('segment', 'email'),
        effective_at_column='updated_at',
        duplicate_key_policy='deduplicate_latest',
        late_arrival_policy='error',
    ),
)
```

### 5. Files (`astro.files.File`), Export & Cross-Database Transfers

```python
# Before (astro-sdk)
from astro.files import File as AstroFile

loaded = aql.load_file(
    input_file=AstroFile(
        path='gs://my-bucket/orders.parquet', conn_id='google_cloud_default'
    ),
    output_table=pg_orders,
)
aql.export_to_file(
    input_file=pg_orders,
    output_file=AstroFile(
        path='gs://my-bucket/exports/orders.parquet', conn_id='google_cloud_default'
    ),
)
```

```python
# After (AirSQL) — ObjectStoragePath + @sql.export / @sql.load
from airflow.sdk import ObjectStoragePath
from airsql import Table, sql
from airsql.transfers import (
    BigQueryToPostgresOperator,
    GCSToPostgresOperator,
    PostgresToBigQueryOperator,
    PostgresToGCSOperator,
)

pg_orders = Table(conn_id='postgres_conn', table_name='analytics.orders')
bq_orders = Table(conn_id='bigquery_conn', table_name='my-project.analytics.orders')


@sql.export(
    path=ObjectStoragePath('gs://my-bucket/exports/orders_{{ ds }}.parquet'),
    source_conn='postgres_conn',
    source_table=pg_orders,
    storage_conn_id='google_cloud_default',
)
def export_orders():
    return "SELECT order_id, status, total_amount FROM analytics.orders WHERE order_date = '{{ ds }}'"


@sql.load(output_table=bq_orders, if_exists='replace')
def load_orders_to_bq(export_ref):
    return export_ref


# Or use GCS-staged transfer operators directly for large PG <-> BQ pipelines
pg_to_bq = PostgresToBigQueryOperator(
    task_id='pg_to_bq_orders',
    postgres_conn_id='postgres_conn',
    source_project_dataset_table='analytics.orders',
    destination_project_dataset_table='my-project.analytics.orders',
    gcs_bucket='my-staging-bucket',
)
bq_to_pg = BigQueryToPostgresOperator(
    task_id='bq_to_pg_orders',
    bigquery_conn_id='bigquery_conn',
    postgres_conn_id='postgres_conn',
    source_project_dataset_table='my-project.analytics.orders',
    destination_project_dataset_table='analytics.orders_replica',
    gcs_bucket='my-staging-bucket',
)
# Single-hop GCS helpers: PostgresToGCSOperator, GCSToPostgresOperator
```

### 6. Cleanup → Temporary Tables & Teardown

```python
# Before (astro-sdk)
with DAG('pipeline', ...) as dag:
    stage = daily_stage(input_orders)
    publish = load_final(stage)
    publish >> aql.cleanup()
```

```python
# After (AirSQL)
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

# Option A: schema-scoped temp table (visible across connections; AirSQL drops it at task end
# when created by a single operator, or drop explicitly in a teardown task for multi-task staging)
stage_schema = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='schema',
    temp_schema='tmp_etl',
)

# Option B: session-scoped PostgreSQL TEMP table (use inside `with backend.session():`;
# PostgreSQL drops it automatically when the session ends)
stage_session = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='session',
)

backend = PostgresBackend('postgres_conn')
with backend.session():
    backend.execute_sql_to_table(
        'SELECT id, amount FROM raw.orders',
        stage_session,
        modes.Replace(truncate=True),
    )
    rows = backend.read_records(f'SELECT id, amount FROM {stage_session}')
```

For multi-task staging DAGs, pass a `Table(..., temporary=True, temporary_mode='schema', temp_schema='tmp_etl')` across tasks using backend calls and call `PostgresBackend('postgres_conn').drop_table(stage_schema)` inside a teardown task (`@task.teardown` or `trigger_rule='all_done'`). See [Core Concepts — PostgreSQL Temporary Tables](../core-concepts.md#postgresql-temporary-tables).

## Incremental Coexistence & Migration Checklist

AirSQL and `astro-sdk` can coexist during a gradual **DAG-by-DAG migration** as long as they run on Airflow 3 (or separate DAG bundles/environments pointing at the same warehouse tables):

1. **Standardize on canonical tables first:** Keep warehouse table names, primary keys, and indexes untouched; replace `aql.transform` with `@sql.replace(..., method='reader_safe')` on PostgreSQL so existing views, FKs, and indexes stay intact.
2. **Migrate one DAG at a time:** Start with stateless daily transform/report DAGs, then migrate merge/incremental DAGs, then cross-DB transfers and checks.
3. **Bridge cross-DAG dependencies with Assets:** Produce canonical `Table(...).as_asset()` outlets from migrated AirSQL DAGs (`airsql://database/<conn_id>/<fq_table>`) so downstream DAGs trigger cleanly without custom dataset names.
4. **Watch decorator return values:** Remember that AirSQL `@sql.*` write/DDL/check decorators return `XComArg` — use `.operator` when inspecting operator fields.
5. **Distinguish `File` classes:** Audit imports so no code passes `airsql.File` where `airflow.sdk.ObjectStoragePath` is expected.
6. **Retire `astro-sdk` dependencies:** Once the last DAG migrates, remove `astro-sdk-python` from your environment and declare explicit AirSQL extras (`airsql[postgres,bigquery,dataframe]`, etc.) in preparation for `1.0.0`.
7. **Validate offline before deploy:** Run `airsql validate` on extracted SQL queries and verify DAG parsing in CI with zero connection lookups.

## Related Pages

- [Migrating from AirSQL 0.x to 1.0](airsql-0x-to-1x.md) — extras cutover, `1.0.0` packaging, and rollback guide
- [Core Concepts](../core-concepts.md) — `Table`, canonical Asset URIs, temporary tables, and schema contracts
- [Extract and Load (`@sql.export` / `@sql.load`)](../usage/query/extract-and-load.md) — `ObjectStoragePath` file-based pipelines
- [Data Quality Checks](../usage/query/check.md) — `@sql.check`, quality rule decorators, and DataFusion file checks
- [Transfers Guide](../usage/transfers/index.md) — PostgreSQL, BigQuery, and GCS transfer operators
