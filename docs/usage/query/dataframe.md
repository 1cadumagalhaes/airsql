---
description: "@sql.dataframe runs a query and hands a pandas DataFrame (or opt-in Polars DataFrame) to the next task or consumer."
---

# Return DataFrame

The `@sql.dataframe` decorator and `SQLDataFrameOperator` execute SQL queries and return the results as a pandas DataFrame by default, with opt-in Polars support (`df_type='polars'` via `airsql[polars]`).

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
| `df_type` | `Literal['pandas', 'polars']` | No | Target DataFrame engine (default `'pandas'`). Selecting `'polars'` lazily requires `airsql[polars]` |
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
| `df_type` | `Literal['pandas', 'polars']` | No | Target DataFrame engine (default `'pandas'`, keyword-only). Selecting `'polars'` lazily requires `airsql[polars]` |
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

`@sql.dataframe` returns an Airflow `XComArg` wrapping `SQLDataFrameOperator`, which produces a `pandas.DataFrame` by default or a `polars.DataFrame` when `df_type='polars'` at runtime.

## Optional Polars Support (`df_type='polars'`)

AirSQL keeps `pandas` as the default DataFrame engine and provides strictly optional Polars support (`polars>=1.26.0`). There are zero eager top-level `polars` imports:

```bash
uv add "airsql[polars]"
# or: pip install "airsql[polars]"
```

- Passing `df_type='polars'` when `polars` is not installed raises `MissingExtraError` naming `airsql[polars]`.
- Passing any `df_type` other than `'pandas'` or `'polars'` raises `ValueError`.

### Operator and Decorator Examples

```python
from airsql import sql
from airsql.operators import SQLDataFrameOperator

# Direct operator usage (in-process consumption without XCom push)
df_task = SQLDataFrameOperator(
    task_id='get_active_users_polars',
    sql='SELECT id, email FROM users WHERE active = true',
    source_conn='postgres_conn',
    df_type='polars',
    do_xcom_push=False,
)
pl_df = df_task.execute(context)


# TaskFlow decorator usage (requires a Polars-capable XCom backend if pushed to XCom)
@sql.dataframe(source_conn='postgres_conn', df_type='polars')
def get_active_users_polars():
    return 'SELECT id, email FROM users WHERE active = true'
```

### Supported Backends & Hooks

| Backend | Execution & Hook Path | Notes |
|---------|-----------------------|-------|
| `postgres` (`PostgresBackend`) | Common SQL `PostgresHook.get_df(..., df_type='polars')` (`DbApiHook.get_df`, compatible with `apache-airflow-providers-common-sql>=1.31.0`) for unparameterized standalone queries; direct `psycopg` cursor → `polars.DataFrame` when `query_params`, `backend.session()`, `lock_timeout`, or `statement_timeout` are active | Zero hidden pandas conversion |
| `bigquery` (`BigQueryBackend`) | Native `google-cloud-bigquery` `RowIterator.to_arrow()` → `polars.from_arrow()` | Supports sync, durable checkpoints, and `deferrable=True`; avoids `BigQueryHook._get_polars_df`'s hidden `pandas_gbq` → `pl.from_pandas` conversion; requires `pyarrow` (already installed by `airsql[bigquery]`) |
| `trino` (`TrinoBackend`) | Common SQL `TrinoHook.get_df(..., df_type='polars')` with native cursor-to-Polars fallback | Zero hidden pandas conversion |
| `duckdb` (`DuckDBBackend`) | Bounded streaming `read_arrow()` → `polars.from_arrow()` when `pyarrow` is installed, or bounded cursor-to-Polars fallback when `pyarrow` is absent | Zero hidden pandas conversion; preserves `DuckDBExecutionPolicy` limits and spill cleanup |
| Unsupported / custom backends | Any backend whose `read_dataframe` lacks an explicit `df_type` parameter | Raises an actionable `TypeError` listing supported backends (`postgres`, `bigquery`, `trino`, `duckdb`) |

### Polars TaskFlow XCom Handoff & Parquet File References

Empirical verification on Apache Airflow `3.3.1`–`3.4.1` confirms that Airflow's built-in `airflow.sdk.serde` does not include a Polars serializer: `polars.DataFrame.serialize()` returns raw Arrow IPC `bytes`, which fails JSON encoding in `BaseXCom` / `XComObjectStorageBackend` and is rejected by `allowed_deserialization_classes`.

AirSQL does **not** mutate private Airflow serde registries or global deserialization allowlists. Instead, when `df_type='polars'` and `do_xcom_push=True` inside an Airflow task context (`ti` / `task_instance` present in `context`), `SQLDataFrameOperator` runs a fast runtime serialization check (`guard_polars_xcom_handoff`) and raises an actionable `TypeError` before Airflow crashes with an opaque `SetXCom` / `bytes` serialization error.

Choose one of the three supported patterns:

1. **In-process / non-XCom consumption:** set `do_xcom_push=False` when the task consumes the `polars.DataFrame` in-process, or invoke `op.execute(context)` directly.
2. **Parquet file references (recommended for cross-task Polars pipelines):** stream SQL results to Parquet with [`@sql.export`](extract-and-load.md#file-based-pipelines-sqlexport-and-sqlload), pass the compact JSON-native reference dict over XCom, and read or lazily scan the Parquet file(s) in a downstream `@task`:

    ```python
    import polars as pl
    from airflow.sdk import ObjectStoragePath, dag, task
    from airsql import sql


    @dag(schedule='@daily')
    def polars_parquet_pipeline():
        @sql.export(
            path=ObjectStoragePath('file:///var/data/staging/users_{{ ds }}.parquet'),
            source_conn='postgres_conn',
        )
        def export_users():
            return "SELECT id, region, active FROM users WHERE created_at >= '{{ ds }}'"

        @task
        def summarize_users(export_ref: dict):
            # Works for both single-file exports and sharded glob paths ('*').
            lf = pl.scan_parquet(export_ref['path'])
            return lf.filter(pl.col('active')).group_by('region').len().collect().to_dicts()

        summarize_users(export_users())
    ```

    For remote object storage (`s3://`, `gs://`, `abfs://`), configure storage credentials for Polars or resolve the `ObjectStoragePath` via Airflow's `storage_conn_id` before reading.

3. **Default `df_type='pandas'` or a custom Polars XCom backend:** use the default `df_type='pandas'` (natively supported by Airflow `>= 3.3.1` XCom serde) or configure a custom Polars-capable XCom backend / Airflow serializer plugin (automatically allowed by AirSQL's runtime probe).

#### When to Use Parquet File References Instead of In-Memory DataFrames / XCom

Use `@sql.export` with Parquet file references instead of returning in-memory DataFrames over XCom whenever:

- Results are larger than small lookup tables or summary frames (for example, multi-MB datasets or hundreds of thousands of rows).
- Downstream Polars tasks span separate Airflow task boundaries and run in different worker processes.
- You want `polars.scan_parquet` predicate and projection pushdown instead of loading every column and row into worker RAM.

## XCom Serialization & Compatibility

`@sql.dataframe` and `SQLDataFrameOperator` continue to return a `pandas.DataFrame` directly. AirSQL does not mutate private Airflow serializer registries or global deserialization allowlists on import, and it does not require changing the cluster-wide XCom backend.

Native `pandas.DataFrame` XCom serialization was added in Apache Airflow 3.3.1 (PR #71169), which registers both `pandas.DataFrame` (pandas 3.x) and `pandas.core.frame.DataFrame` (pandas 2.x) in `airflow.sdk.serde.serializers.pandas` using PyArrow Parquet serialization.

### Supported Combinations

| Airflow | pandas | pyarrow | XCom backend | Notes |
|---------|--------|---------|--------------|-------|
| `>= 3.3.1` | `>= 3.0.1` | Required (included in AirSQL dependencies) | Default (`BaseXCom`) | Native PyArrow Parquet serialization for `pandas.DataFrame` (pandas 3.x) and `pandas.core.frame.DataFrame` (pandas 2.x) |
| `>= 3.3.1` | `>= 3.0.1` | Required (included in AirSQL dependencies) | Optional Common IO `XComObjectStorageBackend` | Same fidelity; payloads offloaded to object storage |

Verified behavior: small DataFrame round trips between real Airflow tasks succeed with both the default `BaseXCom` and `XComObjectStorageBackend`, preserving nulls (`None`, `pd.NA`, `NaN`, `NaT`), timezone-aware timestamps (UTC and non-UTC zones), and legacy `pandas.core.frame.DataFrame` payloads written under pandas 2.x.

### Unsupported Combinations

| Airflow | pandas | Why it fails / what to do |
|---------|--------|---------------------------|
| `2.x` | Any | Not supported by AirSQL. |
| `3.0.0` – `3.3.0` | `3.x` | Airflow's built-in pandas serializer only registered `pandas.core.frame.DataFrame`, while pandas 3.x qualifies the class as `pandas.DataFrame`. Adding `pandas.DataFrame` to `[core] allowed_deserialization_classes` alone does not fix deserialization because no serializer/deserializer module is registered for that key. Upgrade all Airflow components (especially workers) to `>= 3.3.1` before deploying pandas 3.x with DataFrame XComs, or use a non-XCom alternative. |
| Mixed-version clusters or rolling back below `3.3.1` | `3.x` | Mixed-version Airflow clusters or downgrades below `3.3.1` while pandas 3.x DataFrame XComs are active are unsupported. |
| `>= 3.3.1` | `< 3.0.1` or without `pyarrow` | `pandas < 3.0.1` is below AirSQL's dependency floor, and environments without `pyarrow` cannot serialize DataFrames. |

### Optional Object-Storage XCom Backend (Common IO)

This is **optional** — AirSQL does not require changing the cluster-wide XCom backend. If you already want large XCom payloads offloaded to object storage, configure the Common IO backend:

```ini
# airflow.cfg
[core]
xcom_backend = airflow.providers.common.io.xcom.backend.XComObjectStorageBackend

[common.io]
xcom_objectstorage_path = file:///path/to/xcom
# or: s3://conn_id@bucket/prefix, gs://...
xcom_objectstorage_threshold = 0   # bytes; values at or above go to object storage; -1 disables offloading
```

Equivalent environment variables:

```bash
export AIRFLOW__CORE__XCOM_BACKEND=airflow.providers.common.io.xcom.backend.XComObjectStorageBackend
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_PATH=file:///path/to/xcom
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_THRESHOLD=0
```

### Large-Result Alternatives

`@sql.dataframe` is intended for **small** results such as lookup tables, summaries, and small config frames. For larger datasets, prefer:

- **Same-database SQL writes** (keep data in the warehouse and pass `Table` references): [`@sql.query`](query.md), [`@sql.append`](append.md), [`@sql.replace`](replace.md), [`@sql.truncate`](truncate.md), [`@sql.merge`](merge.md), `@sql.delete_insert`.
- **Small non-pandas results**: [`@sql.records`](records.md) and [`@sql.scalar`](scalar.md).
- **Single-task cross-database transfers** (avoid DataFrame XComs): [`@sql.extract_and_load`](extract-and-load.md) and [`@sql.extract_and_merge`](extract-and-merge.md).
- **Large datasets across PostgreSQL, BigQuery, and GCS**: GCS-staged streaming [transfer operators](../transfers/index.md) (`PostgresToGCSOperator`, `GCSToPostgresOperator`, `PostgresToBigQueryOperator`, `BigQueryToPostgresOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator`).

## Important Notes

- The `source_conn` parameter is required for queries without table parameters
- When using table parameters, the connection is inferred from the `Table` references
- For BigQuery connections, location resolves in order: explicit `location` → matching input `Table.location` (from `source_table` or table arguments; conflicting locations warn and fall back) → Airflow connection `extra.location` → `'us-central1'`
- `SQLDataFrameOperator` supports `sql_file` and `sql=File(...)` with lazy runtime resolution; `inspect_static()` reports `sql_status='file'` before execution
- The DataFrame uses PyArrow as the dtype backend for better performance
- Results are not cached; each execution runs the query fresh
