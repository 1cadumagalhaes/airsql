---
icon: lucide/hard-drive
description: "Decision matrix for passing SQL results between Airflow 3 tasks: @sql.scalar/@sql.records, pandas DataFrames, optional Polars guardrails, Parquet file references, and Common IO XComObjectStorageBackend."
---

# XCom Serialization & Storage Guide

Airflow XCom is designed for small task metadata — not bulk table payloads. Choosing the right handoff mechanism prevents worker OOMs, metadata-DB bloat, and Airflow serde errors.

AirSQL **never** mutates private Airflow serializer registries or global `allowed_deserialization_classes`, and it **never** requires changing the cluster-wide XCom backend.

## Decision Matrix

| Mechanism | Best For | Extra Required | Default XCom Payload | Practical Size Guidance *(operational, not a hard limit)* |
| --- | --- | --- | --- | --- |
| **`@sql.scalar` / `@sql.records`** | Single values (counts, max timestamps, flags) or tiny row lists | None (core only) | JSON primitive / list | Tiny values (bytes to tens of KB) |
| **`@sql.dataframe(df_type='pandas')`** | Small lookup tables, summary frames, and config DataFrames | `airsql[dataframe]` (`pandas>=3.0.1`, `pyarrow>=23.0.1`) | Native Airflow `>=3.3.1` PyArrow Parquet serde inside `BaseXCom` | Small frames (single-digit MB / thousands of rows) |
| **`@sql.dataframe(df_type='polars')`** | In-process Polars consumption, or custom Polars XCom backend | `airsql[polars]` (`polars>=1.26.0`) | Blocked by `guard_polars_xcom_handoff` on default `BaseXCom` / `XComObjectStorageBackend` | Use `do_xcom_push=False` in-process or `@sql.export` Parquet refs across tasks |
| **Parquet file references (`@sql.export` + `@sql.load` / `pl.scan_parquet`)** | Medium/large datasets, cross-worker Polars pipelines, sharded exports | `pyarrow` / `airsql[dataframe]` (+ storage extra if remote) | Compact JSON reference dict (`path`, shards, metadata) | Multi-MB to multi-GB+ datasets; pushdown & lazy scanning on read |
| **Common IO `XComObjectStorageBackend`** | Clusters that already offload general Python/pandas XCom payloads to S3/GCS/local storage | Airflow Common IO provider | Pointer stored in metadata DB; payload stored in object storage | Optional cluster-wide offload when `@sql.export` is not used |

> **Operational note:** The size guidance above reflects practical Airflow worker memory and metadata-DB hygiene, not hard framework caps enforced by AirSQL. Prefer keeping large data inside the warehouse using [`@sql.query`](../usage/query/query.md), [`@sql.merge`](../usage/query/merge.md), [`@sql.replace`](../usage/query/replace.md), or GCS-staged [transfer operators](../usage/transfers/index.md).

## 1. Tiny Values: `@sql.scalar` and `@sql.records`

When downstream tasks only need a row count, watermark, or short list of dicts, skip DataFrames entirely — zero `pandas` or `pyarrow` dependencies are required:

```python
from airflow.sdk import dag, task
from airsql import sql


@dag(schedule='@daily')
def metadata_handoff_dag():
    @sql.scalar(source_conn='postgres_conn')
    def count_new_orders():
        return "SELECT COUNT(*) FROM raw.orders WHERE order_date = '{{ ds }}'"

    @task
    def decide_alert(total_orders: int) -> str:
        return f'processed {total_orders} orders'

    decide_alert(count_new_orders())
```

## 2. Small pandas DataFrames (`@sql.dataframe`, Default)

With **Apache Airflow `>= 3.3.1`**, `airflow.sdk.serde.serializers.pandas` natively registers both `pandas.DataFrame` (pandas 3.x) and `pandas.core.frame.DataFrame` (pandas 2.x) using PyArrow Parquet serialization inside the default `BaseXCom`.

Round trips preserve:

- Null representations (`None`, `pd.NA`, `NaN`, `NaT`).
- Timezone-aware timestamps (UTC and non-UTC zones).
- Legacy `pandas.core.frame.DataFrame` XCom payloads written under pandas 2.x.

```python
from airflow.sdk import dag, task
from airsql import sql


@dag(schedule='@daily')
def small_lookup_dag():
    @sql.dataframe(source_conn='postgres_conn')
    def fetch_region_targets():
        return 'SELECT region, daily_target_usd FROM config.region_targets'

    @task
    def summarize_targets(df):
        return df.groupby('region')['daily_target_usd'].sum().to_dict()

    summarize_targets(fetch_region_targets())
```

## 3. Optional Polars DataFrames (`df_type='polars'`)

Install the optional Polars extra (`polars>=1.26.0`, zero transitive dependencies):

```bash
uv add "airsql[polars]"
# or: pip install "airsql[polars]"
```

Native backend execution paths (avoiding hidden pandas conversions):

- **`postgres` (`PostgresBackend`):** `PostgresHook.get_df(..., df_type='polars')` for standalone queries; direct `psycopg` cursor → `polars.DataFrame` when `query_params`, `backend.session()`, `lock_timeout`, or `statement_timeout` are active.
- **`bigquery` (`BigQueryBackend`):** `RowIterator.to_arrow()` → `polars.from_arrow()` (sync, durable checkpoints, and `deferrable=True`).
- **`trino` (`TrinoBackend`):** `TrinoHook.get_df(..., df_type='polars')` with native cursor fallback.
- **`duckdb` (`DuckDBBackend`):** Bounded streaming `read_arrow()` → `polars.from_arrow()` (or cursor fallback when `pyarrow` is absent).

### Why `guard_polars_xcom_handoff` Blocks Default Polars XCom Pushes

Empirical verification on **Apache Airflow `3.3.1`–`3.4.1`** confirms that `airflow.sdk.serde` has no built-in Polars serializer: `polars.DataFrame.serialize()` yields raw Arrow IPC `bytes`, which fails JSON encoding in `BaseXCom` / `XComObjectStorageBackend` and is rejected by `allowed_deserialization_classes`.

When `df_type='polars'` and `do_xcom_push=True` inside an Airflow task context (`ti` or `task_instance` in `context`), `SQLDataFrameOperator` runs `guard_polars_xcom_handoff` (`src/airsql/_dataframe.py`). Instead of crashing later with an opaque `SetXCom` / `bytes` error, it probes the active XCom backend and raises an actionable `TypeError` listing the three supported patterns:

1. **In-process consumption (`do_xcom_push=False`):**

    ```python
    from airsql.operators import SQLDataFrameOperator

    op = SQLDataFrameOperator(
        task_id='read_active_users_polars',
        sql='SELECT id, email FROM users WHERE active = true',
        source_conn='postgres_conn',
        df_type='polars',
        do_xcom_push=False,
    )
    pl_df = op.execute(context)
    ```

2. **Parquet file references via `@sql.export` + `pl.scan_parquet` (recommended across tasks):** see [Section 4](#4-parquet-file-references-recommended-for-mediumlarge-data) below.
3. **Default `df_type='pandas'` or a custom Polars-capable XCom backend / serializer plugin:** `is_polars_xcom_serialization_supported` automatically allows subclasses of `BaseXCom` that override `serialize_value`.

## 4. Parquet File References (Recommended for Medium/Large Data)

Use [`@sql.export`](../usage/query/extract-and-load.md#file-based-pipelines-sqlexport-and-sqlload) to stream query results into single or sharded Parquet files. Only a compact JSON reference dict travels through XCom, enabling predicate and projection pushdown on read.

### SQL-to-SQL (`@sql.export` → `@sql.load`)

```python
from airflow.sdk import ObjectStoragePath, dag
from airsql import Table, sql


@dag(schedule='@daily')
def sql_parquet_handoff():
    orders_dst = Table(
        conn_id='bigquery_default',
        table_name='my-project.analytics.orders',
    )

    @sql.export(
        path=ObjectStoragePath('s3://analytics-staging/orders/{{ ds }}/orders.parquet'),
        source_conn='postgres_conn',
        storage_conn_id='aws_default',
        batch_size=50_000,
        max_rows_per_file=250_000,
    )
    def export_orders():
        return """
        SELECT order_id, status, total_amount, updated_at
        FROM public.orders
        WHERE updated_at >= '{{ ds }}'
          AND updated_at < '{{ tomorrow_ds }}'
        """

    @sql.load(output_table=orders_dst, if_exists='replace')
    def load_orders(export_ref: dict):
        return export_ref

    load_orders(export_orders())
```

### SQL-to-Polars (`@sql.export` → `pl.scan_parquet`)

```python
import polars as pl
from airflow.sdk import ObjectStoragePath, dag, task
from airsql import sql


@dag(schedule='@daily')
def polars_parquet_handoff():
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

For remote object storage (`s3://`, `gs://`, `abfs://`), provide credentials to Polars or resolve the `ObjectStoragePath` using Airflow's `storage_conn_id` before scanning.

## 5. Optional Common IO `XComObjectStorageBackend`

AirSQL **does not require** changing your cluster's XCom backend. If you already want Airflow to offload larger general XCom payloads automatically, configure Common IO's `XComObjectStorageBackend`:

```ini
# airflow.cfg
[core]
xcom_backend = airflow.providers.common.io.xcom.backend.XComObjectStorageBackend

[common.io]
xcom_objectstorage_path = file:///path/to/xcom
# or: s3://conn_id@bucket/prefix, gs://...
xcom_objectstorage_threshold = 0   # bytes; values >= threshold offload; -1 disables offloading
```

Equivalent environment variables:

```bash
export AIRFLOW__CORE__XCOM_BACKEND=airflow.providers.common.io.xcom.backend.XComObjectStorageBackend
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_PATH=file:///path/to/xcom
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_THRESHOLD=0
```

## Incompatibility Guardrails

| Combination | Behavior / Failure Mode | Remediation |
| --- | --- | --- |
| **Airflow `3.0.0–3.3.0` + `pandas >= 3.0.1`** | `airflow.sdk.serde.serialize(df)` raises `TypeError: cannot serialize object of type <class 'pandas.DataFrame'>` (`pandas.core.frame.DataFrame` mismatch). | Upgrade all Airflow components — especially workers — to **`>= 3.3.1`**. Adding `pandas.DataFrame` to `allowed_deserialization_classes` alone does **not** fix missing serde registration. |
| **Mixed-version clusters or rollback below `3.3.1`** | Schedulers/workers on `< 3.3.1` cannot deserialize pandas 3.x DataFrame XComs written by `>= 3.3.1` tasks. | Keep all Airflow components on `>= 3.3.1` together; never downgrade below `3.3.1` while pandas 3.x XComs are active. |
| **Missing `pyarrow`** | DataFrame Parquet serialization and Arrow/Parquet staging cannot run. | Install `airsql[dataframe]` (`pandas>=3.0.1`, `pyarrow>=23.0.1`). |
| **`pandas < 3.0.1`** | Below AirSQL's declared floor; breaks Arrow dtype normalization and verified serde guarantees. | Upgrade to `pandas>=3.0.1`. |
| **`df_type='polars'` + `do_xcom_push=True` on default `BaseXCom`** | `guard_polars_xcom_handoff` fails fast with `TypeError` because Airflow `3.3.1`–`3.4.1` lacks a built-in Polars serializer. | Set `do_xcom_push=False`, pass Parquet references via `@sql.export`, use `df_type='pandas'`, or configure a custom Polars-capable XCom backend. |

## Related Pages

- [Return DataFrame (`@sql.dataframe`)](../usage/query/dataframe.md) — full operator/decorator reference and Polars backend matrix
- [Extract and Load (`@sql.export` / `@sql.load`)](../usage/query/extract-and-load.md) — sharded Parquet export/load options
- [Compatibility Matrix](../compatibility.md) — verified Airflow, pandas, Polars, and PyArrow versions
- [Migrating from AirSQL 0.x to 1.0](../migrations/airsql-0x-to-1x.md) — Airflow `3.3.1` / `3.4.0` non-downgradeable boundaries
