---
icon: lucide/network
description: "Interoperability boundaries for dbt, SQLMesh, dlt, cross-engine joins, BigQuery EXTERNAL_QUERY federation, and when to prefer native Airflow operators instead of AirSQL."
---

# Interoperability Guide

AirSQL is designed to compose cleanly with external data tools through **static artifacts, tables, and Airflow 3 Assets** — without pulling heavy third-party runtimes into Airflow workers. This guide summarizes the compatibility limits for dbt, SQLMesh, `dlt`, and cross-engine joins, and clarifies when native Airflow operators are the better tool.

## dbt Compatibility Limits (`airsql.dbt`)

AirSQL consumes **CI-compiled dbt artifacts** (`target/manifest.json` and `target/compiled/**`) rather than running `dbt-core` on workers:

- **Supported artifacts & dialects:** `manifest.json` schema versions **`v10`, `v11`, and `v12`** across `postgres`, `bigquery`, `duckdb`, and `trino`.
- **Supported materializations:** Compiled **`table`** (`SQLReplaceOperator`) and **`view`** (`SQLToTableOperator` with `modes.ExecuteDDL()`) models only.
- **Zero worker runtime deps:** Neither `dbt-core` nor `astronomer-cosmos` is installed on Airflow workers, and AirSQL never runs `dbt compile` during DAG parsing.
- **Fail-closed rejections:** Incremental models, `ephemeral` / `materialized_view` / custom materializations, `pre-hook`/`post-hook`, project `operation` nodes, snapshots, seeds, Python models, side-effecting macros (`run_query`, `adapter.execute`, `is_incremental`, `this`, etc.), dbt test nodes (`test.*`), and any uncompiled Jinja markers (`{{`, `{%`, `{#`) are rejected fail-closed.
- **Integrity & freshness:** Artifacts pair with DagRun bundles (`airsql.bundles`) via SHA-256 verification and runtime re-checks inside `execute()`.

See [dbt Interoperability Architecture](../architecture/dbt-interop.md) and the [dbt Usage Guide](../usage/dbt.md).

## SQLMesh Contract Limits (`airsql.sqlmesh`)

AirSQL integrates with SQLMesh through a **versioned, dependency-free JSON contract** (`airsql_sqlmesh_contract_v1`) exported in an isolated CI/build environment:

- **Why SQLMesh stays out of Airflow workers:** `sqlmesh 0.237.0` pins `sqlglot~=30.8.0`, which conflicts directly with AirSQL's `[analysis]` extra (`sqlglot>=30.40.0`, verified at `30.41.0`). Exporting a static JSON artifact eliminates that dependency conflict entirely.
- **Supported model kinds:** `FULL` SQL models only (`language == 'sql'`, `ownership == 'airsql_owned'`), materialized by `SQLMeshModelOperator` (`SQLReplaceOperator`).
- **Ownership & forbidden mutations:** Upstream SQLMesh-managed relations (`sqlmesh_managed`) are strictly **`read_only`**. Targeting or mutating internal state tables (`sqlmesh._snapshots`, `sqlmesh._environments`, `sqlmesh._intervals`, `sqlmesh._versions`, `sqlmesh._auto_restatements`, `*.sqlmesh.*`) or versioned physical tables (`sqlmesh__*`) raises `SQLMeshOwnershipViolationError`.
- **Interval semantics:** Airflow uses half-open intervals `[data_interval_start, data_interval_end)`, while SQLMesh `@end_ds` is **inclusive**. Exported SQL replaces sentinel dates with canonical Jinja parameters including `end_ds_inclusive = (end_utc - 1 microsecond).strftime('%Y-%m-%d')`.
- **Unsupported features fail closed:** Incremental models, SCD Type 2 models, views, seeds, Python models, model audits, `pre_statements`/`post_statements`, and `python_env_keys` are rejected fail-closed.

See [SQLMesh Interoperability Contract](../architecture/sqlmesh-interop.md) and the [SQLMesh Usage Guide](../usage/sqlmesh.md).

## `dlt` `PipelineTasksGroup` → AirSQL via Tables & Assets

AirSQL is a **SQL transformation and movement layer**, not an API extraction or CDC framework. Pair `dlt` (extract & load) with AirSQL (check, merge, mart) using warehouse tables and canonical Airflow 3 `Asset` URIs.

Reference pattern: [`examples/dlt_to_airsql_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/dlt_to_airsql_dag.py).

### Why `dlt` Is Not a Dependency of AirSQL

`dlt` stays **out of `pyproject.toml`** so AirSQL's core and worker images stay minimal and avoid coupling AirSQL upgrades to `dlt` connector dependencies. Import `dlt` **lazily inside the builder or task function**, never at DAG module import time when optional environments parse the file.

### Pattern 1: Same-DAG Handoff (`TaskGroup` + Asset Outlet)

`build_dlt_pipeline_tasks_group` lazily imports `dlt` and `dlt.helpers.airflow_helper.PipelineTasksGroup`, calls `tasks.add_run(pipeline, _load_crm_orders_source, decompose='serialize', table_name=table_name, write_disposition='merge')`, and attaches the raw target table's canonical `Asset` (`airsql://database/pg_warehouse/raw_crm.orders`) to the terminal operator's `outlets`. When `importlib.util.find_spec('dlt')` is `None` (such as CI or schedulers without `dlt`), it falls back to an offline-parseable `TaskGroup` with a lazy `@task` wrapper so parsing succeeds with zero eager `dlt` imports:

```python
import importlib.util
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from airflow.sdk import DAG, TaskGroup, task

from airsql import Table, sql

RAW_CRM_ORDERS: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='raw_crm.orders',
    db_type='postgres',
)
ORDERS_SILVER: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='analytics.orders_silver',
    db_type='postgres',
)


def _load_crm_orders_source() -> list[dict[str, Any]]:
    """Return sample CRM order records for illustrating a dlt resource."""
    return [
        {
            'order_id': 'ord-1001',
            'customer_id': 'cust-42',
            'amount_cents': 4900,
            'updated_at': '2026-01-01T00:00:00+00:00',
        }
    ]


def _attach_terminal_asset_outlet(
    created_tasks: list[Any],
    target_table: Table,
) -> None:
    if not created_tasks:
        raise ValueError('PipelineTasksGroup.add_run returned no operators.')
    terminal = created_tasks[-1]
    asset = target_table.as_asset()
    existing_outlets = list(terminal.outlets or ())
    if asset.uri not in {getattr(outlet, 'uri', None) for outlet in existing_outlets}:
        terminal.outlets = [*existing_outlets, asset]


def _build_offline_dlt_fallback_group(
    dag: DAG,
    *,
    target_table: Table,
    pipeline_name: str,
) -> TaskGroup:
    with TaskGroup(group_id=pipeline_name, dag=dag) as fallback_group:

        @task(outlets=[target_table.as_asset()])
        def run_dlt_crm_orders() -> str:
            """Run the dlt pipeline lazily on the Airflow worker."""
            import dlt

            schema_name, table_name = target_table.split_postgres_name()
            pipeline = dlt.pipeline(
                pipeline_name=pipeline_name,
                destination='postgres',
                dataset_name=schema_name,
            )
            load_info = pipeline.run(
                _load_crm_orders_source(),
                table_name=table_name,
                write_disposition='merge',
            )
            return str(load_info)

        run_dlt_crm_orders()
    return fallback_group


def build_dlt_pipeline_tasks_group(
    dag: DAG,
    *,
    target_table: Table = RAW_CRM_ORDERS,
    pipeline_name: str = 'crm_orders_ingest',
    dlt_module: Any | None = None,
    pipeline_tasks_group_cls: type[Any] | None = None,
    allow_offline_fallback: bool = True,
) -> TaskGroup:
    """Build a dlt PipelineTasksGroup lazily and emit the target Asset."""
    has_injected = dlt_module is not None or pipeline_tasks_group_cls is not None
    has_dlt = has_injected or importlib.util.find_spec('dlt') is not None
    if not has_dlt:
        if not allow_offline_fallback:
            raise ModuleNotFoundError(
                "Optional package 'dlt' is not installed; install dlt on workers "
                'to build PipelineTasksGroup.'
            )
        return _build_offline_dlt_fallback_group(
            dag,
            target_table=target_table,
            pipeline_name=pipeline_name,
        )

    if dlt_module is None:
        import dlt

        dlt_mod: Any = dlt
    else:
        dlt_mod = dlt_module

    if pipeline_tasks_group_cls is None:
        from dlt.helpers.airflow_helper import PipelineTasksGroup

        group_cls: type[Any] = PipelineTasksGroup
    else:
        group_cls = pipeline_tasks_group_cls

    schema_name, table_name = target_table.split_postgres_name()
    pipeline = dlt_mod.pipeline(
        pipeline_name=pipeline_name,
        destination='postgres',
        dataset_name=schema_name,
    )
    with dag:
        tasks = group_cls(
            pipeline_name,
            use_data_folder=False,
            wipe_local_data=True,
        )
        created_tasks = tasks.add_run(
            pipeline,
            _load_crm_orders_source,
            decompose='serialize',
            table_name=table_name,
            write_disposition='merge',
        )
    _attach_terminal_asset_outlet(created_tasks, target_table)
    return tasks


with DAG(
    dag_id='dlt_to_airsql_same_dag_example',
    schedule='@daily',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'dlt', 'example'],
) as same_dag:
    dlt_group = build_dlt_pipeline_tasks_group(
        same_dag,
        target_table=RAW_CRM_ORDERS,
    )

    @sql.check.not_null(
        table=RAW_CRM_ORDERS,
        columns=['order_id', 'customer_id'],
        allow_empty=False,
    )
    def check_raw_orders_not_null() -> None:
        """Verify ingested order keys contain no NULL values."""

    @sql.merge(
        output_table=ORDERS_SILVER,
        source_table=RAW_CRM_ORDERS,
        conflict_columns=['order_id'],
    )
    def merge_orders_silver() -> str:
        """Merge validated raw CRM orders into the silver analytics table."""
        return """
        SELECT
            order_id,
            customer_id,
            amount_cents,
            updated_at
        FROM raw_crm.orders
        """

    @sql.check.freshness(
        table=ORDERS_SILVER,
        timestamp_column='updated_at',
        max_age=timedelta(hours=2),
    )
    def check_orders_silver_freshness() -> None:
        """Verify the silver orders table meets its freshness SLA."""

    (
        dlt_group
        >> check_raw_orders_not_null()
        >> merge_orders_silver()
        >> check_orders_silver_freshness()
    )
```

### Pattern 2: Cross-DAG Decoupled Handoff via Canonical Asset URI

Decouple ingestion teams from analytics mart teams by scheduling the downstream AirSQL DAG on `RAW_CRM_ORDERS.as_asset()` (canonical URI: `airsql://database/pg_warehouse/raw_crm.orders`):

```python
CUSTOMER_ORDERS_MART: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='analytics.customer_orders_mart',
    db_type='postgres',
)

with DAG(
    dag_id='dlt_to_airsql_asset_consumer_example',
    schedule=[RAW_CRM_ORDERS.as_asset()],
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'dlt', 'assets', 'example'],
) as asset_consumer_dag:

    @sql.replace(
        output_table=CUSTOMER_ORDERS_MART,
        source_table=RAW_CRM_ORDERS,
    )
    def build_customer_orders_mart() -> str:
        """Rebuild the customer orders mart when raw CRM orders update."""
        return """
        SELECT
            customer_id,
            COUNT(*) AS order_count,
            SUM(amount_cents) AS gross_revenue_cents,
            MAX(updated_at) AS last_order_at
        FROM raw_crm.orders
        GROUP BY customer_id
        """

    build_customer_orders_mart()
```

## Native Airflow Alternatives: When NOT to Use AirSQL

AirSQL intentionally avoids replacing every operator in the Airflow ecosystem. Use the native alternative when it fits better:

| Workload | Better Choice | Why |
| --- | --- | --- |
| Simple one-off SQL statement (no `Table` lineage, contracts, or write modes) | `SQLExecuteQueryOperator` | Lower abstraction overhead; already part of `apache-airflow-providers-common-sql`. |
| Provider-specific warehouse features or custom job templates | `BigQueryInsertJobOperator` / provider hooks directly | Direct access to specialized API options not modeled by AirSQL's portable surface. |
| Full dbt runtime (incrementals, hooks, macros, tests, snapshots) | **Astronomer Cosmos** or `KubernetesPodOperator` | `airsql.dbt` is intentionally fail-closed to compiled `table` and `view` models only. |
| Full SQLMesh runtime (snapshots, virtual environments, restatements) | **SQLMesh CLI/bot in CI** or `KubernetesPodOperator` | `airsql.sqlmesh` owns `FULL` SQL models only and forbids mutating SQLMesh state tables. |
| Heavy Python transformations or distributed compute | `@task` / `SparkSubmitOperator` / Apache Beam / Dataflow | AirSQL focuses on SQL execution and bounded Arrow/file transfers, not distributed Python compute. |
| API extraction & CDC replication (EL) | `dlt`, Airbyte, Debezium, Fivetran | Dedicated EL connectors handle pagination, retries, schema drift, and binlog capture; pair downstream with AirSQL via tables and Assets. |

## Cross-Engine Join Walkthrough (`cross_db_join_revenue_dag.py`)

[`examples/cross_db_join_revenue_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/cross_db_join_revenue_dag.py) demonstrates three offline-inspectable planning patterns (`airsql[analysis]` is loaded lazily only when a planning helper runs — zero database or network I/O at DAG import time):

- **Sources:**
  - `PG_CUSTOMERS` (`conn_id='pg_crm'`, `public.customers`, `db_type='postgres'`)
  - `ALLOYDB_CUSTOMERS` (`conn_id='alloydb_crm'`, `public.customers`, `db_type='postgres'`)
  - `BQ_ORDERS` (`conn_id='bq_analytics'`, `analytics.orders`, `project='example-analytics'`, `location='us-central1'`, `db_type='bigquery'`)
- **Destinations:**
  - `BQ_CUSTOMER_REVENUE_STAGED` (`analytics.customer_revenue`)
  - `BQ_CUSTOMER_REVENUE_FEDERATED` (`analytics.customer_revenue_federated`)
- **Shared query (`REVENUE_SQL`):** Joins `customers` and `orders` on `customer_id`, filters `c.country = 'BR'` and `o.status = 'paid'`, and aggregates `SUM(o.amount_usd)` and `COUNT(*)` by `(c.customer_id, c.segment)`.

### Pattern 1: Staged Cross-DB Join (`MovementMode.ALLOW`)

`STAGED_POLICY` permits bounded GCS staging inside the same region while enabling projection pruning and predicate pushdown from `SOURCE_SCHEMAS`:

```python
STAGED_ROUTE = StagingRoute(
    bucket='example-airsql-staging',
    scheme='gs',
    region='us-central1',
    formats=('parquet',),
    conn_id='bq_analytics',
)

STAGED_POLICY = PlannerPolicy(
    movement=MovementMode.ALLOW,
    allow_federation=False,
    allow_staging=True,
    allow_cross_region=False,
    require_same_region_staging=True,
    max_staged_rows=500_000,
    max_staged_bytes=256 * 1024 * 1024,
)
```

With `SOURCE_SCHEMAS` declaring 6 columns on `customers` and 6 columns on `orders`, the planner prunes unused columns (`email`, `phone`, `internal_notes`, `order_id`, `shipping_address`, `promo_code`) and pushes `c.country = 'BR'` and `o.status = 'paid'` down to their respective base scans before staging `pg_crm` via `gs://example-airsql-staging` as Parquet.

In the DAG, `staged_customer_revenue = SQLReplaceOperator(..., planner_policy=STAGED_POLICY, source_schemas=SOURCE_SCHEMAS, staging_routes=(STAGING_ROUTE,))` executes the planned route and cleans up staged objects.

### Pattern 2: Federated Cloud SQL Join (`MovementMode.FEDERATED_ONLY`)

`FEDERATED_POLICY` disables physical GCS staging and requires an approved, read-only `BIGQUERY_EXTERNAL_QUERY` mapping:

```python
CLOUD_SQL_FEDERATION = FederationMapping(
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
)

FEDERATED_POLICY = PlannerPolicy(
    movement=MovementMode.FEDERATED_ONLY,
    allow_federation=True,
    allow_staging=False,
    allow_cross_region=False,
)
```

The DAG wires this through `@sql.replace(BQ_CUSTOMER_REVENUE_FEDERATED, ..., planner_policy=FEDERATED_POLICY, federation_mappings=(CLOUD_SQL_FEDERATION,))` so BigQuery queries Cloud SQL PostgreSQL directly over `EXTERNAL_QUERY` without staging files in GCS.

### Pattern 3: Federated AlloyDB Helper (`EngineKind.ALLOYDB`)

`build_federated_alloydb_revenue_plan()` pairs `ConnectorCapabilities(conn_id='alloydb_crm', engine=EngineKind.ALLOYDB, region=region)` with `FederationSourceType.ALLOYDB_POSTGRES` and `FederationMechanism.BIGQUERY_EXTERNAL_QUERY` to produce the same zero-staging federated plan for AlloyDB PostgreSQL.

### Offline Inspection (`explain()` & CLI)

Inspect every plan offline before deploying a DAG:

```python
from examples.cross_db_join_revenue_dag import (
    build_federated_alloydb_revenue_plan,
    build_federated_cloudsql_revenue_plan,
    build_staged_revenue_plan,
    federated_customer_revenue_task,
    staged_customer_revenue,
)

staged_plan = build_staged_revenue_plan()
cloudsql_plan = build_federated_cloudsql_revenue_plan()
alloydb_plan = build_federated_alloydb_revenue_plan()

# Inspect directly from operator instances
print(staged_customer_revenue.explain())
print(federated_customer_revenue_task.operator.explain())
```

Or run the [offline CLI](../usage/cli.md) in CI with zero Python imports or Airflow DB access:

```bash
airsql explain path/to/revenue.sql \
  --definition path/to/definition.json \
  --schema path/to/schemas.json \
  --execution-engine bigquery \
  --movement allow \
  --format json
```

## Related Pages

- [dbt Interoperability Architecture](../architecture/dbt-interop.md) & [dbt Usage Guide](../usage/dbt.md)
- [SQLMesh Interoperability Contract](../architecture/sqlmesh-interop.md) & [SQLMesh Usage Guide](../usage/sqlmesh.md)
- [Offline CLI](../usage/cli.md) — `airsql validate`, `airsql explain`, and `airsql lineage`
- [Local Execution Engines](../architecture/local-engines.md) — DuckDB vs DataFusion comparison
- [XCom Serialization & Storage Guide](xcom-storage.md) — moving results safely between tasks
