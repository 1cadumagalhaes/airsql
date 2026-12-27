---
icon: lucide/database
description: "Every write AirSQL supports, from returning a DataFrame to a merge/upsert, with decorator and operator usage."
---

# Query Guide

AirSQL provides a comprehensive set of operators and decorators for SQL query operations. Each operation type supports both direct operator usage and decorator-based syntax.

## Overview

AirSQL offers two ways to work with SQL operations:

| Approach | Description | Best For |
|----------|-------------|----------|
| **Decorators** | Python-decorated functions that return an Airflow `XComArg` wrapping an AirSQL operator; SQL is evaluated lazily at task runtime | Clean, Pythonic syntax; most common use |
| **Operators** | Direct class instantiation; supports `sql_file` and `File` lazily at runtime | Maximum control; dynamic configuration |

Both approaches share the same immutable logical definition: operators expose `op.definition` and `op.inspect_static()`, and direct operators accept `sql_file=...` or `sql=File(...)` with file reads deferred to task runtime.

Upgrading from an earlier release? See the [Migration Notes](../../core-concepts.md#migration-notes) in Core Concepts.

## Operation Types

| Operation | Description | Output |
|-----------|-------------|--------|
| [`@sql.dataframe`](dataframe.md) | Execute SQL and return a pandas DataFrame | DataFrame |
| [`@sql.records`](records.md) | Execute SQL and return rows (`list[dict]` or `list[tuple]`) without pandas | Records |
| [`@sql.scalar`](scalar.md) | Execute SQL and return a single scalar value without pandas | Scalar |
| [`@sql.query`](query.md) | Execute SQL and write results to a table (supports optional keyword-only `mode=`) | Table reference |
| [`@sql.append`](append.md) | Execute SQL and append to existing table | Table reference |
| [`@sql.replace`](replace.md) | Execute SQL and replace entire table content (`method='replace' \| 'truncate'`) | Table reference |
| [`@sql.truncate`](truncate.md) | Truncate table and insert new data | Table reference |
| [`@sql.merge`](merge.md) | Execute SQL and merge/upsert into table | Table reference |
| [`modes.SCD2`](merge.md#slowly-changing-dimension-type-2-scd2) | Execute SQL and maintain declarative [SCD Type 2 history](merge.md#slowly-changing-dimension-type-2-scd2) via `@sql.query(..., mode=modes.SCD2(...))`, `SQLQueryOperator(..., mode=modes.SCD2(...))`, or `SQLToTableOperator(..., mode=modes.SCD2(...))` | Table reference |
| `@sql.delete_insert` | Delete matching rows (`delete_where`) and insert query results | Table reference |
| [`@sql.load_dataframe`](load-dataframe.md) | Load a pandas DataFrame into a table | None |
| [`@sql.merge_dataframe`](merge-dataframe.md) | Merge/upsert a DataFrame into a table | None |
| [`@sql.extract_and_load`](extract-and-load.md) | Extract via SQL and load into table | String summary |
| [`@sql.extract_and_merge`](extract-and-merge.md) | Extract via SQL and merge into table | String summary |
| [`@sql.check`](check.md) | Execute data quality checks | None |
| [`@sql.ddl`](ddl.md) | Execute DDL statements | None |

## Common Parameters

Most query operations share these common parameters:

| Parameter | Type | Description |
|-----------|------|-------------|
| `output_table` | `Table` | Destination table reference |
| `source_conn` | `str` | Connection ID for source database |
| `source_table` | `Table \| Sequence[Table]` | Source table(s) for Airflow Asset `inlets` and OpenLineage |
| `sql_file` | `str` | Path to SQL file (alternative to function return) |
| `query_params` | `Mapping[str, Any]` | Bind parameters passed to the backend query execution |
| `location` | `str` | BigQuery dataset/job location (`source_table.location` -> `location` -> connection `extra.location` -> `'us-central1'`) |
| `lock_timeout` | `int \| str` | PostgreSQL `lock_timeout` |
| `statement_timeout` | `int \| str` | PostgreSQL `statement_timeout` |
| `job_timeout_ms` | `int` | BigQuery job timeout in milliseconds |
| `priority` | `'INTERACTIVE' \| 'BATCH'` | BigQuery query job priority |
| `maximum_bytes_billed` | `int` | BigQuery maximum bytes billed cap |
| `dry_run` | `bool` | If True, simulate without writing data |
| `pre_truncate` | `bool` | If True, truncate before writing (where applicable) |
| `deferrable` | `bool` | Release the Airflow worker slot while BigQuery executes the remote job (default: `False`) |
| `durable` | `bool` | Enable Airflow 3.3+ task-state-store checkpointing and deterministic job ID reconciliation for sync and deferred BigQuery jobs (default: `True`) |
| `poll_interval` | `float` | Trigger polling interval in seconds when `deferrable=True` (default: `4.0`) |
| `cancel_on_kill` | `bool` | Cancel the remote BigQuery job when the task is killed or times out (default: `True`) |

On `@sql.*` decorators, `deferrable`, `durable`, `poll_interval`, and `cancel_on_kill` are keyword-only. `job_timeout_ms` is also accepted on `DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator`, and `BigQueryLoadRecordsOperator`.

## Quick Examples

### Using Decorators

```python
from airsql import sql, Table


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)
def create_report():
    return 'SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1'


@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='cache.user_cache'),
    source_conn='postgres_conn',
)
def refresh_cache():
    return "SELECT * FROM users WHERE last_login > CURRENT_DATE - INTERVAL '30 days'"
```

### Using Operators Directly

```python
from airsql.operators import SQLQueryOperator, SQLDataFrameOperator, SQLReplaceOperator
from airsql import Table

df_task = SQLDataFrameOperator(
    task_id='get_active_users',
    sql='SELECT * FROM users WHERE active = true',
    source_conn='postgres_conn',
)

query_task = SQLQueryOperator(
    task_id='create_report',
    sql='SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)

replace_task = SQLReplaceOperator(
    task_id='refresh_cache',
    sql="SELECT * FROM users WHERE last_login > CURRENT_DATE - INTERVAL '30 days'",
    output_table=Table(conn_id='postgres_conn', table_name='cache.user_cache'),
    source_conn='postgres_conn',
)
```

## BigQuery Deferrable Execution and Durable Recovery

When `deferrable=True`, AirSQL releases the Airflow worker slot while BigQuery runs the remote job by reusing `BigQueryInsertJobTrigger` and carrying `job_id`, `project_id`, `location`, and the remaining deadline (`execution_timeout` / `job_timeout_ms`) across resume on a fresh worker.

```python
from airsql import Table, sql


@sql.query(
    output_table=Table(conn_id='bigquery_conn', table_name='analytics.daily_orders'),
    source_conn='bigquery_conn',
    deferrable=True,
    durable=True,
    poll_interval=4.0,
    cancel_on_kill=True,
    job_timeout_ms=600_000,
)
def build_daily_orders():
    return (
        'SELECT DATE(created_at) AS dt, COUNT(*) AS orders FROM raw.orders GROUP BY 1'
    )
```

### Support Matrix and Behavior

- **Supported paths** (same-connection BigQuery only): `query`, `append`, `replace`, `truncate`, `merge`, `delete_insert`, `ddl`, `dataframe`, `records`, `scalar`, `check`, `load_dataframe`, `merge_dataframe` (including 2-phase `stage_load` -> `stage_dml`), [`BigQueryCopyTableOperator`](../transfers/bigquery-copy-load.md#bigquerycopytableoperator), and [`BigQueryLoadRecordsOperator`](../transfers/bigquery-copy-load.md#bigqueryloadrecordsoperator) (both `records` and `source_uris`).
- **Always synchronous**: `deferrable=False`, `dry_run=True`, and empty `records=[]` loads stay synchronous and never defer.
- **Unsupported targets**: setting `deferrable=True` on non-BigQuery or cross-database operations raises `ValueError`.
- **Outlets and cleanup**: exactly one Airflow Asset outlet is emitted on final task success (zero on defer, error, cancel, or timeout). Temporary and 2-phase staging tables are preserved across `TaskDeferred` and dropped in `execute_complete()`.
- **Provider compatibility**: `cancel_on_kill` is forwarded to `BigQueryInsertJobTrigger` only when the installed `apache-airflow-providers-google` trigger accepts it.

### Durable Job Recovery

Durable recovery (`durable=True` by default) applies to both synchronous and deferred BigQuery jobs and is gated on Airflow 3.3+ `task_state_store` support (`retention=NEVER_EXPIRE` when available). On Airflow `< 3.3`, when no task state store is present, or when `durable=False`, checkpointing is gracefully disabled.

- **Deterministic job identity**: job IDs exclude `try_number` and hash `dag_id`, `run_id`, `task_id`, `map_index`, `operation`, `phase_key`, `fingerprint`, and `generation` (`<prefix>_<operation>_<digest>_g<generation>`). This closes the submit-before-checkpoint gap, reattaches to active jobs, recovers completed jobs without double append, retries failed jobs by incrementing generation (`g0` -> `g1`), and isolates mapped tasks.
- **Credential-free checkpoints**: only JSON primitives are persisted; secret keys/patterns and raw `records` payloads are rejected or excluded.

#### Comparison with Upstream Options

| Approach | Gaps Evaluated |
|----------|----------------|
| `ResumableJobMixin` (Airflow 3.4.1) | Checkpoints only *after* `submit_job()` returns (submit-before-checkpoint double-append gap); omits `get_job_result()` on reconnect; synchronous-only (no persisted phase/deadline for deferred or multi-phase work); requires `ABC`/`_apply_defaults`, incompatible with backend classes and AirSQL's Airflow 3.3.1 minimum floor. |
| `BigQueryInsertJobOperator(durable=...)` (`apache-airflow-providers-google` 23.1.0) | Defaults to `force_rerun=True` (random job ID suffix) and raises on `Conflict` for `DONE` jobs instead of recovering the completed job. |
| AirSQL recovery runtime (`src/airsql/_recovery.py`) | Writes deterministic job identity and phase/deadline checkpoints for both sync and deferred jobs, recovers `DONE` jobs safely, increments generation after failed jobs, and keeps checkpoint state primitive-only. |

## Backend Capabilities and Execution Policies

`airsql.planner` provides explicit, import-safe capability modeling and deterministic route selection before any task executes.

### Engine vs Connector Capabilities

Capabilities are split across three immutable types:

- `EngineCapabilities`: static profile for an engine family (`postgres`, `bigquery`, `alloydb`, `unknown`), covering write modes, transfer routes, and features.
- `ConnectorCapabilities`: per-connection metadata and declared overrides (`write_mode_overrides`, `route_overrides`, `feature_overrides`, `staging_routes`, `federation_mappings`, `read_only`, `region`, `instance_key`, `provider_available`).
- `EffectiveCapabilities`: combines an engine profile with a connector profile and resolves each mode, route, or feature with provenance (`CapabilityResolution`).

`RelationKind` classifies the target relation: `EXTERNAL_TABLE` and `FOREIGN_TABLE` are always read-only, while `BIGLAKE_TABLE` is writable unless `read_only=True` is set on the connector.

### Tri-State Semantics

All capability values use `CapabilityState`: `supported`, `unsupported`, and `unknown`.

- `unknown` is distinct from `unsupported` (it indicates an undetermined capability rather than a hard prohibition).
- An engine-level hard `unsupported` cannot be overridden by connector overrides.

### Zero Remote Queries at DAG Import

`describe_connection()` and `describe_table_capabilities()` default to `resolve_remote=False`, avoiding network calls and Airflow metadata lookups during DAG parsing. `describe_table_capabilities()` reads only `table.db_type`, `table.location`, `table.temporary`, and `table.conn_id` without calling `Table.resolve_dialect()`.

Opt in to remote connection inspection only when needed via `resolve_remote=True` or `resolve_remote_facts()` using `AirflowConnectionFactResolver`:

- Reads non-secret connection facts (`conn_type`, normalized `region`, and an opaque hashed `instance_key` derived from engine, host, port, schema, and project).
- When `strict=False` (default), failures return `remote_facts_resolved=False` with `remote_fact_source='airflow_connection_error'`. When `strict=True`, failures raise a `RuntimeError` with redacted details.

### Deterministic Route Precedence and Movement Policies

`evaluate_execution_plan()` evaluates routes in `DEFAULT_ROUTE_ORDER`:

1. `same_engine_sql`
2. `federated_query`
3. `direct_arrow_stream`
4. `staged_object_storage`
5. `bounded_local_fallback`

- Endpoints already colocated with the execution target reject `federated_query` and physical movement routes with `NO_MOVEMENT_REQUIRED`.
- Different engine kinds fail colocation with `ENGINE_MISMATCH`; matching engine kinds on separate connections (without a shared `instance_key`) fail with `ISOLATED_CONNECTIONS`.
- `MovementMode` controls allowed data movement:
  - `deny`: blocks both physical movement routes and `federated_query`.
  - `federated_only`: permits approved `federated_query` and blocks physical movement.
  - `allow` (default): permits physical movement routes.

### Policy Controls and Redaction

- **Region policy**: `allow_cross_region=False` rejects known mismatched regions (`REGION_MISMATCH`); `require_known_region=False` leaves unknown regions allowed unless enabled (`UNKNOWN_REGION`); `require_same_region_staging=True` enforces matching staging regions when cross-region movement is disallowed.
- **Provider verification**: `require_verified_provider=False` rejects `unsupported` providers (`PROVIDER_UNAVAILABLE`) while allowing `unknown` ones until enabled (`UNKNOWN_PROVIDER`). For `federated_query`, local Python provider checks are skipped for remote sources.
- **Staging routes**: when request-level `staging_routes` are supplied, each `(scheme, bucket)` pair must be allowed by every participating endpoint that declares connector-level `staging_routes` (request routes cannot bypass connector allowlists). Without request-level routes, only the intersection of connector-level routes is used.
- **Federation mappings**: `FederationMapping` entries must be `approved=True` and compatible with the source/target engine pair (`bigquery_external_query`, `biglake_connection`, `postgres_fdw`, `bigquery_fdw`). `read_only=True` (default) marks read-only external federation connections (for example BigQuery `EXTERNAL_QUERY` or Postgres foreign tables).
- **Bounded local fallback**: `BoundedLocalPolicy` defaults to `enabled=False` and requires `max_rows` or `max_bytes` (otherwise `LOCAL_EXECUTION_UNBOUNDED`). Set `require_known_estimate=True` to require matching request estimates.
- **Secret-safe explanations**: `decision.explain()` and `ExecutionPolicyError` sanitize output with `redact_secrets()` (PEM blocks, auth headers, bearer tokens, secret key-value pairs, and credentials). URI credential redaction intentionally stops before `?` and `#`, leaving query strings and fragments intact.

### Automatic Cross-Connection Strategy Routing

`SQLToTableOperator` and the `@sql.*` table-write decorators (`query`, `append`, `replace`, `truncate`, `merge`, `delete_insert`, `extract_and_load`, `extract_and_merge`) plan cross-connection writes through the capability planner before execution:

- `op.plan_execution()` calls `plan_transfer_execution()` and returns a `TransferRoutingDecision` without side effects.
- During task execution, the selected decision is stored on `op.last_routing_decision` and logged as a secret-redacted strategy line.
- `select_transfer_strategy()` returns an eligible decision or raises `TransferRoutingError` (an `ExecutionPolicyError`).

When `planner_policy` is not provided, operators use `default_operator_routing_policy()`: `MovementMode.ALLOW`, direct streaming and staging enabled, and bounded local fallback enabled up to `DEFAULT_BOUNDED_LOCAL_MAX_ROWS = 10_000_000` rows (`BoundedLocalPolicy(require_known_estimate=False)`). Strategies are evaluated deterministically in `ExecutionStrategyKind` precedence order:

| Precedence | `ExecutionStrategyKind` | Planner route | Selected when |
| ---: | --- | --- | --- |
| 1 | `same_connection_sql` | `same_engine_sql` | Source and destination use the same `conn_id` and the engine supports the write mode. |
| 2 | `bq_to_pg_direct_arrow` | `direct_arrow_stream` | BigQuery source to PostgreSQL/AlloyDB destination, `DirectArrowReadiness` is eligible, and the write mode/feature constraints are met. |
| 3 | `bq_to_pg_gcs_staging` | `staged_object_storage` | BigQuery source to PostgreSQL/AlloyDB destination with a supported write mode, a `gs` staging route supporting `parquet` (and matching `conn_id` when declared), and direct Arrow ineligible or out of the recommended size bound. |
| 4 | `pg_to_bq_gcs_staging` | `staged_object_storage` | PostgreSQL/AlloyDB source to BigQuery destination with a supported write mode and a `gs` staging route supporting `csv` (and matching `conn_id` when declared). |
| 5 | `object_storage_staged` | `staged_object_storage` | Distinct connections with a supported write mode, `pyarrow` available, and a configured staging route supporting `parquet` (any scheme). |
| 6 | `bounded_generic` | `bounded_local_fallback` | Distinct connections, `pyarrow` available, non-DDL write mode, not `deferrable`, and within the bounded local policy limits. |

Direct Arrow readiness is described by `RouteCostProfile` and `DirectArrowReadiness` via `describe_direct_arrow_readiness()`, including required modules (`google.cloud.bigquery_storage`, `pyarrow`, `psycopg`, optional `adbc_driver_postgresql`), permissions, and the recommended 2 GiB size bound.

#### Staging Paths and Routes

- `staging_path` is a Jinja-templated template field. It is rendered at task runtime before planning; planning with an unrendered Jinja template raises `ValueError`. Planning parses the rendered location into a derived `StagingRoute(bucket, scheme, formats=('parquet',), conn_id=...)` when an equivalent route is not already present; the path prefix is applied only when the selected staging route matches that derived `(scheme, bucket)`.
- `staging_routes` accepts a sequence of `StagingRoute` entries. BigQuery-to-PostgreSQL GCS staging requires the `parquet` format and a `gs` scheme; PostgreSQL-to-BigQuery GCS staging requires `csv` and `gs`; generic `object_storage_staged` requires `parquet` and can use any configured scheme (`gs`, `s3`, `abfs`, `file`, and so on). A route's `conn_id`, when set, must match the BigQuery connection involved in the GCS staging route.
- `source_capabilities` and `target_capabilities` accept `ConnectorCapabilities` overrides. The override `conn_id` must match the endpoint connection; an override engine that disagrees with the resolved connection dialect raises `ValueError`, while `alloydb` is permitted on a `postgres` dialect connection. Staging routes cannot bypass connector-level staging allowlists.

#### Routing Guarantees

- **No silent write-mode downgrade**: If the requested write mode is unsupported by a strategy it is rejected; for example `reader_safe` toward BigQuery selects no strategy and fails closed rather than falling back to a destructive replace.
- **No unconfigured storage**: Staging strategies require a configured `staging_routes` entry or an explicit `staging_path`; AirSQL never invents a bucket or route. Bounded generic execution requires distinct source and destination connections.
- **`dry_run=True` moves zero data**: `decision.dry_run` is `True` and `decision.will_move_data` is `False`, while route eligibility is still evaluated fail-closed against the capabilities and configured routes.
- **Secret-safe artifacts**: `decision.explain()`, `decision.format_log_message()`, `decision.to_dict()`, strategy candidate reasons, and routing errors redact credentials via `redact_secrets()`.

### Example

```python
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    ExecutionRequest,
    FederationMapping,
    FederationMechanism,
    MovementMode,
    PlannerPolicy,
    describe_connection,
    evaluate_execution_plan,
)

pg = describe_connection(
    ConnectorCapabilities(
        conn_id='postgres_prod',
        engine=EngineKind.POSTGRES,
        region='us-central1',
    ),
    check_provider=False,
)
bq = describe_connection(
    ConnectorCapabilities(
        conn_id='bigquery_wh',
        engine=EngineKind.BIGQUERY,
        region='us-central1',
    ),
    check_provider=False,
)

decision = evaluate_execution_plan(
    ExecutionRequest(
        sources=(pg,),
        destination=bq,
        write_mode='append',
        federation_mappings=(
            FederationMapping(
                source_conn_id='postgres_prod',
                target_conn_id='bigquery_wh',
                federation_conn_id='bq_pg_ext',
                mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
                region='us-central1',
            ),
        ),
    ),
    policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
)
print(decision.explain())
```

See the [Operators API Reference](../../reference/operators.md#planner-capabilities-and-policies) for class and function signatures.

## Cross-Database Joins and BigQuery Federation

Pass named `sources={...}` to `SQLReplaceOperator` (or other `SQLToTableOperator` subclasses) and `@sql.*` decorators such as `@sql.replace` to join tables across PostgreSQL/AlloyDB and BigQuery without writing manual staging scripts.

### Minimal Staging (`#62`)

With `MovementMode.ALLOW`, `allow_federation=False`, and an explicit `StagingRoute`, AirSQL stages only the remote sources needed for the join using attempt-scoped `_airsql_xjoin_*` tables, pushes safe predicates and column pruning (`#84`) into the remote extract, enforces `max_staged_rows` / `max_staged_bytes`, and cleans up staging artifacts in `finally` and `on_kill()`:

```python
from airsql import Table
from airsql.operators import SQLReplaceOperator
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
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
bq_revenue = Table(
    conn_id='bq_analytics',
    table_name='analytics.customer_revenue',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

staged_revenue = SQLReplaceOperator(
    task_id='staged_customer_revenue',
    sql="""
        SELECT c.customer_id, c.segment, SUM(o.amount_usd) AS total_revenue_usd
        FROM customers AS c
        INNER JOIN orders AS o ON c.customer_id = o.customer_id
        WHERE c.country = 'BR' AND o.status = 'paid'
        GROUP BY c.customer_id, c.segment
    """,
    output_table=bq_revenue,
    sources={'customers': pg_customers, 'orders': bq_orders},
    execution_engine=ConnectorCapabilities(
        conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
    ),
    authored_dialect='postgres',
    execution_dialect='bigquery',
    planner_policy=PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_federation=False,
        allow_staging=True,
        max_staged_rows=500_000,
        max_staged_bytes=256 * 1024 * 1024,
    ),
    source_schemas={
        'customers': {'customer_id': 'bigint', 'segment': 'text', 'country': 'text'},
        'orders': {'customer_id': 'INT64', 'status': 'STRING', 'amount_usd': 'NUMERIC'},
    },
    endpoint_capabilities={
        'pg_crm': ConnectorCapabilities(
            conn_id='pg_crm', engine=EngineKind.POSTGRES, region='us-central1'
        ),
        'bq_analytics': ConnectorCapabilities(
            conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
        ),
    },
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
```

### BigQuery `EXTERNAL_QUERY` Federation (`#63`)

For Cloud SQL PostgreSQL (`FederationSourceType.CLOUD_SQL_POSTGRES`) or AlloyDB PostgreSQL (`FederationSourceType.ALLOYDB_POSTGRES`), supply an approved `FederationMapping` with the full BigQuery connection resource name (`projects/<project>/locations/<location>/connections/<id>`) and `MovementMode.FEDERATED_ONLY`. AirSQL never invents federation connections, never provisions IAM (`roles/bigquery.connectionUser`), and never silently falls back to staging when federation is rejected:

```python
from airsql import Table, sql
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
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
bq_revenue_fed = Table(
    conn_id='bq_analytics',
    table_name='analytics.customer_revenue_federated',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)


@sql.replace(
    bq_revenue_fed,
    sources={'customers': pg_customers, 'orders': bq_orders},
    execution_engine=ConnectorCapabilities(
        conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
    ),
    authored_dialect='bigquery',
    execution_dialect='bigquery',
    planner_policy=PlannerPolicy(
        movement=MovementMode.FEDERATED_ONLY,
        allow_federation=True,
        allow_staging=False,
    ),
    source_schemas={
        'customers': {'customer_id': 'bigint', 'segment': 'text', 'country': 'text'},
        'orders': {'customer_id': 'INT64', 'status': 'STRING', 'amount_usd': 'NUMERIC'},
    },
    endpoint_capabilities={
        'pg_crm': ConnectorCapabilities(
            conn_id='pg_crm', engine=EngineKind.POSTGRES, region='us-central1'
        ),
        'bq_analytics': ConnectorCapabilities(
            conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
        ),
    },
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
    return """
        SELECT c.customer_id, c.segment, SUM(o.amount_usd) AS total_revenue_usd
        FROM customers AS c
        INNER JOIN orders AS o ON c.customer_id = o.customer_id
        WHERE c.country = 'BR' AND o.status = 'paid'
        GROUP BY c.customer_id, c.segment
    """
```

For AlloyDB, pair `EngineKind.ALLOYDB` with `FederationSourceType.ALLOYDB_POSTGRES`. See `examples/cross_db_join_revenue_dag.py` for the full runnable DAG (staged Cloud SQL, federated Cloud SQL, and AlloyDB factory helper) and the [Planner API Reference](../../reference/planner.md) for all symbols and guardrails.

### BigQuery External Tables and BigLake Sources (`#92`)

Query Hive-partitioned GCS data in BigQuery without running a load job by
declaring a temporary external table (`ExternalTableKind.TEMP_EXTERNAL`) and
passing it via `external_tables` to `plan_cross_engine_sql()` or
`execute_cross_engine_materialization()`:

```python
from airsql import Table
from airsql.modes import Replace
from airsql.planner import (
    ConnectorCapabilities,
    CrossEnginePlanRequest,
    EngineKind,
    ExternalTableFormat,
    ExternalTableKind,
    ExternalTableSpec,
    HivePartitioningConfig,
    HivePartitionMode,
    execute_cross_engine_materialization,
    plan_cross_engine_sql,
)

raw_events = Table(
    conn_id='bq_analytics',
    table_name='analytics.raw_events',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
daily_events = Table(
    conn_id='bq_analytics',
    table_name='analytics.daily_events',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

events_ext = ExternalTableSpec(
    name='analytics.raw_events',
    kind=ExternalTableKind.TEMP_EXTERNAL,
    uris=('gs://example-lake/events/*',),
    source_format=ExternalTableFormat.PARQUET,
    location='us-central1',
    gcs_bucket_region='us-central1',
    hive_partitioning=HivePartitioningConfig(
        source_uri_prefix='gs://example-lake/events',
        mode=HivePartitionMode.CUSTOM,
        partition_keys=('event_date',),
        partition_key_types={'event_date': 'DATE'},
        require_partition_filter=True,
    ),
)

sql_text = """
    SELECT event_date, COUNT(*) AS event_count
    FROM events
    WHERE event_date = DATE '2026-12-01'
    GROUP BY event_date
"""

plan = plan_cross_engine_sql(
    CrossEnginePlanRequest(
        sql=sql_text,
        sources={'events': raw_events},
        destination=daily_events,
        execution_engine=ConnectorCapabilities(
            conn_id='bq_analytics',
            engine=EngineKind.BIGQUERY,
            region='us-central1',
        ),
        authored_dialect='bigquery',
        execution_dialect='bigquery',
        external_tables={'events': events_ext},
    )
)
print(plan.explain())

# Registers each temp external table before CREATE so partial failures still DROP.
result = execute_cross_engine_materialization(
    sql=sql_text,
    sources={'events': raw_events},
    destination=daily_events,
    execution_engine=ConnectorCapabilities(
        conn_id='bq_analytics',
        engine=EngineKind.BIGQUERY,
        region='us-central1',
    ),
    mode=Replace(),
    authored_dialect='bigquery',
    execution_dialect='bigquery',
    external_tables={'events': events_ext},
    dry_run=True,
)
```

For BigLake Iceberg tables, external Iceberg (`BIGLAKE_ICEBERG_EXTERNAL`) is
read-only and rejected upfront as a write target even when `write_mode=None`,
while managed Iceberg (`BIGLAKE_MANAGED_ICEBERG`) is writable and emits
`CREATE TABLE ... WITH CONNECTION ... OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG'...)`:

```python
from airsql.modes import Append
from airsql.planner import (
    ExternalTableFormat,
    ExternalTableKind,
    ExternalTableSpec,
    build_create_external_table_sql,
    validate_bigquery_external_target,
)

conn_id = 'projects/example-analytics/locations/us-central1/connections/biglake-lake'

iceberg_ro = ExternalTableSpec(
    name='analytics.orders_iceberg_ro',
    kind=ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
    uris=('gs://example-lake/orders_ro/metadata/v1.metadata.json',),
    source_format=ExternalTableFormat.ICEBERG,
    connection_id=conn_id,
    location='us-central1',
)
ro_check = validate_bigquery_external_target(iceberg_ro, write_mode=None)
assert not ro_check.is_allowed  # READ_ONLY_WRITE_TARGET

iceberg_rw = ExternalTableSpec(
    name='analytics.orders_iceberg_rw',
    kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
    uris=('gs://example-lake/orders_rw',),
    source_format=ExternalTableFormat.ICEBERG,
    connection_id=conn_id,
    location='us-central1',
    schema={'order_id': 'INT64', 'amount_usd': 'NUMERIC'},
)
rw_check = validate_bigquery_external_target(iceberg_rw, write_mode=Append())
assert rw_check.is_allowed
ddl = build_create_external_table_sql(iceberg_rw)
```

### AlloyDB Foreign Tables and BigQuery Sync (`#93`)

Plan real-time `bigquery_fdw` reads from AlloyDB over a BigQuery managed or
BigLake/Iceberg table without provisioning extensions or IAM roles, then
rewrite logical bindings to the foreign table reference:

```python
from airsql import Table
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    ForeignTableMetadata,
    MovementMode,
    PlannerPolicy,
    RelationKind,
    describe_connection,
    plan_alloydb_fdw_source,
    rewrite_sql_with_fdw_tables,
)

bq_orders = Table(
    conn_id='bq_analytics',
    table_name='analytics.orders_iceberg',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

bq_caps = describe_connection(
    ConnectorCapabilities(
        conn_id='bq_analytics',
        engine=EngineKind.BIGQUERY,
        relation_kind=RelationKind.BIGLAKE_MANAGED_ICEBERG,
        region='us-central1',
    ),
    check_provider=False,
)
alloydb_caps = describe_connection(
    ConnectorCapabilities(
        conn_id='alloydb_app',
        engine=EngineKind.ALLOYDB,
        region='us-central1',
    ),
    check_provider=False,
)

fdw_plan = plan_alloydb_fdw_source(
    binding_name='orders',
    source_table=bq_orders,
    source_caps=bq_caps,
    target_caps=alloydb_caps,
    mapping=FederationMapping(
        source_conn_id='bq_analytics',
        target_conn_id='alloydb_app',
        federation_conn_id='bq_lakehouse_server',
        mechanism=FederationMechanism.BIGQUERY_FDW,
        region='us-central1',
        approved=True,
        read_only=True,
        source_type=FederationSourceType.BIGLAKE_ICEBERG,
    ),
    foreign_table=ForeignTableMetadata(
        foreign_table_name='public.bq_orders_fdw',
        server_name='bq_lakehouse_server',
        extension='bigquery_fdw',
        remote_table='example-analytics.analytics.orders_iceberg',
        remote_relation_kind=RelationKind.BIGLAKE_MANAGED_ICEBERG,
        schema='public',
        location='us-central1',
    ),
    policy=PlannerPolicy(
        movement=MovementMode.FEDERATED_ONLY,
        allow_federation=True,
        allow_staging=False,
    ),
    source_schema={'order_id': 'INT64', 'status': 'STRING', 'amount_usd': 'NUMERIC'},
).require_allowed()

rewritten_sql = rewrite_sql_with_fdw_tables(
    "SELECT order_id, amount_usd FROM orders WHERE status = 'paid'",
    {'orders': fdw_plan},
    sources={'orders': bq_orders},
)
```

`alloydb_sync` is opt-in (`PlannerPolicy(allow_alloydb_sync=True)`) and fails
closed whenever reader-safe replacement (`#77`) is required because it drops
and recreates the target table upfront during import:

```python
from airsql.modes import Replace
from airsql.planner import (
    AlloyDBSyncRejectionCode,
    ConnectorCapabilities,
    EngineKind,
    PlannerPolicy,
    describe_connection,
    evaluate_alloydb_sync_strategy,
)

evaluation = evaluate_alloydb_sync_strategy(
    source_caps=describe_connection(
        ConnectorCapabilities(
            conn_id='bq_analytics',
            engine=EngineKind.BIGQUERY,
            region='us-central1',
        ),
        check_provider=False,
    ),
    target_caps=describe_connection(
        ConnectorCapabilities(
            conn_id='alloydb_app',
            engine=EngineKind.ALLOYDB,
            region='us-central1',
        ),
        check_provider=False,
    ),
    write_mode=Replace(reader_safe=True),
    policy=PlannerPolicy(allow_alloydb_sync=True),
)
assert not evaluation.eligible
assert evaluation.rejections[0].code is (
    AlloyDBSyncRejectionCode.READER_SAFE_REPLACE_UNSUPPORTED
)
print(evaluation.recommended_alternative)
```

### Optional Trino Catalog Federation and Bounded Local DuckDB (#64)

Install `airsql[trino]` (`apache-airflow-providers-trino>=6.4.0`) for
catalog-qualified Trino federation and `airsql[duckdb]` (`duckdb>=1.4.4`) for
hardened, local-only DuckDB reads. Both keep `hooks`, `trino`, and `duckdb`
lazy at import time and preserve the canonical
`airsql://database/<conn_id>/<fq_table>` Asset URI on
`Table(db_type='trino' | 'duckdb')`.

#### Trino Catalog Join

Omit `execution_dialect` when calling `plan_cross_engine_sql()` for Trino —
`cross_engine.py` maps `EngineKind.TRINO` (and `EngineKind.DUCKDB`) to the
`'postgres'` ANSI double-quoted dialect for analysis:

```python
from airsql import Table
from airsql.planner import (
    ConnectorCapabilities,
    CrossEnginePlanRequest,
    EngineKind,
    MovementMode,
    PlannerPolicy,
    TrinoCatalogMapping,
    plan_cross_engine_sql,
)

pg_customers = Table(
    conn_id='pg_crm', table_name='public.customers', db_type='postgres'
)
trino_orders = Table(
    conn_id='trino_prod', table_name='lake.analytics.orders', db_type='trino'
)

plan = plan_cross_engine_sql(
    CrossEnginePlanRequest(
        sql="""
            SELECT c.customer_id, o.order_id
            FROM customers AS c
            INNER JOIN orders AS o ON c.customer_id = o.customer_id
        """,
        sources={'customers': pg_customers, 'orders': trino_orders},
        execution_engine=ConnectorCapabilities(
            conn_id='trino_prod', engine=EngineKind.TRINO
        ),
        planner_policy=PlannerPolicy(
            movement=MovementMode.FEDERATED_ONLY,
            allow_federation=True,
            allow_staging=False,
        ),
        endpoint_capabilities={
            'pg_crm': ConnectorCapabilities(
                conn_id='pg_crm', engine=EngineKind.POSTGRES
            ),
            'trino_prod': ConnectorCapabilities(
                conn_id='trino_prod', engine=EngineKind.TRINO
            ),
        },
        trino_catalogs={
            'customers': TrinoCatalogMapping(
                source_conn_id='pg_crm',
                trino_conn_id='trino_prod',
                catalog='pg_crm',
                schema='public',
                table='customers',
            ),
        },
    )
).require_allowed()
print(plan.explain())
```

#### Bounded Local DuckDB over Approved Parquet Files

```python
from pathlib import Path

from airsql.planner import (
    BoundedLocalPolicy,
    DuckDBExecutionPolicy,
    LocalFileSource,
    PlannerPolicy,
    execute_local_duckdb_query,
)

approved_dir = Path('/data/approved_exports')
result = execute_local_duckdb_query(
    sql='SELECT customer_id, SUM(amount_usd) AS revenue FROM orders GROUP BY 1',
    file_sources={
        'orders': LocalFileSource(
            name='orders',
            paths=(str(approved_dir / 'orders.parquet'),),
            file_format='parquet',
        ),
    },
    duckdb_policy=DuckDBExecutionPolicy(
        allowed_directories=(approved_dir,),
        memory_limit_mb=256,
        max_spill_mb=512,
        threads=2,
        max_rows=100_000,
        max_bytes=64 * 1024 * 1024,
    ),
    planner_policy=PlannerPolicy(
        bounded_local=BoundedLocalPolicy(
            enabled=True,
            max_rows=100_000,
            max_bytes=64 * 1024 * 1024,
        ),
    ),
)
print(result.row_count, result.peak_spill_bytes, result.residual_spill_files)
```

> **Hardened local DuckDB contract (`#87`)**
>
> - Reserve **`+160–270 MiB`** of OS memory headroom above `memory_limit_mb`;
>   runtime execution fails closed if available OS memory falls below
>   `memory_limit_mb + 160 MiB`.
> - Every session disables extensions and enforces the 3-step DuckDB `2.0.1`
>   lockdown order: `SET allowed_directories = ?` →
>   `SET enable_external_access = false` → `SET lock_configuration = true`.
> - `SpillDirectoryGuard` cleans up the per-attempt spill directory in
>   `try...finally` and records residual spill metrics.
> - **No implicit local downloads** from GCS or remote warehouses: only
>   explicitly approved local files/directories are permitted.

#### Target Write-Mode Support Summary

| Engine | Supported `WriteModeKind` | Unsupported `WriteModeKind` | `modes.SCD2` (Native SQL) |
| --- | --- | --- | --- |
| `postgres` | All 9 modes | — | Supported (`PostgresBackend`) |
| `alloydb` | All 9 modes\* | — | Supported (`PostgresBackend`) |
| `bigquery` | `append`, `replace`, `replace_truncate`, `fail_if_exists`, `merge`, `delete_insert`, `execute_ddl` | `reader_safe_replace`, `partition_swap` | Supported (`BigQueryBackend`) |
| `trino` | `append`, `replace`, `replace_truncate`, `fail_if_exists`, `delete_insert`, `execute_ddl` | `reader_safe_replace`, `merge`, `partition_swap` | Unsupported (fails closed with `ValueError`) |
| `duckdb` | *(read-only)* | All 9 modes (fails closed in planner and backend) | Unsupported (fails closed with `ValueError`) |

\*`alloydb_sync` rejects `reader_safe_replace` fail-closed (`#77`). See [Slowly Changing Dimension Type 2 (SCD2)](merge.md#slowly-changing-dimension-type-2-scd2) for `modes.SCD2` usage via `@sql.query(..., mode=modes.SCD2(...))`, `SQLQueryOperator(..., mode=modes.SCD2(...))`, `SQLToTableOperator`, and `execute_sql_to_table`.

See [Local Execution Engines: DuckDB vs DataFusion](../../architecture/local-engines.md)
and the [Planner API Reference](../../reference/planner.md) for full details.
