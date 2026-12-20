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
| [`@sql.query`](query.md) | Execute SQL and write results to a table | Table reference |
| [`@sql.append`](append.md) | Execute SQL and append to existing table | Table reference |
| [`@sql.replace`](replace.md) | Execute SQL and replace entire table content (`method='replace' \| 'truncate'`) | Table reference |
| [`@sql.truncate`](truncate.md) | Truncate table and insert new data | Table reference |
| [`@sql.merge`](merge.md) | Execute SQL and merge/upsert into table | Table reference |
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
