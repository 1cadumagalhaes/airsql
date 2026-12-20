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