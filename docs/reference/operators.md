---
icon: lucide/database
description: "API reference for the operator classes, for wiring tasks with >> instead of decorators."
---

# Operators API Reference

AirSQL operators share the same immutable logical definition: `op.definition` returns a `SQLTransformationDefinition` and `op.inspect_static()` returns a `StaticSQLInspection` without reading files or resolving connections. Direct operators accept inline SQL, `sql=File(...)`, or `sql_file=...`; SQL files are read lazily at task runtime.

## Deferrable Execution and Durable Recovery

All SQL operators, `SQLCheckOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`, [`BigQueryCopyTableOperator`](../usage/transfers/bigquery-copy-load.md#bigquerycopytableoperator), and [`BigQueryLoadRecordsOperator`](../usage/transfers/bigquery-copy-load.md#bigqueryloadrecordsoperator) (as well as all `@sql.*` decorators, keyword-only) accept:

- `deferrable: bool = False` — releases the Airflow worker slot via `BigQueryInsertJobTrigger` on same-connection BigQuery operations (`ValueError` on non-BigQuery or cross-database targets).
- `durable: bool = True` — enables Airflow 3.3+ `task_state_store` checkpointing and deterministic job ID reconciliation for both sync and deferred BigQuery jobs (gracefully disabled on Airflow `< 3.3` or when the store is unavailable).
- `poll_interval: float = 4.0` — trigger polling interval in seconds when `deferrable=True`.
- `cancel_on_kill: bool = True` — cancels the remote BigQuery job on kill or timeout (forwarded to `BigQueryInsertJobTrigger` only when accepted by the installed `apache-airflow-providers-google`).

`job_timeout_ms` is also accepted on `DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator`, and `BigQueryLoadRecordsOperator`. Sync mode (`deferrable=False`), `dry_run=True`, and empty `records=[]` loads stay synchronous; exactly one Airflow Asset outlet is emitted on final task success; and temporary/staging tables are dropped in `execute_complete()`. See the [Query Guide](../usage/query/index.md#bigquery-deferrable-execution-and-durable-recovery) and [BigQuery Copy & Load](../usage/transfers/bigquery-copy-load.md) guides for details.

## BaseSQLOperator

::: airsql.operators.BaseSQLOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLToTableOperator

::: airsql.operators.SQLToTableOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLQueryOperator

::: airsql.operators.SQLQueryOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLAppendOperator

::: airsql.operators.SQLAppendOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLDataFrameOperator

::: airsql.operators.SQLDataFrameOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLReplaceOperator

::: airsql.operators.SQLReplaceOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLTruncateOperator

::: airsql.operators.SQLTruncateOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLMergeOperator

::: airsql.operators.SQLMergeOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## DataFrameLoadOperator

::: airsql.operators.DataFrameLoadOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## DataFrameMergeOperator

::: airsql.operators.DataFrameMergeOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLCheckOperator

::: airsql.operators.SQLCheckOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLRecordsOperator

::: airsql.operators.SQLRecordsOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLScalarOperator

::: airsql.operators.SQLScalarOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLDeleteInsertOperator

::: airsql.operators.SQLDeleteInsertOperator
    options:
      show_root_heading: false
      show_source: false
      members: false