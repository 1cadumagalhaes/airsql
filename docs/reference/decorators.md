---
icon: lucide/code
description: "API reference for the sql object: every decorator, its parameters and what it adds to your DAG."
---

# Decorators API Reference

The `sql` object provides decorator methods for SQL operations.

All `@sql.*` SQL decorators are TaskFlow-backed: calling a decorated function returns an Airflow `XComArg` wrapping the AirSQL operator (use `.operator` to inspect the wrapped operator), and the decorated callable or `sql_file` is evaluated lazily once per task attempt at runtime, never during DAG parsing. See the [Migration Notes](../core-concepts.md#migration-notes) for the return-type and evaluation-time changes.

All 13 SQL decorators (`query`, `append`, `replace`, `truncate`, `merge`, `delete_insert`, `ddl`, `dataframe`, `records`, `scalar`, `check`, `extract_and_load`, and `extract_and_merge`) also accept keyword-only cross-engine planning parameters: `sources`, `execution_engine`, `authored_dialect`, and `execution_dialect`. Call `.operator.explain(sql=...)` to inspect the offline execution plan without network access or Airflow connection lookups (`allow_callable` defaults to `False`, so user SQL callables are never executed during offline planning unless you explicitly opt in). Automatic SQL analysis and planning accept single `SELECT` or set-operation statements; explicit `@sql.ddl` execution stays native. See the [Planner API Reference](planner.md) for details.

## sql.dataframe

::: airsql.decorators.SQLDecorators.dataframe
    options:
      show_root_heading: false
      show_source: false
      members: false

- **Optional Polars support (`df_type='polars'`):** `@sql.dataframe` defaults to `df_type: Literal['pandas', 'polars'] = 'pandas'`. Selecting `'polars'` lazily requires `airsql[polars]` (`polars>=1.26.0`) and is supported on `postgres`, `bigquery`, `trino`, and `duckdb`. Inside an Airflow task with `do_xcom_push=True`, a runtime XCom/serde guard raises an actionable `TypeError` if the active XCom stack cannot round-trip Polars — set `do_xcom_push=False`, export Parquet file references with `@sql.export`, use `df_type='pandas'`, or configure a Polars-capable XCom backend. See [Return DataFrame](../usage/query/dataframe.md) for backend details and Parquet handoff examples.

## sql.query

::: airsql.decorators.SQLDecorators.query
    options:
      show_root_heading: false
      show_source: false
      members: false

- **Optional write mode (`mode: modes.WriteMode | None = None`):** `@sql.query` accepts keyword-only `mode`, defaulting to `modes.Append()` (or `modes.Replace(truncate=True)` when `pre_truncate=True`). Passing `mode` together with `pre_truncate=True` raises `ValueError`, and non-`WriteMode` values raise `TypeError`. Use `@sql.query(..., mode=modes.SCD2(...))` for declarative SCD2 without adding a new decorator (the `@sql.*` inventory remains at **17**, with no `@sql.scd2`). See [Query to Table](../usage/query/query.md) and [SCD2](../usage/query/merge.md#slowly-changing-dimension-type-2-scd2).

## sql.append

::: airsql.decorators.SQLDecorators.append
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.replace

::: airsql.decorators.SQLDecorators.replace
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.truncate

::: airsql.decorators.SQLDecorators.truncate
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.merge

::: airsql.decorators.SQLDecorators.merge
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.load_dataframe

::: airsql.decorators.SQLDecorators.load_dataframe
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.merge_dataframe

::: airsql.decorators.SQLDecorators.merge_dataframe
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.records

::: airsql.decorators.SQLDecorators.records
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.scalar

::: airsql.decorators.SQLDecorators.scalar
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.delete_insert

::: airsql.decorators.SQLDecorators.delete_insert
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.ddl

::: airsql.decorators.SQLDecorators.ddl
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.extract_and_load

::: airsql.decorators.SQLDecorators.extract_and_load
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.extract_and_merge

::: airsql.decorators.SQLDecorators.extract_and_merge
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.export

::: airsql.decorators.SQLDecorators.export
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.load

::: airsql.decorators.SQLDecorators.load
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.check

::: airsql.decorators.SQLDecorators.check
    options:
      show_root_heading: false
      show_source: false
      members: false

### File Check Parameters & Reusable Quality Rules

- **Object-storage file checks (`airsql[datafusion]`):** `@sql.check` accepts keyword-only `file_sources`, `file_check_policy` (`FileCheckPolicy`), `allowed_directories`, and `storage_conn_id` to evaluate read-only SQL assertions over local or `ObjectStoragePath` files with DataFusion (`datafusion` is optional and lazily imported). `file_sources` is mutually exclusive with database `conn_id` / `source_conn` and `deferrable=True`, and populates `.operator.last_file_check_stats` (`FileCheckExecutionStats`) at runtime.
- **Reusable quality rule namespace (`@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness`):** Exposed as methods on `sql.check` while preserving `inspect.signature(sql.check)` and keeping the top-level `@sql.*` decorator inventory at **17**. Uncalled rule-decorated functions work directly in `@sql.replace(..., checks=[...])` and support dynamic task mapping via `.expand(...)` (alongside the same file-check keyword arguments and `timeout_seconds`). See [Data Quality Checks](../usage/query/check.md) for rule semantics and examples.