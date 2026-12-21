---
icon: lucide/arrow-up-circle
description: "Complete upgrade path from AirSQL 0.19 through 0.20, 0.21–0.26, and 1.0.0rc1 to 1.0.0, including breaking changes, minimal-core packaging, pre-flight checks, and rollback boundaries."
---

# Migrating from AirSQL 0.x to 1.0

This guide covers the complete upgrade trajectory from AirSQL `0.19.x` through `0.20.0`, `0.21.0–0.26.0`, `1.0.0rc1`, and `1.0.0`. Every version floor, package constraint, and behavioral boundary matches `pyproject.toml`, the [Compatibility Matrix](../compatibility.md), and the [Public API Freeze](../reference/public-api-freeze.md).

## Version Trajectory Overview

| Range | Key Theme | Breaking or Actionable Changes |
| --- | --- | --- |
| **`0.19` → `0.20`** | Airflow 3 TaskFlow unification & modular extras | `@sql.*` write/DDL/check decorators return TaskFlow `XComArg`; lazy runtime callable and `sql_file` evaluation; `apache-airflow>=3.3.1`, `pandas>=3.0.1`, and `apache-airflow-providers-openlineage>=2.10.0` floors; zero private serde mutation; modular extras introduced with `0.20.x` compatibility defaults. |
| **`0.20` → `0.26`** | Lineage, safety, cross-engine planning, interop & optional engines | Canonical `airsql://database/<conn_id>/<fq_table>` Asset URIs, `reader_safe` PostgreSQL replace, `MultiTransferOperator` checkpoints/watcher, Arrow streaming BQ→PG, `@sql.export`/`@sql.load`, cross-engine planner & BigQuery `EXTERNAL_QUERY`, offline CLI, DagRun bundles, staged validation, durable cursors, dbt/SQLMesh interop, `modes.SCD2`, DataFusion file checks & quality rules, Airflow 3.4+ partitions, `airsql.async_metadata`, optional HITL approvals, and optional Polars (`df_type='polars'`). |
| **`0.26` → `1.0.0rc1` → `1.0.0`** | Minimal-core default packaging cutover | Bare `airsql` installs **only** `apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5`, and `minijinja>=3.1.0`. All provider, DataFrame, OpenLineage, analysis, engine, and Polars integrations become opt-in extras; missing extras raise `MissingExtraError`. |

## Stage 1: `0.19` → `0.20`

`0.20.0` refactored decorator execution onto a shared logical definition (`SQLTransformationDefinition`) and removed global Airflow serde mutation.

### 1. Decorator Return Types (`XComArg` vs Concrete Operator)

- **`@sql.*` write, DDL, and check decorators** (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.check`, `@sql.extract_and_load`, `@sql.extract_and_merge`, `@sql.export`, `@sql.load`, as well as `@sql.dataframe`, `@sql.records`, and `@sql.scalar`) now return an Airflow TaskFlow **`XComArg`**.
- Code that previously accessed operator attributes directly on the decorator return value must use **`.operator`**:

```python
# Before (0.19.x)
task = refresh_daily_report()
print(task.task_id)

# After (0.20+)
task = refresh_daily_report()
print(task.operator.task_id)
print(task.operator.inspect_static())
```

- **Exception:** `@sql.load_dataframe` and `@sql.merge_dataframe` continue returning concrete `DataFrameLoadOperator` and `DataFrameMergeOperator` instances directly.

### 2. Lazy Runtime Execution (No Parse-Time Callable or `sql_file` I/O)

- Decorated Python function bodies and `sql_file` / `airsql.File` reads execute **once per task attempt at runtime**, never during DAG parsing.
- Do not rely on side effects or exception handling inside a decorated function body running on the scheduler/DAG processor during parse time.
- Static inspection (`op.definition.to_dict()`, `op.inspect_static()`) works offline without reading files or opening database connections.

### 3. Runtime Version Floors & Zero Serde Mutation

Upgrade all Airflow components — especially **workers** — before upgrading AirSQL:

- **Python:** `>= 3.12` (`3.12` and `3.13` verified).
- **Apache Airflow:** `>= 3.3.1` (`apache-airflow-task-sdk >= 1.3.1`), which includes native `pandas.DataFrame` Parquet serialization for pandas 3.x (`airflow.sdk.serde.serializers.pandas`).
- **pandas / PyArrow:** `pandas>=3.0.1` and `pyarrow>=23.0.1`.
- **OpenLineage (if used):** `apache-airflow-providers-openlineage>=2.10.0`.
- **No private registry mutation:** `0.20.0` removed import-time patching of Airflow's private serde registries and `allowed_deserialization_classes`.

### 4. Modular Extras (Compatibility Defaults Active in `0.20.x–0.26.x`)

`0.20.0` introduced composable extras (`postgres`, `bigquery`/`google`, `dataframe`/`pandas`, `openlineage`, `analysis`, `all`). During `0.20.x–0.26.x`, bare `airsql` still installs the `0.20.x` compatibility defaults (`postgres`, `bigquery`, and `dataframe`) so existing installs do not break on a minor upgrade.

## Stage 2: `0.20` → `0.26`

The minor releases between `0.20.0` and `0.26.0` are additive, with one URI convention change to update in string-based asset schedules.

### Canonical Asset URIs (`0.24.0`)

`Table.get_asset_uri()`, `Table.as_asset()`, `build_asset_uri()`, and all transfer operators emit the canonical, context-independent URI:

```text
airsql://database/<conn_id>/<fq_table>
```

Legacy dialect-prefixed URIs such as `airsql://postgres/<conn_id>/...` or `airsql://bigquery/<conn_id>/...` are no longer emitted. Update downstream asset-scheduled DAGs to reference `Table(...).as_asset()` or `airsql://database/<conn_id>/<fq_table>`. Internal OpenLineage URI parsing (`_parse_asset_uri` in `src/airsql/_lineage.py`) remains backwards-compatible with legacy dialect-prefixed URIs. See [Core Concepts](../core-concepts.md#canonical-asset-uri-contract).

### Feature Additions by Minor Release

| Version | Notable Additions |
| --- | --- |
| **`0.21.0`** | Reader-safe PostgreSQL replace (`method='reader_safe'` / `replace_mode='reader_safe'` / `modes.Replace(reader_safe=True)` / `LoadReaderSafeReplace`); non-blocking `PostgresSqlSensor`; BigQuery deferral recovery & composite transfer deferral; bounded `MultiTransferOperator` checkpoints, concurrency limits, and optional watcher mode. |
| **`0.22.0`** | `ObjectStoragePath` I/O; backend capabilities & routing policies; PostgreSQL temporary tables (`temporary_mode='schema' \| 'session'`, `temp_schema`) and `SchemaContract`; [`@sql.export` / `@sql.load`](../usage/query/extract-and-load.md); direct Arrow streaming for BigQuery→PostgreSQL (`BigQuery Storage Read API` / copy routes); bounded cross-connection routing. |
| **`0.23.0`** | Execution plan fingerprinting (`ApprovalToken` / `ExecutionPlanFingerprint`); lazy `airsql[analysis]` extra (`sqlglot>=30.40.0`); dialect pushdown & cross-engine planner (`airsql.planner`); offline CLI ([`airsql validate \| explain \| lineage`](../usage/cli.md)); cross-DB joins & BigQuery `EXTERNAL_QUERY` federation. |
| **`0.24.0`** | Local engines ADR ([DuckDB vs DataFusion](../architecture/local-engines.md)); BigLake & AlloyDB FDW federation support; canonical Asset URIs & write metrics on `outlet_events`; Airflow 3.4+ logical `asset_partition_key` & `airsql.partitions` alignment; column lineage through staging; optional `airsql[trino]` & `airsql[duckdb]` backends; DagRun bundle resolution (`airsql.bundles`); staged pre-publish validation (`airsql.staging`). |
| **`0.25.0`** | [SQLMesh contract interop](../architecture/sqlmesh-interop.md) (`airsql.sqlmesh`, `airsql_sqlmesh_contract_v1`); [dbt compiled model consumer](../architecture/dbt-interop.md) (`airsql.dbt`, `manifest.json` v10–v12); durable incremental cursors (`airsql.cursors`); declarative `modes.SCD2` (**no `@sql.scd2` decorator** — invoked via `SQLToTableOperator(..., mode=modes.SCD2(...))` or `backend.execute_sql_to_table(..., mode=modes.SCD2(...))`); DataFusion pre-load file checks (`airsql[datafusion]`, `file_sources=...`) and reusable `@sql.check.not_null`, `@sql.check.unique`, and `@sql.check.freshness` rules. |
| **`0.26.0`** | Bounded async metadata I/O ([`airsql.async_metadata`](../architecture/async-metadata.md)); optional Airflow 3 HITL approvals ([`airsql.approvals`](../usage/approvals.md)); optional Polars DataFrame support (`df_type='polars'`, `airsql[polars]>=1.26.0`, plus `guard_polars_xcom_handoff`). |

!!! note "No `@sql.scd2` decorator"
    Declarative SCD Type 2 history management is configured with `modes.SCD2(...)` passed to `SQLToTableOperator(..., mode=modes.SCD2(...))` or directly to `PostgresBackend.execute_sql_to_table(...)` / `BigQueryBackend.execute_sql_to_table(...)`. There is no `@sql.scd2` decorator. See [Merge/Upsert — SCD2](../usage/query/merge.md#slowly-changing-dimension-type-2-scd2).

## Stage 3: `0.26` → `1.0.0rc1` → `1.0.0` (Minimal-Core Cutover)

Starting in **`1.0.0`**, bare `pip install airsql` or `uv add airsql` removes the `0.20.x` compatibility defaults and installs **only the minimal core**:

- `apache-airflow-providers-common-sql>=1.31.0`
- `pydantic>=2.12.5`
- `minijinja>=3.1.0`

Every other integration becomes an opt-in extra declared in `pyproject.toml`:

| Extra | Packages Added (Current Constraints) | Required For |
| --- | --- | --- |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` *(Airflow `3.3.1+` requires `>=2.0.50`)* | PostgreSQL backend, sensor, transfers, SCD2, `reader_safe` replace |
| `bigquery` *(alias: `google`)* | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` | BigQuery/GCS backend, sensors, transfers, `EXTERNAL_QUERY` |
| `dataframe` *(alias: `pandas`)* | `pandas>=3.0.1`, `pyarrow>=23.0.1` | `@sql.dataframe` (`df_type='pandas'`), `DataFrameLoadOperator`, `DataFrameMergeOperator`, Arrow/Parquet staging |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` | Optional OpenLineage facet emission |
| `analysis` | `sqlglot>=30.40.0` | `airsql.analysis`, cross-engine planner AST rewrites, `airsql validate \| explain \| lineage` |
| `trino` | `apache-airflow-providers-trino>=6.4.0` | Optional `TrinoBackend` |
| `duckdb` | `duckdb>=1.4.4` | Optional `DuckDBBackend` for bounded local execution |
| `datafusion` | `datafusion>=50.0.0` | Pre-load file `@sql.check` over `ObjectStoragePath` |
| `polars` | `polars>=1.26.0` | `@sql.dataframe(df_type='polars')` |
| `all` | Deduplicated union of all 9 extras above | Full-feature environments |

If a DAG calls an integration whose extra is missing at runtime, AirSQL raises an actionable `MissingExtraError` (a subclass of `ImportError`) naming the missing package, extra, and exact install command.

## Step-by-Step Upgrade Procedure

### 1. Pre-Flight Audit (Before Changing Versions)

1. **Check host runtime versions** against the [Compatibility Matrix](../compatibility.md):
   - Python `>= 3.12`
   - `apache-airflow >= 3.3.1` (and `>= 3.4.0` if using `asset_partition_key` or `airsql.partitions`)
   - `apache-airflow-providers-standard` installed if using `airsql.approvals` (HITL)
   - `apache-airflow-providers-openlineage >= 2.10.0` if emitting OpenLineage facets
2. **Audit public API imports** before moving to `1.0.0`:
   - Once the `1.0.0` freeze tooling ships alongside `1.0.0rc1` (tracked in the [Public API Freeze](../reference/public-api-freeze.md)), run `scripts/audit_public_api.py` against your DAG repository to flag any removed private helpers or unpinned imports.
3. **Validate static SQL offline** using the [CLI](../usage/cli.md):

```bash
# Check installed version and validate static SQL/definitions without touching Airflow DB
airsql --version
airsql validate path/to/query.sql --schema path/to/schema.json --dialect postgres --strict
```

4. **Replace legacy URI strings:** Search DAGs for `airsql://postgres/` and `airsql://bigquery/` and switch them to `Table(...).as_asset()` or `airsql://database/<conn_id>/<fq_table>`.
5. **Replace direct operator access on decorator returns:** Update `task.attr` to `task.operator.attr` for every `@sql.*` decorator except `@sql.load_dataframe` and `@sql.merge_dataframe`.

### 2. Declare Explicit Extras

Choose the exact extras your environment uses instead of bare `airsql`.

With **`uv`**:

```bash
# Replace bare airsql with explicit extras
uv remove airsql
uv add "airsql[postgres,bigquery,dataframe]"

# Add optional features as needed
uv add "airsql[analysis,openlineage]"
# Or for Polars / local engines / file checks:
uv add "airsql[polars,duckdb,datafusion]"
```

With **`pip`**:

```bash
pip uninstall airsql
pip install "airsql[postgres,bigquery,dataframe,analysis,openlineage]"
```

### 3. Test in Staging with `1.0.0rc1`

Install the release candidate into staging and run DAG parse checks plus representative task executions:

With **`uv`**:

```bash
uv add "airsql[postgres,bigquery,dataframe]==1.0.0rc1"
```

With **`pip`**:

```bash
pip install "airsql[postgres,bigquery,dataframe]==1.0.0rc1"
```

Verify in staging:

1. Zero `MissingExtraError` exceptions during DAG parsing and task execution.
2. Zero `TypeError` failures on `airflow.sdk.serde` DataFrame round-trips across scheduler and workers.
3. Asset-triggered downstream DAGs fire on canonical `airsql://database/<conn_id>/<fq_table>` URIs (and on expected partition keys when using `asset_partition_key`).
4. Cross-engine transfers, staged replacements, and any `modes.SCD2` tasks complete and emit expected `outlet_events` metrics.
5. Re-run `scripts/check_compatibility.py` against your installed wheel if you maintain a custom Airflow constraint file:

```bash
python scripts/check_compatibility.py --profile current --label staging-1.0rc1
```

### 4. Promote to `1.0.0`

Pin the final release with explicit extras:

```bash
# uv
uv add "airsql[postgres,bigquery,dataframe]==1.0.0"

# pip
pip install "airsql[postgres,bigquery,dataframe]==1.0.0"
```

## Rollback Plan

If staging or production validation hits a regression after upgrading to `1.0.0rc1` or `1.0.0`, roll back cleanly without corrupting Airflow metadata or warehouse state:

### 1. Pin Back to `airsql==0.26.0` & Restore Lockfile

With **`uv`**:

```bash
git checkout -- pyproject.toml uv.lock
uv sync --frozen
```

Or pin explicitly:

```bash
uv add "airsql==0.26.0"
```

With **`pip`**:

```bash
pip install "airsql==0.26.0"
```

Rebuild and redeploy worker/scheduler/DAG-processor images together so every component runs the same AirSQL version.

### 2. Non-Downgradeable Boundaries

!!! caution "Do not downgrade Apache Airflow below active feature floors"
    - **Never roll back Apache Airflow below `3.3.1`** while pandas 3.x DataFrame XComs exist in the metadata database or object storage. Earlier versions (`3.2.x–3.3.0`) cannot deserialize `pandas.DataFrame` (`pandas.core.frame.DataFrame` mismatch) and mixed-version clusters are unsupported.
    - **Never roll back Apache Airflow below `3.4.0`** while DAGs using logical `asset_partition_key` or `airsql.partitions` (`PartitionedAssetTimetable` / `CronPartitionTimetable`) are deployed. Older Airflow versions lack `OutletEventAccessor.add_partitions` and APDR scheduling semantics.

### 3. Staging Table & Cursor Hygiene Before Retry

Before re-running failed pipelines after a rollback:

1. **Orphaned staged validation tables:** Check for residual `_airsql_stg_*` candidate tables (or `_airsql_bak_*` swap backups) left by any run that used `cleanup_on_failure=False` or crashed hard (`SIGKILL`). Verify no active attempt owns them, then drop only those orphaned staging/backup relations. Never run `DROP ... CASCADE` on backup tables.
2. **Schema-scoped temporary tables:** If a multi-task pipeline using `temporary_mode='schema'` aborted before its cleanup task, inspect `temp_schema` (for example `tmp_etl.*`) and drop leftover working tables before retrying.
3. **Durable incremental cursors (`airsql.cursors`):** Inspect persisted cursor records before replaying a rolled-back task. If a run partially wrote data to the target before advancing the cursor (non-atomic target), reset or reconcile the affected window with an explicit backfill range rather than blindly advancing the watermark.
4. **In-flight HITL approvals (`airsql.approvals`):** Reject or clear any paused `awaiting_input` approval tasks before changing DAG versions, because `ApprovalToken` binds to the run freshness identity and plan fingerprint.

## Related Pages

- [Compatibility Matrix](../compatibility.md) — empirically verified versions and incompatibility reproductions
- [Getting Started](../getting-started.md) — extras installation commands
- [Migrating from `astro-sdk`](astro-sdk.md) — mapping guide for Astronomer Astro SDK pipelines
- [XCom Serialization & Storage Guide](../guides/xcom-storage.md) — DataFrame, Polars, and Parquet reference patterns
- [Public API Freeze](../reference/public-api-freeze.md) — `1.0.0` public surface and deprecation contract
- [Release Notes](../changelog.md) — detailed historical changes
