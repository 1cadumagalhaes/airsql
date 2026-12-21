---
icon: lucide/workflow
description: "Export SQLMesh models in an isolated CI environment and run them as native AirSQL Airflow 3 DAG tasks with DAG bundle pinning and read-only SQLMesh-managed relations (#90)."
---

# SQLMesh Interoperability

Run compiled SQLMesh SQL models natively inside Apache Airflow 3 using AirSQL without installing `sqlmesh` or `dbt` on your Airflow scheduler or workers.

## Two-Environment Architecture Overview

Because `sqlmesh 0.237.0` pins `sqlglot~=30.8.0` while `airsql[analysis]` requires `sqlglot>=30.40.0` (see the [SQLMesh Interoperability Contract](../architecture/sqlmesh-interop.md)), AirSQL splits SQLMesh interoperability into two strictly decoupled environments:

| Stage | Environment | Installed Packages | Responsibility |
| --- | --- | --- | --- |
| **Build / CI Export** | Isolated ephemeral venv or separate lockfile | `airsql` + `sqlmesh==0.237.0` (`sqlglot~=30.8.0`) | Loads SQLMesh project, renders SQL, verifies contract rules, writes `sqlmesh_contract.json` + `rendered/*.sql` with SHA-256 digests. |
| **Airflow Scheduler & Workers** | Clean AirSQL runtime | `airsql 0.24.0` + `apache-airflow>=3.3.1` (**zero `sqlmesh`**, **zero `dbt`**, optional `sqlglot>=30.40.0` for `[analysis]`) | Parses DAG from contract metadata, verifies bundle version + TTL + SHA-256 + interval bounds, and executes pure `SELECT`/`WITH` SQL via `SQLMeshModelOperator` (`SQLReplaceOperator`). |

## Step 1 — Export in Isolated CI Environment

Never add `sqlmesh` to your Airflow worker image or main `pyproject.toml`. Keep SQLMesh export in a separate lockfile or run it ephemerally with `uv run --no-project --with "sqlmesh==0.237.0"`.

### GitHub Actions Workflow

```yaml
name: Export SQLMesh Contract

on:
  push:
    branches: [main]
    paths:
      - "sqlmesh_project/**"

jobs:
  export-contract:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: astral-sh/setup-uv@v6

      - name: Export versioned AirSQL SQLMesh contract
        run: >
          uv run --no-project
          --with "airsql==0.24.0"
          --with "sqlmesh==0.237.0"
          python -m airsql.sqlmesh.exporter
          --project sqlmesh_project
          --output dags/bundles/sqlmesh_analytics
          --environment prod
          --gateway postgres_analytics
          --airflow-conn-id pg_analytics
          --bundle-name sqlmesh_analytics
          --bundle-version "${{ github.sha }}"
          --git-sha "${{ github.sha }}"
          --readonly-managed analytics.customer_segments
          --max-age-seconds 604800

      - uses: actions/upload-artifact@v4
        with:
          name: sqlmesh-contract-bundle
          path: dags/bundles/sqlmesh_analytics/
```

> **Separate lockfile note:** If your CI pipeline pins dependencies instead of using ephemeral `--with`, maintain a dedicated lockfile (for example `ci/sqlmesh-export/uv.lock`) isolated from your Airflow runtime `uv.lock` so `sqlglot~=30.8.0` never conflicts with `sqlglot>=30.40.0`.

### Exporter CLI Reference (`python -m airsql.sqlmesh.exporter`)

| Flag | Default | Description |
| --- | --- | --- |
| `--project <path>` | *(required)* | Path to the SQLMesh project directory. |
| `--output <dir>` | *(required)* | Output directory for `sqlmesh_contract.json` and `rendered/*.sql`. |
| `--environment <name>` | `prod` | Target environment recorded in the contract. |
| `--gateway <name>` | `None` | SQLMesh gateway name override. |
| `--airflow-conn-id <id>` | `None` | Default Airflow `conn_id` stored on `environment.airflow_conn_id`. |
| `--bundle-name <name>` | `None` | Airflow DAG Bundle name (`#67`). |
| `--bundle-version <ver>` | `None` | Airflow DAG Bundle version pin (`#67`). |
| `--git-sha <sha>` | `None` | Source Git commit SHA recorded in `source_metadata`. |
| `--model <name>` | `[]` | Repeatable model selector (defaults to all models in context). |
| `--readonly-managed <name>` | `[]` | Repeatable SQLMesh-managed relation exposed strictly as `read_only`. |
| `--max-age-seconds <int>` | `None` | Artifact freshness TTL enforced by loaders and operators. |
| `--inline-sql` | `false` | Embed `rendered_sql` inline inside the JSON contract. |
| `--no-write-sql-files` | `false` | Skip writing `rendered/*.sql` files (implies inline SQL). |
| `--contract-filename <name>` | `sqlmesh_contract.json` | Plain filename (no path separators) for the output JSON file. |
| `--migrated-from-dbt` | `false` | Mark `source_metadata.migrated_from_dbt = true`. |
| `--dbt-project-name <name>` | `None` | Original dbt project name when migrated from dbt. |

### Python Exporter API

For custom build scripts inside the isolated SQLMesh environment, call `export_sqlmesh_project` (loads a project path lazily) or `export_sqlmesh_context` (accepts an already-constructed `sqlmesh.core.context.Context`):

```python
from airsql.sqlmesh import SQLMeshExportOptions, export_sqlmesh_project

exported = export_sqlmesh_project(
    'sqlmesh_project',
    'dags/bundles/sqlmesh_analytics',
    options=SQLMeshExportOptions(
        environment='prod',
        gateway='postgres_analytics',
        airflow_conn_id='pg_analytics',
        bundle_name='sqlmesh_analytics',
        bundle_version='2026.01.15-rev1',
        readonly_managed_relations=('analytics.customer_segments',),
        max_age_seconds=604_800,
        migrated_from_dbt=True,
        dbt_project_name='commerce_dbt',
    ),
)
print(exported.contract_path, exported.contract_sha256)
```

## Step 2 — Run in Airflow 3 DAGs

In your Airflow DAG, call `build_sqlmesh_tasks` with the exported contract path. AirSQL builds one `SQLMeshModelOperator` (subclass of `SQLReplaceOperator`) per `airsql_owned` model, wires upstream dependencies in topological order, maps gateways to Airflow connection IDs, and registers canonical `Asset` URIs (`airsql://database/<conn_id>/<fq_table>`).

See [`examples/sqlmesh_compiled_models_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/sqlmesh_compiled_models_dag.py) for the complete runnable example:

```python
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import DAG, TaskGroup

from airsql.sqlmesh import SQLMeshBuildOptions, build_sqlmesh_tasks

CONTRACT_PATH = Path(__file__).with_name('sqlmesh_contract.json')

with (
    DAG(
        dag_id='sqlmesh_compiled_models_prod',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
        catchup=False,
        tags=['airsql', 'sqlmesh'],
    ) as dag,
    TaskGroup(group_id='sqlmesh_models') as sqlmesh_group,
):
    graph = build_sqlmesh_tasks(
        CONTRACT_PATH,
        gateway_connections={'postgres_analytics': 'pg_analytics'},
        dag=dag,
        task_group=sqlmesh_group,
        options=SQLMeshBuildOptions(
            require_bundle_version=True,
            expected_bundle_version='2026.01.15-rev1',
            max_artifact_age_seconds=604_800,
            operator_kwargs={'retries': 2},
        ),
    )
```

### Key Runtime Behaviors

- **Gateway mapping (`gateway_connections`):** Resolves each model or relation's `gateway` via `gateway_connections[gateway]`, falling back to `environment.airflow_conn_id` or `SQLMeshBuildOptions.default_conn_id`.
- **Canonical Assets (`SQLMeshTaskGraph`):** `build_sqlmesh_tasks` exposes `model_assets`, `source_assets`, and `managed_readonly_assets` (alongside `model_tables`, `source_tables`, `managed_readonly_tables`), each using `airsql://database/<conn_id>/<fq_table>` as its Airflow `Asset` URI for data-aware scheduling and OpenLineage compatibility.
- **Read-only `sqlmesh_managed` relations:** Relations marked `sqlmesh_managed` are attached strictly as read-only inputs (`source_table` / inlets) and can never be targeted as a model output.
- **Airflow DAG Bundle pairing (`#67`):** Setting `require_bundle_version=True` and `expected_bundle_version` enforces matching `bundle_version` metadata at DAG parse time and re-loads and re-verifies the contract from the worker's active `ActiveBundle` before task execution.
- **Independent per-model retries:** Passing `operator_kwargs={'retries': 2}` (or customizing individual tasks in `graph.tasks[model_name]`) gives each SQL model task native Airflow Task SDK retries, timeouts, and failure isolation without re-running upstream models.

## Step 3 — Practical dbt → SQLMesh → AirSQL Migration Guide & Parity Checklist

Use the fixture in `tests/fixtures/sqlmesh_project/` as a concrete template for migrating dbt models through SQLMesh into AirSQL:

1. **Inventory dbt models (`dbt_origin/`):** Identify models using `{{ config(materialized='table') }}`, `{{ source(...) }}`, `{{ ref(...) }}`, and `{{ var(...) }}` (for example `dbt_origin/stg_orders.sql` and `dbt_origin/daily_customer_revenue.sql`).
2. **Convert to SQLMesh `FULL` models (`models/`):**
   - Replace `{{ source(...) }}` and `{{ ref(...) }}` with explicit table references (`raw.orders`, `analytics.stg_orders`).
   - Replace `{{ var("start_ts") }}` / `{{ var("end_ts") }}` / `{{ var("start_ds") }}` / `{{ var("end_ds_inclusive") }}` with SQLMesh `@start_ts`, `@end_ts`, `@start_ds`, and `@end_ds`.
   - Set `kind FULL`, `dialect`, `cron`, and `start` in the `MODEL (...)` header.
3. **Classify relations that stay in SQLMesh:** Any upstream incremental, SCD Type 2, or Python models still materialized by SQLMesh (like `analytics.customer_segments`) are passed via `--readonly-managed` so AirSQL treats them strictly as `read_only` inputs.
4. **Export & validate in CI (`exported/`):** Run `python -m airsql.sqlmesh.exporter --migrated-from-dbt --dbt-project-name <name>` to produce `sqlmesh_contract.json` and `rendered/*.sql` (converting sentinel dates back into AirSQL's verified interval parameters `{{ start_ts }}`, `{{ end_ts }}`, `{{ start_ds }}`, `{{ end_ds_inclusive }}`), and assert output parity against golden fixtures such as `exported/reference_expected_output.json`.
5. **Deploy to Airflow 3:** Wire `build_sqlmesh_tasks` inside your DAG with bundle pinning enabled.

### Migration Parity Checklist

| Component / Capability | Stays in SQLMesh | Migrates to AirSQL | Notes |
| --- | --- | --- | --- |
| `FULL` SQL models (`SELECT` / `WITH`) | Exported at CI build time | **Yes** (`SQLMeshModelOperator`) | Replaced atomically via `SQLReplaceOperator` with SHA-256 verification. |
| Scheduling, retries, backfills, SLAs | **No** | **Yes** (Airflow 3 DAG + TaskGroup) | Controlled by Airflow half-open `[data_interval_start, data_interval_end)`. |
| Incremental / SCD Type 2 / Managed / Python models | **Yes** | Exposed as `sqlmesh_managed` (`read_only`) | Never mutated by AirSQL; consumed strictly as read-only inputs. |
| SQLMesh internal state (`sqlmesh.*`, `sqlmesh__*`) | **Yes** | **Strictly forbidden** | AirSQL rejects any target or statement touching SQLMesh state tables. |
| Model audits (`audits=[...]`) | **No** | **Yes** (`@sql.check`) | Add downstream AirSQL `@sql.check` tasks for data quality gates. |
| `pre_statements` / `post_statements` | **No** | **Yes** (`@sql.ddl` / separate tasks) | Model SQL must be a single read-only `SELECT` or `WITH` statement. |

## Troubleshooting Fail-Closed Errors

| Error Class | Cause | Exact Fix |
| --- | --- | --- |
| `SQLMeshExporterUnavailableError` | Ran `export_sqlmesh_project` in an environment without `sqlmesh` installed. | Run in an isolated CI venv: `uv run --no-project --with "sqlmesh==0.237.0" python -m airsql.sqlmesh.exporter ...`. |
| `SQLMeshUnsupportedFeatureError` (`unsupported_model_kind`, `unsupported_language`, `unsupported_audit`, `unsupported_macro`, `unsupported_statement`, `unsupported_hook_statements`, `unsupported_python_env`, `unsupported_dialect`, `unsupported_interval_semantics`, `unsupported_ownership`) | Exported model uses an unsupported kind (`INCREMENTAL_*`, `SCD_TYPE_2*`, `VIEW`, `SEED`, etc.), Python language, audits, unrendered Jinja/SQLMesh/dbt macros, DDL/DML, pre/post hooks, `python_env`, unsupported dialect, invalid interval unit/params, or SQLMesh scheduling/backfill ownership. | Check the `[feature_code]` prefix and `Remediation:` hint in the exception message; convert to a pure `FULL` SQL model or keep in SQLMesh as a `--readonly-managed` relation. |
| `SQLMeshOwnershipViolationError` | `allow_sqlmesh_state_mutation=True`, `publication != 'airsql_owned'`, `physical_naming='sqlmesh_versioned'`, target collides with `sqlmesh.*`, `sqlmesh__*`, or a `sqlmesh_managed` table, or target drifted on bundle reload. | Ensure `allow_sqlmesh_state_mutation=false`, use non-versioned `airsql_owned` physical targets, and keep `sqlmesh_managed` relations read-only. |
| `SQLMeshBundleMismatchError` | `require_bundle_version=True` without `bundle_version`, active `ActiveBundle` is unversioned, or contract/active bundle version differs from `expected_bundle_version`. | Re-export the contract with `--bundle-version` matching the deployed Airflow DAG bundle version. |
| `SQLMeshStaleArtifactError` | Contract `expires_at` has passed, age exceeds `max_age_seconds` / `max_artifact_age_seconds`, or `generated_at` is more than `300s` in the future. | Re-run the CI exporter to emit a fresh contract artifact or adjust `max_artifact_age_seconds` intentionally. |
| `SQLMeshIntervalBoundaryError` | Missing/naive `data_interval_start` or `data_interval_end`, `start >= end`, bounds outside model `start_date`/`end_date`, or timestamp misaligned with `unit` (`hour`/`day`/`month`). | Align the Airflow DAG `schedule`, `start_date`, and `end_date` with the model's UTC interval unit. |
| `SQLMeshContractError` | Malformed contract JSON, SHA-256 mismatch, inline vs file SQL mismatch, cyclic/missing model dependencies, missing gateway connection, or forbidden keys in `operator_kwargs`. | Re-export without hand-editing `rendered/*.sql` or digests, supply missing `gateway_connections`, and remove reserved keys (`sql`, `output_table`, `task_id`, `dag`, etc.) from `operator_kwargs`. |
| `BundlePathTraversalError` | `rendered_sql_path` or `base_dir` uses `..`, an absolute path, or escapes the active Airflow DAG bundle root. | Keep `rendered_sql_path` relative inside the exported contract bundle directory. |

## See Also

- [SQLMesh Interoperability Contract](../architecture/sqlmesh-interop.md) — Schema specification, ownership matrix, interval semantics, and full fail-closed parity table
- [Examples](../examples/index.md) — SQLMesh compiled models Airflow 3 DAG summary
- [Compatibility Matrix](../compatibility.md) — Supported Python, Airflow, and dependency boundaries
