---
icon: lucide/workflow
description: "Run CI-compiled dbt table and view models as native AirSQL tasks on Airflow 3 with DagRun bundle verification, independent retries, and cross-engine planner placement."
---

# dbt Compiled Models

`airsql.dbt` is an optional compiled-artifact consumer that turns CI-compiled dbt models (`target/manifest.json` and `target/compiled/**`) into native Apache Airflow 3 AirSQL operators (`DbtTableModelOperator` and `DbtViewModelOperator`).

## Overview & Installation

AirSQL integrates with dbt without running `dbt-core` or `astronomer-cosmos` inside Airflow:

- **Zero worker dependency on `dbt` or `cosmos`:** Airflow workers only need `airsql` and the target SQL provider (`postgres`, `bigquery`, `duckdb`, or `trino`).
- **Zero parse-time warehouse or subprocess I/O:** `load_dbt_project` and `build_dbt_tasks` read static JSON and compiled `.sql` files from disk and construct `Table(..., db_type=dialect)` explicitly, performing zero `BaseHook.get_connection` lookups or subprocess calls during DAG parsing.
- **Supported scope:** `manifest.json` schema versions `v10`, `v11`, and `v12`; SQL models (`language == 'sql'`) materialized as `table` or `view`; adapters `postgres` (`postgresql`), `bigquery`, `duckdb`, and `trino`.

Same-engine models work with the base `airsql` installation (plus your target warehouse provider extra, if not already installed). Cross-engine placement (`DbtCrossEngineModelConfig` / `plan_dbt_cross_engine_model`) uses `airsql.planner`, which requires the optional `analysis` extra (`sqlglot>=30.40.0`) loaded lazily at plan or execution time:

```bash
uv add "airsql[analysis]"
# or
pip install "airsql[analysis]"
```

## CI Compilation & DAG Bundle Packaging

Compile your dbt project once in CI and package the compiled outputs inside a versioned Airflow DAG bundle alongside an optional `#67` `bundle_manifest.json`:

```bash
dbt compile --project-dir dbt_project --profiles-dir ci/profiles
```

Include these artifacts in your versioned bundle directory:

```text
bundle/
├── bundle_manifest.json
└── target/
    ├── manifest.json
    └── compiled/
        └── airsql_shop/
            └── models/
                ├── staging/
                │   └── stg_orders.sql
                └── marts/
                    └── fct_customer_orders.sql
```

The optional `#67` `bundle_manifest.json` pins the active bundle version and per-file SHA-256 digests, matching the schema in `tests/fixtures/dbt_project/bundle_manifest.json`:

```json
{
  "bundle_name": "airsql_shop",
  "bundle_version": "v1.0.0",
  "artifacts": {
    "target/manifest.json": {
      "sha256": "5913f229bb1acc408e995f3f2093b24ebdd54c76ccdab291321b4f1e1a130884"
    },
    "target/compiled/airsql_shop/models/staging/stg_orders.sql": {
      "sha256": "08ff13343675ea60183b36fe385240210e142ebea9d6bfb7d0df73be642cc8cc"
    },
    "target/compiled/airsql_shop/models/marts/fct_customer_orders.sql": {
      "sha256": "7b619b1c4208835c496f674e4388658c8c6d55691c2c8c2aa4dc006de7aea667"
    }
  }
}
```

## Quick Start: Same-Engine Two-Model DAG

The example below mirrors `examples/dbt_compiled_models_dag.py`: it loads a compiled dbt project (`stg_orders` as a `view` upstream of `fct_customer_orders` as a `table`), builds a `DbtTaskGraph`, wires `stg_orders >> fct_customer_orders`, and exposes canonical Airflow 3 Assets (`airsql://database/<conn_id>/<fq_table>`):

```python
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import DAG

from airsql.dbt import (
    DbtBuildConfig,
    DbtTaskGraph,
    build_dbt_tasks,
    load_dbt_project,
)

DBT_PROJECT_ROOT = Path('/opt/airflow/dags/bundles/airsql_shop')

# Optional explicit load when you want to inspect the validated graph before building tasks.
loaded_project = load_dbt_project(DBT_PROJECT_ROOT)

with DAG(
    dag_id='dbt_compiled_models_example',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule='@daily',
    catchup=False,
    tags=['airsql', 'dbt', 'example'],
) as dbt_compiled_models_dag:
    dbt_task_graph: DbtTaskGraph = build_dbt_tasks(
        loaded_project,
        config=DbtBuildConfig(
            conn_id='pg_analytics',
            verify_artifacts_at_runtime=True,
        ),
        dag=dbt_compiled_models_dag,
    )

# Inspect deterministic task IDs, topological order, and canonical Asset URIs:
# - default task_id_strategy='unique_id' -> 'model.airsql_shop.stg_orders', 'model.airsql_shop.fct_customer_orders'
# - stg_orders view >> fct_customer_orders table wired in dbt_task_graph.edges
stg_task = dbt_task_graph.task('model.airsql_shop.stg_orders')
fct_task = dbt_task_graph.task('model.airsql_shop.fct_customer_orders')
assert stg_task.asset_uri == 'airsql://database/pg_analytics/analytics.stg_orders'
assert (
    fct_task.asset_uri == 'airsql://database/pg_analytics/analytics.fct_customer_orders'
)
assert stg_task.asset_uri in fct_task.inlet_uris
```

You can also pass `DBT_PROJECT_ROOT` directly as a `str` or `Path` to `build_dbt_tasks(..., load_options=...)`, and optionally switch `task_id_strategy='model_name'` (with optional `task_id_prefix`) when model names are unique across your selected graph.

## Materialization Mapping, Retry & Serialization

Compiled dbt SQL files contain `SELECT` (or `WITH` / `VALUES`) query text. `build_dbt_tasks` maps each supported materialization directly to a native AirSQL operator without altering the underlying query logic:

| dbt `materialized` | Generated AirSQL Operator | Base Class & Mode | SQL Passed to Operator |
| --- | --- | --- | --- |
| `table` | `DbtTableModelOperator` | `SQLReplaceOperator` with `modes.Replace` (or `config.replace_mode`) | Untouched compiled `SELECT` SQL (or cross-engine planner execution when configured) |
| `view` | `DbtViewModelOperator` | `SQLToTableOperator` with `modes.ExecuteDDL()` | `build_view_ddl(compiled_sql, target_table, dialect=dialect)` (`CREATE OR REPLACE VIEW <quoted_target> AS\n<compiled_sql>`) |

- **Independent single-model retry:** Every dbt model becomes its own Airflow task (`DbtViewModelOperator` or `DbtTableModelOperator`). If `stg_orders` succeeds and `fct_customer_orders` fails, retrying `fct_customer_orders` re-verifies that task's artifacts and re-runs only `fct_customer_orders` without re-executing `stg_orders`.
- **Airflow 3 `DagSerialization`:** Both `DbtTableModelOperator` and `DbtViewModelOperator` override `get_serialized_fields()` to return `super().get_serialized_fields() | _DBT_SERIALIZED_FIELDS`, persisting all 12 `dbt_*` integrity attributes across scheduler serialization and worker deserialization:
  - `dbt_unique_id`, `dbt_materialized`, `dbt_project_root`, `dbt_manifest_path`, `dbt_compiled_path`, `dbt_manifest_sha256`, `dbt_compiled_sha256`, `dbt_expected_bundle_version`, `dbt_bundle_manifest`, `dbt_require_bundle_manifest_version`, `dbt_max_artifact_age_seconds`, and `dbt_verify_artifacts_at_runtime`.
  - Note that Airflow 3's `BaseSerialization._is_excluded` omits non-constructor attributes whose value is `None` (so unset optional fields such as `dbt_expected_bundle_version=None` are omitted cleanly during serialization while all populated fields and booleans are preserved).

## Freshness, Integrity & `#67` Bundle Verification

Use `DbtArtifactLoadOptions` (at parse/load time) and `DbtBuildConfig` (propagated into serialized operator metadata for task execution time) to enforce bundle alignment, SHA-256 digests, and artifact freshness:

| Option | Defined On | Default | Behavior |
| --- | --- | --- | --- |
| `bundle` | `DbtArtifactLoadOptions` | `None` | Active bundle object or context used with `resolve_active_bundle` (`#67`). |
| `bundle_manifest_path` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `None` | Path (relative to active bundle root) to `#67` `bundle_manifest.json` with per-artifact SHA-256 entries. |
| `expected_bundle_version` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `None` | Pins the expected bundle version; fails closed if active bundle, `bundle_manifest.json`, or dbt manifest disagrees (or has `None` version). |
| `require_bundle_manifest_version` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `False` | Requires `bundle_manifest.json` to declare a non-empty matching `bundle_version`. |
| `require_bundle_manifest_entries` | `DbtArtifactLoadOptions` | `False` | Requires `target/manifest.json` and every model's `compiled_path` to appear in `bundle_manifest.json` with a valid `sha256`. |
| `expected_manifest_sha256` | `DbtArtifactLoadOptions` | `None` | Pins the exact 64-character hex SHA-256 digest of `target/manifest.json`. |
| `expected_invocation_id` | `DbtArtifactLoadOptions` | `None` | Pins `metadata.invocation_id` in `target/manifest.json` to a specific CI run UUID. |
| `max_artifact_age_seconds` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `None` | Rejects missing/invalid `metadata.generated_at`, artifacts older than the threshold, and timestamps more than `60.0` seconds in the future. |
| `verify_source_checksums` | `DbtArtifactLoadOptions` | `'if_present'` | `'if_present'` checks `original_file_path` SHA-256 when metadata and raw `.sql` exist; `'always'` requires both; `'never'` skips source checksums. |
| `require_compiled_files` | `DbtArtifactLoadOptions` | `True` | Requires each model's `compiled_path` file on disk and verifies its normalized SQL equals `manifest.compiled_code`. |
| `verify_artifacts_at_runtime` | `DbtBuildConfig` | `True` | When `True`, `DbtTableModelOperator.execute` and `DbtViewModelOperator.execute` call `verify_dbt_runtime_artifacts` before `super().execute(context)`. |

At task execution time, both operators run `_verify_operator_artifacts(self, context)` -> `verify_dbt_runtime_artifacts(spec, context=context)` **before** calling `super().execute(context)`. If the worker's active bundle version, `bundle_manifest.json`, `manifest.json` digest, compiled `.sql` digest, or `max_artifact_age_seconds` drifts from parse time, the task fails closed before any SQL is executed.

## Cross-Engine Placement via `airsql.planner`

When a dbt `table` model joins sources across different connections or engines, configure `DbtCrossEngineModelConfig` so `airsql.planner` plans placement and movement from the SQL AST—**never** via regex or string substitution on `compiled_sql`.

Key `SOURCE_SCHEMAS` (and optional `source_stats`) by dbt source `unique_id`s; `airsql.dbt` automatically remaps each `unique_id` to its unquoted `sql_relation_key` matching the compiled SQL AST and fails closed on key collisions:

```python
from pathlib import Path

from airsql import Table
from airsql.dbt import (
    DbtBuildConfig,
    DbtCrossEngineModelConfig,
    build_dbt_tasks,
    load_dbt_project,
    plan_dbt_cross_engine_model,
)
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
)

DBT_CROSS_ENGINE_ROOT = Path('/opt/airflow/dags/bundles/cross_engine')
CROSS_ENGINE_MODEL_ID = 'model.airsql_cross.fct_customer_revenue'

PG_CUSTOMERS = Table(
    conn_id='pg_crm', table_name='public.customers', db_type='postgres'
)
BQ_ORDERS = Table(
    conn_id='bq_analytics',
    table_name='analytics.orders',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
BQ_CUSTOMER_REVENUE = Table(
    conn_id='bq_analytics',
    table_name='analytics.fct_customer_revenue',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

PG_CAPS = ConnectorCapabilities(
    conn_id='pg_crm', engine=EngineKind.POSTGRES, region='us-central1'
)
BQ_CAPS = ConnectorCapabilities(
    conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
)

SOURCE_SCHEMAS = {
    'source.airsql_cross.crm.customers': {
        'customer_id': 'bigint',
        'segment': 'text',
        'country': 'text',
        'email': 'text',
        'phone': 'text',
        'internal_notes': 'text',
    },
    'source.airsql_cross.analytics.orders': {
        'order_id': 'INT64',
        'customer_id': 'INT64',
        'status': 'STRING',
        'amount_usd': 'NUMERIC',
        'shipping_address': 'STRING',
        'promo_code': 'STRING',
    },
}

# Option 1 (#62): Staged GCS movement
STAGING_ROUTE = StagingRoute(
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

# Option 2 (#63): Federated Cloud SQL EXTERNAL_QUERY (zero physical GCS staging)
CLOUD_SQL_FEDERATION = FederationMapping(
    source_conn_id='pg_crm',
    target_conn_id='bq_analytics',
    federation_conn_id='projects/example-analytics/locations/us-central1/connections/cloudsql-crm',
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


def make_config(policy, *, staging_routes=(), federation_mappings=()):
    return DbtBuildConfig(
        conn_id='bq_analytics',
        project='example-analytics',
        location='us-central1',
        cross_engine_models={
            CROSS_ENGINE_MODEL_ID: DbtCrossEngineModelConfig(
                execution_engine=BQ_CAPS,
                source_bindings={
                    'source.airsql_cross.crm.customers': PG_CUSTOMERS,
                    'source.airsql_cross.analytics.orders': BQ_ORDERS,
                },
                destination=BQ_CUSTOMER_REVENUE,
                authored_dialect='bigquery',
                execution_dialect='bigquery',
                planner_policy=policy,
                source_schemas=SOURCE_SCHEMAS,
                endpoint_capabilities={'pg_crm': PG_CAPS, 'bq_analytics': BQ_CAPS},
                staging_routes=staging_routes,
                federation_mappings=federation_mappings,
            ),
        },
    )


loaded = load_dbt_project(DBT_CROSS_ENGINE_ROOT)
staged_cfg = make_config(STAGED_POLICY, staging_routes=(STAGING_ROUTE,))
federated_cfg = make_config(
    FEDERATED_POLICY, federation_mappings=(CLOUD_SQL_FEDERATION,)
)

# Offline SQLExecutionPlan inspection for both paths:
staged_plan = plan_dbt_cross_engine_model(
    loaded, CROSS_ENGINE_MODEL_ID, config=staged_cfg
)
federated_plan = plan_dbt_cross_engine_model(
    loaded, CROSS_ENGINE_MODEL_ID, config=federated_cfg
)

# Or explain directly from the built DbtTableModelOperator:
graph = build_dbt_tasks(loaded, config=staged_cfg)
op = graph.task(CROSS_ENGINE_MODEL_ID).operator
print(op.explain().explain())
print(federated_plan.explain())
```

> [!IMPORTANT]
> Cross-engine support is strictly `table`-only. Passing a `view` model in `cross_engine_models` or omitting `DbtCrossEngineModelConfig` when a model's `target_conn_id` differs from any upstream `Table.conn_id` fails closed with `UnsupportedDbtFeatureError`.

## Fail-Closed Validation & Exceptions

Every dbt interop exception inherits from `DbtInteropError`:

| Exception | Inherits From | Trigger Condition |
| --- | --- | --- |
| `UnsupportedDbtArtifactVersionError` | `DbtInteropError`, `ValueError` | Missing, non-string, malformed, `<v10`, or `>v12` `metadata.dbt_schema_version` URI. |
| `UnsupportedDbtFeatureError` | `DbtInteropError`, `ValueError` | Unsupported adapter dialect, `incremental`/`ephemeral`/`materialized_view`/custom materializations, `seed`/`snapshot`/`analysis`/Python models, hooks, forbidden/unapproved macros, enabled `test`/`operation` nodes, enforced contracts, uncompiled Jinja markers (`{{`, `{%`, `{#`), cross-engine `view` models, or mismatched upstream `conn_id`s without `DbtCrossEngineModelConfig`. |
| `StaleDbtArtifactError` | `DbtInteropError`, `ValueError` | Missing manifest or compiled `.sql` files, `compiled != True`, SQL drift vs `manifest.compiled_code`, empty/comment-only SQL, SHA-256 or `invocation_id` mismatch, `bundle_version` mismatch, missing `bundle_manifest.json` entries, expired `max_artifact_age_seconds`, or timestamps `> 60.0s` in the future. |
| `DbtSecurityBoundaryError` | `DbtInteropError`, `ValueError` | Path traversal (`..`) or symlink escaping permitted root, unterminated literals/comments, multi-statement `;` SQL, non-read leading statements, or any of the 17 disallowed parenthesized DDL/DML keywords (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `GRANT`, `REVOKE`, `COPY`, `CALL`, `EXECUTE`, `VACUUM`, `ATTACH`, `DETACH`, `PRAGMA`). |
| `DbtManifestError` | `DbtInteropError`, `ValueError` | Malformed JSON, missing/invalid required node fields, dependency cycles, unknown models in `cross_engine_models`, `task_id` collisions, or `source_schemas`/`source_stats` remap collisions. |

### Explicit Opt-Ins & Migrating dbt Tests

- **`DbtParseOptions.allowed_macros`:** Custom pure macros outside `SAFE_BUILTIN_MATERIALIZATION_MACROS` fail closed unless explicitly audited and listed in `allowed_macros`. Metadata-querying or side-effecting macros (`is_incremental`, `should_full_refresh`, Jinja-wrapped `this`, `run_query`, `statement(`, `adapter.*`, `load_relation`, `get_column_values`, `get_relations_by_prefix`, `get_relations_by_pattern`, `dbt_utils.star`, `run_started_at`, `invocation_id`) remain blocked even if added to `allowed_macros`.
- **`DbtParseOptions.allow_project_operations`:** Enabled `on-run-start` / `on-run-end` (`operation`) nodes fail closed by default unless `allow_project_operations=True` is passed explicitly.
- **`DbtParseOptions.ignore_dbt_tests`:** Enabled `test.*` nodes attached to selected models fail closed by default; pass `ignore_dbt_tests=True` to skip them (recording their IDs in `DbtManifestGraph.skipped_tests`) and migrate data-quality assertions to AirSQL `@sql.check` / `SQLCheckOperator` or `#88` staged validation (`staged_validation`).
- **Reserved `operator_kwargs`:** `DbtBuildConfig.operator_kwargs` raises `ValueError` if it attempts to override builder-managed keys, including `task_id`, `sql`, `output_table`, `ddl_output_table`, `mode`, `source_conn`, `source_table`, `sources`, `dag`, `inlets`, `outlets`, `_airsql_auto_outlets`, `dbt_metadata`, planner/execution keys, or any of the 12 `_DBT_SERIALIZED_FIELDS`.

## Related Documentation

- [dbt Compiled Model Interop Architecture](../architecture/dbt-interop.md)
- [Data Quality Checks (`@sql.check`)](query/check.md)
- [Planner API Reference](../reference/planner.md)
- [Examples](../examples/index.md)
