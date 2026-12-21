---
icon: lucide/git-compare
description: "Versioned, dependency-free SQLMesh interoperability contract (airsql_sqlmesh_contract_v1), ownership boundaries, interval semantics, and fail-closed parity matrix (#89)."
---

# SQLMesh Interoperability Contract

AirSQL integrates with SQLMesh through a **versioned, dependency-free build artifact** (`airsql_sqlmesh_contract_v1`) exported in an isolated CI/build environment and consumed at runtime by native AirSQL Airflow 3 operators (`SQLMeshModelOperator`, a subclass of `SQLReplaceOperator`).

## Motivation & Dependency Decoupling

### Why SQLMesh Cannot Share the Airflow Runtime

`sqlmesh 0.237.0` pins `sqlglot~=30.8.0`, whereas AirSQL's `[analysis]` extra requires `sqlglot>=30.40.0` (verified at `30.41.0` in the [Compatibility Matrix](../compatibility.md)). Installing both packages in the same Python environment creates an unresolvable dependency conflict.

Even without `[analysis]`, AirSQL keeps Airflow schedulers and workers completely isolated from SQLMesh and dbt:

- **Zero `sqlmesh` or `sqlglot` imports on AirSQL core, scheduler, and workers.** `airsql.sqlmesh.contract`, `airsql.sqlmesh.loader`, and `airsql.sqlmesh.builder` depend exclusively on the Python standard library and AirSQL core modules (`airsql.bundles`, `airsql.file`, `airsql.operators`, `airsql.table`).
- **Lazy build-time-only exporter.** `airsql.sqlmesh.exporter` (`export_sqlmesh_project`) imports `sqlmesh.core.context.Context` lazily inside the function body and raises `SQLMeshExporterUnavailableError` (`ImportError`) if executed without `sqlmesh` installed.
- **No dbt-like native manifest assumption and no coupled dependency graphs.** Unlike dbt's static `manifest.json`, SQLMesh's runtime planning relies on live gateway connections, environment pointers, and internal snapshot state tables. AirSQL never assumes a SQLMesh manifest or state database exists on workers, and never couples SQLMesh's snapshot/environment graph into Airflow's runtime scheduler. Instead, CI exports a self-contained, cryptographically verified `airsql_sqlmesh_contract_v1` JSON artifact plus pure rendered SQL files.

## Contract Schema (`airsql_sqlmesh_contract_v1`)

The contract format (`CONTRACT_VERSION = "airsql_sqlmesh_contract_v1"`) is defined in [`src/airsql/sqlmesh/contract.py`](https://github.com/1cadumagalhaes/airsql/blob/main/src/airsql/sqlmesh/contract.py) and parsed strictly by `parse_sqlmesh_contract` / `load_sqlmesh_contract` in [`src/airsql/sqlmesh/loader.py`](https://github.com/1cadumagalhaes/airsql/blob/main/src/airsql/sqlmesh/loader.py).

### Top-Level Fields

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `contract_version` | `string` | Yes | Must be `"airsql_sqlmesh_contract_v1"` (`SUPPORTED_CONTRACT_VERSIONS`). |
| `artifact_id` | `string` | Yes | Non-empty unique identifier for the exported build artifact. |
| `generated_at` | `string` (ISO-8601 UTC) | Yes | Timezone-aware UTC timestamp when the contract was exported. |
| `expires_at` | `string \| null` | No | Optional UTC expiration timestamp; must be strictly after `generated_at`. |
| `max_age_seconds` | `integer \| null` | No | Optional non-negative TTL in seconds from `generated_at`. |
| `bundle_name` | `string \| null` | No | Airflow DAG Bundle (`#67`) name metadata. |
| `bundle_version` | `string \| null` | No | Airflow DAG Bundle (`#67`) version pin checked on load and execution. |
| `source_metadata` | `object` | Yes | Provenance (`project_name`, `sqlmesh_version`, `sqlglot_version`, `git_sha`, `migrated_from_dbt`, `dbt_project_name`). |
| `environment` | `object` | Yes | Target environment (`name`, `gateway`, `dialect`, `default_catalog`, `default_schema`, `airflow_conn_id`). |
| `ownership` | `object` | Yes | Fail-closed ownership policy (`scheduling`, `snapshots`, `backfills`, `physical_naming`, `publication`, `allow_sqlmesh_state_mutation`). |
| `relations` | `array<object>` | Yes | Read-only upstream `external_source` and `sqlmesh_managed` relations. |
| `models` | `array<object>` | Yes | AirSQL-owned `FULL` SQL models to materialize as Airflow tasks. |
| `artifacts` | `object` | No (emitted by `to_dict()`) | Map of relative `rendered_sql_path` to `{"sha256": "<64-char hex>"}` for Airflow DAG Bundle manifest verification (`#67`). |

### Model & Relation Fields

- **`relations[]` (`SQLMeshRelationRef`):** `name`, `physical_name`, `ownership` (`"external_source"` or `"sqlmesh_managed"`), `access` (must be `"read_only"`), optional `gateway`, `dialect`, `project`, `location`, `snapshot_version`, and `managed_by_environment`.
- **`models[]` (`SQLMeshModelSpec`):** `name`, `physical_name`, `kind` (must be `"FULL"`), `language` (must be `"sql"`), `ownership` (must be `"airsql_owned"`), `task_id`, `gateway`, `dialect`, `project`, `location`, `rendered_sql`, `rendered_sql_path`, `rendered_sql_sha256`, `depends_on`, `sources`, `interval` (`unit`, `cron`, `start_date`, `end_date`, `boundary_mode`, `sql_interval_params`), `audits`, `macros`, `pre_statements`, `post_statements`, `python_env_keys`, `description`, and `columns`.

### Integrity, Freshness, and Path Traversal Protections

1. **SHA-256 verification:** Every model requires a 64-character lowercase hexadecimal `rendered_sql_sha256`. Both `load_sqlmesh_contract` and `SQLMeshModelOperator._prepare_execution_sql` verify `sha256_text(sql_text)` against `rendered_sql_sha256`. When both `rendered_sql` and `rendered_sql_path` are present, their text must match byte-for-byte. The `artifacts` map mirrors `rendered_sql_path -> {"sha256": ...}` for compatibility with `airsql.bundles.load_bundle_manifest` (`#67`).
2. **Freshness and TTL (`validate_artifact_freshness`):**
   - Rejects future-dated artifacts whose `generated_at` exceeds `now + max_future_skew_seconds` (`DEFAULT_MAX_FUTURE_SKEW_SECONDS = 300`).
   - Rejects expired artifacts when `now >= expires_at`.
   - When `artifact.max_age_seconds` or runtime `override_max_age_seconds` is provided, enforces `(now - generated_at) <= min(ttls)`. Failures raise `SQLMeshStaleArtifactError`.
3. **Path traversal protections:**
   - `_resolve_model_sql_path` rejects absolute paths, `..` segments, and any resolved path escaping `sql_root` (`SQLMeshContractError`) or the active Airflow DAG bundle root (`BundlePathTraversalError`).
   - When an `ActiveBundle` is active, `load_sqlmesh_contract` also verifies that `sql_root` stays inside `bundle_root`.
   - `exporter` validates `contract_filename` and output SQL targets so exports cannot write outside `output_dir`.

## Ownership Boundary Matrix

AirSQL enforces a strict boundary between upstream tables, read-only SQLMesh-managed tables, and AirSQL-materialized models.

### Relation & Model Ownership Classes

| Class | Scope | Access in AirSQL | Materialized by | Asset URI |
| --- | --- | --- | --- | --- |
| `external_source` | Raw/upstream tables in `relations[]` | `read_only` | External system | `airsql://database/<conn_id>/<fq_table>` |
| `sqlmesh_managed` | Tables still managed by SQLMesh (e.g., incremental or SCD Type 2 models) in `relations[]` | Strictly `read_only` | External SQLMesh CI/runner | `airsql://database/<conn_id>/<fq_table>` |
| `airsql_owned` | Exported `FULL` SQL models in `models[]` | Read/write target (`SQLReplaceOperator`) | AirSQL (`SQLMeshModelOperator`) | `airsql://database/<conn_id>/<fq_table>` |

### Ownership Policy Invariants (`SQLMeshOwnershipPolicy`)

| Policy field | Required value | Rejected values | Failure class |
| --- | --- | --- | --- |
| `scheduling` | `"airsql"` | `"sqlmesh"` or anything else | `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `snapshots` | `"none"` or `"airsql"` | `"sqlmesh"` | `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `backfills` | `"airsql"` | `"sqlmesh"` or anything else | `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `physical_naming` | `"explicit_physical"` or `"airsql_logical"` | `"sqlmesh_versioned"` (forbidden), unknown values | `SQLMeshOwnershipViolationError` (for `sqlmesh_versioned`) / `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `publication` | `"airsql_owned"` | `"sqlmesh_managed"` | `SQLMeshOwnershipViolationError` |
| `allow_sqlmesh_state_mutation` | `false` | `true` or non-bool | `SQLMeshOwnershipViolationError` |

### Forbidden SQLMesh Internal & Versioned Tables

AirSQL explicitly forbids targeting, reading/writing as targets, or mutating any SQLMesh internal state table or versioned snapshot table (`is_sqlmesh_internal_table` + `validate_not_managed_or_internal_target`):

- `sqlmesh._snapshots`
- `sqlmesh._environments`
- `sqlmesh._intervals`
- `sqlmesh._versions`
- `sqlmesh._auto_restatements`
- Any relation in a `sqlmesh` schema segment (`*.sqlmesh.*`) or any `sqlmesh__*` versioned physical table name

Any model `physical_name` colliding with a `sqlmesh_managed` relation or an internal `sqlmesh.*` / `sqlmesh__*` table raises `SQLMeshOwnershipViolationError`. Any rendered SQL containing non-`SELECT`/`WITH` statements or DDL/DML referencing `sqlmesh.` or `sqlmesh__` also raises `SQLMeshOwnershipViolationError`.

## Interval Boundary Semantics

SQLMesh's `@end_ds` macro represents an **inclusive** end date, whereas Airflow schedules tasks over **half-open** intervals `[data_interval_start, data_interval_end)`.

During export, `airsql.sqlmesh.exporter` substitutes sentinel dates passed to `model.render_query(...)` into canonical Jinja parameters, and at task execution time `compute_interval_variables` validates Airflow's `[data_interval_start, data_interval_end)` window and computes:

| AirSQL Parameter | Format / Definition | Example for `[2026-01-15T00:00:00Z, 2026-01-16T00:00:00Z)` |
| --- | --- | --- |
| `start_ts` | `start_utc.strftime('%Y-%m-%dT%H:%M:%SZ')` | `2026-01-15T00:00:00Z` |
| `end_ts` | `end_utc.strftime('%Y-%m-%dT%H:%M:%SZ')` | `2026-01-16T00:00:00Z` |
| `start_ds` | `start_utc.strftime('%Y-%m-%d')` | `2026-01-15` |
| `end_ds` | `end_utc.strftime('%Y-%m-%d')` (exclusive bound date) | `2026-01-16` |
| `end_ds_inclusive` | `(end_utc - timedelta(microseconds=1)).strftime('%Y-%m-%d')` | `2026-01-15` |
| `execution_ds` | Alias for `start_ds` | `2026-01-15` |
| `execution_ts` | Alias for `start_ts` | `2026-01-15T00:00:00Z` |

### Unit Alignment & Bound Enforcement

When `SQLMeshBuildOptions.enforce_interval_boundaries=True` (default) and a model defines an `interval`:

1. Both `data_interval_start` and `data_interval_end` must be present, timezone-aware, and satisfy `start_utc < end_utc`.
2. `start_utc` must be `>=` the model's `start_date` (UTC midnight for `YYYY-MM-DD`), and `end_utc` must be `<=` the model's `end_date` (UTC midnight `+ 1 day` for `YYYY-MM-DD`).
3. Interval `unit` (`hour`, `day`, `month`) alignment is enforced:
   - `hour`: minute, second, microsecond must equal `0` on both bounds.
   - `day`: hour, minute, second, microsecond must equal `0` (UTC midnight) on both bounds.
   - `month`: day must equal `1` and time must be UTC midnight on both bounds.

## dbt-to-SQLMesh Migration Fixture

The repository includes a complete end-to-end migration fixture in `tests/fixtures/sqlmesh_project/`:

| Stage | Fixture Path | Role |
| --- | --- | --- |
| 1. Original dbt models | `tests/fixtures/sqlmesh_project/dbt_origin/stg_orders.sql`, `daily_customer_revenue.sql` | Source dbt models using `{{ config(materialized='table') }}`, `{{ source(...) }}`, `{{ ref(...) }}`, and `{{ var(...) }}`. |
| 2. SQLMesh models | `tests/fixtures/sqlmesh_project/config.yaml`, `models/stg_orders.sql`, `models/daily_customer_revenue.sql` | Translated `FULL` SQLMesh models (`dialect postgres`, `cron '@daily'`, `start '2026-01-01'`) using `@start_ts`, `@end_ts`, `@start_ds`, `@end_ds`. |
| 3. Exported contract & SQL | `tests/fixtures/sqlmesh_project/exported/sqlmesh_contract.json`, `exported/rendered/analytics__stg_orders.sql`, `exported/rendered/analytics__daily_customer_revenue.sql` | Validated `airsql_sqlmesh_contract_v1` artifact (`bundle_version: "2026.01.15-rev1"`, `migrated_from_dbt: true`, `dbt_project_name: "commerce_dbt"`), read-only `raw.orders` (`external_source`) and `sqlmesh_managed.customer_segments` (`analytics.customer_segments`, `sqlmesh_managed`), plus SHA-256-indexed SQL files using `{{ start_ts }}`, `{{ end_ts }}`, `{{ start_ds }}`, `{{ end_ds_inclusive }}`. |
| 4. Golden verification output | `tests/fixtures/sqlmesh_project/exported/reference_expected_output.json` | Seed rows for `raw.orders` and `analytics.customer_segments`, active interval `[2026-01-15T00:00:00Z, 2026-01-16T00:00:00Z)`, execution order `["analytics.stg_orders", "analytics.daily_customer_revenue"]`, and exact expected output rows. |
| 5. Airflow DAG tasks & Assets | `examples/sqlmesh_compiled_models_dag.py` | Builds `sqlmesh__analytics__stg_orders >> sqlmesh__analytics__daily_customer_revenue` (`SQLMeshModelOperator`) with canonical Asset URIs `airsql://database/pg_analytics/raw.orders`, `airsql://database/pg_analytics/analytics.customer_segments`, `airsql://database/pg_analytics/analytics.stg_orders`, and `airsql://database/pg_analytics/analytics.daily_customer_revenue`. |

## Version Matrix

| Component | AirSQL Worker / Scheduler Runtime | Isolated SQLMesh Build / CI Environment |
| --- | --- | --- |
| Python | `>= 3.12` | `>= 3.12` |
| Apache Airflow | `>= 3.3.1` (verified `3.4.1`) | Not required |
| `airsql` | `0.24.0` | `0.24.0` (used for `python -m airsql.sqlmesh.exporter`) |
| `sqlmesh` | **Zero (`0`) — must not be installed** | `0.237.0` (`uv run --no-project --with "sqlmesh==0.237.0"`) |
| `dbt` | **Zero (`0`) — not required** | Optional only if migrating/validating dbt sources separately |
| `sqlglot` | Optional (`>= 30.40.0`, verified `30.41.0` for `airsql[analysis]` only) | `~= 30.8.0` (pinned transitively by `sqlmesh 0.237.0`) |

## Parity Gaps & Fail-Closed Error Matrix

AirSQL fails closed at export, load, DAG-build, and task-execution time whenever a SQLMesh feature or artifact invariant falls outside the contract.

> **Note:** `SQLMeshUnsupportedFeatureError` sets `.feature_code`, `.model_name`, and `.remediation`. Dedicated contract, freshness, bundle, interval, ownership, and path-traversal exceptions are distinct subclasses of `SQLMeshInteropError` without `.feature_code`.

| Category / Condition | AirSQL Error Class | `feature_code` | Remediation |
| --- | --- | --- | --- |
| Incremental models (`INCREMENTAL_BY_TIME_RANGE`, `INCREMENTAL_BY_UNIQUE_KEY`, `INCREMENTAL_BY_PARTITION`, `INCREMENTAL_UNMANAGED`) | `SQLMeshUnsupportedFeatureError` | `unsupported_model_kind` | Convert to `FULL` SQL models or keep in SQLMesh and expose as `sqlmesh_managed` (`read_only`). |
| SCD Type 2 models (`SCD_TYPE_2`, `SCD_TYPE_2_BY_TIME`, `SCD_TYPE_2_BY_COLUMN`) | `SQLMeshUnsupportedFeatureError` | `unsupported_model_kind` | Keep SCD Type 2 models in SQLMesh and expose as `sqlmesh_managed` (`read_only`). |
| Other non-`FULL` kinds (`VIEW`, `SEED`, `EMBEDDED`, `EXTERNAL`, `PYTHON`, `CUSTOM`, `MANAGED`) | `SQLMeshUnsupportedFeatureError` | `unsupported_model_kind` | Export models with `kind = 'FULL'` or reference externally managed relations as `external_source` / `sqlmesh_managed`. |
| Python language models (`language='python'` / `is_python=True`) | `SQLMeshUnsupportedFeatureError` | `unsupported_language` | Rewrite as pure SQL `FULL` models or native Airflow Python tasks. |
| Model audits (`audits=[...]`) | `SQLMeshUnsupportedFeatureError` | `unsupported_audit` | Replace SQLMesh audits with downstream AirSQL `@sql.check` tasks. |
| Unrendered macros, Jinja control flow (`{% ... %}`), unmatched `{{`/`}}`, `@def`/`@start_ds`/etc., dbt macros (`ref`, `source`, `config`, `var`, `this`), or disallowed Jinja variables | `SQLMeshUnsupportedFeatureError` | `unsupported_macro` | Fully render all SQLMesh/dbt macros during export; permit only `SUPPORTED_SQL_INTERVAL_PARAMS`. |
| Non-`SELECT`/`WITH` statements or DDL/DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `DROP`, `ALTER`, `TRUNCATE`, `CREATE`, etc.) | `SQLMeshUnsupportedFeatureError` | `unsupported_statement` | Export a single read-only `SELECT` or `WITH` query; AirSQL handles replacement writes. |
| `pre_statements` / `post_statements` hooks | `SQLMeshUnsupportedFeatureError` | `unsupported_hook_statements` | Move setup/teardown SQL into separate AirSQL `@sql.ddl` or operator tasks. |
| `python_env_keys` | `SQLMeshUnsupportedFeatureError` | `unsupported_python_env` | Inline constants into rendered SQL before export. |
| Unsupported SQL dialects (anything outside `postgres`/`postgresql`, `bigquery`, `trino`, `duckdb`) | `SQLMeshUnsupportedFeatureError` | `unsupported_dialect` | Target one of `postgres`, `bigquery`, `trino`, or `duckdb`. |
| Stale, expired, or future-skewed artifact (`> 300s` skew, `now >= expires_at`, or age `> max_age_seconds`) | `SQLMeshStaleArtifactError` | `—` | Re-run CI export to generate a fresh contract artifact. |
| DAG Bundle (`#67`) version mismatch, missing `bundle_version` when `require_bundle_version=True`, or unversioned active bundle | `SQLMeshBundleMismatchError` | `—` | Re-export contract with the matching `--bundle-version` and deploy matching DAG bundle revision. |
| Interval boundary violation (missing/naive/misaligned/inverted `data_interval_start`/`end`, outside `start_date`/`end_date`, `end_date <= start_date`) | `SQLMeshIntervalBoundaryError` | `—` | Align DAG `schedule` and `start_date`/`end_date` to the model's `unit` (`hour`/`day`/`month`) and UTC bounds. |
| Unsupported interval `unit`, `boundary_mode != 'half_open'`, or unknown `sql_interval_params` | `SQLMeshUnsupportedFeatureError` | `unsupported_interval_semantics` | Use `unit` in `{hour, day, month}`, `boundary_mode='half_open'`, and only supported interval params. |
| Ownership violation (`allow_sqlmesh_state_mutation=True`, `publication != 'airsql_owned'`, `physical_naming='sqlmesh_versioned'`, relation `access != 'read_only'`, targeting `sqlmesh.*`/`sqlmesh__*` or `sqlmesh_managed` tables, target drift on reload, or disallowed statement referencing `sqlmesh.`/`sqlmesh__`) | `SQLMeshOwnershipViolationError` | `—` | Keep `allow_sqlmesh_state_mutation=false`, `publication='airsql_owned'`, non-versioned targets, and write only to `airsql_owned` tables. |
| Unsupported ownership mode (`scheduling != 'airsql'`, `backfills != 'airsql'`, `snapshots='sqlmesh'`, unknown `physical_naming`) | `SQLMeshUnsupportedFeatureError` | `unsupported_ownership` | Delegate scheduling/backfills to AirSQL (`'airsql'`) and set `snapshots='none'` or `'airsql'`. |
| Malformed JSON/schema, SHA-256 mismatch, inline/file SQL mismatch, cyclic or missing model dependencies, forbidden `operator_kwargs` | `SQLMeshContractError` | `—` | Re-export a clean contract without manual edits to rendered SQL or digests. |
| Path traversal outside `sql_root` or Airflow DAG bundle root | `BundlePathTraversalError` / `SQLMeshContractError` | `—` | Ensure `rendered_sql_path` is relative and inside the bundle/contract directory. |
| Calling `export_sqlmesh_project` without `sqlmesh` installed | `SQLMeshExporterUnavailableError` | `—` | Run exporter inside isolated CI/build environment (`uv run --no-project --with "sqlmesh==0.237.0"`). |

## Related Pages

- [SQLMesh Usage Guide](../usage/sqlmesh.md) — CI export workflow, Airflow 3 DAG wiring, and migration guide
- [Compatibility Matrix](../compatibility.md) — Verified Python, Airflow, and `sqlglot` versions
- [Examples](../examples/index.md) — End-to-end Airflow 3 DAG examples including SQLMesh compiled models
