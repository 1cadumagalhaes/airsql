---
icon: lucide/git-branch
description: "Architecture decision and security boundary for AirSQL's optional compiled dbt artifact consumer (airsql.dbt, #52 and #68): Go/No-Go decision, manifest version gate, DagRun bundle freshness, SQL security scanner, cross-engine placement via airsql.planner, and fail-closed contract."
---

# dbt Interoperability: Compiled Artifact Consumer

This architecture decision records AirSQL's evaluation of dbt interoperability (`#52`) and documents the design implemented in `src/airsql/dbt/` (`#68`). Rather than embedding or shelling out to `dbt-core`, `airsql.dbt` consumes CI-compiled dbt artifacts (`target/manifest.json` and `target/compiled/**`) and turns supported `table` and `view` models into native Airflow 3 AirSQL operators.

## Executive Summary & Explicit Go / No-Go Decision

AirSQL adopts a **Conditional GO** for a bounded, optional compiled-artifact consumer and an explicit **NO-GO** for worker-side or parse-time `dbt` execution.

| Decision | Scope | Rationale |
| --- | --- | --- |
| **Conditional GO** | Optional `airsql.dbt` compiled-artifact consumer for `table` and `view` models on Airflow 3 | Zero runtime `dbt` or `cosmos` dependencies on workers, zero parse-time warehouse or subprocess I/O, native AirSQL Asset/OpenLineage lineage, independent per-model retries, fail-closed validation, and AST-based cross-engine planning via `airsql.planner`. |
| **NO-GO** | Installing or invoking `dbt-core` on every Airflow worker | Couples worker images and dependency resolution to dbt adapter packages, adds subprocess/CLI lifecycle overhead per task, and bypasses AirSQL's planner, Asset URI, and staged-validation contracts. |
| **NO-GO** | Running `dbt compile` during Airflow DAG parsing | Violates Airflow parse-time isolation by introducing warehouse/network metadata queries, Jinja compilation latency, and non-deterministic DAG shapes on scheduler/DAG-processor pods. |
| **NO-GO** | Rewriting arbitrary compiled SQL via regex or string substitution | Fragile under quoting, CTEs, subqueries, and cross-dialect semantics; cross-engine SQL must go through `airsql.planner` AST analysis and dialect guards. |
| **NO-GO** | Silently approximating unsupported dbt features | Incrementals, hooks, custom materializations, side-effecting macros, and dbt tests (`test.*`) are rejected fail-closed so unsupported semantics never turn into silent data corruption. |

### Conditions Required for the GO

The **GO** holds strictly when all six boundaries below are enforced simultaneously:

1. Only schema-gated `manifest.json` versions (`v10`, `v11`, `v12`) and supported AirSQL dialects (`postgres`, `bigquery`, `duckdb`, `trino`) are accepted.
2. Artifacts are compiled once in CI, shipped with the DAG bundle, and re-verified at task execution time (`execute()`) before running SQL.
3. Compiled SQL passes root/symlink confinement, Jinja-absence checks, and a single-statement read-only SQL scanner.
4. Only `table` (`SQLReplaceOperator`) and `view` (`SQLToTableOperator` with `modes.ExecuteDDL()`) materializations are executed.
5. Cross-engine models are `table`-only, explicitly configured with `DbtCrossEngineModelConfig`, and planned by `airsql.planner.plan_cross_engine_sql`.
6. Any unsupported resource, config key, macro, or test node fails closed during manifest parsing or DAG build.

## Supported `manifest.json` Schema Versions (Version Gate)

`parse_manifest_schema_version` (`src/airsql/dbt/manifest.py`) enforces a strict URI regex gate before reading nodes or building tasks:

```text
^https://schemas\.getdbt\.com/dbt/manifest/v(?P<version>[1-9][0-9]*)\.json$
```

- **Accepted schema versions:** `SUPPORTED_MANIFEST_SCHEMA_VERSIONS = frozenset({10, 11, 12})`.
  - **v11 / v12:** reads `raw_code` and `compiled_code`.
  - **v10 compatibility:** `_parse_code_field` reads `raw_code` / `compiled_code` first and falls back to v10's `raw_sql` / `compiled_sql` when the newer keys are absent.
- **Rejected inputs:** non-string values, malformed URIs, `<v10` manifests, and `>v12` manifests immediately raise `UnsupportedDbtArtifactVersionError`.
- **Supported adapters (`SUPPORTED_ADAPTER_DIALECTS`):** only `postgres`, `postgresql` (normalized to `'postgres'`), `bigquery`, `duckdb`, and `trino` are accepted. Any other `metadata.adapter_type` raises `UnsupportedDbtFeatureError`.

## Artifact Freshness & Version Pairing (Reusing `#67` DagRun Bundles)

In the supported workflow, CI runs `dbt compile` once and ships `target/manifest.json`, `target/compiled/**`, and an optional `#67` `bundle_manifest.json` inside the versioned Airflow DAG bundle (`src/airsql/bundles.py`).

### Reuse of `#67` Bundle Primitives

`src/airsql/dbt/loader.py` delegates bundle resolution and manifest loading directly to `airsql.bundles`:

- `resolve_active_bundle` -> returns an immutable `ActiveBundle` with the resolved bundle root and active version.
- `load_bundle_manifest` -> loads `BundleManifest` with per-artifact `sha256` entries (`tests/fixtures/dbt_project/bundle_manifest.json` shows this structure).
- Bundle exceptions (`BundlePathTraversalError`, `BundleVersionMismatchError`, `BundleArtifactMismatchError`, `BundleResourceNotFoundError`, `BundleResolutionError`) are translated by `_translate_bundle_errors` into `DbtSecurityBoundaryError` or `StaleDbtArtifactError` while preserving the exception cause (`raise ... from exc`).

### Parse-Time Integrity and Freshness Gates

`load_dbt_project` (`DbtArtifactLoadOptions`) enforces seven layered checks before returning `LoadedDbtProject`:

| Gate | Configuration / Mechanism | Fail-Closed Behavior (`StaleDbtArtifactError` / `DbtManifestError`) |
| --- | --- | --- |
| **Bundle version alignment** | `expected_bundle_version`, `active_bundle.version`, `bundle_manifest.bundle_version`, and dbt manifest `bundle_version` (root or `metadata.bundle_version`) | Any disagreement raises `StaleDbtArtifactError`. Setting `expected_bundle_version` fails closed when `active_bundle.version is None` or when neither an active bundle nor manifest `bundle_version` is present. `require_bundle_manifest_version=True` requires `bundle_manifest.json` to declare a matching version. |
| **SHA-256 verification** | `expected_manifest_sha256` and `bundle_manifest.artifacts` (`require_bundle_manifest_entries`) | Validates `target/manifest.json` and every `compiled_path` file against SHA-256 digests. When `require_bundle_manifest_entries=True`, missing entries or entries without a `sha256` field raise `StaleDbtArtifactError`. |
| **Compiled file vs manifest equality** | `_read_compiled_model_sql` (`_normalize_sql`) | Normalizes `\r\n` to `\n` and trims outer whitespace; rejects any model where the compiled SQL file disagrees with `manifest.compiled_code`, where `compiled` is not `True`, or where `compiled_path` is missing under `require_compiled_files=True`. |
| **Source checksum verification** | `verify_source_checksums: ChecksumMode` (`'if_present'`, `'always'`, `'never'`) | `'if_present'` (default) verifies SHA-256 against `original_file_path` when both checksum metadata and raw file exist, allowing bundles that omit `models/`. `'always'` requires both `sha256` metadata and the raw `.sql` file on disk. `'never'` skips source checksum checks. |
| **Invocation pinning** | `expected_invocation_id` | Rejects manifests whose `metadata.invocation_id` does not match the pinned CI run UUID. |
| **Artifact age & clock skew** | `max_artifact_age_seconds` and `_MAX_FUTURE_SKEW_SECONDS = 60.0` | Rejects missing or non-ISO `metadata.generated_at`, artifacts older than `max_artifact_age_seconds`, and timestamps more than `60.0` seconds in the future. |

### Runtime Re-Verification Across DagRun Retries

Airflow can parse a DAG on one deployment and execute or retry a task on a worker carrying a newer or mismatched bundle. Both `DbtTableModelOperator` and `DbtViewModelOperator` eliminate silent drift by re-verifying artifacts at runtime:

1. **Flat JSON-safe operator attributes:** `_assign_dbt_metadata` attaches twelve `dbt_*` fields (`_DBT_SERIALIZED_FIELDS` in `src/airsql/dbt/builder.py`) to each operator instance (`dbt_unique_id`, `dbt_materialized`, `dbt_project_root`, `dbt_manifest_path`, `dbt_compiled_path`, `dbt_manifest_sha256`, `dbt_compiled_sha256`, `dbt_expected_bundle_version`, `dbt_bundle_manifest`, `dbt_require_bundle_manifest_version`, `dbt_max_artifact_age_seconds`, and `dbt_verify_artifacts_at_runtime`).
2. **Safe Airflow 3 serialization:** Both operators override `@classmethod def get_serialized_fields(cls) -> frozenset[str]` to union `super().get_serialized_fields() | _DBT_SERIALIZED_FIELDS` without mutating `BaseOperator.__serialized_fields`. Note that Airflow 3's `BaseSerialization._is_excluded` omits `None`-valued attributes that are not constructor parameters; non-`None` `dbt_*` values (such as digests, paths, and pinned versions) are preserved in the serialized DAG payload, while `None`-valued optional fields (such as an unset `dbt_expected_bundle_version`) are simply omitted as default `None`.
3. **Pre-execution guard:** Both `DbtTableModelOperator.execute(context)` and `DbtViewModelOperator.execute(context)` invoke `_verify_operator_artifacts(self, context)` -> `verify_dbt_runtime_artifacts(spec, context=context)` **before** calling `super().execute(context)`. If the worker's bundle version, `bundle_manifest.json`, `manifest.json` SHA-256, compiled SQL SHA-256, or `max_artifact_age_seconds` no longer matches the parsed snapshot, execution fails closed before any SQL reaches the warehouse.

## Security Boundary for Trusted Compiled SQL

**Trust model:** AirSQL treats compiled dbt SQL as **trusted CI-produced code**, never as untrusted end-user input. Even so, `airsql.dbt` enforces defense-in-depth at both load time and operator construction time to catch misconfigured CI jobs, path escapes, or accidentally uncompiled templates.

- **Root & symlink confinement (`DbtSecurityBoundaryError`):** `_resolve_contained_path` resolves `Path.resolve()` and checks `is_relative_to(resolved_root)` on `manifest_path`, `compiled_path`, `original_file_path`, and any relative `project_root` under an `ActiveBundle`. Path traversals (`..`) and symlinks escaping the permitted root fail immediately.
- **Single-statement read-only SQL validation (`validate_compiled_sql_security`):** `_scan_compiled_sql` walks the compiled SQL with a lexer-aware scanner that respects `--` line comments, nested `/* ... */` block comments, `'...'` single-quoted literals, `"..."` double-quoted identifiers, `` `...` `` backtick identifiers, and PostgreSQL/DuckDB `$tag$...$tag$` dollar-quoted literals:
  - Rejects empty or comment-only SQL (`StaleDbtArtifactError`).
  - Rejects unterminated comments or literals, multiple `;` statements, and any tokens following a trailing `;` (`DbtSecurityBoundaryError`).
  - Allows only `SELECT`, `WITH`, `VALUES`, or `(` (`_ALLOWED_LEADING_TOKENS`) as the first non-trivia token; any non-read leading keyword (DDL/DML) fails with `DbtSecurityBoundaryError`.
  - Inspects tokens immediately after `(` (`_check_disallowed_paren_keyword`) to block parenthesized DDL/DML and writable CTEs across **17 disallowed keywords** (`_DISALLOWED_PAREN_KEYWORDS`): `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `GRANT`, `REVOKE`, `COPY`, `CALL`, `EXECUTE`, `VACUUM`, `ATTACH`, `DETACH`, `PRAGMA`.
- **Uncompiled Jinja blocking:** Before scanning SQL tokens, `validate_compiled_sql_security` rejects any occurrence of `{{`, `{%`, or `{#` (`_JINJA_MARKERS`) **anywhere** in the SQL string — including inside comments or string literals — raising `UnsupportedDbtFeatureError`. This blocks both uncompiled dbt macros and accidental Airflow Jinja server-side template injection (SSTI).
- **Dialect-safe `build_view_ddl` without SQL mutation:** For `view` models, `build_view_ddl` wraps the untouched `compiled_sql` in `CREATE OR REPLACE VIEW <target> AS\n<compiled_sql>` while validating every identifier segment via `_validate_identifier_segment` (rejecting empty/whitespace segments, backticks, and ASCII control characters `< 32` or `127`) and quoting per dialect (backticks for BigQuery; escaped double quotes `""` for Postgres, DuckDB, and Trino).
- **Reserved operator kwargs (`_RESERVED_OPERATOR_KWARGS`):** `DbtBuildConfig.operator_kwargs` rejects overrides for builder-managed keys — including `task_id`, `sql`, `output_table`, `ddl_output_table`, `mode`, `inlets`, `outlets`, `_airsql_auto_outlets`, `dbt_metadata`, all `_DBT_SERIALIZED_FIELDS`, and planner/execution keys — preventing accidental lineage tampering or runtime verification bypass.

## `SELECT` Text vs Materialization Semantics & Retry Behavior

Compiled dbt files under `target/compiled/**` contain pure `SELECT` (or `WITH` / `VALUES`) query text, whereas dbt's adapter macros normally wrap that query in materialization DDL/DML at runtime. AirSQL maps the two supported materializations directly to native AirSQL operators:

| dbt `materialized` | AirSQL Operator & Base Class | Execution Mode | SQL Passed to Operator | Parse-Time Hook I/O |
| --- | --- | --- | --- | --- |
| `table` | `DbtTableModelOperator` (`SQLReplaceOperator`) | `modes.Replace` (or configured `replace_mode`) | Untouched compiled `SELECT` text (or cross-engine plan execution) | Zero (`db_type=dialect` set explicitly) |
| `view` | `DbtViewModelOperator` (`SQLToTableOperator`) | `modes.ExecuteDDL()` | `build_view_ddl(compiled_sql, target_table, dialect=dialect)` | Zero (`db_type=dialect` set explicitly) |

- **Canonical Asset URIs (`airsql://database/<conn_id>/<fq_table>`):** `_build_table` constructs `Table(..., db_type=dialect)` explicitly so `Table.get_asset_uri()` and AirSQL's `inlets`/`outlets` emit canonical Airflow 3 Asset URIs (`DbtModelTask.asset_uri` and `DbtModelTask.inlet_uris`) with **zero `BaseHook.get_connection` I/O at DAG parse time**.
- **Independent single-model retries:** Each dbt model becomes an independent Airflow task wired by topological edges (`upstream.operator >> downstream`, verified against `parent_map`). Because upstream `view` tasks (`DbtViewModelOperator`) and downstream `table` tasks (`DbtTableModelOperator`) are separate Airflow tasks, retrying a failed downstream `table` model (such as `fct_customer_orders` after `stg_orders` succeeded) re-verifies that task's artifacts and re-executes only the failed `table` model without re-running upstream `view` models (covered in `tests/test_dbt_interop.py`).

## Two-Engine Cross-Engine Placement via `airsql.planner` (NO String Substitution)

Same-engine dbt models execute directly on their target `conn_id`. When a dbt `table` model reads from sources on different connections or engines, AirSQL routes it through `airsql.planner` **without regex or string substitution** on `compiled_sql`.

### Motivating Example (`tests/fixtures/dbt_project/cross_engine/` & `examples/dbt_compiled_models_dag.py`)

The bundled cross-engine fixture defines `model.airsql_cross.fct_customer_revenue`, which joins PostgreSQL `public.customers` (`conn_id='pg_crm'`) with BigQuery `analytics.orders` (`conn_id='bq_analytics'`) and materializes the result into BigQuery `analytics.fct_customer_revenue` (`conn_id='bq_analytics'`):

```sql
SELECT
    c.customer_id,
    c.segment,
    SUM(o.amount_usd) AS total_revenue_usd,
    COUNT(*) AS order_count
FROM `example-analytics.crm_external.customers` AS c
INNER JOIN `example-analytics.analytics.orders` AS o
    ON c.customer_id = o.customer_id
WHERE c.country = 'BR'
  AND o.status = 'paid'
GROUP BY c.customer_id, c.segment
```

### Separation of Responsibilities

1. **Dependency resolution (`src/airsql/dbt/manifest.py`):** `manifest.json`'s `depends_on.nodes` and `parent_map` establish model/source lineage and topological Airflow task edges.
2. **Placement & movement planning (`airsql.planner.plan_cross_engine_sql`):** `plan_dbt_cross_engine_model` and `build_dbt_tasks` pass the untouched `compiled_sql` plus `DbtCrossEngineModelConfig` into `CrossEnginePlanRequest` to produce an offline `SQLExecutionPlan`.
3. **Physical execution (`execute_cross_engine_materialization`):** At task runtime, `SQLReplaceOperator.execute(context)` executes the planned route — staging or federating remote sources and publishing to `destination` without ever mutating the original compiled file with ad-hoc regexes.

### AST Binding, Pruning, Pushdown, and Movement Modes

When bridging dbt metadata into `airsql.planner`:

- **AST-based relation binding & key remapping:** `DbtSourceNode.sql_relation_key(dialect)` and `DbtModelNode.sql_relation_key(dialect)` map dbt `unique_id`s (`source.airsql_cross.crm.customers`) to unquoted SQL relation keys (`example-analytics.crm_external.customers`) matching the compiled SQL AST. `_resolve_source_schemas` and `_resolve_source_stats` remap `source_schemas` and `source_stats` keys with `_assert_no_remap_collision` so ambiguous collisions fail closed.
- **Sound projection pruning & safe predicate pushdown:** On the `fct_customer_revenue` fixture (12 schema columns total across both sources), `airsql.planner` prunes **6 unused columns** (`email`, `phone`, `internal_notes` from `customers`; `order_id`, `shipping_address`, `promo_code` from `orders`) and pushes **2 predicates** safely to their non-nullable base scans (`country = 'BR'` to `pg_crm`, `status = 'paid'` to `bq_analytics`).
- **Policy-controlled `MovementMode` (`DENY`, `FEDERATED_ONLY`, `ALLOW`):**
  - **Staged path (`#62`, `MovementMode.ALLOW`):** Selects `PlacementKind.STAGED_MOVE` (`TransferRouteKind.STAGED_OBJECT_STORAGE`) over an approved GCS `StagingRoute` (`gs://example-airsql-staging`, Parquet, same-region `us-central1`) for `pg_crm` while keeping `bq_analytics` `PlacementKind.IN_PLACE`. `execute_cross_engine_materialization` tracks staging artifacts in `ActiveStagingRegistry` for idempotent attempt-scoped cleanup.
  - **Federated path (`#63`, `MovementMode.FEDERATED_ONLY`):** Selects BigQuery `EXTERNAL_QUERY` (`FederationMechanism.BIGQUERY_EXTERNAL_QUERY`, `FederationSourceType.CLOUD_SQL_POSTGRES`) via an approved read-only `FederationMapping` with zero physical GCS staging, verified by `FederatedColumnTypeCheck` dialect type guards (`bigint -> INT64`, `text -> STRING`).

### Cross-Engine Bounds & Comparison with `#48`

- **`#48` vs `#62`/`#63`:** AirSQL `#48` covers bounded single-transfer cross-connection operators (`PostgresToBigQuery`, `BigQueryToPostgres`, GCS staging transfers), whereas `DbtCrossEngineModelConfig` (`#62` / `#63`) supports multi-source SQL joins that combine local/remote tables inside a single compiled dbt model.
- **Why cross-engine `view` models fail closed:** `_validate_cross_engine_models` and `plan_dbt_cross_engine_model` reject any `view` model in `cross_engine_models` (`UnsupportedDbtFeatureError`). A SQL `VIEW` cannot encapsulate multi-connection staging transfers, GCS cleanup lifecycles, or policy-gated cross-engine movement on a single warehouse DDL statement.
- **Why mismatched `conn_id`s require explicit configuration:** Without a `DbtCrossEngineModelConfig` entry, `_assert_same_connection` fails closed with `UnsupportedDbtFeatureError` whenever a model's `target_conn_id` differs from any upstream `Table.conn_id`, preventing silent cross-connection SQL errors or unintended data movement.

## Unsupported Features Fail-Closed Contract

Every feature outside the supported subset raises `UnsupportedDbtFeatureError` (or `DbtManifestError`) during `parse_dbt_manifest` / `load_dbt_project` / `build_dbt_tasks`:

| Category | Rejected Construct / Setting | Enforcement & Remediation |
| --- | --- | --- |
| **Materializations** | `incremental`, `ephemeral`, `materialized_view`, custom materializations | Only `SUPPORTED_MATERIALIZATIONS = frozenset({'table', 'view'})` are allowed (both on selected models and unselected parent models). |
| **Resource types & languages** | `seed`, `snapshot`, `analysis`, `python` models (`language != 'sql'`) | Only `resource_type == 'model'` with `language == 'sql'` is supported. |
| **Hooks & operations** | `pre-hook`, `post-hook`, `pre_hook`, `post_hook`, `on-run-start` / `on-run-end` (`resource_type == 'operation'`) | Non-empty hook configs fail unconditionally; enabled `operation` nodes fail unless `DbtParseOptions(allow_project_operations=True)` is explicitly passed. |
| **Incremental & stateful macros** | `is_incremental`, `should_full_refresh`, Jinja-wrapped `this` (`{{ ... this }}`, `{% ... this %}`) | Rejected by `_FORBIDDEN_MACRO_NAMES` and case-insensitive (`re.IGNORECASE`) regex checks across `raw_code` and referenced `macro_sql`, even if listed in `allowed_macros`. |
| **Metadata-querying & side-effecting macros** | `run_query`, `statement(`, `adapter.execute`, `adapter.get_relation`, `adapter.get_columns_in_relation`, `adapter.list_relations_without_caching`, `adapter.drop_relation`, `adapter.rename_relation`, `adapter.create_schema`, `load_relation`, `get_column_values`, `get_relations_by_prefix`, `get_relations_by_pattern`, `dbt_utils.star`, `run_started_at`, `invocation_id` | Rejected by `_FORBIDDEN_MACRO_NAMES` / `_FORBIDDEN_MACRO_PATTERNS` (`re.IGNORECASE`) in `raw_code` and `macro_sql` **even if listed in `allowed_macros`**. |
| **Custom macros** | Any macro outside `SAFE_BUILTIN_MATERIALIZATION_MACROS` | Fails closed unless explicitly added to `DbtParseOptions.allowed_macros` after auditing that the macro is pure and side-effect free (and not in the forbidden set above). |
| **dbt tests** | Enabled `resource_type == 'test'` nodes attached to selected models | Fails closed with migration guidance to `@sql.check` / `#88` `staged_validation`, unless `DbtParseOptions(ignore_dbt_tests=True)` explicitly records them in `DbtManifestGraph.skipped_tests`. |
| **Contracts & adapter options** | `contract.enforced = True`, `grants`, `sql_header`, `incremental_strategy`, `unique_key`, `merge_update_columns`, `on_schema_change` | Non-empty values in `_FORBIDDEN_CONFIG_KEYS` or `contract.enforced is True` raise `UnsupportedDbtFeatureError`. |

## Comparison: AirSQL Artifact Consumer vs Native dbt Execution vs Cosmos

| Dimension | AirSQL `airsql.dbt` (Compiled Consumer) | Native dbt CLI (`BashOperator` / `dbt-core` on worker) | Astronomer Cosmos |
| --- | --- | --- | --- |
| **Worker runtime deps** | None (`airsql` core + target SQL provider; zero `dbt`/`cosmos`) | Full `dbt-core` + adapter packages on every worker | `astronomer-cosmos` + `dbt` (or `dbt-core` in execution mode) |
| **Parse-time warehouse / subprocess I/O** | **Zero** (static JSON + file reads + explicit `db_type`) | None for static DAG, or CLI-coupled if generated dynamically | Depends on `LoadMode` (`dbt ls` / manifest parsing; can require `dbt` env) |
| **Airflow 3 Assets & OpenLineage** | Native canonical `airsql://database/<conn_id>/<fq_table>` inlets/outlets | Manual configuration or external OpenLineage dbt integration | Cosmos dataset/Asset mapping (separate from AirSQL Asset schema) |
| **Single-model retry** | Native per-model Airflow task retry with runtime SHA-256 re-check | Full `dbt run` invocation unless split manually into 1 task/model | Native per-model task retry |
| **Cross-engine joins & federation** | AST-based `airsql.planner` (`#62` staged GCS, `#63` `EXTERNAL_QUERY`, pruning, pushdown) | Not supported (single dbt profile/target per run) | Not supported (single dbt profile/target per run) |
| **Incremental, hooks, custom materializations, dbt tests** | **Fail-closed unsupported** (`table` and `view` only; use `@sql.check` / `#88` for DQ) | **Full dbt feature set** | **Full dbt feature set** |
| **Bundle freshness guarantees** | `#67` `bundle_manifest.json` + SHA-256 + age/skew + `execute()` re-verification | Tied to worker image / repo checkout at execution time | Tied to bundle / `dbt` project dir at parse & run time |
| **Operational trade-off** | Minimal runtime footprint and strict AirSQL governance; requires CI `dbt compile` | Simple lift-and-shift for arbitrary dbt features; heavy worker env, coarse retries | Best when keeping full dbt runtime semantics per model; heavier dep graph |

**When to choose each option:**

- Choose **`airsql.dbt`** when your dbt project targets `table`/`view` models on PostgreSQL, BigQuery, DuckDB, or Trino, you want zero `dbt` runtime dependencies on Airflow 3 workers, strict `#67` bundle/SHA-256 freshness guarantees, native AirSQL Assets/staged validation, or AST-planned cross-engine joins.
- Choose **Cosmos** when you rely heavily on `incremental` models, dbt snapshots/seeds, custom materializations, `pre-hook`/`post-hook`, or dbt test nodes and want per-model Airflow tasks driven by `dbt-core`.
- Choose **native dbt CLI execution** when a single coarse-grained job running `dbt build` in an isolated container or Kubernetes pod is preferable to Airflow-orchestrated per-model tasks.

## References

- [dbt `manifest.json` Artifact Reference](https://docs.getdbt.com/reference/artifacts/manifest-json)
- [dbt `compile` Command Reference](https://docs.getdbt.com/reference/commands/compile)
- [dbt Usage Guide](../usage/dbt.md)
- [Planner API Reference](../reference/planner.md)
- [Local Execution Engines](local-engines.md)
- Implementation & fixtures: `src/airsql/dbt/`, `tests/fixtures/dbt_project/`, `examples/dbt_compiled_models_dag.py`, `tests/test_dbt_interop.py`
