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

## Cross-Engine Source Execution

When `SQLToTableOperator` (and its subclasses such as `SQLQueryOperator` or `SQLReplaceOperator`) receives named `sources={...}` on non-DDL operations, it executes through `airsql.planner.cross_engine_exec`:

- **Minimal staging (`#62`):** Only remote bindings marked `STAGED_MOVE` are materialized into attempt-scoped `_airsql_xjoin_*` staging tables; `IN_PLACE` and unused sources are never staged.
- **Inspectable execution artifacts:** After execution, the operator populates `last_execution_plan` (`SQLExecutionPlan | None`) and `last_execution_result` (`CrossEngineExecutionResult | None`), alongside `last_summary`.
- **Kill-safe cleanup:** `on_kill()` cleans up active cross-engine staging tables/URIs via `ActiveStagingRegistry` with `redact_secrets()` applied to failure warnings, and preserves active BigQuery job cancellation.
- **Original-source lineage:** OpenLineage facets exclude transient `_airsql_xjoin_*` and `_airsql_xstg_*` URIs via `airsql._lineage.is_transient_staging_uri()` so `inlets` and `outlets` reflect original source tables.
- **Deferrable restriction:** On non-dry-run `sources={...}` execution, `deferrable=True` is rejected with `ValueError` for any PostgreSQL target (`output_table.db_type == 'postgres'`, regardless of whether all sources share the same connection) or whenever any source uses a different `conn_id` from the destination (cross-connection execution).

See the [Planner API Reference](planner.md#cross-database-join-materialization-with-minimal-staging-62) and the [Query Guide](../usage/query/index.md#cross-database-joins-and-bigquery-federation) for details.

## Asset Outlets, Write Metrics, and OpenLineage

- **Canonical asset URIs:** `SQLToTableOperator`, `DataFrameToTableOperator`, `_SQLExportOperator`, `_SQLLoadOperator`, and `@sql.*` decorators emit canonical `airsql://database/<conn_id>/<fq_table>` outlets deterministically without connection lookups.
- **Measured write metrics:** On real writes, operators publish `operation`, `rows` (`rows_extracted` for export operators, `rows_loaded` for writes/loads), `duration` (seconds, rounded to 4 decimals), and `bytes` (when available) to the exact matching `outlet_events[asset].extra`. SQL text, credentials/secrets, and unmeasured defaults (such as DDL row counts) are excluded.
- **Dry-run, zero-row, and deferred semantics:** `dry_run=True` suppresses AirSQL-managed auto-outlets while preserving explicit user-supplied `outlets=[...]` (with no fabricated metrics). Real executed writes affecting 0 rows (`dry_run=False`, `rows_loaded=0`) still emit an `AssetEvent` with `rows: 0`. On deferrable BigQuery tasks, outlets and metrics are emitted once in `execute_complete()` upon final success.
- **Logical asset partition keys (`asset_partition_key`):** `SQLToTableOperator` (and its subclasses), `DataFrameToTableOperator`, `_SQLExportOperator`, `_SQLLoadOperator`, and the 13 `@sql.*` write decorators (total decorator count unchanged at 17) accept opt-in `asset_partition_key` (`str`, Jinja template, `Sequence[str]`, 1-arg callable `(context) -> str | Sequence[str] | None`, or `None` default). Requires Apache Airflow `>= 3.4.0` (`apache-airflow-task-sdk >= 1.4.0`; raises `UnsupportedAirflowPartitioningError` on older versions). It is strictly a logical Airflow event key—never inferred as physical table partitioning—and is suppressed on `dry_run=True` (without calling callables), failures, and skips, emitting only on the succeeding attempt. See [Logical Asset Partition Keys](../core-concepts.md#logical-asset-partition-keys) and [Multi-Source Partition Alignment](../core-concepts.md#multi-source-partition-alignment).
- **Lazy OpenLineage facets:** `get_openlineage_facets_on_start()` and `get_openlineage_facets_on_complete()` lazily import `openlineage` only when `airsql[openlineage]` is installed, extract `SchemaDatasetFacet` from `Table.schema_fields` and DataFrame dtypes, and unconditionally filter transient `_airsql_xstg_*` and `_airsql_xjoin_*` staging URIs.

See [Core Concepts](../core-concepts.md#asset-lineage-write-metrics-and-dry-run-semantics) for the full canonical URI contract, legacy migration notes, and OpenLineage details.

## DAG Bundle Resolution and Paired Artifacts

`BaseSQLOperator` (and subclasses), `SQLCheckOperator`, `_SQLExportOperator`, and the 14 SQL `@sql.*` decorators (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.check`, `@sql.extract_and_load`, `@sql.extract_and_merge`, `@sql.export` — total decorator count unchanged at 17; `@sql.load_dataframe`, `@sql.merge_dataframe`, and `@sql.load` do not execute SQL files or manifests) accept:

- `bundle_manifest: str | Path | None = None` — optional path to a JSON manifest file inside the active Airflow 3 DAG bundle.
- `require_manifest_version: bool = False` — when `True`, reject manifests that omit `bundle_version`.
- `prefer_compiled_sql: bool = False` — when `True`, execute `compiled_path` from the matching manifest entry when present instead of raw SQL.

Runtime behavior:

- **Inspection attributes:** `last_active_bundle: ActiveBundle | None` and `last_bundle_artifact: PairedBundleArtifact | None` are `None` at parse time, populated at task render/execute time for bundle-resolved SQL, and cleared when switching to inline SQL.
- **Manifest conflict check:** When both `File.manifest_path` and `bundle_manifest` are supplied, paths are normalized via `Path` and mismatched values raise `ValueError`.
- **Templated manifest rendering:** `bundle_manifest` is rendered with Jinja before lookup even when `context` is empty, as long as `template_vars` or bound function arguments supply the template values.
- **Fail-closed inline validation:** Setting `bundle_manifest` with inline SQL (or a string returned from a decorated callable) fails closed with `BundleResolutionError` when no active DAG bundle is available.
- **Zero parse-time I/O:** No `BaseHook.get_connection()`, warehouse/database queries, `DagBundlesManager` calls, or disk reads happen at DAG parse time.

See [Core Concepts](../core-concepts.md#dag-bundle-version-resolution) for bundle lookup order, versioned vs. unversioned semantics, manifest schema, and exception reference.

## Staged Validation Before Publishing (`airsql.staging`)

`SQLToTableOperator`, `SQLReplaceOperator`, and `@sql.replace` accept keyword-only staged validation parameters without adding a new `@sql.*` decorator (the decorator inventory remains at **17**):

- `checks`, `post_publish_checks` — `CheckInput | Sequence[CheckInput] | None` (uncalled `@sql.check`, `SQLCheckOperator`, `StagedCheck`, callable returning SQL `str`/`File`, or `sql_file`-backed checks; must match `output_table.conn_id`).
- `publication_strategy: modes.PublicationStrategy = 'auto'` — `'auto'`, `'in_place'`, or `'swap'`.
- `staging_schema: str | None = None` / `staging_dataset: str | None = None` — optional PostgreSQL schema (no dots) or BigQuery dataset override for candidate tables.
- `validation_timeout: float | None = None` — positive finite deadline in seconds across the check phases.
- `approval_token: ApprovalTokenInput = None` / `approval_secret_key: bytes | None = None` — optional `#86` `ApprovalToken` (or 1-/2-arg resolver callable) and non-empty HMAC verification bytes.
- `staged_validation: StagedValidationConfig | None = None` — full config object (mutually exclusive with the individual staged keyword arguments above; exposes `cleanup_on_failure`, `approval_now`, `plan_fingerprint`, `require_approval_run_binding`, `allow_empty_snapshot`, and `writer_lock`).
- `last_staged_result: StagedPublishResult | None` — populated after staged execution (and attached on post-publish failure when `promoted=True`).
- `SQLCheckOperator(timeout_seconds=...)` — keyword-only positive finite timeout in seconds; derives the tightest PostgreSQL `statement_timeout` or BigQuery `job_timeout_ms`.

Public symbols:

- **`airsql.staging`:** `StagedCheck`, `pre_publish_check`, `post_publish_check`, `StagedValidationConfig`, `AttemptStagingIdentity`, `CheckExecutionResult`, `StagedPublishResult`, `StagedValidationError`, `StagedCheckFailedError`, `StagedCheckTimeoutError`, `build_candidate_table`, `bind_check_sql_to_candidate`, `render_staged_check_sql`, `verify_staged_approval`, `execute_staged_replace`, `resolve_staged_validation_config`.
- **`airsql.modes`:** `CheckPhase` (`Literal['pre_publish', 'post_publish']`) and `PublicationStrategy` (`Literal['auto', 'in_place', 'swap']`).

Key guarantees:

- **`template_fields` safety:** `SQLToTableOperator.template_fields` never includes staged-validation callables (it stays limited to `sql`, `template_vars`, `query_params`, `staging_path`, and `asset_partition_key`).
- **Asset & outlet discipline:** Auto-outlets are suppressed before staging and on every failure—including post-publish failures/timeouts/unexpected errors, where `promoted=True` and `publish_result` are preserved on the raised exception and `last_staged_result`. The logical target `Asset` (`airsql://database/<conn_id>/<fq_table>`) is emitted only after full success (including passing `post_publish_checks`).
- **Fail-closed guards:** Raises `ValueError` for `deferrable=True`, cross-engine `sources=...` execution, non-`Replace` write modes, unsupported dialects (only `postgres` and `bigquery` are supported), combining `staged_validation=` with individual staged kwargs, or `publication_strategy='swap'` with `reader_safe=True` or `truncate=True`.
- **PostgreSQL promotion:** `'auto'`, `'in_place'`, and `reader_safe` preserve target relation identity (OID, views, foreign keys, grants, indexes) under advisory locking; explicit `'swap'` materializes with `project_to_target=False`, renames under lock, and drops the backup table without `CASCADE`.
- **BigQuery promotion:** Materializes with `SchemaContract(..., allow_target_ddl=False)` (rejecting additive columns via `SchemaContractError`), re-checks `exists`, `etag`, `modified`, and `created` (`ConcurrentSnapshotReplaceError` on drift), and promotes atomically via a `WRITE_TRUNCATE` copy job.
- **`#86` approval gate:** Verifies `ApprovalToken` against `ExecutionPlanFingerprint` after `pre_publish` checks and before touching the live target (`StaleApprovalError` on failure).

See [`usage/query/replace.md`](../usage/query/replace.md#staged-validation-before-publishing), [`usage/query/check.md`](../usage/query/check.md#reusing-sqlcheck-in-staged-replacements), and [Core Concepts](../core-concepts.md#staged-validation-before-publishing).

## Durable Incremental Cursors (`airsql.cursors`)

`SQLToTableOperator` (inherited by `SQLQueryOperator`, `SQLAppendOperator`, `SQLReplaceOperator`, `SQLTruncateOperator`, `SQLMergeOperator`, `SQLDeleteInsertOperator`, and the 8 write `@sql.*` decorators—`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.extract_and_load`, and `@sql.extract_and_merge`; total `@sql.*` count unchanged at **17**) accepts keyword-only cursor configuration:

- `cursor: CursorSpec | IncrementalCursor | None = None` — declarative cursor specification or full execution binding (`IncrementalCursor`).
- `cursor_store: CursorStore | None = None` — optional persistence backend override (defaults to `AirflowVariableCursorStore()` when omitted).

Execution-time template variables and inspection attributes:

- **Injected template variables:** `cursor_where`, `cursor_lower`, `cursor_upper`, `cursor_start`, `cursor_end`, `cursor_value`, `cursor_tie_value`, and `cursor_window`.
- **Inspection attributes:** `last_cursor_window: CursorWindow | None` and `last_cursor_result: CursorRunResult | None`.
- **Watermark strategies (`IncrementalCursor.watermark_strategy`):** `'auto'` (uses `upper_bound` if resolved, otherwise queries target max), `'upper_bound'`, `'target_max'`, `'sql'` (executes `watermark_sql` against `watermark_conn='source' | 'target'`), and `'extractor'` (invokes `watermark_extractor(CursorCommitContext)`).
- **Deferrable BigQuery handoff:** `execute()` serializes `cursor_session` (`to_deferred_dict()`) and `cursor_watermark_sql` into deferred state; `execute_complete()` reconstructs `CursorSession.from_deferred_dict(...)`, verifies ownership, and commits the cursor only after job finalization (or aborts the lease on failure). `deferrable=True` rejects callable `watermark_extractor` with `ValueError`.
- **Fail-closed guards:** Rejects `ExecuteDDL` mode (`ValueError`) and `cursor_store` without `cursor` (`ValueError`); never adds `cursor`, `cursor_store`, or `watermark_extractor` to `template_fields`; and performs zero `CursorStore` I/O at DAG parse time or inside `render_template_fields()`.

See [Core Concepts](../core-concepts.md#durable-incremental-cursors-and-lookback) for ownership, lookback, tie-handling, fencing, backfill, and recovery details.

### CursorOwnership

::: airsql.cursors.CursorOwnership
    options:
      show_root_heading: false
      show_source: false
      members: false

### BackfillRange

::: airsql.cursors.BackfillRange
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorSpec

::: airsql.cursors.CursorSpec
    options:
      show_root_heading: false
      show_source: false
      members: false

### IncrementalCursor

::: airsql.cursors.IncrementalCursor
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorRecord

::: airsql.cursors.CursorRecord
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorWindow

::: airsql.cursors.CursorWindow
    options:
      show_root_heading: false
      show_source: false
      members: false

### WatermarkObservation

::: airsql.cursors.WatermarkObservation
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorRunResult

::: airsql.cursors.CursorRunResult
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorStore

::: airsql.cursors.CursorStore
    options:
      show_root_heading: false
      show_source: false
      members: false

### InMemoryCursorStore

::: airsql.cursors.InMemoryCursorStore
    options:
      show_root_heading: false
      show_source: false
      members: false

### AirflowVariableCursorStore

::: airsql.cursors.AirflowVariableCursorStore
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorManager

::: airsql.cursors.CursorManager
    options:
      show_root_heading: false
      show_source: false
      members: false

### reset_cursor

::: airsql.cursors.reset_cursor
    options:
      show_root_heading: false
      show_source: false
      members: false

### resolve_cursor_window

::: airsql.cursors.resolve_cursor_window
    options:
      show_root_heading: false
      show_source: false
      members: false

### detect_backfill_range

::: airsql.cursors.detect_backfill_range
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorError

::: airsql.cursors.CursorError
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorConfigurationError

::: airsql.cursors.CursorConfigurationError
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorOwnershipError

::: airsql.cursors.CursorOwnershipError
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorConcurrencyError

::: airsql.cursors.CursorConcurrencyError
    options:
      show_root_heading: false
      show_source: false
      members: false

### CursorConflictError

::: airsql.cursors.CursorConflictError
    options:
      show_root_heading: false
      show_source: false
      members: false

### LateArrivalError

::: airsql.cursors.LateArrivalError
    options:
      show_root_heading: false
      show_source: false
      members: false

### DuplicateCursorRunError

::: airsql.cursors.DuplicateCursorRunError
    options:
      show_root_heading: false
      show_source: false
      members: false

## Reusable Quality Rules and File Checks (airsql.checks)

`SQLCheckOperator` (and `@sql.check`) supports both reusable `QualityRule` definitions (`NotNullRule`, `UniqueRule`, `FreshnessRule`, or factories `not_null`, `unique`, `freshness`) and DataFusion-backed file checks over `ObjectStoragePath` / local files when the optional `airsql[datafusion]` extra is installed:

- `file_sources: Mapping[str, Any] | None = None` — named file or object-storage inputs (`FileCheckSource`, `ObjectStoragePath`, `str`, or `Path`); mutually exclusive with `conn_id` / `source_conn` and `deferrable=True`.
- `file_check_policy: FileCheckPolicy | None = None` — bounded DataFusion execution policy (`memory_limit_mb`, `max_spill_mb`, `threads`, OS memory headroom, `strict_single_column`, `allow_remote_object_stores`, `parquet_pruning`).
- `allowed_directories: Sequence[str | Path] | None = None` — approved local directory roots enforced via `validate_approved_path()`.
- `storage_conn_id: str | None = None` — default Airflow connection ID for remote object-storage sources.
- `last_file_check_stats: FileCheckExecutionStats | None` — telemetry populated on `SQLCheckOperator` after a file check executes.

See [Data Quality Checks](../usage/query/check.md) for rule semantics, security guards, and pre-load DAG examples.

### QualityRule

::: airsql.checks.QualityRule
    options:
      show_root_heading: false
      show_source: false
      members: false

### NotNullRule

::: airsql.checks.NotNullRule
    options:
      show_root_heading: false
      show_source: false
      members: false

### UniqueRule

::: airsql.checks.UniqueRule
    options:
      show_root_heading: false
      show_source: false
      members: false

### FreshnessRule

::: airsql.checks.FreshnessRule
    options:
      show_root_heading: false
      show_source: false
      members: false

### not_null

::: airsql.checks.not_null
    options:
      show_root_heading: false
      show_source: false
      members: false

### unique

::: airsql.checks.unique
    options:
      show_root_heading: false
      show_source: false
      members: false

### freshness

::: airsql.checks.freshness
    options:
      show_root_heading: false
      show_source: false
      members: false

### FileCheckSource

::: airsql.checks.FileCheckSource
    options:
      show_root_heading: false
      show_source: false
      members: false

### FileCheckPolicy

::: airsql.checks.FileCheckPolicy
    options:
      show_root_heading: false
      show_source: false
      members: false

### FileCheckExecutionStats

::: airsql.checks.FileCheckExecutionStats
    options:
      show_root_heading: false
      show_source: false
      members: false

### SpillCapExceededError

::: airsql.checks.SpillCapExceededError
    options:
      show_root_heading: false
      show_source: false
      members: false

### BulkMaterializationError

::: airsql.checks.BulkMaterializationError
    options:
      show_root_heading: false
      show_source: false
      members: false

### SpillDirectoryGuard

::: airsql.checks.SpillDirectoryGuard
    options:
      show_root_heading: false
      show_source: false
      members: false

### validate_approved_path

::: airsql.checks.validate_approved_path
    options:
      show_root_heading: false
      show_source: false
      members: false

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

- **Optional write mode (`mode: modes.WriteMode | None = None`):** `SQLQueryOperator` accepts keyword-only `mode`, defaulting to `modes.Append()` (or `modes.Replace(truncate=True)` when `pre_truncate=True`). Combining `mode` with `pre_truncate=True` raises `ValueError`, and non-`WriteMode` values raise `TypeError`. The resolved mode is exposed on `op.definition.write_mode` and included in plan fingerprinting (for example, `kind='scd2'` for `modes.SCD2`). See [Query to Table](../usage/query/query.md) and [SCD2](../usage/query/merge.md#slowly-changing-dimension-type-2-scd2).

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

- **Optional Polars support (`df_type='polars'`):** `SQLDataFrameOperator` defaults to `df_type='pandas'` and lazily requires `airsql[polars]` (`polars>=1.26.0`) when `df_type='polars'` is selected. Supported on `postgres`, `bigquery` (including sync, durable checkpoints, and `deferrable=True` via native `RowIterator.to_arrow()` → `polars.from_arrow()`), `trino`, and `duckdb`; unsupported backends raise `TypeError`. When `do_xcom_push=True` inside an Airflow task context, `guard_polars_xcom_handoff` fails fast with an actionable `TypeError` if the active XCom/serde stack cannot round-trip `polars.DataFrame`. See [Return DataFrame](../usage/query/dataframe.md) for backend behavior and Parquet file-reference handoff.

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

## Planner Capabilities and Policies

See the [Query Guide](../usage/query/index.md#backend-capabilities-and-execution-policies) for capability semantics, route precedence, policy controls, and an end-to-end example.

### EngineCapabilities

::: airsql.planner.EngineCapabilities
    options:
      show_root_heading: false
      show_source: false
      members: false

### ConnectorCapabilities

::: airsql.planner.ConnectorCapabilities
    options:
      show_root_heading: false
      show_source: false
      members: false

### EffectiveCapabilities

::: airsql.planner.EffectiveCapabilities
    options:
      show_root_heading: false
      show_source: false
      members: false

### StagingRoute

::: airsql.planner.StagingRoute
    options:
      show_root_heading: false
      show_source: false
      members: false

### FederationMapping

::: airsql.planner.FederationMapping
    options:
      show_root_heading: false
      show_source: false
      members: false

`FederationMapping.source_type` accepts an optional `FederationSourceType` (`CLOUD_SQL_POSTGRES` for `EngineKind.POSTGRES`, `ALLOYDB_POSTGRES` for `EngineKind.ALLOYDB`) validated symmetrically during BigQuery `EXTERNAL_QUERY` planning.

### FederationSourceType

::: airsql.planner.FederationSourceType
    options:
      show_root_heading: false
      show_source: false
      members: false

### AirflowConnectionFactResolver

::: airsql.planner.AirflowConnectionFactResolver
    options:
      show_root_heading: false
      show_source: false
      members: false

### describe_connection

::: airsql.planner.describe_connection
    options:
      show_root_heading: false
      show_source: false
      members: false

### describe_table_capabilities

::: airsql.planner.describe_table_capabilities
    options:
      show_root_heading: false
      show_source: false
      members: false

### resolve_remote_facts

::: airsql.planner.resolve_remote_facts
    options:
      show_root_heading: false
      show_source: false
      members: false

### BoundedLocalPolicy

::: airsql.planner.BoundedLocalPolicy
    options:
      show_root_heading: false
      show_source: false
      members: false

### PlannerPolicy

::: airsql.planner.PlannerPolicy
    options:
      show_root_heading: false
      show_source: false
      members: false

`PlannerPolicy` supports optional positive limits `max_staged_rows`, `max_staged_bytes`, and `max_estimated_cost_usd` enforced statically by `enforce_cost_limits()` and at runtime during cross-engine staging (failing closed when actual counts are `None`).

### ExecutionRequest

::: airsql.planner.ExecutionRequest
    options:
      show_root_heading: false
      show_source: false
      members: false

### CandidateEvaluation

::: airsql.planner.CandidateEvaluation
    options:
      show_root_heading: false
      show_source: false
      members: false

### ExecutionPlanDecision

::: airsql.planner.ExecutionPlanDecision
    options:
      show_root_heading: false
      show_source: false
      members: false

### ExecutionPolicyError

::: airsql.planner.ExecutionPolicyError
    options:
      show_root_heading: false
      show_source: false
      members: false

### evaluate_execution_plan

::: airsql.planner.evaluate_execution_plan
    options:
      show_root_heading: false
      show_source: false
      members: false

### select_execution_route

::: airsql.planner.select_execution_route
    options:
      show_root_heading: false
      show_source: false
      members: false

### RouteCostProfile

::: airsql.planner.RouteCostProfile
    options:
      show_root_heading: false
      show_source: false
      members: false

### DirectArrowReadiness

::: airsql.planner.DirectArrowReadiness
    options:
      show_root_heading: false
      show_source: false
      members: false

### describe_direct_arrow_readiness

::: airsql.planner.describe_direct_arrow_readiness
    options:
      show_root_heading: false
      show_source: false
      members: false

### ExecutionStrategyKind

::: airsql.planner.ExecutionStrategyKind
    options:
      show_root_heading: false
      show_source: false
      members: false

### TransferRoutingRequest

::: airsql.planner.TransferRoutingRequest
    options:
      show_root_heading: false
      show_source: false
      members: false

### StrategyCandidateEvaluation

::: airsql.planner.StrategyCandidateEvaluation
    options:
      show_root_heading: false
      show_source: false
      members: false

### TransferRoutingDecision

::: airsql.planner.TransferRoutingDecision
    options:
      show_root_heading: false
      show_source: false
      members: false

### TransferRoutingError

::: airsql.planner.TransferRoutingError
    options:
      show_root_heading: false
      show_source: false
      members: false

### default_operator_routing_policy

::: airsql.planner.default_operator_routing_policy
    options:
      show_root_heading: false
      show_source: false
      members: false

### plan_transfer_execution

::: airsql.planner.plan_transfer_execution
    options:
      show_root_heading: false
      show_source: false
      members: false

### select_transfer_strategy

::: airsql.planner.select_transfer_strategy
    options:
      show_root_heading: false
      show_source: false
      members: false

### PlanComponent

::: airsql.planner.PlanComponent
    options:
      show_root_heading: false
      show_source: false
      members: false

### SensitiveParameterPolicy

::: airsql.planner.SensitiveParameterPolicy
    options:
      show_root_heading: false
      show_source: false
      members: false

### ApprovalStatus

::: airsql.planner.ApprovalStatus
    options:
      show_root_heading: false
      show_source: false
      members: false

### DefinitionIdentity

::: airsql.planner.DefinitionIdentity
    options:
      show_root_heading: false
      show_source: false
      members: false

### ExecutionPlanSpec

::: airsql.planner.ExecutionPlanSpec
    options:
      show_root_heading: false
      show_source: false
      members: false

### ExecutionPlanFingerprint

::: airsql.planner.ExecutionPlanFingerprint
    options:
      show_root_heading: false
      show_source: false
      members: false

### RunFreshnessIdentity

::: airsql.planner.RunFreshnessIdentity
    options:
      show_root_heading: false
      show_source: false
      members: false

### ExecutionReuseDecision

::: airsql.planner.ExecutionReuseDecision
    options:
      show_root_heading: false
      show_source: false
      members: false

### ExecutionIdentityEnvelope

::: airsql.planner.ExecutionIdentityEnvelope
    options:
      show_root_heading: false
      show_source: false
      members: false

### ComponentDiff

::: airsql.planner.ComponentDiff
    options:
      show_root_heading: false
      show_source: false
      members: false

### PlanComparison

::: airsql.planner.PlanComparison
    options:
      show_root_heading: false
      show_source: false
      members: false

### ApprovalToken

::: airsql.planner.ApprovalToken
    options:
      show_root_heading: false
      show_source: false
      members: false

### ApprovalVerification

::: airsql.planner.ApprovalVerification
    options:
      show_root_heading: false
      show_source: false
      members: false

### StaleApprovalError

::: airsql.planner.StaleApprovalError
    options:
      show_root_heading: false
      show_source: false
      members: false

### normalize_semantic_sql

::: airsql.planner.normalize_semantic_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

### canonical_json

::: airsql.planner.canonical_json
    options:
      show_root_heading: false
      show_source: false
      members: false

### canonicalize_plan_value

::: airsql.planner.canonicalize_plan_value
    options:
      show_root_heading: false
      show_source: false
      members: false

### compute_definition_identity

::: airsql.planner.compute_definition_identity
    options:
      show_root_heading: false
      show_source: false
      members: false

### fingerprint_execution_plan

::: airsql.planner.fingerprint_execution_plan
    options:
      show_root_heading: false
      show_source: false
      members: false

### fingerprint_from_definition

::: airsql.planner.fingerprint_from_definition
    options:
      show_root_heading: false
      show_source: false
      members: false

### compare_plan_fingerprints

::: airsql.planner.compare_plan_fingerprints
    options:
      show_root_heading: false
      show_source: false
      members: false

### create_approval_token

::: airsql.planner.create_approval_token
    options:
      show_root_heading: false
      show_source: false
      members: false

### verify_approval_token

::: airsql.planner.verify_approval_token
    options:
      show_root_heading: false
      show_source: false
      members: false
