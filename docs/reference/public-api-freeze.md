---
icon: lucide/lock
description: "Frozen AirSQL 1.0.0 public API surface, SemVer commitment, decorators, modules, 86 exception classes, retry contracts, deprecations, and optional extras grounded in audit_public_api.py."
---

# Public API Freeze (1.0.0)

This page defines the frozen public API contract for AirSQL `1.0.0` (audited against `airsql 0.26.0`, Python `>=3.12`). Every count, symbol name, signature, base class, retry rule, deprecation entry, and optional extra below is generated directly from `scripts/audit_public_api.py` and enforced by automated tests in CI.

## 1. 1.0.0 SemVer Compatibility Commitment & RC Stabilization Policy

Starting with `1.0.0rc1` and continuing through `1.0.0` GA, AirSQL commits to strict Semantic Versioning (SemVer `MAJOR.MINOR.PATCH`) for the documented public surface listed on this page:

- **Major (`1.x` → `2.0.0`):** Removing or renaming public exports in `airsql.__all__` or the 25 audited public modules, removing or renaming `@sql.*` decorator parameters or changing their defaults incompatibly, removing public exception classes, or raising minimum Python / Airflow floors beyond the declared baseline.
- **Minor (`1.x` → `1.(x+1).0`):** Additive features, new optional extras, new decorators/operators/parameters with backwards-compatible defaults, and new subclasses of existing public exceptions.
- **Patch (`1.x.y` → `1.x.(y+1)`):** Bug fixes, security fixes, documentation updates, and internal refactors with no breaking change to the public surface.
- **`1.0.0rc1` stabilization window:** Only regression fixes, documentation corrections, and release-blocker fixes land between `1.0.0rc1` and `1.0.0`. No new public features are added during the RC soak.
- **Supported runtime floors:**
  - **Python:** `>=3.12` (`3.12` and `3.13` verified).
  - **Apache Airflow:** `>=3.3.1` (`apache-airflow-task-sdk >= 1.3.1`) for full DataFrame XCom serde compatibility (`pandas>=3.0.1`).
  - **Logical asset partitions (`airsql.partitions` / `asset_partition_key`):** Apache Airflow `>=3.4.0`.
- **Internal modules are not covered:** Modules and helpers prefixed with a leading underscore (`_`) are private implementation details unless explicitly re-exported in a public module's `__all__` or listed in `scripts/audit_public_api.py`.

## 2. Machine-Enforced Contract

The freeze is enforced automatically — not maintained solely by hand:

| Guard | Location | Purpose |
| --- | --- | --- |
| Public API inventory script | `scripts/audit_public_api.py` (`--format {json,summary}`) | Collects top-level exports, `@sql.*` decorators and check rules, 25 public modules, 86 exception classes, 8 retry entries, deprecations, optional extras, and eager optional-import checks. |
| Public API contract tests | `tests/test_public_api_contract.py` | Verifies exported surface, decorator signatures, exception hierarchy, module inventories, zero active `DeprecationWarning` files, and zero eager optional imports. |
| Example DAG verification | `tests/test_example_dags.py` | Parses and serializes all 7 example files (13 DAG IDs) under `examples/` and asserts zero eager optional imports. |
| CI enforcement step | `.github/workflows/ci.yml` (`Verify example DAGs and public API contract`) | Runs `uv run python scripts/audit_public_api.py --format summary` and `uv run pytest tests/test_example_dags.py tests/test_public_api_contract.py -q`. |

Current `audit_public_api.py --format summary` baseline (`0.26.0`):

```text
AirSQL Public API Audit: airsql 0.26.0 (python >=3.12)
Top-level __all__: 19 symbols + airsql.main
sql decorators: 17 methods, 3 check rules (has_scd2_decorator=False)
Public modules audited: 25
Optional extras (12): all, analysis, bigquery, dataframe, datafusion, duckdb, google, openlineage, pandas, polars, postgres, trino
Public exception classes: 86
Retry contract entries: 8
Active DeprecationWarning files: 0
Eager optional imports detected: []
```

## 3. Top-Level Package Exports (`airsql.__all__`)

`airsql` exports **19 symbols** in `__all__` plus the CLI entry point function `airsql.main` (wired to console script `airsql = "airsql:main"` in `pyproject.toml`).

| Symbol | Kind | Source Module |
| --- | --- | --- |
| `ConcurrentSnapshotReplaceError` | exception | `airsql.modes` |
| `DeleteInsert` | class | `airsql.modes` |
| `File` | class | `airsql.file` |
| `FileCheckPolicy` | class | `airsql._file_checks` |
| `FileCheckSource` | class | `airsql._file_checks` |
| `LoadReaderSafeReplace` | class | `airsql.modes` |
| `LoadStrategy` | value (type alias/union) | `airsql.modes` |
| `MissingExtraError` | exception | `airsql._extras` |
| `OperationSummary` | class | `airsql.modes` |
| `PostgresPartitionType` | class (Enum) | `airsql.enums` |
| `SourceSpec` | value (type alias/union) | `airsql.modes` |
| `Table` | class | `airsql.table` |
| `TableCreation` | value (type alias/union) | `airsql.modes` |
| `WriteMode` | value (type alias/union) | `airsql.modes` |
| `freshness` | callable | `airsql.checks` |
| `lookback_where` | callable | `airsql.transfers._predicates` |
| `not_null` | callable | `airsql.checks` |
| `sql` | value (`SQLDecorators` singleton) | `airsql.decorators` |
| `unique` | callable | `airsql.checks` |
| `main(argv: Sequence[str] | None = None) -> int` | callable (console entry point) | `airsql` |

## 4. `@sql.*` Decorators & Quality Rules

`airsql.sql` exposes **17 decorator methods** and **3 reusable quality rule decorators** under `sql.check.*`.

!!! important "No `@sql.scd2` decorator"
    There is intentionally **no `@sql.scd2` decorator** (`has_scd2_decorator=False` in `audit_public_api.py`). Declarative Slowly Changing Dimension Type 2 history management is invoked via `@sql.query(output_table=..., mode=modes.SCD2(...))`, `SQLQueryOperator(..., mode=modes.SCD2(...))`, `SQLToTableOperator(..., mode=modes.SCD2(...))`, or `backend.execute_sql_to_table(..., mode=modes.SCD2(...))`.

### 4.1 Decorator Surface (17 Methods)

Every decorator except `@sql.load_dataframe` and `@sql.merge_dataframe` returns an Airflow TaskFlow `XComArg` at runtime (access the underlying operator via `.operator`). `@sql.load_dataframe` and `@sql.merge_dataframe` return concrete operator instances directly.

| Decorator | Key Positional / Optional Parameters & Defaults | Runtime Return Contract |
| --- | --- | --- |
| `@sql.append` | `(output_table, source_conn=None, sql_file=None, dry_run=False, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.check` | `(conn_id=None, source_conn=None, sql_file=None, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, timeout_seconds=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, **template_vars)` | `XComArg` |
| `@sql.dataframe` | `(source_conn=None, sql_file=None, source_table=None, *, df_type='pandas', deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, **template_vars)` | `XComArg` |
| `@sql.ddl` | `(output_table=None, source_conn=None, sql_file=None, dry_run=False, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.delete_insert` | `(output_table, delete_where, source_conn=None, sql_file=None, dry_run=False, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.export` | `(path, source_conn=None, sql_file=None, source_table=None, *, storage_conn_id=None, batch_size=50000, max_rows_per_file=None, shard_size_mb=None, compression='snappy', dry_run=False, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.extract_and_load` | `(output_table, source_conn=None, timestamp_column=None, if_exists='append', sql_file=None, dry_run=False, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.extract_and_merge` | `(output_table, conflict_columns, update_columns=None, source_conn=None, timestamp_column=None, sql_file=None, dry_run=False, update_where=None, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.load` | `(output_table, path=None, *, if_exists='append', storage_conn_id=None, batch_size=50000, create_if_missing=True, create_if_empty=True, evolve_schema=False, timestamp_column=None, dry_run=False, asset_partition_key=None, **extra_kwargs)` | `XComArg` |
| `@sql.load_dataframe` | `(output_table, timestamp_column=None, if_exists='append', dataframe=None, dry_run=False, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, job_timeout_ms=None, asset_partition_key=None, **extra_kwargs)` | `DataFrameLoadOperator` |
| `@sql.merge` | `(output_table, conflict_columns, update_columns=None, source_conn=None, sql_file=None, pre_truncate=False, dry_run=False, update_where=None, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.merge_dataframe` | `(output_table, conflict_columns, update_columns=None, timestamp_column=None, dataframe=None, dry_run=False, update_where=None, pre_truncate=False, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, job_timeout_ms=None, asset_partition_key=None, **extra_kwargs)` | `DataFrameMergeOperator` |
| `@sql.query` | `(output_table=None, source_conn=None, sql_file=None, dry_run=False, pre_truncate=False, source_table=None, *, mode=None, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |
| `@sql.records` | `(source_conn=None, sql_file=None, *, as_dict=True, source_table=None, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, **template_vars)` | `XComArg` |
| `@sql.replace` | `(output_table, source_conn=None, sql_file=None, method='replace', dry_run=False, source_table=None, *, writer_lock='serialize', allow_empty_snapshot=True, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, checks=None, post_publish_checks=None, publication_strategy='auto', staging_schema=None, staging_dataset=None, validation_timeout=None, approval_token=None, approval_secret_key=None, staged_validation=None, **template_vars)` | `XComArg` |
| `@sql.scalar` | `(source_conn=None, sql_file=None, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, **template_vars)` | `XComArg` |
| `@sql.truncate` | `(output_table, source_conn=None, sql_file=None, dry_run=False, source_table=None, *, deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, asset_partition_key=None, **template_vars)` | `XComArg` |

### 4.2 Quality Rule Decorators (`@sql.check.*`, 3 Methods)

| Decorator | Signature & Defaults |
| --- | --- |
| `@sql.check.not_null` | `(*, table=None, columns=None, conn_id=None, source_conn=None, where=None, allow_empty=False, dialect=None, query_params=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, timeout_seconds=None, **template_vars)` |
| `@sql.check.unique` | `(*, table=None, columns=None, conn_id=None, source_conn=None, where=None, allow_empty=False, allow_nulls=False, dialect=None, query_params=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, timeout_seconds=None, **template_vars)` |
| `@sql.check.freshness` | `(*, table=None, timestamp_column=None, max_age=None, conn_id=None, source_conn=None, where=None, reference_time=None, allow_empty=False, allow_nulls=False, column_timezone=None, dialect=None, query_params=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, timeout_seconds=None, **template_vars)` |

## 5. Public Subsystems & Module Inventory (25 Modules)

Every module audited by `scripts/audit_public_api.py` is listed below with its exact export count and `__all__` declaration status.

### 5.1 Core Operators, Sensors, Transfers & Modes

#### `airsql.operators` (18 exports; 15 operator classes + 3 helpers; `__all__`: `False`)

- **15 public operator classes:** `BaseSQLOperator`, `SQLToTableOperator`, `SQLQueryOperator`, `SQLAppendOperator`, `SQLReplaceOperator`, `SQLTruncateOperator`, `SQLMergeOperator`, `SQLDeleteInsertOperator`, `SQLDataFrameOperator`, `SQLRecordsOperator`, `SQLScalarOperator`, `SQLCheckOperator`, `DataFrameToTableOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`.
- **3 helper callables:** `collect_inlet_assets`, `split_operator_kwargs`, `validate_named_sources`.
- **Key constructors:**
  - `BaseSQLOperator(..., deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, ...)`
  - `SQLToTableOperator(sql=None, output_table=None, source_conn=None, mode=None, dry_run_flag=False, timestamp_column=None, ..., batch_size=50000, publication_strategy='auto', asset_partition_key=None, checks=None, post_publish_checks=None, approval_token=None, staged_validation=None, cursor=None, cursor_store=None, ...)`
  - `SQLQueryOperator(..., pre_truncate=False, dry_run_flag=False, *, mode=None, ...)`
  - `SQLReplaceOperator(..., replace_mode=None, replace_writer_lock='serialize', allow_empty_snapshot=True, ...)`
  - `SQLCheckOperator(..., retries=1, timeout_seconds=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, ...)`
  - `DataFrameLoadOperator(dataframe, output_table, timestamp_column=None, if_exists='append', dry_run_flag=False, ...)`
  - `DataFrameMergeOperator(dataframe, output_table, conflict_columns, update_columns=None, timestamp_column=None, pre_truncate=False, dry_run_flag=False, update_where=None, ...)`

#### `airsql.sensors` (5 classes; `__all__`: `True`)

| Class | Key Parameters & Defaults |
| --- | --- |
| `RetryingSqlSensor` | `(*, poke_retries=None, retries=None, **kwargs)` |
| `PostgresSqlSensor` | `(*, poke_retries=None, retries=None, conn_id='postgres_default', deferrable=False, **kwargs)` |
| `PostgresSqlSensorTrigger` | `(sql, conn_id, *, poke_interval=60.0, parameters=None, hook_params=None, fail_on_empty=False, deadline_iso=None, max_checks=None)` |
| `BigQuerySqlSensor` | `(*, poke_retries=None, retries=None, location=None, deferrable=False, maximum_bytes_billed=None, **kwargs)` |
| `BigQueryTableExistenceSensor` | `(table=None, project_id=None, dataset_id=None, table_id=None, gcp_conn_id=None, *, impersonation_chain=None, deferrable=False, **kwargs)` |

#### `airsql.transfers` (29 `__all__` symbols; `__all__`: `True`)

- **7 transfer operators:** `BigQueryToPostgresOperator`, `PostgresToBigQueryOperator`, `PostgresToGCSOperator`, `GCSToPostgresOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator`, `MultiTransferOperator`.
- **Multi-transfer orchestration & watcher (5):** `MultiTransferTaskGroup`, `build_multi_transfer`, `MultiTransferExecutionMode`, `MultiTransferWatcherSensor`, `MultiTransferWatcherTrigger`.
- **Arrow streaming transport (9):** `ArrowStreamStats`, `ArrowTransportConfig`, `BigQueryReadSessionInfo`, `BigQueryStorageArrowReader`, `BigQueryStorageReadConfig`, `BoundedArrowBatchQueue`, `PostgresArrowCopyWriter`, `load_arrow_to_postgres`, `stream_arrow_batches`.
- **Predicate helper (1):** `lookback_where`.
- **Transfer exceptions (7):** `AmbiguousNonIdempotentRetryError`, `ArrowSchemaDriftError`, `BigQueryStoragePermissionError`, `BigQueryStorageReadError`, `BigQueryStorageUnsupportedTableError`, `CheckpointPlanMismatchError`, `MultiTransferCheckpointError`.

#### `airsql.modes` (33 exports; `__all__`: `False`)

- **Write modes:** `WriteMode`, `Append`, `Replace`, `DeleteInsert`, `Merge`, `SCD2`, `ExecuteDDL`, `CopyStream`, `ReplaceMode`, `WriterLockMode`, `SCD2DuplicateKeyPolicy`, `SCD2LateArrivalPolicy`.
- **Load strategies:** `LoadStrategy`, `LoadAppend`, `LoadReplace`, `LoadReaderSafeReplace`, `LoadDeleteInsert`, `LoadUpsert`, `LoadPartitionSwap`.
- **Source specs & table creation:** `SourceSpec`, `QuerySource`, `TableSource`, `TableCreation`, `CreateTable`, `RequireExisting`, `FailIfExists`.
- **Execution & publication metadata:** `ExportEngine`, `PublicationStrategy`, `CheckPhase`, `OperationSummary`, `ConcurrentSnapshotReplaceError`.
- **Helpers:** `normalize_scd2_timestamp`, `validate_scd2_identifier`.

### 5.2 All 25 Audited Modules

| Module | `__all__` | Export Count | Primary Exported Symbols |
| --- | --- | --- | --- |
| `airsql` | Yes | 19 (+ `main`) | `Table`, `File`, `sql`, `not_null`, `unique`, `freshness`, `lookback_where`, `DeleteInsert`, `LoadReaderSafeReplace`, `OperationSummary`, `MissingExtraError`, `ConcurrentSnapshotReplaceError`, `FileCheckPolicy`, `FileCheckSource`, `PostgresPartitionType` |
| `airsql.decorators` | Yes | 3 | `SQLDecorators`, `sql`, `_sanitize_airflow_params` |
| `airsql.operators` | No | 18 | 15 operator classes (`BaseSQLOperator`, `SQLToTableOperator`, `SQLQueryOperator`, `SQLAppendOperator`, `SQLReplaceOperator`, `SQLTruncateOperator`, `SQLMergeOperator`, `SQLDeleteInsertOperator`, `SQLDataFrameOperator`, `SQLRecordsOperator`, `SQLScalarOperator`, `SQLCheckOperator`, `DataFrameToTableOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`) + 3 helpers |
| `airsql.sensors` | Yes | 5 | `RetryingSqlSensor`, `PostgresSqlSensor`, `PostgresSqlSensorTrigger`, `BigQuerySqlSensor`, `BigQueryTableExistenceSensor` |
| `airsql.transfers` | Yes | 29 | 7 transfer operators, `MultiTransferTaskGroup`, `build_multi_transfer`, watcher sensor/trigger, Arrow streaming classes/callables, `lookback_where`, 7 exceptions |
| `airsql.modes` | No | 33 | `WriteMode`, `Append`, `Replace`, `DeleteInsert`, `Merge`, `SCD2`, `ExecuteDDL`, `CopyStream`, `LoadStrategy`, `LoadReaderSafeReplace`, `SourceSpec`, `TableCreation`, `ExportEngine`, `PublicationStrategy`, `OperationSummary`, `ConcurrentSnapshotReplaceError` |
| `airsql.checks` | Yes | 26 | `not_null`, `unique`, `freshness`, `NotNullRule`, `UniqueRule`, `FreshnessRule`, `QualityRule`, `FileCheckPolicy`, `FileCheckSource`, `FileCheckExecutionStats`, `SpillDirectoryGuard`, `CheckDialect`, `resolve_check_dialect`, `validate_approved_path`, `BulkMaterializationError`, `SpillCapExceeded`, `SpillCapExceededError` |
| `airsql.approvals` | Yes | 37 | `ApprovalPolicy`, `ApprovalTrigger`, `ApprovalDecision`, `ApprovalOutcome`, `RiskAssessment`, `MaterializationRiskSignals`, `RedactedApprovalPlan`, `StagedApprovalEnvelope`, `SQLHITLApprovalOperator`, `SQLStagedPrepareOperator`, `SQLStagedPromoteOperator`, `SQLStagedCleanupOperator`, `build_hitl_materialization_tasks`, `evaluate_approval_policy`, `issue_hitl_approval_token`, `approval_token_from_hitl_outcome`, 6 exceptions |
| `airsql.async_metadata` | Yes | 25 | `BoundedAsyncConfig`, `BoundedAsyncMetadataRunner`, `MetadataTask`, `MetadataItemResult`, `MetadataBatchResult`, `run_bounded`, `run_bounded_async`, `lookup_table_schemas`, `lookup_table_schemas_async`, `check_tables_exist`, `check_tables_exist_async`, `is_async_callable`, 4 exceptions |
| `airsql.dbt` | Yes | 39 | `CompiledDbtModel`, `DbtManifestGraph`, `DbtModelNode`, `DbtSourceNode`, `DbtTableModelOperator`, `DbtViewModelOperator`, `DbtRuntimeVerificationSpec`, `DbtTaskGraph`, `load_dbt_project`, `parse_dbt_manifest`, `build_dbt_tasks`, `verify_dbt_runtime_artifacts`, `plan_dbt_cross_engine_model`, `validate_compiled_sql_security`, 6 exceptions |
| `airsql.sqlmesh` | Yes | 49 | `CONTRACT_VERSION`, `ExportedSQLMeshContract`, `LoadedSQLMeshContract`, `SQLMeshModelOperator`, `SQLMeshModelSpec`, `SQLMeshOwnershipPolicy`, `SQLMeshIntervalSpec`, `SQLMeshTaskGraph`, `load_sqlmesh_contract`, `parse_sqlmesh_contract`, `build_sqlmesh_tasks`, `export_sqlmesh_project`, `validate_artifact_freshness`, `validate_not_managed_or_internal_target`, 8 exceptions |
| `airsql.bundles` | No | 15 | `ActiveBundle`, `BundleManifest`, `BundleLookupOptions`, `PairedBundleArtifact`, `resolve_active_bundle`, `resolve_bundle_path`, `resolve_paired_bundle_artifacts`, `load_bundle_manifest`, `render_bundle_template`, `derive_bundle_caller_dir`, 5 exceptions |
| `airsql.partitions` | Yes | 23 | `MIN_AIRFLOW_PARTITION_VERSION`, `MIN_TASK_SDK_PARTITION_VERSION`, `align_daily_assets`, `align_hourly_to_daily_rollup`, `align_partitioned_assets`, `as_partitioned_asset`, `daily_partition_schedule`, `hourly_partition_schedule`, `extract_partition_key`, `require_asset_partition_keys`, `supports_asset_partition_keys`, `UnsupportedAirflowPartitioningError` |
| `airsql.staging` | Yes | 19 | `StagedValidationConfig`, `StagedCheck`, `CheckExecutionResult`, `StagedPublishResult`, `AttemptStagingIdentity`, `execute_staged_replace`, `build_candidate_table`, `bind_check_sql_to_candidate`, `verify_staged_approval`, `pre_publish_check`, `post_publish_check`, 3 exceptions |
| `airsql.scd2` | Yes | 12 | `PostgresSCD2Statements`, `ResolvedSCD2Plan`, `build_postgres_scd2_statements`, `build_bigquery_scd2_script`, `resolve_scd2_columns`, `normalize_scd2_timestamp`, `validate_scd2_identifier`, `translate_bigquery_scd2_error`, 4 exceptions |
| `airsql.cursors` | Yes | 37 | `CURSOR_SCHEMA_VERSION`, `IncrementalCursor`, `CursorSpec`, `CursorRecord`, `CursorManager`, `CursorWindow`, `BackfillRange`, `AirflowVariableCursorStore`, `InMemoryCursorStore`, `DuplicateRetryPolicy`, `LateArrivalPolicy`, `resolve_cursor_window`, `reset_cursor`, 7 exceptions |
| `airsql.schema` | Yes | 24 | `SchemaContract`, `SchemaSpec`, `ColumnSpec`, `SchemaDiff`, `SchemaChange`, `CanonicalType`, `evaluate_schema_contract`, `schema_from_arrow`, `schema_from_dataframe`, `schema_from_postgres_columns`, `schema_from_bigquery_fields`, `SchemaContractError` |
| `airsql.storage` | Yes | 27 | `SUPPORTED_SCHEMES`, `SCHEME_PROVIDERS`, `ObjectStorageHookAdapter`, `ObjectOwnershipToken`, `StorageSchemeInfo`, `resolve_storage_path`, `parse_storage_path`, `coerce_storage_path`, `object_exists`, `object_size`, `open_read`, `open_write`, `to_asset_uri`, `to_gcs_uri`, `MissingStorageProviderError` |
| `airsql.definition` | No | 16 | `SQLTransformationDefinition`, `StaticSQL`, `StaticSQLInspection`, `CallableSQL`, `SQLFileSource`, `OperationKind`, `ExecutionPolicy`, `get_sql_definition`, `inspect_static`, `collect_table_inputs`, `extract_parameter_names`, `materialize_callable_sql`, `resolve_file_artifact`, `resolve_file_sql` |
| `airsql.enums` | Yes | 6 | `BigQueryExportFormat`, `CreateDisposition`, `PartitionType`, `PostgresExportFormat`, `PostgresPartitionType`, `WriteDisposition` |
| `airsql.table` | No | 2 | `Table`, `build_asset_uri` |
| `airsql.file` | No | 3 | `File`, `render_sql_template`, `resolve_sql_path` |
| `airsql.analysis` | Yes | 46 | `SUPPORTED_DIALECTS`, `SQLAnalysisResult`, `NormalizedSchemaCatalog`, `NormalizedTableSchema`, `ColumnLineageEdge`, `LogicalColumnLineageEdge`, `StagedColumnLineageResult`, `RewriteResult`, `analyze_sql`, `bind_sql_sources`, `extract_column_lineage`, `resolve_schema_catalog`, `resolve_schema_catalog_async`, `rewrite_sql_tables`, `trace_plan_column_lineage`, `trace_staged_column_lineage`, 8 exceptions |
| `airsql.planner` | Yes | 208 | 108 classes, 69 callables, 17 constants/values, 14 exceptions — including `PlannerPolicy`, `BoundedLocalPolicy`, `ConnectorCapabilities`, `CrossEnginePlanRequest`, `CrossEngineExecutionResult`, `ExecutionPlanFingerprint`, `RunFreshnessIdentity`, `DefinitionIdentity`, `ApprovalToken`, `ApprovalVerification`, `AlloyDBFDWPlan`, `BigLakeGovernanceMetadata`, `FederationMapping`, `explain`, `create_approval_token`, `verify_approval_token`, `compare_plan_fingerprints`, `default_cross_engine_policy`, `default_operator_routing_policy`, `describe_connection` |
| `airsql.cli` | Yes | 3 | `CLIError`, `ExitCode`, `main` |

## 6. Error Behavior & Public Exception Hierarchy (86 Classes)

All **86 public exception classes** discovered by `scripts/audit_public_api.py` are grouped by defining module with their exact base classes.

| Module | Count | Exception Classes & Direct Base Classes |
| --- | --- | --- |
| `airsql._assets` | 1 | `UnsupportedAirflowPartitioningError` (`builtins.RuntimeError`) |
| `airsql._extras` | 1 | `MissingExtraError` (`builtins.ImportError`) |
| `airsql._file_checks` | 3 | `BulkMaterializationError` (`builtins.ValueError`); `SpillCapExceeded` (`builtins.RuntimeError`); `SpillCapExceededError` (`builtins.RuntimeError`) |
| `airsql._recovery` | 1 | `RecoveryPlanMismatchError` (`builtins.RuntimeError`) |
| `airsql.analysis.types` | 8 | `SQLAnalysisError` (`builtins.ValueError`); `AmbiguousColumnError`, `MultiStatementSQLError`, `SQLParseError`, `UnresolvedColumnError`, `UnresolvedStarError`, `UnsupportedDialectError`, `UnsupportedStatementError` (`airsql.analysis.types.SQLAnalysisError`) |
| `airsql.approvals` | 6 | `ApprovalConfigurationError` (`builtins.ValueError`); `ApprovalError` (`airsql.staging.StagedValidationError`); `ApprovalRejectedError`, `ApprovalRequiredError` (`airsql.approvals.ApprovalError`); `ApprovalTimeoutError` (`airsql.approvals.ApprovalError`, `builtins.TimeoutError`); `HITLUnavailableError` (`airsql._extras.MissingExtraError`) |
| `airsql.async_metadata` | 4 | `AsyncMetadataError` (`builtins.RuntimeError`); `MetadataBatchError`, `RunningEventLoopError` (`airsql.async_metadata.AsyncMetadataError`); `MetadataTimeoutError` (`airsql.async_metadata.MetadataBatchError`, `builtins.TimeoutError`) |
| `airsql.bundles` | 5 | `BundleResolutionError` (`builtins.RuntimeError`); `BundleArtifactMismatchError`, `BundlePathTraversalError`, `BundleVersionMismatchError` (`airsql.bundles.BundleResolutionError`, `builtins.ValueError`); `BundleResourceNotFoundError` (`airsql.bundles.BundleResolutionError`, `builtins.FileNotFoundError`) |
| `airsql.cli.exit_codes` | 5 | `CLIError` (`builtins.Exception`); `CLIMissingExtraError`, `CLIPlanDeniedError`, `CLIUsageError`, `CLIValidationError` (`airsql.cli.exit_codes.CLIError`) |
| `airsql.cursors` | 7 | `CursorError` (`airflow.sdk.exceptions.AirflowException`); `CursorConcurrencyError`, `CursorOwnershipError`, `DuplicateCursorRunError`, `LateArrivalError` (`airsql.cursors.CursorError`); `CursorConfigurationError` (`airsql.cursors.CursorError`, `builtins.ValueError`); `CursorConflictError` (`airsql.cursors.CursorConcurrencyError`) |
| `airsql.dbt.manifest` | 6 | `DbtInteropError` (`builtins.RuntimeError`); `DbtManifestError`, `DbtSecurityBoundaryError`, `StaleDbtArtifactError`, `UnsupportedDbtArtifactVersionError`, `UnsupportedDbtFeatureError` (`airsql.dbt.manifest.DbtInteropError`, `builtins.ValueError`) |
| `airsql.modes` | 1 | `ConcurrentSnapshotReplaceError` (`builtins.RuntimeError`) |
| `airsql.planner.alloydb_fdw` | 2 | `AlloyDBFDWPlanError` (`builtins.ValueError`); `AlloyDBSyncSafetyError` (`builtins.ValueError`) |
| `airsql.planner.cross_engine` | 3 | `AmbiguousSourceBindingError`, `UnboundSourceError` (`airsql.analysis.types.SQLAnalysisError`); `CrossEnginePlanError` (`builtins.ValueError`) |
| `airsql.planner.dialect` | 1 | `UnprovenDialectTranslationError` (`airsql.analysis.types.SQLAnalysisError`) |
| `airsql.planner.external_tables` | 1 | `ExternalTablePlanError` (`builtins.ValueError`) |
| `airsql.planner.federation` | 2 | `FederationPlanError` (`builtins.ValueError`); `InvalidFederationConnectionError` (`builtins.ValueError`) |
| `airsql.planner.fingerprint` | 1 | `StaleApprovalError` (`builtins.ValueError`) |
| `airsql.planner.local_duckdb` | 1 | `LocalDuckDBPlanError` (`builtins.ValueError`) |
| `airsql.planner.policies` | 1 | `ExecutionPolicyError` (`builtins.ValueError`) |
| `airsql.planner.routing` | 1 | `TransferRoutingError` (`airsql.planner.policies.ExecutionPolicyError`) |
| `airsql.planner.trino_catalog` | 1 | `TrinoCatalogPlanError` (`builtins.ValueError`) |
| `airsql.scd2` | 4 | `SCD2Error` (`builtins.ValueError`); `SCD2DuplicateKeyError`, `SCD2LateArrivalError`, `SCD2ValidationError` (`airsql.scd2.SCD2Error`) |
| `airsql.schema` | 1 | `SchemaContractError` (`builtins.ValueError`) |
| `airsql.sqlmesh.contract` | 7 | `SQLMeshInteropError` (`builtins.RuntimeError`); `SQLMeshBundleMismatchError` (`airsql.bundles.BundleVersionMismatchError`, `airsql.sqlmesh.contract.SQLMeshInteropError`); `SQLMeshContractError`, `SQLMeshIntervalBoundaryError`, `SQLMeshOwnershipViolationError`, `SQLMeshStaleArtifactError`, `SQLMeshUnsupportedFeatureError` (`airsql.sqlmesh.contract.SQLMeshInteropError`, `builtins.ValueError`) |
| `airsql.sqlmesh.exporter` | 1 | `SQLMeshExporterUnavailableError` (`airsql.sqlmesh.contract.SQLMeshInteropError`, `builtins.ImportError`) |
| `airsql.staging` | 3 | `StagedValidationError` (`airflow.sdk.exceptions.AirflowException`); `StagedCheckFailedError` (`airsql.staging.StagedValidationError`); `StagedCheckTimeoutError` (`airsql.staging.StagedValidationError`, `builtins.TimeoutError`) |
| `airsql.storage` | 1 | `MissingStorageProviderError` (`builtins.ImportError`) |
| `airsql.transfers._arrow` | 1 | `ArrowSchemaDriftError` (`builtins.ValueError`) |
| `airsql.transfers._bq_storage_read` | 3 | `BigQueryStorageReadError` (`builtins.RuntimeError`); `BigQueryStoragePermissionError`, `BigQueryStorageUnsupportedTableError` (`airsql.transfers._bq_storage_read.BigQueryStorageReadError`) |
| `airsql.transfers.multi` | 3 | `MultiTransferCheckpointError` (`builtins.RuntimeError`); `AmbiguousNonIdempotentRetryError`, `CheckpointPlanMismatchError` (`airsql.transfers.multi.MultiTransferCheckpointError`) |
| **Total** | **86** | **31 defining modules** |

## 7. Retry & Idempotency Contract (8 Entries)

All **8 retry and idempotency guarantees** recorded by `scripts/audit_public_api.py`:

| Surface | Contract | Source |
| --- | --- | --- |
| `SQLCheckOperator` | Defaults to `retries=1` via `kwargs.setdefault("retries", retries)`. | `src/airsql/operators.py` |
| `RetryingSqlSensor` | Bounded retry-before-skip via `poke_retries` (defaults to `retries` or `1`) across Postgres and BigQuery sensors. | `src/airsql/sensors/__init__.py` |
| `BigQuery durable=True` | Uses deterministic job IDs and `TaskStateCheckpointStore` for idempotent resume/recovery across task retries. | `src/airsql/backends/bigquery.py` |
| `MultiTransferOperator` | Checkpoints per-item state; raises `AmbiguousNonIdempotentRetryError` when `non_idempotent_retry_policy="fail"` sees an ambiguous prior attempt. | `src/airsql/transfers/multi.py` |
| `IncrementalCursor.duplicate_retry_policy` | Controls replay/skip/fail handling on retried incremental windows (default: `"replay_window"`). | `src/airsql/cursors.py` |
| `Cross-engine retry guard` | Fails closed with `CrossEnginePlanError` on submitted non-idempotent publications to prevent duplicate writes during automatic retry. | `src/airsql/planner/cross_engine_exec.py` |
| `dbt / SQLMesh artifact re-verification` | Re-verifies manifest/compiled SQL checksums and contract freshness on retry via `verify_dbt_runtime_artifacts` (`DbtRuntimeVerificationSpec`) and `load_sqlmesh_contract` / `validate_artifact_freshness`. | `src/airsql/dbt/loader.py; src/airsql/sqlmesh/builder.py` |
| `HITL RunFreshnessIdentity binding` | Binds `ApprovalToken` verification to `RunFreshnessIdentity` so stale approvals cannot be replayed across retries or different DAG runs. | `src/airsql/approvals.py; src/airsql/planner/fingerprint.py` |

## 8. Deprecations & 1.0.0 Breaking Boundary

`scripts/audit_public_api.py` currently reports **`0` active `DeprecationWarning` files** in `src/airsql/`. The four scheduled/superseded/explicit contract boundaries are:

| Area | Status | Contract Detail |
| --- | --- | --- |
| `bare_airsql_dependencies` | `scheduled_for_1_0_0` | `0.20.x` compatibility defaults (`postgres`, `google`, `pandas`, `pyarrow`, `sqlalchemy`, `psycopg`, `db-dtypes`) move behind optional extras in `1.0.0` so bare `airsql` stays minimal core (`apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5`, `minijinja>=3.1.0`). |
| `asset_uri_scheme` | `superseded` | Legacy `airsql://<dialect>/...` URIs are superseded by canonical `airsql://database/<conn_id>/<fq_table>` URIs. |
| `decorator_return_values` | `superseded` | Pre-`0.20` eager decorator returns are replaced by Airflow `XComArg` values (except `load_dataframe` and `merge_dataframe`, which return `DataFrameLoadOperator` / `DataFrameMergeOperator`). |
| `scd2_invocation_surface` | `explicit_contract` | `modes.SCD2` has no `@sql.scd2` decorator; invoke it via `@sql.query(output_table=..., mode=modes.SCD2(...))`, `SQLQueryOperator(..., mode=modes.SCD2(...))`, `SQLToTableOperator(..., mode=modes.SCD2(...))`, or `backend.execute_sql_to_table(...)`. |

## 9. Supported Dependency Floors & Optional Extras (12 Extras)

Grounded directly in `pyproject.toml` via `scripts/audit_public_api.py`:

### Core Dependencies (Bare `airsql` in `1.0.0`)

- `apache-airflow-providers-common-sql>=1.31.0`
- `pydantic>=2.12.5`
- `minijinja>=3.1.0`

*(During `0.20.x–0.26.x`, bare `airsql` still includes the compatibility defaults `apache-airflow-providers-postgres>=6.5.4`, `apache-airflow-providers-google>=19.5.0`, `pandas>=3.0.1`, `pyarrow>=23.0.1`, `sqlalchemy>=2.0.0`, `psycopg[binary,pool]>=3.3.0`, and `db-dtypes>=1.4.4`. Removing these from `[project.dependencies]` is scheduled for the `1.0.0` packaging cutover.)*

### Optional Extras (12)

| Extra | Declared Packages |
| --- | --- |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` *(effective floor `>=2.0.50` with Airflow `3.3.1+`)* |
| `bigquery` | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` |
| `google` *(alias of `bigquery`)* | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` |
| `dataframe` | `pandas>=3.0.1`, `pyarrow>=23.0.1` |
| `pandas` *(alias of `dataframe`)* | `pandas>=3.0.1`, `pyarrow>=23.0.1` |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` |
| `analysis` | `sqlglot>=30.40.0` |
| `trino` | `apache-airflow-providers-trino>=6.4.0` |
| `duckdb` | `duckdb>=1.4.4` |
| `datafusion` | `datafusion>=50.0.0` |
| `polars` | `polars>=1.26.0` |
| `all` | Deduplicated union of `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, and `polars` (13 package requirements) |

!!! note "`dlt` is intentionally not a dependency"
    AirSQL does not depend on `dlt` or ship a `dlt` extra. Integrate `dlt` pipelines via warehouse tables and canonical Airflow 3 `Asset` URIs — see [Interoperability Guide](../guides/interoperability.md).

## Related Pages

- [API Reference Index](index.md) — auto-generated module documentation
- [Compatibility Matrix](../compatibility.md) — empirically verified Python, Airflow, provider, and extra combinations
- [Migrating from AirSQL 0.x to 1.0](../migrations/airsql-0x-to-1x.md) — step-by-step upgrade and rollback guide
- [Migrating from `astro-sdk`](../migrations/astro-sdk.md) — Astro SDK mapping guide
- [Interoperability Guide](../guides/interoperability.md) — dbt, SQLMesh, `dlt`, and cross-engine boundaries
- [XCom Serialization & Storage Guide](../guides/xcom-storage.md) — DataFrame, Polars, and Parquet storage patterns
- [1.0 Release Checklist](../release-checklist-1.0.md) — `1.0.0rc1` → `1.0.0` release gates and sign-off
