---
icon: lucide/lock
description: "Superfície pública congelada do AirSQL 1.0.0, compromisso SemVer, decorators, módulos, 86 classes de exceção, contratos de retry, depreciações e extras opcionais baseados em audit_public_api.py."
---

# Congelamento da API Pública (1.0.0)

Esta página define o contrato congelado da API pública para o AirSQL `1.0.0` (auditado contra `airsql 0.26.0`, Python `>=3.12`). Cada contagem, nome de símbolo, assinatura, classe base, regra de retry, entrada de depreciação e extra opcional abaixo vem diretamente da saída de `scripts/audit_public_api.py` e é validado por testes automatizados na CI.

## 1. Compromisso de Compatibilidade SemVer `1.0.0` e Política de RC

A partir da `1.0.0rc1` e seguindo até a versão `1.0.0` GA, o AirSQL adota Versionamento Semântico estrito (SemVer `MAJOR.MINOR.PATCH`) para a superfície pública documentada nesta página:

- **Major (`1.x` → `2.0.0`):** remover ou renomear exportações públicas em `airsql.__all__` ou nos 25 módulos públicos auditados, remover ou renomear parâmetros de decorators `@sql.*` ou mudar seus padrões de forma incompatível, remover classes públicas de exceção ou elevar pisos mínimos de Python / Airflow além da linha de base declarada.
- **Minor (`1.x` → `1.(x+1).0`):** recursos aditivos, novos extras opcionais, novos decorators/operadores/parâmetros com padrões retrocompatíveis e novas subclasses de exceções públicas existentes.
- **Patch (`1.x.y` → `1.x.(y+1)`):** correções de bugs, correções de segurança, atualizações de documentação e refatorações internas sem quebra da superfície pública.
- **Janela de estabilização da `1.0.0rc1`:** apenas correções de regressão, ajustes de documentação e correções de bloqueadores de release entram entre `1.0.0rc1` e `1.0.0`. Nenhum recurso público novo é adicionado durante o soak da RC.
- **Pisos de runtime suportados:**
  - **Python:** `>=3.12` (`3.12` e `3.13` verificados).
  - **Apache Airflow:** `>=3.3.1` (`apache-airflow-task-sdk >= 1.3.1`) para compatibilidade completa de serde XCom de DataFrame (`pandas>=3.0.1`).
  - **Partições lógicas de Asset (`airsql.partitions` / `asset_partition_key`):** Apache Airflow `>=3.4.0`.
- **Módulos internos não são cobertos:** módulos e helpers prefixados com underscore (`_`) são detalhes internos de implementação, exceto quando explicitamente reexportados no `__all__` de um módulo público ou listados em `scripts/audit_public_api.py`.

## 2. Contrato Verificado por Máquina

O congelamento é cobrado automaticamente — não mantido apenas manualmente:

| Guarda | Localização | Finalidade |
| --- | --- | --- |
| Script de inventário da API pública | `scripts/audit_public_api.py` (`--format {json,summary}`) | Coleta exportações top-level, decorators `@sql.*` e regras de check, 25 módulos públicos, 86 classes de exceção, 8 entradas de retry, depreciações, extras opcionais e verificações de imports opcionais *eager*. |
| Testes de contrato da API pública | `tests/test_public_api_contract.py` | Verifica a superfície exportada, assinaturas de decorators, hierarquia de exceções, inventário de módulos, zero arquivos com `DeprecationWarning` ativo e zero imports opcionais *eager*. |
| Verificação das DAGs de exemplo | `tests/test_example_dags.py` | Faz o parsing e a serialização de todos os 7 arquivos de exemplo (13 DAG IDs) em `examples/` e confirma zero imports opcionais *eager*. |
| Etapa na CI | `.github/workflows/ci.yml` (`Verify example DAGs and public API contract`) | Executa `uv run python scripts/audit_public_api.py --format summary` e `uv run pytest tests/test_example_dags.py tests/test_public_api_contract.py -q`. |

Linha de base atual de `audit_public_api.py --format summary` (`0.26.0`):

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

## 3. Exportações Top-Level do Pacote (`airsql.__all__`)

`airsql` exporta **19 símbolos** em `__all__` mais a função de entrada da CLI `airsql.main` (ligada ao script `airsql = "airsql:main"` no `pyproject.toml`).

| Símbolo | Tipo | Módulo de origem |
| --- | --- | --- |
| `ConcurrentSnapshotReplaceError` | exception | `airsql.modes` |
| `DeleteInsert` | class | `airsql.modes` |
| `File` | class | `airsql.file` |
| `FileCheckPolicy` | class | `airsql._file_checks` |
| `FileCheckSource` | class | `airsql._file_checks` |
| `LoadReaderSafeReplace` | class | `airsql.modes` |
| `LoadStrategy` | value (alias de tipo/união) | `airsql.modes` |
| `MissingExtraError` | exception | `airsql._extras` |
| `OperationSummary` | class | `airsql.modes` |
| `PostgresPartitionType` | class (Enum) | `airsql.enums` |
| `SourceSpec` | value (alias de tipo/união) | `airsql.modes` |
| `Table` | class | `airsql.table` |
| `TableCreation` | value (alias de tipo/união) | `airsql.modes` |
| `WriteMode` | value (alias de tipo/união) | `airsql.modes` |
| `freshness` | callable | `airsql.checks` |
| `lookback_where` | callable | `airsql.transfers._predicates` |
| `not_null` | callable | `airsql.checks` |
| `sql` | value (singleton `SQLDecorators`) | `airsql.decorators` |
| `unique` | callable | `airsql.checks` |
| `main(argv: Sequence[str] | None = None) -> int` | callable (entry point da CLI) | `airsql` |

## 4. Decorators `@sql.*` e Regras de Qualidade

`airsql.sql` expõe **17 métodos decorator** e **3 decorators reutilizáveis de regras de qualidade** em `sql.check.*`.

!!! important "Não existe decorator `@sql.scd2`"
    Intencionalmente **não existe decorator `@sql.scd2`** (`has_scd2_decorator=False` em `audit_public_api.py`). O gerenciamento declarativo de histórico Slowly Changing Dimension Type 2 é invocado via `@sql.query(output_table=..., mode=modes.SCD2(...))`, `SQLQueryOperator(..., mode=modes.SCD2(...))`, `SQLToTableOperator(..., mode=modes.SCD2(...))` ou `backend.execute_sql_to_table(..., mode=modes.SCD2(...))`.

### 4.1 Superfície de Decorators (17 Métodos)

Todo decorator, exceto `@sql.load_dataframe` e `@sql.merge_dataframe`, retorna um `XComArg` do TaskFlow do Airflow em runtime (acesse o operador subjacente via `.operator`). `@sql.load_dataframe` e `@sql.merge_dataframe` retornam instâncias concretas do operador diretamente.

| Decorator | Principais parâmetros posicionais/opcionais e padrões | Contrato de retorno em runtime |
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

### 4.2 Decorators de Regras de Qualidade (`@sql.check.*`, 3 Métodos)

| Decorator | Assinatura e padrões |
| --- | --- |
| `@sql.check.not_null` | `(*, table=None, columns=None, conn_id=None, source_conn=None, where=None, allow_empty=False, dialect=None, query_params=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, timeout_seconds=None, **template_vars)` |
| `@sql.check.unique` | `(*, table=None, columns=None, conn_id=None, source_conn=None, where=None, allow_empty=False, allow_nulls=False, dialect=None, query_params=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, timeout_seconds=None, **template_vars)` |
| `@sql.check.freshness` | `(*, table=None, timestamp_column=None, max_age=None, conn_id=None, source_conn=None, where=None, reference_time=None, allow_empty=False, allow_nulls=False, column_timezone=None, dialect=None, query_params=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, timeout_seconds=None, **template_vars)` |

## 5. Subsistemas Públicos e Inventário de Módulos (25 Módulos)

Todos os módulos auditados por `scripts/audit_public_api.py` aparecem abaixo com contagem exata de exportações e status de declaração de `__all__`.

### 5.1 Operadores, Sensores, Transferências e Modos Principais

#### `airsql.operators` (18 exportações; 15 classes de operadores + 3 helpers; `__all__`: `False`)

- **15 classes públicas de operadores:** `BaseSQLOperator`, `SQLToTableOperator`, `SQLQueryOperator`, `SQLAppendOperator`, `SQLReplaceOperator`, `SQLTruncateOperator`, `SQLMergeOperator`, `SQLDeleteInsertOperator`, `SQLDataFrameOperator`, `SQLRecordsOperator`, `SQLScalarOperator`, `SQLCheckOperator`, `DataFrameToTableOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`.
- **3 helpers callable:** `collect_inlet_assets`, `split_operator_kwargs`, `validate_named_sources`.
- **Principais construtores:**
  - `BaseSQLOperator(..., deferrable=False, durable=True, poll_interval=4.0, cancel_on_kill=True, sources=None, execution_engine=None, authored_dialect=None, execution_dialect=None, ...)`
  - `SQLToTableOperator(sql=None, output_table=None, source_conn=None, mode=None, dry_run_flag=False, timestamp_column=None, ..., batch_size=50000, publication_strategy='auto', asset_partition_key=None, checks=None, post_publish_checks=None, approval_token=None, staged_validation=None, cursor=None, cursor_store=None, ...)`
  - `SQLQueryOperator(..., pre_truncate=False, dry_run_flag=False, *, mode=None, ...)`
  - `SQLReplaceOperator(..., replace_mode=None, replace_writer_lock='serialize', allow_empty_snapshot=True, ...)`
  - `SQLCheckOperator(..., retries=1, timeout_seconds=None, file_sources=None, file_check_policy=None, allowed_directories=None, storage_conn_id=None, ...)`
  - `DataFrameLoadOperator(dataframe, output_table, timestamp_column=None, if_exists='append', dry_run_flag=False, ...)`
  - `DataFrameMergeOperator(dataframe, output_table, conflict_columns, update_columns=None, timestamp_column=None, pre_truncate=False, dry_run_flag=False, update_where=None, ...)`

#### `airsql.sensors` (5 classes; `__all__`: `True`)

| Classe | Principais parâmetros e padrões |
| --- | --- |
| `RetryingSqlSensor` | `(*, poke_retries=None, retries=None, **kwargs)` |
| `PostgresSqlSensor` | `(*, poke_retries=None, retries=None, conn_id='postgres_default', deferrable=False, **kwargs)` |
| `PostgresSqlSensorTrigger` | `(sql, conn_id, *, poke_interval=60.0, parameters=None, hook_params=None, fail_on_empty=False, deadline_iso=None, max_checks=None)` |
| `BigQuerySqlSensor` | `(*, poke_retries=None, retries=None, location=None, deferrable=False, maximum_bytes_billed=None, **kwargs)` |
| `BigQueryTableExistenceSensor` | `(table=None, project_id=None, dataset_id=None, table_id=None, gcp_conn_id=None, *, impersonation_chain=None, deferrable=False, **kwargs)` |

#### `airsql.transfers` (29 símbolos em `__all__`; `__all__`: `True`)

- **7 operadores de transferência:** `BigQueryToPostgresOperator`, `PostgresToBigQueryOperator`, `PostgresToGCSOperator`, `GCSToPostgresOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator`, `MultiTransferOperator`.
- **Orquestração multi-transferência e watcher (5):** `MultiTransferTaskGroup`, `build_multi_transfer`, `MultiTransferExecutionMode`, `MultiTransferWatcherSensor`, `MultiTransferWatcherTrigger`.
- **Transporte streaming Arrow (9):** `ArrowStreamStats`, `ArrowTransportConfig`, `BigQueryReadSessionInfo`, `BigQueryStorageArrowReader`, `BigQueryStorageReadConfig`, `BoundedArrowBatchQueue`, `PostgresArrowCopyWriter`, `load_arrow_to_postgres`, `stream_arrow_batches`.
- **Helper de predicado (1):** `lookback_where`.
- **Exceções de transferência (7):** `AmbiguousNonIdempotentRetryError`, `ArrowSchemaDriftError`, `BigQueryStoragePermissionError`, `BigQueryStorageReadError`, `BigQueryStorageUnsupportedTableError`, `CheckpointPlanMismatchError`, `MultiTransferCheckpointError`.

#### `airsql.modes` (33 exportações; `__all__`: `False`)

- **Modos de escrita:** `WriteMode`, `Append`, `Replace`, `DeleteInsert`, `Merge`, `SCD2`, `ExecuteDDL`, `CopyStream`, `ReplaceMode`, `WriterLockMode`, `SCD2DuplicateKeyPolicy`, `SCD2LateArrivalPolicy`.
- **Estratégias de carga:** `LoadStrategy`, `LoadAppend`, `LoadReplace`, `LoadReaderSafeReplace`, `LoadDeleteInsert`, `LoadUpsert`, `LoadPartitionSwap`.
- **Especificações de origem e criação de tabela:** `SourceSpec`, `QuerySource`, `TableSource`, `TableCreation`, `CreateTable`, `RequireExisting`, `FailIfExists`.
- **Metadados de execução e publicação:** `ExportEngine`, `PublicationStrategy`, `CheckPhase`, `OperationSummary`, `ConcurrentSnapshotReplaceError`.
- **Helpers:** `normalize_scd2_timestamp`, `validate_scd2_identifier`.

### 5.2 Todos os 25 Módulos Auditados

| Módulo | `__all__` | Qtd. exportações | Principais símbolos exportados |
| --- | --- | --- | --- |
| `airsql` | Sim | 19 (+ `main`) | `Table`, `File`, `sql`, `not_null`, `unique`, `freshness`, `lookback_where`, `DeleteInsert`, `LoadReaderSafeReplace`, `OperationSummary`, `MissingExtraError`, `ConcurrentSnapshotReplaceError`, `FileCheckPolicy`, `FileCheckSource`, `PostgresPartitionType` |
| `airsql.decorators` | Sim | 3 | `SQLDecorators`, `sql`, `_sanitize_airflow_params` |
| `airsql.operators` | Não | 18 | 15 classes de operadores (`BaseSQLOperator`, `SQLToTableOperator`, `SQLQueryOperator`, `SQLAppendOperator`, `SQLReplaceOperator`, `SQLTruncateOperator`, `SQLMergeOperator`, `SQLDeleteInsertOperator`, `SQLDataFrameOperator`, `SQLRecordsOperator`, `SQLScalarOperator`, `SQLCheckOperator`, `DataFrameToTableOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`) + 3 helpers |
| `airsql.sensors` | Sim | 5 | `RetryingSqlSensor`, `PostgresSqlSensor`, `PostgresSqlSensorTrigger`, `BigQuerySqlSensor`, `BigQueryTableExistenceSensor` |
| `airsql.transfers` | Sim | 29 | 7 operadores de transferência, `MultiTransferTaskGroup`, `build_multi_transfer`, sensor/trigger watcher, classes/callables de streaming Arrow, `lookback_where`, 7 exceções |
| `airsql.modes` | Não | 33 | `WriteMode`, `Append`, `Replace`, `DeleteInsert`, `Merge`, `SCD2`, `ExecuteDDL`, `CopyStream`, `LoadStrategy`, `LoadReaderSafeReplace`, `SourceSpec`, `TableCreation`, `ExportEngine`, `PublicationStrategy`, `OperationSummary`, `ConcurrentSnapshotReplaceError` |
| `airsql.checks` | Sim | 26 | `not_null`, `unique`, `freshness`, `NotNullRule`, `UniqueRule`, `FreshnessRule`, `QualityRule`, `FileCheckPolicy`, `FileCheckSource`, `FileCheckExecutionStats`, `SpillDirectoryGuard`, `CheckDialect`, `resolve_check_dialect`, `validate_approved_path`, `BulkMaterializationError`, `SpillCapExceeded`, `SpillCapExceededError` |
| `airsql.approvals` | Sim | 37 | `ApprovalPolicy`, `ApprovalTrigger`, `ApprovalDecision`, `ApprovalOutcome`, `RiskAssessment`, `MaterializationRiskSignals`, `RedactedApprovalPlan`, `StagedApprovalEnvelope`, `SQLHITLApprovalOperator`, `SQLStagedPrepareOperator`, `SQLStagedPromoteOperator`, `SQLStagedCleanupOperator`, `build_hitl_materialization_tasks`, `evaluate_approval_policy`, `issue_hitl_approval_token`, `approval_token_from_hitl_outcome`, 6 exceções |
| `airsql.async_metadata` | Sim | 25 | `BoundedAsyncConfig`, `BoundedAsyncMetadataRunner`, `MetadataTask`, `MetadataItemResult`, `MetadataBatchResult`, `run_bounded`, `run_bounded_async`, `lookup_table_schemas`, `lookup_table_schemas_async`, `check_tables_exist`, `check_tables_exist_async`, `is_async_callable`, 4 exceções |
| `airsql.dbt` | Sim | 39 | `CompiledDbtModel`, `DbtManifestGraph`, `DbtModelNode`, `DbtSourceNode`, `DbtTableModelOperator`, `DbtViewModelOperator`, `DbtRuntimeVerificationSpec`, `DbtTaskGraph`, `load_dbt_project`, `parse_dbt_manifest`, `build_dbt_tasks`, `verify_dbt_runtime_artifacts`, `plan_dbt_cross_engine_model`, `validate_compiled_sql_security`, 6 exceções |
| `airsql.sqlmesh` | Sim | 49 | `CONTRACT_VERSION`, `ExportedSQLMeshContract`, `LoadedSQLMeshContract`, `SQLMeshModelOperator`, `SQLMeshModelSpec`, `SQLMeshOwnershipPolicy`, `SQLMeshIntervalSpec`, `SQLMeshTaskGraph`, `load_sqlmesh_contract`, `parse_sqlmesh_contract`, `build_sqlmesh_tasks`, `export_sqlmesh_project`, `validate_artifact_freshness`, `validate_not_managed_or_internal_target`, 8 exceções |
| `airsql.bundles` | Não | 15 | `ActiveBundle`, `BundleManifest`, `BundleLookupOptions`, `PairedBundleArtifact`, `resolve_active_bundle`, `resolve_bundle_path`, `resolve_paired_bundle_artifacts`, `load_bundle_manifest`, `render_bundle_template`, `derive_bundle_caller_dir`, 5 exceções |
| `airsql.partitions` | Sim | 23 | `MIN_AIRFLOW_PARTITION_VERSION`, `MIN_TASK_SDK_PARTITION_VERSION`, `align_daily_assets`, `align_hourly_to_daily_rollup`, `align_partitioned_assets`, `as_partitioned_asset`, `daily_partition_schedule`, `hourly_partition_schedule`, `extract_partition_key`, `require_asset_partition_keys`, `supports_asset_partition_keys`, `UnsupportedAirflowPartitioningError` |
| `airsql.staging` | Sim | 19 | `StagedValidationConfig`, `StagedCheck`, `CheckExecutionResult`, `StagedPublishResult`, `AttemptStagingIdentity`, `execute_staged_replace`, `build_candidate_table`, `bind_check_sql_to_candidate`, `verify_staged_approval`, `pre_publish_check`, `post_publish_check`, 3 exceções |
| `airsql.scd2` | Sim | 12 | `PostgresSCD2Statements`, `ResolvedSCD2Plan`, `build_postgres_scd2_statements`, `build_bigquery_scd2_script`, `resolve_scd2_columns`, `normalize_scd2_timestamp`, `validate_scd2_identifier`, `translate_bigquery_scd2_error`, 4 exceções |
| `airsql.cursors` | Sim | 37 | `CURSOR_SCHEMA_VERSION`, `IncrementalCursor`, `CursorSpec`, `CursorRecord`, `CursorManager`, `CursorWindow`, `BackfillRange`, `AirflowVariableCursorStore`, `InMemoryCursorStore`, `DuplicateRetryPolicy`, `LateArrivalPolicy`, `resolve_cursor_window`, `reset_cursor`, 7 exceções |
| `airsql.schema` | Sim | 24 | `SchemaContract`, `SchemaSpec`, `ColumnSpec`, `SchemaDiff`, `SchemaChange`, `CanonicalType`, `evaluate_schema_contract`, `schema_from_arrow`, `schema_from_dataframe`, `schema_from_postgres_columns`, `schema_from_bigquery_fields`, `SchemaContractError` |
| `airsql.storage` | Sim | 27 | `SUPPORTED_SCHEMES`, `SCHEME_PROVIDERS`, `ObjectStorageHookAdapter`, `ObjectOwnershipToken`, `StorageSchemeInfo`, `resolve_storage_path`, `parse_storage_path`, `coerce_storage_path`, `object_exists`, `object_size`, `open_read`, `open_write`, `to_asset_uri`, `to_gcs_uri`, `MissingStorageProviderError` |
| `airsql.definition` | Não | 16 | `SQLTransformationDefinition`, `StaticSQL`, `StaticSQLInspection`, `CallableSQL`, `SQLFileSource`, `OperationKind`, `ExecutionPolicy`, `get_sql_definition`, `inspect_static`, `collect_table_inputs`, `extract_parameter_names`, `materialize_callable_sql`, `resolve_file_artifact`, `resolve_file_sql` |
| `airsql.enums` | Sim | 6 | `BigQueryExportFormat`, `CreateDisposition`, `PartitionType`, `PostgresExportFormat`, `PostgresPartitionType`, `WriteDisposition` |
| `airsql.table` | Não | 2 | `Table`, `build_asset_uri` |
| `airsql.file` | Não | 3 | `File`, `render_sql_template`, `resolve_sql_path` |
| `airsql.analysis` | Sim | 46 | `SUPPORTED_DIALECTS`, `SQLAnalysisResult`, `NormalizedSchemaCatalog`, `NormalizedTableSchema`, `ColumnLineageEdge`, `LogicalColumnLineageEdge`, `StagedColumnLineageResult`, `RewriteResult`, `analyze_sql`, `bind_sql_sources`, `extract_column_lineage`, `resolve_schema_catalog`, `resolve_schema_catalog_async`, `rewrite_sql_tables`, `trace_plan_column_lineage`, `trace_staged_column_lineage`, 8 exceções |
| `airsql.planner` | Sim | 208 | 108 classes, 69 callables, 17 constantes/valores, 14 exceções — incluindo `PlannerPolicy`, `BoundedLocalPolicy`, `ConnectorCapabilities`, `CrossEnginePlanRequest`, `CrossEngineExecutionResult`, `ExecutionPlanFingerprint`, `RunFreshnessIdentity`, `DefinitionIdentity`, `ApprovalToken`, `ApprovalVerification`, `AlloyDBFDWPlan`, `BigLakeGovernanceMetadata`, `FederationMapping`, `explain`, `create_approval_token`, `verify_approval_token`, `compare_plan_fingerprints`, `default_cross_engine_policy`, `default_operator_routing_policy`, `describe_connection` |
| `airsql.cli` | Sim | 3 | `CLIError`, `ExitCode`, `main` |

## 6. Comportamento de Erros e Hierarquia Pública de Exceções (86 Classes)

Todas as **86 classes públicas de exceção** encontradas por `scripts/audit_public_api.py` estão agrupadas por módulo de definição com suas classes base exatas.

| Módulo | Qtd. | Classes de exceção e classes base diretas |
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
| **Total** | **86** | **31 módulos de definição** |

## 7. Contrato de Retry e Idempotência (8 Entradas)

Todas as **8 garantias de retry e idempotência** registradas por `scripts/audit_public_api.py`:

| Superfície | Contrato | Origem |
| --- | --- | --- |
| `SQLCheckOperator` | Padrão `retries=1` via `kwargs.setdefault("retries", retries)`. | `src/airsql/operators.py` |
| `RetryingSqlSensor` | Retry limitado antes de skip via `poke_retries` (padrão `retries` ou `1`) nos sensores Postgres e BigQuery. | `src/airsql/sensors/__init__.py` |
| `BigQuery durable=True` | Usa job IDs determinísticos e `TaskStateCheckpointStore` para retomada/recuperação idempotente entre retries da tarefa. | `src/airsql/backends/bigquery.py` |
| `MultiTransferOperator` | Faz checkpoint por item; levanta `AmbiguousNonIdempotentRetryError` quando `non_idempotent_retry_policy="fail"` encontra uma tentativa anterior ambígua. | `src/airsql/transfers/multi.py` |
| `IncrementalCursor.duplicate_retry_policy` | Controla o comportamento de replay/skip/fail em janelas incrementais reexecutadas (padrão: `"replay_window"`). | `src/airsql/cursors.py` |
| `Cross-engine retry guard` | Falha fechado com `CrossEnginePlanError` em publicações não idempotentes já submetidas para evitar escrita duplicada em retry automático. | `src/airsql/planner/cross_engine_exec.py` |
| `dbt / SQLMesh artifact re-verification` | Revalida checksums de manifest/SQL compilado e frescor do contrato em retry via `verify_dbt_runtime_artifacts` (`DbtRuntimeVerificationSpec`) e `load_sqlmesh_contract` / `validate_artifact_freshness`. | `src/airsql/dbt/loader.py; src/airsql/sqlmesh/builder.py` |
| `HITL RunFreshnessIdentity binding` | Vincula a verificação de `ApprovalToken` a `RunFreshnessIdentity` para que aprovações obsoletas não possam ser reutilizadas entre retries ou outras DAG runs. | `src/airsql/approvals.py; src/airsql/planner/fingerprint.py` |

## 8. Depreciações e Fronteira de Quebra `1.0.0`

`scripts/audit_public_api.py` reporta atualmente **`0` arquivos com `DeprecationWarning` ativo** em `src/airsql/`. As quatro fronteiras de contrato agendadas/substituídas/explícitas são:

| Área | Status | Detalhe do contrato |
| --- | --- | --- |
| `bare_airsql_dependencies` | `scheduled_for_1_0_0` | Os padrões de compatibilidade `0.20.x` (`postgres`, `google`, `pandas`, `pyarrow`, `sqlalchemy`, `psycopg`, `db-dtypes`) passam para trás de extras opcionais na `1.0.0` para que o `airsql` puro permaneça núcleo mínimo (`apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5`, `minijinja>=3.1.0`). |
| `asset_uri_scheme` | `superseded` | URIs legadas `airsql://<dialect>/...` foram substituídas por URIs canônicas `airsql://database/<conn_id>/<fq_table>`. |
| `decorator_return_values` | `superseded` | Retornos *eager* pré-`0.20` de decorators foram substituídos por `XComArg` do Airflow (exceto `load_dataframe` e `merge_dataframe`, que retornam `DataFrameLoadOperator` / `DataFrameMergeOperator`). |
| `scd2_invocation_surface` | `explicit_contract` | `modes.SCD2` não tem decorator `@sql.scd2`; invoque via `@sql.query(output_table=..., mode=modes.SCD2(...))`, `SQLQueryOperator(..., mode=modes.SCD2(...))`, `SQLToTableOperator(..., mode=modes.SCD2(...))` ou `backend.execute_sql_to_table(...)`. |

## 9. Pisos de Dependências Suportados e Extras Opcionais (12 Extras)

Extraídos diretamente do `pyproject.toml` via `scripts/audit_public_api.py`:

### Dependências Principais (`airsql` puro na `1.0.0`)

- `apache-airflow-providers-common-sql>=1.31.0`
- `pydantic>=2.12.5`
- `minijinja>=3.1.0`

*(Durante `0.20.x–0.26.x`, o `airsql` puro ainda inclui os padrões de compatibilidade `apache-airflow-providers-postgres>=6.5.4`, `apache-airflow-providers-google>=19.5.0`, `pandas>=3.0.1`, `pyarrow>=23.0.1`, `sqlalchemy>=2.0.0`, `psycopg[binary,pool]>=3.3.0` e `db-dtypes>=1.4.4`. A remoção dessas dependências de `[project.dependencies]` está agendada para o corte de empacotamento da `1.0.0`.)*

### Extras Opcionais (12)

| Extra | Pacotes declarados |
| --- | --- |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` *(piso efetivo `>=2.0.50` com Airflow `3.3.1+`)* |
| `bigquery` | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` |
| `google` *(alias de `bigquery`)* | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` |
| `dataframe` | `pandas>=3.0.1`, `pyarrow>=23.0.1` |
| `pandas` *(alias de `dataframe`)* | `pandas>=3.0.1`, `pyarrow>=23.0.1` |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` |
| `analysis` | `sqlglot>=30.40.0` |
| `trino` | `apache-airflow-providers-trino>=6.4.0` |
| `duckdb` | `duckdb>=1.4.4` |
| `datafusion` | `datafusion>=50.0.0` |
| `polars` | `polars>=1.26.0` |
| `all` | União deduplicada de `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion` e `polars` (13 requisitos de pacotes) |

!!! note "`dlt` não é dependência por decisão de arquitetura"
    O AirSQL não depende de `dlt` nem oferece um extra `dlt`. Integre pipelines `dlt` via tabelas no warehouse e `Asset` URIs canônicas do Airflow 3 — consulte o [Guia de Interoperabilidade](../guides/interoperability.md).

## Páginas Relacionadas

- [Índice da Referência da API](index.md) — documentação gerada automaticamente por módulo
- [Matriz de Compatibilidade](../compatibility.md) — combinações empiricamente verificadas de Python, Airflow, provedores e extras
- [Migrando do AirSQL 0.x para 1.0](../migrations/airsql-0x-to-1x.md) — guia passo a passo de upgrade e rollback
- [Migrando do `astro-sdk`](../migrations/astro-sdk.md) — guia de mapeamento do Astro SDK
- [Guia de Interoperabilidade](../guides/interoperability.md) — limites de dbt, SQLMesh, `dlt` e execução cross-engine
- [Guia de XCom e Armazenamento](../guides/xcom-storage.md) — padrões de DataFrame, Polars e Parquet
- [Checklist de Release 1.0](../release-checklist-1.0.md) — gates de release e aprovação `1.0.0rc1` → `1.0.0`
