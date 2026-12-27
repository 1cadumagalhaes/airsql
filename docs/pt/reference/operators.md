---
icon: lucide/database
description: "Referência da API para as classes de operadores, para encadear tasks com >> em vez de decorators."
---

# Referência da API de Operadores

Os operadores do AirSQL compartilham a mesma definição lógica imutável: `op.definition` retorna um `SQLTransformationDefinition` e `op.inspect_static()` retorna um `StaticSQLInspection` sem ler arquivos nem resolver conexões. Operadores diretos aceitam SQL inline, `sql=File(...)` ou `sql_file=...`; arquivos SQL são lidos de forma preguiçosa (*lazy*) em tempo de execução da task.

## Execução Deferrable e Recuperação Durável

Os operadores SQL, `SQLCheckOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator` e todos os decorators `@sql.*` (*keyword-only* nos decorators) aceitam:

- `deferrable: bool = False` — libera o slot do worker enquanto o BigQuery executa o job remoto (caminhos BigQuery na mesma conexão; `deferrable=True` em conexões não BigQuery ou *cross-DB* levanta `ValueError`; `dry_run=True` e `records=[]` permanecem síncronos).
- `durable: bool = True` — habilita checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação por `job_id` determinístico para jobs síncronos e diferidos (desabilitado graciosamente no Airflow < 3.3, sem store ou com `durable=False`).
- `poll_interval: float = 4.0` — intervalo de polling do trigger em segundos quando `deferrable=True`.
- `cancel_on_kill: bool = True` — cancela o job remoto no BigQuery em encerramento ou timeout (repassado ao `BigQueryInsertJobTrigger` apenas quando suportado pelo provider instalado).

`DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator` e `BigQueryLoadRecordsOperator` também aceitam `job_timeout_ms`. Para detalhes de recuperação, identidade determinística, outlets e avaliação frente a `ResumableJobMixin` e `BigQueryInsertJobOperator(durable=...)`, consulte [Execução Deferrable no BigQuery e Recuperação Durável](../usage/query/index.md#execucao-deferrable-no-bigquery-e-recuperacao-duravel).

## Outlets de Assets, Métricas de Escrita e OpenLineage

Os operadores de escrita em tabela (`SQLToTableOperator`, `DataFrameToTableOperator`, `_SQLExportOperator`, `_SQLLoadOperator`) e os decorators `@sql.*` geram Airflow `Asset`s no formato canônico `airsql://database/<conn_id>/<fq_table>` sem consultar `BaseHook.get_connection()`:

- **Métricas em `outlet_events`:** em escritas reais bem-sucedidas, o AirSQL publica métricas medidas (`operation`, `rows`, `duration`, `bytes`) em `outlet_events[asset].extra`, excluindo texto SQL, segredos e defaults não medidos (como contagem de linhas em operações DDL).
- **Dry-run, zero linhas e execução deferrable:** `dry_run=True` suprime auto-outlets do AirSQL preservando `outlets` explícitos fornecidos por você; escritas reais com 0 linhas afetadas emitem o evento normalmente com `rows: 0`; e caminhos deferrable publicam métricas e restauram outlets uma única vez em `execute_complete()` no sucesso final.
- **Chaves lógicas de partição em assets (`asset_partition_key`):** `SQLToTableOperator` (e subclasses), `DataFrameToTableOperator`, `_SQLExportOperator`, `_SQLLoadOperator` e os 13 decorators de escrita `@sql.*` (mantendo o total de 17 decorators) aceitam `asset_partition_key` (`str`, template Jinja, `Sequence[str]`, callable de 1 argumento `(context) -> str | Sequence[str] | None`, ou `None` por padrão). Exige Apache Airflow `>= 3.4.0` (`apache-airflow-task-sdk >= 1.4.0`; levanta `UnsupportedAirflowPartitioningError` em versões anteriores), é estritamente separado do particionamento físico de tabelas e é suprimido em `dry_run=True` (sem invocar callables), skips e falhas, sendo emitido somente na tentativa bem-sucedida. Veja [Chaves Lógicas de Partição em Assets](../core-concepts.md#chaves-logicas-de-particao-em-assets) e [Alinhamento de Partições de Múltiplas Fontes](../core-concepts.md#alinhamento-de-particoes-de-multiplas-fontes).
- **OpenLineage sob demanda:** `get_openlineage_facets_on_start()` e `get_openlineage_facets_on_complete()` importam `airsql[openlineage]` de forma *lazy* para emitir `Dataset` e `SchemaDatasetFacet` (a partir de `Table.schema_fields` ou dtypes de DataFrame), filtrando incondicionalmente URIs transitórias de staging (`_airsql_xstg_*`, `_airsql_xjoin_*`).

Para a semântica completa de URIs, migração de formatos legados e regras de supressão, consulte [Conceitos Fundamentais](../core-concepts.md).

## Resolução de DAG Bundle e Artefatos Pareados

`BaseSQLOperator` (e suas subclasses), `SQLCheckOperator`, `_SQLExportOperator` e os decorators `@sql.*` baseados em SQL (mantendo a contagem total inalterada em 17 decorators `@sql.*`) aceitam os parâmetros *keyword-only*:

- `bundle_manifest: str | Path | None = None` — caminho do manifesto JSON dentro do DAG bundle ativo (suporta templates Jinja e é renderizado mesmo com `context` vazio quando `template_vars` ou argumentos fornecem os valores). Falha de forma fechada com `BundleResolutionError` se informado sem um bundle ativo.
- `require_manifest_version: bool = False` — rejeita manifestos sem `bundle_version` com `BundleVersionMismatchError`.
- `prefer_compiled_sql: bool = False` — prioriza `compiled_text` (quando declarado e verificado no manifesto) no lugar do SQL bruto.

Regras operacionais e de inspeção:

- **Inspeção em execução:** `last_active_bundle` (`ActiveBundle | None`) e `last_bundle_artifact` (`PairedBundleArtifact | None`) permanecem `None` no parse time e são limpos (`None`) ao alternar para SQL inline (em SQL inline com `bundle_manifest`, `last_active_bundle` registra o bundle validado e `last_bundle_artifact` permanece `None`).
- **Checagem de conflito:** informar simultaneamente `File(..., manifest_path=...)` e `bundle_manifest=...` com caminhos distintos após normalização via `Path` levanta `ValueError`.
- **Zero I/O e zero consultas no parse time:** nenhuma consulta a `BaseHook.get_connection()`, hook de banco/warehouse ou leitura de disco (`DagBundlesManager`, SQL ou manifesto) ocorre durante o parsing da DAG.

Para detalhes completos sobre resolução de versões, confinamento de caminhos e validação de manifestos, consulte [Conceitos Fundamentais](../core-concepts.md#resolucao-por-versao-de-dag-bundle).

## Validação em Staging Antes da Publicação (`airsql.staging`)

`SQLToTableOperator`, `SQLReplaceOperator` e `@sql.replace` (preservando a contagem total de 17 decorators `@sql.*`) aceitam os parâmetros *keyword-only* de validação em staging antes da publicação:

- `checks: CheckInput | Sequence[CheckInput] | None = None` — checks executados na fase `pre_publish` sobre uma tabela candidata isolada por tentativa (aceita funções `@sql.check` sem invocação, `SQLCheckOperator`, `StagedCheck` ou callables).
- `post_publish_checks: CheckInput | Sequence[CheckInput] | None = None` — checks *opt-in* executados estritamente na fase `post_publish` após a promoção, contra a tabela viva de destino.
- `publication_strategy: PublicationStrategy = 'auto'` — estratégia de promoção (`'auto' | 'in_place' | 'swap'`).
- `staging_schema: str | None = None` — schema alternativo no PostgreSQL para tabelas candidatas (sem pontos).
- `staging_dataset: str | None = None` — dataset alternativo no BigQuery para tabelas candidatas.
- `validation_timeout: float | None = None` — timeout total em segundos (número finito positivo) para a validação em staging.
- `approval_token: ApprovalTokenInput = None` — `ApprovalToken`, `Mapping` ou callable `(plan)` / `(plan, context)` para o gate `#86`.
- `approval_secret_key: bytes | None = None` — chave HMAC (bytes não vazios) para validar `approval_token`.
- `staged_validation: StagedValidationConfig | None = None` — objeto de configuração consolidado (incompatível com os parâmetros individuais acima; combiná-los lança `ValueError`).

Operadores e checks relacionados:

- `op.last_staged_result` (`StagedPublishResult | None`): registra o resultado completo da execução em staging, inclusive quando um check pós-publicação falha após a promoção (`promoted=True`).
- `SQLCheckOperator(..., timeout_seconds=...)` (e `@sql.check(timeout_seconds=...)`): aceita timeout em segundos (número finito positivo), derivando o menor `statement_timeout` no PostgreSQL (roteando via `PostgresBackend`) e `job_timeout_ms` no BigQuery.

Símbolos públicos em `airsql.staging` e `airsql.modes`:

- **Modelos e helpers de `airsql.staging`:** `StagedCheck`, `pre_publish_check`, `post_publish_check`, `StagedValidationConfig`, `AttemptStagingIdentity`, `CheckExecutionResult`, `StagedPublishResult`.
- **Exceções de `airsql.staging`:** `StagedValidationError`, `StagedCheckFailedError`, `StagedCheckTimeoutError`.
- **Funções de `airsql.staging`:** `build_candidate_table`, `bind_check_sql_to_candidate`, `render_staged_check_sql`, `verify_staged_approval`, `execute_staged_replace`, `resolve_staged_validation_config`.
- **Tipos em `airsql.modes`:** `CheckPhase` (`'pre_publish' | 'post_publish'`) e `PublicationStrategy` (`'auto' | 'in_place' | 'swap'`).

Garantias e guardas *fail-closed*:

- **Segurança de templates:** `template_fields` nunca inclui callables ou configurações de validação em staging (`checks`, `post_publish_checks`, `staged_validation`, `approval_token`).
- **Supressão estrita de outlets:** auto-outlets são suprimidos antes do staging e permanecem suprimidos em qualquer falha (inclusive falha/timeout pós-publicação com `promoted=True` e `publish_result` anexado); o `Asset` lógico só é emitido após sucesso completo.
- **Guardas *fail-closed*:** lançam `ValueError` combinações com `deferrable=True`, execução *cross-engine* com `sources=...`, modos de escrita diferentes de `Replace`, dialetos não suportados (apenas `postgres` e `bigquery`) e `publication_strategy='swap'` com `reader_safe=True` ou `truncate=True`.
- **PostgreSQL:** `in_place` e `reader_safe` preservam a identidade estável da relação (OID, views, FKs, grants e índices sob advisory lock), enquanto `swap` explícito materializa com `project_to_target=False` e remove o backup sem `CASCADE`.
- **BigQuery:** avalia `SchemaContract` com `allow_target_ddl=False`, verifica `exists`, `etag`, `modified` e `created` antes de promover (lançando `ConcurrentSnapshotReplaceError` em conflito) e promove atomicamente por cópia com `WRITE_TRUNCATE`.
- **Gate `#86`:** `ApprovalToken` é verificado após a validação em staging e antes de alterar a tabela viva, lançando `StaleApprovalError` em assinatura inválida, divergência de plano ou expiração.

Para exemplos práticos e detalhes de uso, consulte [`usage/query/replace.md`](../usage/query/replace.md) e [`usage/query/check.md`](../usage/query/check.md).

## Cursores Incrementais Duráveis (`airsql.cursors`)

`SQLToTableOperator` (herdado por `SQLQueryOperator`, `SQLAppendOperator`, `SQLReplaceOperator`, `SQLTruncateOperator`, `SQLMergeOperator`, `SQLDeleteInsertOperator` e pelos 8 decorators de escrita `@sql.*` — `@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.extract_and_load` e `@sql.extract_and_merge`; contagem total de `@sql.*` mantida em **17**) aceita configuração de cursor *keyword-only*:

- `cursor: CursorSpec | IncrementalCursor | None = None` — especificação declarativa de cursor ou vinculação completa de execução (`IncrementalCursor`).
- `cursor_store: CursorStore | None = None` — override opcional do backend de persistência (assume `AirflowVariableCursorStore()` quando omitido).

Variáveis de template em tempo de execução e atributos de inspeção:

- **Variáveis de template injetadas:** `cursor_where`, `cursor_lower`, `cursor_upper`, `cursor_start`, `cursor_end`, `cursor_value`, `cursor_tie_value` e `cursor_window`.
- **Atributos de inspeção:** `last_cursor_window: CursorWindow | None` e `last_cursor_result: CursorRunResult | None`.
- **Estratégias de watermark (`IncrementalCursor.watermark_strategy`):** `'auto'` (usa `upper_bound` se resolvido; caso contrário consulta o máximo no destino), `'upper_bound'`, `'target_max'`, `'sql'` (executa `watermark_sql` contra `watermark_conn='source' | 'target'`) e `'extractor'` (invoca `watermark_extractor(CursorCommitContext)`).
- **Handoff deferrable no BigQuery:** `execute()` serializa `cursor_session` (`to_deferred_dict()`) e `cursor_watermark_sql` para o estado diferido; `execute_complete()` reconstrói `CursorSession.from_deferred_dict(...)`, verifica a propriedade e confirma o cursor somente após a finalização do job (ou aborta o lease em caso de falha). `deferrable=True` rejeita `watermark_extractor` callable com `ValueError`.
- **Guardas *fail-closed*:** rejeita o modo `ExecuteDDL` (`ValueError`) e `cursor_store` sem `cursor` (`ValueError`); nunca adiciona `cursor`, `cursor_store` ou `watermark_extractor` a `template_fields`; e executa zero I/O de `CursorStore` no parse time da DAG ou dentro de `render_template_fields()`.

Consulte [Conceitos Fundamentais](../core-concepts.md#cursores-incrementais-duraveis-e-lookback) para detalhes de propriedade, lookback, tratamento de empates, fencing, backfill e recuperação.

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

## Regras de Qualidade Reutilizáveis e Verificações de Arquivos (airsql.checks)

O `SQLCheckOperator` (e o `@sql.check`) suporta tanto definições reutilizáveis `QualityRule` (`NotNullRule`, `UniqueRule`, `FreshnessRule` ou as funções auxiliares `not_null`, `unique`, `freshness`) quanto verificações de arquivos via DataFusion sobre `ObjectStoragePath` / caminhos locais quando o extra opcional `airsql[datafusion]` está instalado:

- `file_sources: Mapping[str, Any] | None = None` — entradas nomeadas de arquivo ou object storage (`FileCheckSource`, `ObjectStoragePath`, `str` ou `Path`); mutuamente exclusivo com `conn_id` / `source_conn` e `deferrable=True`.
- `file_check_policy: FileCheckPolicy | None = None` — política de execução limitada no DataFusion (`memory_limit_mb`, `max_spill_mb`, `threads`, headroom de memória do SO, `strict_single_column`, `allow_remote_object_stores`, `parquet_pruning`).
- `allowed_directories: Sequence[str | Path] | None = None` — diretórios locais aprovados aplicados por `validate_approved_path()`.
- `storage_conn_id: str | None = None` — ID de conexão padrão do Airflow para origens em object storage remoto.
- `last_file_check_stats: FileCheckExecutionStats | None` — telemetria preenchida no `SQLCheckOperator` após a execução de um check de arquivo.

Veja [Verificações de Qualidade de Dados](../usage/query/check.md) para semântica das regras, guardas de segurança e exemplos de DAG pré-carga.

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

Quando `sources={...}` é informado em um `SQLToTableOperator` (por exemplo `SQLQueryOperator` ou `SQLReplaceOperator`) para um modo não DDL:

- **Execução cross-engine com staging mínimo (`#62`):** o operador delega para `execute_cross_engine_materialization` e armazena o plano em `op.last_execution_plan` (`SQLExecutionPlan`) e o resultado completo em `op.last_execution_result` (`CrossEngineExecutionResult`), além de `op.last_summary`.
- **Limpeza em `on_kill()` e cancelamento de jobs:** durante a execução, o operador mantém um `ActiveStagingRegistry` interno; `on_kill()` remove tabelas/URIs de staging ativos com redação de segredos (`redact_secrets`) em avisos e preserva o cancelamento do job BigQuery ativo.
- **Linhagem OpenLineage limpa:** `get_openlineage_facets_on_start()` e `get_openlineage_facets_on_complete()` excluem URIs transitórias de staging (`_airsql_xjoin_*` e `_airsql_xstg_*` via `is_transient_staging_uri`), mantendo os inlets/outlets das tabelas originais.
- **Restrição de `deferrable=True`:** em execuções não `dry_run` com `sources={...}`, `deferrable=True` levanta `ValueError` quando o destino é PostgreSQL (`output_table.db_type == 'postgres'`, mesmo quando todas as origens compartilham a mesma conexão) ou quando alguma origem usa um `conn_id` diferente do destino (caminhos *cross-connection*).

## SQLQueryOperator

::: airsql.operators.SQLQueryOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

- **Modo de escrita opcional (`mode: modes.WriteMode | None = None`):** `SQLQueryOperator` aceita o parâmetro *keyword-only* `mode`, assumindo `modes.Append()` por padrão (ou `modes.Replace(truncate=True)` quando `pre_truncate=True`). Combinar `mode` com `pre_truncate=True` levanta `ValueError`, e valores que não sejam `WriteMode` levantam `TypeError`. O modo resolvido fica exposto em `op.definition.write_mode` e participa do fingerprinting de plano (por exemplo, `kind='scd2'` para `modes.SCD2`). Veja [Consulta para Tabela](../usage/query/query.md) e [SCD2](../usage/query/merge.md#slowly-changing-dimension-tipo-2-scd2).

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

- **Suporte opcional a Polars (`df_type='polars'`):** `SQLDataFrameOperator` usa `df_type='pandas'` por padrão e exige de forma *lazy* o extra `airsql[polars]` (`polars>=1.26.0`) quando `df_type='polars'` é selecionado. Suportado em `postgres`, `bigquery` (incluindo execução síncrona, checkpoints duráveis e `deferrable=True` via `RowIterator.to_arrow()` → `polars.from_arrow()` nativo), `trino` e `duckdb`; backends não suportados levantam `TypeError`. Quando `do_xcom_push=True` dentro de um contexto de task do Airflow, `guard_polars_xcom_handoff` falha rápido com um `TypeError` acionável se a pilha ativa de XCom/serde não conseguir serializar e desserializar `polars.DataFrame`. Veja [Retornar DataFrame](../usage/query/dataframe.md) para o comportamento de cada backend e o handoff por referência de arquivo Parquet.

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

## Capacidades e Políticas do Planner

Consulte o [Guia de Consultas](../usage/query/index.md#capacidades-de-backend-e-politicas-de-execucao) para semântica de capacidades, precedência de rotas, controles de política e um exemplo completo. Para materialização cross-database (`#62`) e federação BigQuery `EXTERNAL_QUERY` (`#63`), consulte a [Referência da API do Planejador](planner.md).

`FederationMapping.source_type` aceita `FederationSourceType` (`cloud_sql_postgres` ou `alloydb_postgres`) para validação simétrica contra o engine da origem. `PlannerPolicy` também expõe `max_staged_rows`, `max_staged_bytes` e `max_estimated_cost_usd` para limitar o staging e o custo estimado de forma fail-closed.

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

