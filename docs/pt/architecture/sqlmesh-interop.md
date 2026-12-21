---
icon: lucide/git-compare
description: "Contrato versionado e sem dependências de interoperabilidade com o SQLMesh (airsql_sqlmesh_contract_v1), fronteiras de propriedade, semântica de intervalos e matriz de paridade fail-closed (#89)."
---

# Contrato de Interoperabilidade com o SQLMesh

O AirSQL integra-se ao SQLMesh por meio de um **artefato de build versionado e sem dependências** (`airsql_sqlmesh_contract_v1`) exportado em um ambiente de CI/build isolado e consumido em runtime por operadores nativos do AirSQL para Airflow 3 (`SQLMeshModelOperator`, uma subclasse de `SQLReplaceOperator`).

## Motivação e Desacoplamento de Dependências

### Por Que o SQLMesh Não Pode Compartilhar o Runtime do Airflow

`sqlmesh 0.237.0` fixa `sqlglot~=30.8.0`, enquanto o extra `[analysis]` do AirSQL exige `sqlglot>=30.40.0` (verificado em `30.41.0` na [Matriz de Compatibilidade](../compatibility.md)). Instalar ambos os pacotes no mesmo ambiente Python cria um conflito de dependências insolúvel.

Mesmo sem `[analysis]`, o AirSQL mantém schedulers e workers do Airflow completamente isolados do SQLMesh e do dbt:

- **Zero imports de `sqlmesh` ou `sqlglot` no core, scheduler e workers do AirSQL.** `airsql.sqlmesh.contract`, `airsql.sqlmesh.loader` e `airsql.sqlmesh.builder` dependem exclusivamente da biblioteca padrão do Python e de módulos core do AirSQL (`airsql.bundles`, `airsql.file`, `airsql.operators`, `airsql.table`).
- **Exporter preguiçoso apenas para tempo de build.** `airsql.sqlmesh.exporter` (`export_sqlmesh_project`) importa `sqlmesh.core.context.Context` de forma preguiçosa dentro do corpo da função e levanta `SQLMeshExporterUnavailableError` (`ImportError`) se for executado sem o `sqlmesh` instalado.
- **Sem suposição de manifesto nativo estilo dbt e sem grafos de dependência acoplados.** Diferentemente do `manifest.json` estático do dbt, o planejamento em runtime do SQLMesh depende de conexões de gateway ao vivo, ponteiros de ambiente e tabelas internas de estado de snapshots. O AirSQL nunca presume que exista um manifesto ou banco de estado do SQLMesh nos workers e nunca acopla o grafo de snapshots/ambientes do SQLMesh ao scheduler em runtime do Airflow. Em vez disso, a CI exporta um artefato JSON `airsql_sqlmesh_contract_v1` autocontido e verificado criptograficamente, além de arquivos SQL puros renderizados.

## Schema do Contrato (`airsql_sqlmesh_contract_v1`)

O formato do contrato (`CONTRACT_VERSION = "airsql_sqlmesh_contract_v1"`) é definido em [`src/airsql/sqlmesh/contract.py`](https://github.com/1cadumagalhaes/airsql/blob/main/src/airsql/sqlmesh/contract.py) e validado de forma estrita por `parse_sqlmesh_contract` / `load_sqlmesh_contract` em [`src/airsql/sqlmesh/loader.py`](https://github.com/1cadumagalhaes/airsql/blob/main/src/airsql/sqlmesh/loader.py).

### Campos de Nível Superior

| Campo | Tipo | Obrigatório | Descrição |
| --- | --- | --- | --- |
| `contract_version` | `string` | Sim | Deve ser `"airsql_sqlmesh_contract_v1"` (`SUPPORTED_CONTRACT_VERSIONS`). |
| `artifact_id` | `string` | Sim | Identificador único não vazio do artefato de build exportado. |
| `generated_at` | `string` (ISO-8601 UTC) | Sim | Timestamp UTC com timezone de quando o contrato foi exportado. |
| `expires_at` | `string \| null` | Não | Timestamp UTC opcional de expiração; deve ser estritamente posterior a `generated_at`. |
| `max_age_seconds` | `integer \| null` | Não | TTL opcional não negativo em segundos a partir de `generated_at`. |
| `bundle_name` | `string \| null` | Não | Metadado de nome do Airflow DAG Bundle (`#67`). |
| `bundle_version` | `string \| null` | Não | Versão fixada do Airflow DAG Bundle (`#67`) verificada no carregamento e na execução. |
| `source_metadata` | `object` | Sim | Proveniência (`project_name`, `sqlmesh_version`, `sqlglot_version`, `git_sha`, `migrated_from_dbt`, `dbt_project_name`). |
| `environment` | `object` | Sim | Ambiente de destino (`name`, `gateway`, `dialect`, `default_catalog`, `default_schema`, `airflow_conn_id`). |
| `ownership` | `object` | Sim | Política de propriedade fail-closed (`scheduling`, `snapshots`, `backfills`, `physical_naming`, `publication`, `allow_sqlmesh_state_mutation`). |
| `relations` | `array<object>` | Sim | Relações upstream somente leitura `external_source` e `sqlmesh_managed`. |
| `models` | `array<object>` | Sim | Modelos SQL `FULL` de propriedade do AirSQL para materialização como tasks do Airflow. |
| `artifacts` | `object` | Não (emitido por `to_dict()`) | Mapa de `rendered_sql_path` relativo para `{"sha256": "<64-char hex>"}` para verificação de manifesto do Airflow DAG Bundle (`#67`). |

### Campos de Modelo e Relação

- **`relations[]` (`SQLMeshRelationRef`):** `name`, `physical_name`, `ownership` (`"external_source"` ou `"sqlmesh_managed"`), `access` (deve ser `"read_only"`), e opcionais `gateway`, `dialect`, `project`, `location`, `snapshot_version` e `managed_by_environment`.
- **`models[]` (`SQLMeshModelSpec`):** `name`, `physical_name`, `kind` (deve ser `"FULL"`), `language` (deve ser `"sql"`), `ownership` (deve ser `"airsql_owned"`), `task_id`, `gateway`, `dialect`, `project`, `location`, `rendered_sql`, `rendered_sql_path`, `rendered_sql_sha256`, `depends_on`, `sources`, `interval` (`unit`, `cron`, `start_date`, `end_date`, `boundary_mode`, `sql_interval_params`), `audits`, `macros`, `pre_statements`, `post_statements`, `python_env_keys`, `description` e `columns`.

### Integridade, Atualidade (Freshness) e Proteções contra Path Traversal

1. **Verificação SHA-256:** Todo modelo exige um `rendered_sql_sha256` hexadecimal em minúsculas de 64 caracteres. Tanto `load_sqlmesh_contract` quanto `SQLMeshModelOperator._prepare_execution_sql` verificam `sha256_text(sql_text)` contra `rendered_sql_sha256`. Quando tanto `rendered_sql` quanto `rendered_sql_path` estão presentes, o texto de ambos deve coincidir byte a byte. O mapa `artifacts` espelha `rendered_sql_path -> {"sha256": ...}` para compatibilidade com `airsql.bundles.load_bundle_manifest` (`#67`).
2. **Atualidade e TTL (`validate_artifact_freshness`):**
   - Rejeita artefatos com data futura cujo `generated_at` exceda `now + max_future_skew_seconds` (`DEFAULT_MAX_FUTURE_SKEW_SECONDS = 300`).
   - Rejeita artefatos expirados quando `now >= expires_at`.
   - Quando `artifact.max_age_seconds` ou o parâmetro de runtime `override_max_age_seconds` é fornecido, impõe `(now - generated_at) <= min(ttls)`. Falhas levantam `SQLMeshStaleArtifactError`.
3. **Proteções contra path traversal:**
   - `_resolve_model_sql_path` rejeita caminhos absolutos, segmentos `..` e qualquer caminho resolvido que escape de `sql_root` (`SQLMeshContractError`) ou da raiz do DAG bundle ativo do Airflow (`BundlePathTraversalError`).
   - Quando um `ActiveBundle` está ativo, `load_sqlmesh_contract` também verifica se `sql_root` permanece dentro de `bundle_root`.
   - O `exporter` valida `contract_filename` e os destinos de SQL de saída para que as exportações não possam gravar fora de `output_dir`.

## Matriz de Fronteira de Propriedade

O AirSQL impõe uma fronteira estrita entre tabelas upstream, tabelas gerenciadas pelo SQLMesh somente leitura e modelos materializados pelo AirSQL.

### Classes de Propriedade de Relações e Modelos

| Classe | Escopo | Acesso no AirSQL | Materializado por | Asset URI |
| --- | --- | --- | --- | --- |
| `external_source` | Tabelas brutas/upstream em `relations[]` | `read_only` | Sistema externo | `airsql://database/<conn_id>/<fq_table>` |
| `sqlmesh_managed` | Tabelas ainda gerenciadas pelo SQLMesh (por exemplo, modelos incrementais ou SCD Type 2) em `relations[]` | Estritamente `read_only` | CI/runner externo do SQLMesh | `airsql://database/<conn_id>/<fq_table>` |
| `airsql_owned` | Modelos SQL `FULL` exportados em `models[]` | Destino de leitura/gravação (`SQLReplaceOperator`) | AirSQL (`SQLMeshModelOperator`) | `airsql://database/<conn_id>/<fq_table>` |

### Invariantes da Política de Propriedade (`SQLMeshOwnershipPolicy`)

| Campo da política | Valor exigido | Valores rejeitados | Classe de falha |
| --- | --- | --- | --- |
| `scheduling` | `"airsql"` | `"sqlmesh"` ou qualquer outro valor | `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `snapshots` | `"none"` ou `"airsql"` | `"sqlmesh"` | `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `backfills` | `"airsql"` | `"sqlmesh"` ou qualquer outro valor | `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `physical_naming` | `"explicit_physical"` ou `"airsql_logical"` | `"sqlmesh_versioned"` (proibido), valores desconhecidos | `SQLMeshOwnershipViolationError` (para `sqlmesh_versioned`) / `SQLMeshUnsupportedFeatureError` (`unsupported_ownership`) |
| `publication` | `"airsql_owned"` | `"sqlmesh_managed"` | `SQLMeshOwnershipViolationError` |
| `allow_sqlmesh_state_mutation` | `false` | `true` ou não booleano | `SQLMeshOwnershipViolationError` |

### Tabelas Internas e Versionadas Proibidas do SQLMesh

O AirSQL proíbe explicitamente mirar, gravar ou mutar qualquer tabela interna de estado do SQLMesh ou tabela de snapshot versionada (`is_sqlmesh_internal_table` + `validate_not_managed_or_internal_target`):

- `sqlmesh._snapshots`
- `sqlmesh._environments`
- `sqlmesh._intervals`
- `sqlmesh._versions`
- `sqlmesh._auto_restatements`
- Qualquer relação em um segmento de schema `sqlmesh` (`*.sqlmesh.*`) ou qualquer nome físico de tabela versionada `sqlmesh__*`

Qualquer `physical_name` de modelo que colida com uma relação `sqlmesh_managed` ou com uma tabela interna `sqlmesh.*` / `sqlmesh__*` levanta `SQLMeshOwnershipViolationError`. Qualquer SQL renderizado que contenha instruções diferentes de `SELECT`/`WITH` ou DDL/DML referenciando `sqlmesh.` ou `sqlmesh__` também levanta `SQLMeshOwnershipViolationError`.

## Semântica de Fronteiras de Intervalo

A macro `@end_ds` do SQLMesh representa uma data final **inclusiva**, enquanto o Airflow agenda tasks sobre intervalos **semiabertos** `[data_interval_start, data_interval_end)`.

Durante a exportação, `airsql.sqlmesh.exporter` substitui as datas sentinela passadas a `model.render_query(...)` por parâmetros Jinja canônicos e, no momento da execução da task, `compute_interval_variables` valida a janela `[data_interval_start, data_interval_end)` do Airflow e calcula:

| Parâmetro AirSQL | Formato / Definição | Exemplo para `[2026-01-15T00:00:00Z, 2026-01-16T00:00:00Z)` |
| --- | --- | --- |
| `start_ts` | `start_utc.strftime('%Y-%m-%dT%H:%M:%SZ')` | `2026-01-15T00:00:00Z` |
| `end_ts` | `end_utc.strftime('%Y-%m-%dT%H:%M:%SZ')` | `2026-01-16T00:00:00Z` |
| `start_ds` | `start_utc.strftime('%Y-%m-%d')` | `2026-01-15` |
| `end_ds` | `end_utc.strftime('%Y-%m-%d')` (data do limite exclusivo) | `2026-01-16` |
| `end_ds_inclusive` | `(end_utc - timedelta(microseconds=1)).strftime('%Y-%m-%d')` | `2026-01-15` |
| `execution_ds` | Alias para `start_ds` | `2026-01-15` |
| `execution_ts` | Alias para `start_ts` | `2026-01-15T00:00:00Z` |

### Alinhamento de Unidade e Validação de Limites

Quando `SQLMeshBuildOptions.enforce_interval_boundaries=True` (padrão) e um modelo define um `interval`:

1. Tanto `data_interval_start` quanto `data_interval_end` devem estar presentes, possuir timezone e satisfazer `start_utc < end_utc`.
2. `start_utc` deve ser `>=` ao `start_date` do modelo (meia-noite UTC para `YYYY-MM-DD`), e `end_utc` deve ser `<=` ao `end_date` do modelo (meia-noite UTC `+ 1 dia` para `YYYY-MM-DD`).
3. O alinhamento da `unit` do intervalo (`hour`, `day`, `month`) é imposto:
   - `hour`: minuto, segundo e microssegundo devem ser `0` em ambos os limites.
   - `day`: hora, minuto, segundo e microssegundo devem ser `0` (meia-noite UTC) em ambos os limites.
   - `month`: o dia deve ser `1` e o horário deve ser meia-noite UTC em ambos os limites.

## Fixture de Migração dbt-para-SQLMesh

O repositório inclui uma fixture ponta a ponta completa de migração em `tests/fixtures/sqlmesh_project/`:

| Estágio | Caminho da Fixture | Papel |
| --- | --- | --- |
| 1. Modelos dbt originais | `tests/fixtures/sqlmesh_project/dbt_origin/stg_orders.sql`, `daily_customer_revenue.sql` | Modelos dbt de origem usando `{{ config(materialized='table') }}`, `{{ source(...) }}`, `{{ ref(...) }}` e `{{ var(...) }}`. |
| 2. Modelos SQLMesh | `tests/fixtures/sqlmesh_project/config.yaml`, `models/stg_orders.sql`, `models/daily_customer_revenue.sql` | Modelos SQLMesh `FULL` traduzidos (`dialect postgres`, `cron '@daily'`, `start '2026-01-01'`) usando `@start_ts`, `@end_ts`, `@start_ds` e `@end_ds`. |
| 3. Contrato e SQL exportados | `tests/fixtures/sqlmesh_project/exported/sqlmesh_contract.json`, `exported/rendered/analytics__stg_orders.sql`, `exported/rendered/analytics__daily_customer_revenue.sql` | Artefato `airsql_sqlmesh_contract_v1` validado (`bundle_version: "2026.01.15-rev1"`, `migrated_from_dbt: true`, `dbt_project_name: "commerce_dbt"`), `raw.orders` somente leitura (`external_source`) e `sqlmesh_managed.customer_segments` (`analytics.customer_segments`, `sqlmesh_managed`), além de arquivos SQL indexados por SHA-256 usando `{{ start_ts }}`, `{{ end_ts }}`, `{{ start_ds }}` e `{{ end_ds_inclusive }}`. |
| 4. Saída de verificação golden | `tests/fixtures/sqlmesh_project/exported/reference_expected_output.json` | Linhas iniciais (seed) para `raw.orders` e `analytics.customer_segments`, intervalo ativo `[2026-01-15T00:00:00Z, 2026-01-16T00:00:00Z)`, ordem de execução `["analytics.stg_orders", "analytics.daily_customer_revenue"]` e linhas exatas de saída esperada. |
| 5. Tasks e Assets da DAG do Airflow | `examples/sqlmesh_compiled_models_dag.py` | Constrói `sqlmesh__analytics__stg_orders >> sqlmesh__analytics__daily_customer_revenue` (`SQLMeshModelOperator`) com os Asset URIs canônicos `airsql://database/pg_analytics/raw.orders`, `airsql://database/pg_analytics/analytics.customer_segments`, `airsql://database/pg_analytics/analytics.stg_orders` e `airsql://database/pg_analytics/analytics.daily_customer_revenue`. |

## Matriz de Versões

| Componente | Runtime do Worker / Scheduler do Airflow | Ambiente Isolado de Build / CI do SQLMesh |
| --- | --- | --- |
| Python | `>= 3.12` | `>= 3.12` |
| Apache Airflow | `>= 3.3.1` (verificado `3.4.1`) | Não necessário |
| `airsql` | `0.24.0` | `0.24.0` (usado para `python -m airsql.sqlmesh.exporter`) |
| `sqlmesh` | **Zero (`0`) — não deve ser instalado** | `0.237.0` (`uv run --no-project --with "sqlmesh==0.237.0"`) |
| `dbt` | **Zero (`0`) — não necessário** | Opcional apenas ao migrar/validar fontes dbt separadamente |
| `sqlglot` | Opcional (`>= 30.40.0`, verificado `30.41.0` apenas para `airsql[analysis]`) | `~= 30.8.0` (fixado transitivamente por `sqlmesh 0.237.0`) |

## Lacunas de Paridade e Matriz de Erros Fail-Closed

O AirSQL falha de forma fechada (fail-closed) na exportação, carregamento, construção da DAG e execução da task sempre que um recurso do SQLMesh ou invariante do artefato estiver fora do contrato.

> **Nota:** `SQLMeshUnsupportedFeatureError` define `.feature_code`, `.model_name` e `.remediation`. Exceções dedicadas de contrato, atualidade (freshness), bundle, intervalo, propriedade e path traversal são subclasses distintas de `SQLMeshInteropError` sem `.feature_code`.

| Categoria / Condição | Classe de Erro do AirSQL | `feature_code` | Remediação |
| --- | --- | --- | --- |
| Modelos incrementais (`INCREMENTAL_BY_TIME_RANGE`, `INCREMENTAL_BY_UNIQUE_KEY`, `INCREMENTAL_BY_PARTITION`, `INCREMENTAL_UNMANAGED`) | `SQLMeshUnsupportedFeatureError` | `unsupported_model_kind` | Converta para modelos SQL `FULL` ou mantenha no SQLMesh expondo como `sqlmesh_managed` (`read_only`). |
| Modelos SCD Type 2 (`SCD_TYPE_2`, `SCD_TYPE_2_BY_TIME`, `SCD_TYPE_2_BY_COLUMN`) | `SQLMeshUnsupportedFeatureError` | `unsupported_model_kind` | Mantenha modelos SCD Type 2 no SQLMesh e exponha como `sqlmesh_managed` (`read_only`). |
| Outros tipos diferentes de `FULL` (`VIEW`, `SEED`, `EMBEDDED`, `EXTERNAL`, `PYTHON`, `CUSTOM`, `MANAGED`) | `SQLMeshUnsupportedFeatureError` | `unsupported_model_kind` | Exporte modelos com `kind = 'FULL'` ou referencie relações gerenciadas externamente como `external_source` / `sqlmesh_managed`. |
| Modelos em linguagem Python (`language='python'` / `is_python=True`) | `SQLMeshUnsupportedFeatureError` | `unsupported_language` | Reescreva como modelos `FULL` em SQL puro ou como tasks Python nativas do Airflow. |
| Auditorias de modelo (`audits=[...]`) | `SQLMeshUnsupportedFeatureError` | `unsupported_audit` | Substitua auditorias do SQLMesh por tasks `@sql.check` downstream no AirSQL. |
| Macros não renderizadas, controle de fluxo Jinja (`{% ... %}`), `{{`/`}}` sem par, `@def`/`@start_ds`/etc., macros dbt (`ref`, `source`, `config`, `var`, `this`) ou variáveis Jinja não permitidas | `SQLMeshUnsupportedFeatureError` | `unsupported_macro` | Renderize completamente todas as macros do SQLMesh/dbt durante a exportação; permita apenas `SUPPORTED_SQL_INTERVAL_PARAMS`. |
| Instruções diferentes de `SELECT`/`WITH` ou DDL/DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `DROP`, `ALTER`, `TRUNCATE`, `CREATE`, etc.) | `SQLMeshUnsupportedFeatureError` | `unsupported_statement` | Exporte uma única consulta `SELECT` ou `WITH` somente leitura; o AirSQL cuida das gravações de substituição. |
| Hooks `pre_statements` / `post_statements` | `SQLMeshUnsupportedFeatureError` | `unsupported_hook_statements` | Mova o SQL de preparação/limpeza para tasks `@sql.ddl` ou operadores separados no AirSQL. |
| `python_env_keys` | `SQLMeshUnsupportedFeatureError` | `unsupported_python_env` | Incorpore constantes diretamente no SQL renderizado antes da exportação. |
| Dialetos SQL não suportados (qualquer valor fora de `postgres`/`postgresql`, `bigquery`, `trino`, `duckdb`) | `SQLMeshUnsupportedFeatureError` | `unsupported_dialect` | Direcione para `postgres`, `bigquery`, `trino` ou `duckdb`. |
| Artefato obsoleto, expirado ou com clock skew futuro (`> 300s` de skew, `now >= expires_at`, ou idade `> max_age_seconds`) | `SQLMeshStaleArtifactError` | `—` | Execute novamente a exportação na CI para gerar um artefato de contrato atualizado. |
| Incompatibilidade de versão do DAG Bundle (`#67`), ausência de `bundle_version` com `require_bundle_version=True`, ou bundle ativo sem versão | `SQLMeshBundleMismatchError` | `—` | Reexporte o contrato com `--bundle-version` correspondente e faça deploy da revisão correspondente do DAG bundle. |
| Violação de limite de intervalo (`data_interval_start`/`end` ausente/ingênuo/desalinhado/invertido, fora de `start_date`/`end_date`, `end_date <= start_date`) | `SQLMeshIntervalBoundaryError` | `—` | Alinhe `schedule` e `start_date`/`end_date` da DAG à `unit` do modelo (`hour`/`day`/`month`) e aos limites UTC. |
| `unit` de intervalo não suportada, `boundary_mode != 'half_open'`, ou `sql_interval_params` desconhecidos | `SQLMeshUnsupportedFeatureError` | `unsupported_interval_semantics` | Use `unit` em `{hour, day, month}`, `boundary_mode='half_open'` e apenas parâmetros de intervalo suportados. |
| Violação de propriedade (`allow_sqlmesh_state_mutation=True`, `publication != 'airsql_owned'`, `physical_naming='sqlmesh_versioned'`, relação com `access != 'read_only'`, alvo em `sqlmesh.*`/`sqlmesh__*` ou tabela `sqlmesh_managed`, desvio de alvo ao recarregar, ou instrução não permitida referenciando `sqlmesh.`/`sqlmesh__`) | `SQLMeshOwnershipViolationError` | `—` | Mantenha `allow_sqlmesh_state_mutation=false`, `publication='airsql_owned'`, alvos não versionados e grave apenas em tabelas `airsql_owned`. |
| Modo de propriedade não suportado (`scheduling != 'airsql'`, `backfills != 'airsql'`, `snapshots='sqlmesh'`, `physical_naming` desconhecido) | `SQLMeshUnsupportedFeatureError` | `unsupported_ownership` | Delegue agendamento/backfills ao AirSQL (`'airsql'`) e defina `snapshots='none'` ou `'airsql'`. |
| JSON/schema malformado, divergência de SHA-256, divergência entre SQL inline e arquivo, dependências de modelo cíclicas ou ausentes, ou `operator_kwargs` proibidos | `SQLMeshContractError` | `—` | Reexporte um contrato limpo sem edições manuais no SQL renderizado ou nos digests. |
| Path traversal fora de `sql_root` ou da raiz do Airflow DAG bundle | `BundlePathTraversalError` / `SQLMeshContractError` | `—` | Garanta que `rendered_sql_path` seja relativo e esteja dentro do diretório do bundle/contrato. |
| Chamada a `export_sqlmesh_project` sem o `sqlmesh` instalado | `SQLMeshExporterUnavailableError` | `—` | Execute o exporter dentro de um ambiente de CI/build isolado (`uv run --no-project --with "sqlmesh==0.237.0"`). |

## Páginas Relacionadas

- [Guia de Uso do SQLMesh](../usage/sqlmesh.md) — Fluxo de exportação na CI, configuração em DAGs do Airflow 3 e guia de migração
- [Matriz de Compatibilidade](../compatibility.md) — Versões verificadas de Python, Airflow e `sqlglot`
- [Exemplos](../examples/index.md) — Exemplos ponta a ponta de DAGs do Airflow 3 incluindo modelos compilados do SQLMesh
