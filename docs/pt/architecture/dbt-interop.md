---
icon: lucide/git-branch
description: "Decisão de arquitetura e fronteira de segurança para o consumidor opcional de artefatos compilados do dbt no AirSQL (airsql.dbt, #52 e #68): decisão Go/No-Go, gate de versão do manifest, frescor por bundle de DagRun, scanner de segurança SQL, posicionamento cross-engine via airsql.planner e contrato fail-closed."
---

# Interoperabilidade com dbt: Consumidor de Artefatos Compilados

Esta decisão de arquitetura registra a avaliação do AirSQL para interoperabilidade com dbt (`#52`) e documenta o desenho implementado em `src/airsql/dbt/` (`#68`). Em vez de embutir ou invocar o `dbt-core` por subprocesso, o `airsql.dbt` consome artefatos compilados pelo CI (`target/manifest.json` e `target/compiled/**`) e converte modelos `table` e `view` suportados em operadores nativos do AirSQL para Airflow 3.

## Resumo Executivo e Decisão Explícita de Go / No-Go

O AirSQL adota um **GO Condicional** para um consumidor opcional e delimitado de artefatos compilados e um **NO-GO** explícito para a execução do `dbt` no worker ou durante o parsing de DAGs.

| Decisão | Escopo | Justificativa |
| --- | --- | --- |
| **GO Condicional** | Consumidor opcional `airsql.dbt` de artefatos compilados para modelos `table` e `view` no Airflow 3 | Zero dependências de `dbt` ou `cosmos` em runtime nos workers, zero I/O de warehouse ou subprocesso durante o parsing da DAG, linhagem nativa com Assets/OpenLineage do AirSQL, retentativas independentes por modelo, validação fail-closed e planejamento cross-engine baseado em AST via `airsql.planner`. |
| **NO-GO** | Instalar ou invocar `dbt-core` em todos os workers do Airflow | Acopla imagens de worker e resolução de dependências aos pacotes de adapters do dbt, adiciona overhead de ciclo de vida de CLI/subprocesso por task e contorna os contratos de planejador, Asset URI e validação em staging do AirSQL. |
| **NO-GO** | Executar `dbt compile` durante o parsing de DAGs do Airflow | Viola o isolamento de parse-time do Airflow ao introduzir consultas de metadados no warehouse, latência de compilação Jinja e formatos de DAG não determinísticos nos pods do scheduler/DAG processor. |
| **NO-GO** | Reescrever SQL compilado arbitrário via regex ou substituição de strings | Frágil diante de aspas de identificadores, CTEs, subqueries e semântica entre dialetos; SQL cross-engine precisa passar pela análise de AST e pelos guardas de dialeto do `airsql.planner`. |
| **NO-GO** | Aproximar silenciosamente recursos não suportados do dbt | Modelos incrementais, hooks, materializações customizadas, macros com efeitos colaterais e testes do dbt (`test.*`) são rejeitados em modo fail-closed para que semântica não suportada nunca vire corrupção silenciosa de dados. |

### Condições Obrigatórias para o GO

O **GO** só vale quando todas as seis fronteiras abaixo são aplicadas em conjunto:

1. Apenas versões de schema do `manifest.json` validadas no gate (`v10`, `v11`, `v12`) e dialetos suportados pelo AirSQL (`postgres`, `bigquery`, `duckdb`, `trino`) são aceitos.
2. Os artefatos são compilados uma única vez no CI, empacotados no bundle da DAG e reverificados em runtime (`execute()`) antes da execução do SQL.
3. O SQL compilado passa por confinamento de diretório/symlink, verificação de ausência de Jinja e scanner SQL de declaração única somente leitura.
4. Apenas materializações `table` (`SQLReplaceOperator`) e `view` (`SQLToTableOperator` com `modes.ExecuteDDL()`) são executadas.
5. Modelos cross-engine são apenas `table`, configurados explicitamente com `DbtCrossEngineModelConfig` e planejados por `airsql.planner.plan_cross_engine_sql`.
6. Qualquer recurso, chave de configuração, macro ou nó de teste fora do subconjunto suportado falha de forma fechada (fail-closed) durante o parsing do manifesto ou construção da DAG.

## Versões Suportadas do Schema `manifest.json` (Gate de Versão)

A função `parse_manifest_schema_version` (`src/airsql/dbt/manifest.py`) aplica um gate estrito de URI por regex antes de ler nós ou construir tasks:

```text
^https://schemas\.getdbt\.com/dbt/manifest/v(?P<version>[1-9][0-9]*)\.json$
```

- **Versões de schema aceitas:** `SUPPORTED_MANIFEST_SCHEMA_VERSIONS = frozenset({10, 11, 12})`.
  - **v11 / v12:** lê `raw_code` e `compiled_code`.
  - **Compatibilidade com v10:** `_parse_code_field` lê `raw_code` / `compiled_code` primeiro e recorre aos campos `raw_sql` / `compiled_sql` da v10 quando as chaves mais novas estão ausentes.
- **Entradas rejeitadas:** valores não string, URIs malformadas, manifestos `<v10` e `>v12` levantam `UnsupportedDbtArtifactVersionError` imediatamente.
- **Adapters suportados (`SUPPORTED_ADAPTER_DIALECTS`):** apenas `postgres`, `postgresql` (normalizado para `'postgres'`), `bigquery`, `duckdb` e `trino` são aceitos. Qualquer outro `metadata.adapter_type` levanta `UnsupportedDbtFeatureError`.

## Frescor dos Artefatos e Pareamento de Versão (Reuso de Bundles de DagRun `#67`)

No fluxo suportado, o CI executa `dbt compile` uma vez e entrega `target/manifest.json`, `target/compiled/**` e um `bundle_manifest.json` opcional da `#67` dentro do DAG bundle versionado do Airflow (`src/airsql/bundles.py`).

### Reuso das Primitivas de Bundle da `#67`

`src/airsql/dbt/loader.py` delega a resolução de bundles e o carregamento de manifestos diretamente para `airsql.bundles`:

- `resolve_active_bundle` -> retorna um `ActiveBundle` imutável com a raiz resolvida e a versão ativa do bundle.
- `load_bundle_manifest` -> carrega `BundleManifest` com entradas `sha256` por artefato (`tests/fixtures/dbt_project/bundle_manifest.json` exemplifica essa estrutura).
- Exceções de bundle (`BundlePathTraversalError`, `BundleVersionMismatchError`, `BundleArtifactMismatchError`, `BundleResourceNotFoundError`, `BundleResolutionError`) são traduzidas por `_translate_bundle_errors` em `DbtSecurityBoundaryError` ou `StaleDbtArtifactError`, preservando a causa original (`raise ... from exc`).

### Gates de Integridade e Frescor em Parse-Time

`load_dbt_project` (`DbtArtifactLoadOptions`) aplica sete verificações em camadas antes de retornar `LoadedDbtProject`:

| Gate | Configuração / Mecanismo | Comportamento Fail-Closed (`StaleDbtArtifactError` / `DbtManifestError`) |
| --- | --- | --- |
| **Alinhamento de `bundle_version`** | `expected_bundle_version`, `active_bundle.version`, `bundle_manifest.bundle_version` e `bundle_version` do manifesto dbt (raiz ou `metadata.bundle_version`) | Qualquer divergência levanta `StaleDbtArtifactError`. Definir `expected_bundle_version` falha em modo fechado quando `active_bundle.version is None` ou quando não há bundle ativo nem `bundle_version` no manifesto. `require_bundle_manifest_version=True` exige versão correspondente em `bundle_manifest.json`. |
| **Verificação SHA-256** | `expected_manifest_sha256` e `bundle_manifest.artifacts` (`require_bundle_manifest_entries`) | Valida `target/manifest.json` e cada arquivo `compiled_path` contra digests SHA-256. Com `require_bundle_manifest_entries=True`, entradas ausentes ou sem campo `sha256` levantam `StaleDbtArtifactError`. |
| **Igualdade entre arquivo compilado e manifesto** | `_read_compiled_model_sql` (`_normalize_sql`) | Normaliza `\r\n` para `\n` e remove espaços externos; rejeita qualquer modelo cujo arquivo SQL compilado divirja de `manifest.compiled_code`, cujo `compiled` não seja `True`, ou cujo `compiled_path` esteja ausente sob `require_compiled_files=True`. |
| **Verificação de checksum da origem** | `verify_source_checksums: ChecksumMode` (`'if_present'`, `'always'`, `'never'`) | `'if_present'` (padrão) verifica o SHA-256 contra `original_file_path` quando os metadados de checksum e o arquivo bruto existem, permitindo bundles sem `models/`. `'always'` exige metadado `sha256` e arquivo `.sql` bruto em disco. `'never'` ignora checksums de origem. |
| **Fixação de invocação** | `expected_invocation_id` | Rejeita manifestos cujo `metadata.invocation_id` difere do UUID da execução de CI fixada. |
| **Idade do artefato e clock skew** | `max_artifact_age_seconds` e `_MAX_FUTURE_SKEW_SECONDS = 60.0` | Rejeita `metadata.generated_at` ausente ou não ISO 8601, artefatos mais antigos que `max_artifact_age_seconds` e timestamps mais de `60.0` segundos no futuro. |

### Reverificação em Runtime Entre Retentativas de DagRun

O Airflow pode fazer o parsing da DAG em um deploy e executar ou retentar uma task em um worker com bundle mais novo ou incompatível. Tanto `DbtTableModelOperator` quanto `DbtViewModelOperator` eliminam deriva silenciosa reverificando os artefatos em runtime:

1. **Atributos planos compatíveis com JSON:** `_assign_dbt_metadata` grava doze campos `dbt_*` (`_DBT_SERIALIZED_FIELDS` em `src/airsql/dbt/builder.py`) em cada instância do operador (`dbt_unique_id`, `dbt_materialized`, `dbt_project_root`, `dbt_manifest_path`, `dbt_compiled_path`, `dbt_manifest_sha256`, `dbt_compiled_sha256`, `dbt_expected_bundle_version`, `dbt_bundle_manifest`, `dbt_require_bundle_manifest_version`, `dbt_max_artifact_age_seconds` e `dbt_verify_artifacts_at_runtime`).
2. **Serialização segura no Airflow 3:** Ambos os operadores sobrescrevem `@classmethod def get_serialized_fields(cls) -> frozenset[str]` retornando `super().get_serialized_fields() | _DBT_SERIALIZED_FIELDS` sem mutar `BaseOperator.__serialized_fields`. Observe que `BaseSerialization._is_excluded` no Airflow 3 omite atributos com valor `None` que não são parâmetros do construtor; valores `dbt_*` não nulos (digests, caminhos e versões fixadas) são preservados no payload serializado da DAG, enquanto campos opcionais com valor `None` (como um `dbt_expected_bundle_version` não definido) são simplesmente omitidos como padrão `None`.
3. **Guarda pré-execução:** Tanto `DbtTableModelOperator.execute(context)` quanto `DbtViewModelOperator.execute(context)` chamam `_verify_operator_artifacts(self, context)` -> `verify_dbt_runtime_artifacts(spec, context=context)` **antes** de chamar `super().execute(context)`. Se a versão do bundle no worker, o `bundle_manifest.json`, o SHA-256 do `manifest.json`, o SHA-256 do SQL compilado ou o `max_artifact_age_seconds` não corresponderem mais ao snapshot do parsing, a execução falha em modo fechado antes de enviar qualquer SQL ao warehouse.

## Fronteira de Segurança para SQL Compilado Confiável

**Modelo de confiança:** o AirSQL trata SQL compilado do dbt como **código confiável produzido pelo CI**, nunca como entrada não confiável de usuário final. Ainda assim, o `airsql.dbt` aplica defesa em profundidade tanto no carregamento quanto na construção dos operadores para barrar pipelines de CI mal configurados, escapes de caminho ou templates não compilados.

- **Confinamento de raiz e symlink (`DbtSecurityBoundaryError`):** `_resolve_contained_path` resolve `Path.resolve()` e valida `is_relative_to(resolved_root)` em `manifest_path`, `compiled_path`, `original_file_path` e em qualquer `project_root` relativo dentro de um `ActiveBundle`. Travessias (`..`) e symlinks que escapam da raiz permitida falham imediatamente.
- **Validação SQL de declaração única somente leitura (`validate_compiled_sql_security`):** `_scan_compiled_sql` percorre o SQL compilado com um scanner sensível a comentários `--`, comentários de bloco aninhados `/* ... */`, strings `'...'`, identificadores `"..."`, identificadores `` `...` `` e literais dollar-quoted de PostgreSQL/DuckDB (`$tag$...$tag$`):
  - Rejeita SQL vazio ou composto apenas de comentários (`StaleDbtArtifactError`).
  - Rejeita comentários ou literais não terminados, múltiplas instruções separadas por `;` e qualquer token após um `;` final (`DbtSecurityBoundaryError`).
  - Aceita apenas `SELECT`, `WITH`, `VALUES` ou `(` (`_ALLOWED_LEADING_TOKENS`) como primeiro token não trivia; qualquer palavra-chave inicial fora de leitura (DDL/DML) falha com `DbtSecurityBoundaryError`.
  - Inspeciona tokens logo após `(` (`_check_disallowed_paren_keyword`) para bloquear DDL/DML parentetizado e CTEs de escrita entre **17 palavras-chave proibidas** (`_DISALLOWED_PAREN_KEYWORDS`): `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `GRANT`, `REVOKE`, `COPY`, `CALL`, `EXECUTE`, `VACUUM`, `ATTACH`, `DETACH`, `PRAGMA`.
- **Bloqueio de Jinja não compilado:** Antes de escanear os tokens SQL, `validate_compiled_sql_security` rejeita qualquer ocorrência de `{{`, `{%` ou `{#` (`_JINJA_MARKERS`) **em qualquer ponto** da string SQL — inclusive dentro de comentários ou literais — levantando `UnsupportedDbtFeatureError`. Isso bloqueia tanto macros dbt não compiladas quanto SSTI acidental de Jinja do Airflow.
- **`build_view_ddl` seguro por dialeto sem mutar o SQL:** Para modelos `view`, `build_view_ddl` envolve o `compiled_sql` intacto em `CREATE OR REPLACE VIEW <target> AS\n<compiled_sql>`, validando cada segmento de identificador via `_validate_identifier_segment` (rejeitando segmentos vazios/espaços, crases e caracteres de controle ASCII `< 32` ou `127`) e aplicando aspas por dialeto (crases no BigQuery; aspas duplas escapadas `""` em Postgres, DuckDB e Trino).
- **Kwargs reservados de operador (`_RESERVED_OPERATOR_KWARGS`):** `DbtBuildConfig.operator_kwargs` rejeita sobrescritas de chaves gerenciadas pelo builder — incluindo `task_id`, `sql`, `output_table`, `ddl_output_table`, `mode`, `inlets`, `outlets`, `_airsql_auto_outlets`, `dbt_metadata`, todos os campos de `_DBT_SERIALIZED_FIELDS` e chaves de planejamento/execução — impedindo adulteração de linhagem ou contorno da verificação em runtime.

## Texto `SELECT` vs Semântica de Materialização e Comportamento de Retry

Os arquivos compilados do dbt em `target/compiled/**` contêm texto puro de `SELECT` (ou `WITH` / `VALUES`), enquanto as macros dos adapters do dbt normalmente envolvem essa consulta em DDL/DML de materialização em runtime. O AirSQL mapeia as duas materializações suportadas diretamente para operadores nativos:

| `materialized` no dbt | Operador AirSQL e Classe Base | Modo de Execução | SQL Passado ao Operador | I/O de Hook em Parse-Time |
| --- | --- | --- | --- | --- |
| `table` | `DbtTableModelOperator` (`SQLReplaceOperator`) | `modes.Replace` (ou `replace_mode` configurado) | Texto `SELECT` compilado intacto (ou execução planejada cross-engine) | Zero (`db_type=dialect` explícito) |
| `view` | `DbtViewModelOperator` (`SQLToTableOperator`) | `modes.ExecuteDDL()` | `build_view_ddl(compiled_sql, target_table, dialect=dialect)` | Zero (`db_type=dialect` explícito) |

- **Asset URIs canônicas (`airsql://database/<conn_id>/<fq_table>`):** `_build_table` instancia `Table(..., db_type=dialect)` explicitamente para que `Table.get_asset_uri()` e os campos `inlets`/`outlets` do AirSQL emitam Asset URIs canônicas do Airflow 3 (`DbtModelTask.asset_uri` e `DbtModelTask.inlet_uris`) com **zero I/O de `BaseHook.get_connection` no parsing da DAG**.
- **Retentativas independentes por modelo:** Cada modelo dbt vira uma task independente no Airflow conectada pelas arestas topológicas (`upstream.operator >> downstream`, validadas contra `parent_map`). Como tasks `view` a montante (`DbtViewModelOperator`) e tasks `table` a jusante (`DbtTableModelOperator`) são tasks distintas do Airflow, retentar um modelo `table` que falhou (como `fct_customer_orders` após `stg_orders` ter concluído) reverifica os artefatos daquela task e reexecuta apenas o modelo `table` com falha, sem reexecutar modelos `view` anteriores (coberto em `tests/test_dbt_interop.py`).

## Posicionamento Cross-Engine em Dois Motores via `airsql.planner` (SEM Substituição de Strings)

Modelos dbt no mesmo motor executam diretamente em seu `conn_id` de destino. Quando um modelo `table` do dbt lê fontes em conexões ou motores distintos, o AirSQL o roteia pelo `airsql.planner` **sem substituição por regex ou string** sobre `compiled_sql`.

### Exemplo Motivador (`tests/fixtures/dbt_project/cross_engine/` e `examples/dbt_compiled_models_dag.py`)

A fixture cross-engine define `model.airsql_cross.fct_customer_revenue`, que faz join entre `public.customers` no PostgreSQL (`conn_id='pg_crm'`) e `analytics.orders` no BigQuery (`conn_id='bq_analytics'`), materializando o resultado em `analytics.fct_customer_revenue` no BigQuery (`conn_id='bq_analytics'`):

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

### Separação de Responsabilidades

1. **Resolução de dependências (`src/airsql/dbt/manifest.py`):** `depends_on.nodes` e `parent_map` do `manifest.json` determinam a linhagem entre modelos/fontes e as arestas topológicas das tasks no Airflow.
2. **Planejamento de posicionamento e movimentação (`airsql.planner.plan_cross_engine_sql`):** `plan_dbt_cross_engine_model` e `build_dbt_tasks` passam o `compiled_sql` intacto junto com `DbtCrossEngineModelConfig` para `CrossEnginePlanRequest`, produzindo um `SQLExecutionPlan` offline.
3. **Execução física (`execute_cross_engine_materialization`):** Em runtime da task, `SQLReplaceOperator.execute(context)` executa a rota planejada — fazendo staging ou federação das fontes remotas e publicando em `destination` sem jamais alterar o arquivo compilado por regexes ad-hoc.

### Binding por AST, Poda, Pushdown e Modos de Movimentação

Na ponte entre os metadados do dbt e o `airsql.planner`:

- **Binding de relações via AST e remapeamento de chaves:** `DbtSourceNode.sql_relation_key(dialect)` e `DbtModelNode.sql_relation_key(dialect)` convertem `unique_id`s do dbt (`source.airsql_cross.crm.customers`) em chaves de relação SQL sem aspas (`example-analytics.crm_external.customers`) compatíveis com a AST do SQL compilado. `_resolve_source_schemas` e `_resolve_source_stats` remapeiam chaves de `source_schemas` e `source_stats` com `_assert_no_remap_collision` para falhar de forma fechada em colisões.
- **Poda de projeção e pushdown seguro de predicados:** Na fixture `fct_customer_revenue` (12 colunas disponíveis no schema das duas fontes), o `airsql.planner` poda **6 colunas não utilizadas** (`email`, `phone`, `internal_notes` de `customers`; `order_id`, `shipping_address`, `promo_code` de `orders`) e empurra **2 predicados** com segurança para as varreduras base não anuláveis (`country = 'BR'` para `pg_crm`, `status = 'paid'` para `bq_analytics`).
- **Controle por política via `MovementMode` (`DENY`, `FEDERATED_ONLY`, `ALLOW`):**
  - **Caminho com staging (`#62`, `MovementMode.ALLOW`):** Seleciona `PlacementKind.STAGED_MOVE` (`TransferRouteKind.STAGED_OBJECT_STORAGE`) sobre uma `StagingRoute` GCS aprovada (`gs://example-airsql-staging`, Parquet, mesma região `us-central1`) para `pg_crm`, mantendo `bq_analytics` como `PlacementKind.IN_PLACE`. `execute_cross_engine_materialization` registra os artefatos de staging em `ActiveStagingRegistry` para limpeza idempotente por tentativa.
  - **Caminho federado (`#63`, `MovementMode.FEDERATED_ONLY`):** Seleciona BigQuery `EXTERNAL_QUERY` (`FederationMechanism.BIGQUERY_EXTERNAL_QUERY`, `FederationSourceType.CLOUD_SQL_POSTGRES`) por meio de um `FederationMapping` somente leitura aprovado, com zero staging físico em GCS e checagem de tipos entre dialetos via `FederatedColumnTypeCheck` (`bigint -> INT64`, `text -> STRING`).

### Fronteiras Cross-Engine e Comparação com `#48`

- **`#48` vs `#62`/`#63`:** A `#48` do AirSQL cobre operadores limitados de transferência única entre conexões (`PostgresToBigQuery`, `BigQueryToPostgres`, transferências via GCS), enquanto `DbtCrossEngineModelConfig` (`#62` / `#63`) viabiliza joins SQL multi-fonte que combinam tabelas locais e remotas dentro de um único modelo dbt compilado.
- **Por que modelos `view` cross-engine falham em modo fechado:** `_validate_cross_engine_models` e `plan_dbt_cross_engine_model` rejeitam qualquer modelo `view` em `cross_engine_models` (`UnsupportedDbtFeatureError`). Uma `VIEW` SQL não pode encapsular transferências de staging entre múltiplas conexões, ciclo de vida de limpeza no GCS nem movimentação controlada por política em um único DDL de warehouse.
- **Por que `conn_id`s divergentes exigem configuração explícita:** Sem uma entrada em `DbtCrossEngineModelConfig`, `_assert_same_connection` falha em modo fechado com `UnsupportedDbtFeatureError` sempre que o `target_conn_id` de um modelo difere do `Table.conn_id` de algum upstream, evitando erros silenciosos de SQL entre conexões ou movimentação não intencional de dados.

## Contrato Fail-Closed para Recursos Não Suportados

Todo recurso fora do subconjunto suportado levanta `UnsupportedDbtFeatureError` (ou `DbtManifestError`) durante `parse_dbt_manifest` / `load_dbt_project` / `build_dbt_tasks`:

| Categoria | Construção / Configuração Rejeitada | Aplicação e Remediação |
| --- | --- | --- |
| **Materializações** | `incremental`, `ephemeral`, `materialized_view`, materializações customizadas | Apenas `SUPPORTED_MATERIALIZATIONS = frozenset({'table', 'view'})` são permitidas (tanto em modelos selecionados quanto em modelos pais não selecionados). |
| **Tipos de recurso e linguagens** | `seed`, `snapshot`, `analysis`, modelos `python` (`language != 'sql'`) | Apenas `resource_type == 'model'` com `language == 'sql'` é suportado. |
| **Hooks e operações** | `pre-hook`, `post-hook`, `pre_hook`, `post_hook`, `on-run-start` / `on-run-end` (`resource_type == 'operation'`) | Configs de hook não vazios falham incondicionalmente; nós `operation` habilitados falham salvo opt-in explícito via `DbtParseOptions(allow_project_operations=True)`. |
| **Macros incrementais e com estado** | `is_incremental`, `should_full_refresh`, `this` dentro de Jinja (`{{ ... this }}`, `{% ... this %}`) | Rejeitados por `_FORBIDDEN_MACRO_NAMES` e regexes case-insensitive (`re.IGNORECASE`) em `raw_code` e no `macro_sql` referenciado, mesmo se listados em `allowed_macros`. |
| **Macros que consultam metadados ou causam efeitos colaterais** | `run_query`, `statement(`, `adapter.execute`, `adapter.get_relation`, `adapter.get_columns_in_relation`, `adapter.list_relations_without_caching`, `adapter.drop_relation`, `adapter.rename_relation`, `adapter.create_schema`, `load_relation`, `get_column_values`, `get_relations_by_prefix`, `get_relations_by_pattern`, `dbt_utils.star`, `run_started_at`, `invocation_id` | Rejeitados por `_FORBIDDEN_MACRO_NAMES` / `_FORBIDDEN_MACRO_PATTERNS` (`re.IGNORECASE`) em `raw_code` e `macro_sql` **mesmo se listados em `allowed_macros`**. |
| **Macros customizadas** | Qualquer macro fora de `SAFE_BUILTIN_MATERIALIZATION_MACROS` | Falha em modo fechado salvo inclusão explícita em `DbtParseOptions.allowed_macros` após auditoria de pureza e ausência de efeitos colaterais (e fora do conjunto proibido acima). |
| **Testes do dbt** | Nós habilitados `resource_type == 'test'` ligados a modelos selecionados | Falha em modo fechado orientando a migração para `@sql.check` / `#88` `staged_validation`, salvo `DbtParseOptions(ignore_dbt_tests=True)` para registrá-los explicitamente em `DbtManifestGraph.skipped_tests`. |
| **Contratos e opções de adapter** | `contract.enforced = True`, `grants`, `sql_header`, `incremental_strategy`, `unique_key`, `merge_update_columns`, `on_schema_change` | Valores não vazios em `_FORBIDDEN_CONFIG_KEYS` ou `contract.enforced is True` levantam `UnsupportedDbtFeatureError`. |

## Comparação: Consumidor de Artefatos AirSQL vs Execução Nativa dbt vs Cosmos

| Dimensão | AirSQL `airsql.dbt` (Consumidor Compilado) | CLI Nativa do dbt (`BashOperator` / `dbt-core` no worker) | Astronomer Cosmos |
| --- | --- | --- | --- |
| **Dependências de runtime nos workers** | Nenhuma (core `airsql` + provider SQL de destino; zero `dbt`/`cosmos`) | `dbt-core` completo + pacotes de adapters em todos os workers | `astronomer-cosmos` + `dbt` (ou `dbt-core` em modo de execução) |
| **I/O de warehouse / subprocesso no parse-time** | **Zero** (JSON estático + leitura de arquivos + `db_type` explícito) | Nenhum em DAG estática, ou acoplado à CLI se gerado dinamicamente | Depende do `LoadMode` (`dbt ls` / parsing de manifesto; pode exigir ambiente `dbt`) |
| **Assets e OpenLineage no Airflow 3** | Inlets/outlets canônicos nativos `airsql://database/<conn_id>/<fq_table>` | Configuração manual ou integração externa de OpenLineage para dbt | Mapeamento de datasets/Assets do Cosmos (separado do schema de Assets do AirSQL) |
| **Retry por modelo individual** | Retry nativo por task no Airflow com reverificação SHA-256 em runtime | Invocação completa do `dbt run` salvo divisão manual em 1 task/modelo | Retry nativo por task de modelo |
| **Joins cross-engine e federação** | `airsql.planner` por AST (`#62` staging GCS, `#63` `EXTERNAL_QUERY`, poda, pushdown) | Não suportado (um único profile/target dbt por execução) | Não suportado (um único profile/target dbt por execução) |
| **Incrementais, hooks, materializações customizadas e testes dbt** | **Não suportado (fail-closed)** (apenas `table` e `view`; use `@sql.check` / `#88`) | **Conjunto completo de recursos do dbt** | **Conjunto completo de recursos do dbt** |
| **Garantias de frescor de bundle** | `#67` `bundle_manifest.json` + SHA-256 + idade/skew + reverificação em `execute()` | Preso à imagem do worker / checkout do repositório na execução | Preso ao bundle / diretório do projeto `dbt` no parsing e na execução |
| **Trade-off operacional** | Pegada mínima em runtime e governança rígida do AirSQL; exige `dbt compile` no CI | Lift-and-shift simples para recursos arbitrários do dbt; ambiente pesado no worker, retries grossos | Melhor opção ao manter semântica completa de runtime do dbt por modelo; grafo de dependências maior |

**Quando escolher cada abordagem:**

- Escolha **`airsql.dbt`** quando seu projeto dbt usar modelos `table`/`view` em PostgreSQL, BigQuery, DuckDB ou Trino e você quiser zero dependências de `dbt` nos workers do Airflow 3, garantias estritas de frescor via `#67` + SHA-256, Assets/validação em staging nativos do AirSQL ou joins cross-engine planejados por AST.
- Escolha **Cosmos** quando depender intensamente de modelos `incremental`, snapshots/seeds do dbt, materializações customizadas, `pre-hook`/`post-hook` ou nós de teste do dbt com tasks por modelo orquestradas pelo `dbt-core`.
- Escolha **execução nativa via CLI do dbt** quando um único job de granularidade grossa rodando `dbt build` em contêiner isolado ou pod Kubernetes for preferível a tasks individuais por modelo no Airflow.

## Referências

- [Referência do Artefato `manifest.json` do dbt](https://docs.getdbt.com/reference/artifacts/manifest-json)
- [Referência do Comando `dbt compile`](https://docs.getdbt.com/reference/commands/compile)
- [Guia de Uso do dbt](../usage/dbt.md)
- [Referência da API do Planejador](../reference/planner.md)
- [Engines Locais de Execução](local-engines.md)
- Implementação e fixtures: `src/airsql/dbt/`, `tests/fixtures/dbt_project/`, `examples/dbt_compiled_models_dag.py`, `tests/test_dbt_interop.py`
