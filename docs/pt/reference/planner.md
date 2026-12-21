---
icon: lucide/route
description: "Referência da API para guardas de tradução de dialeto, poda de projeção, pushdown seguro de predicados, vinculação cross-engine nomeada, materialização com staging mínimo, federação BigQuery EXTERNAL_QUERY, catálogos Trino, DuckDB local limitado e planos explain offline."
---

# Referência da API do Planejador

`airsql.planner` oferece guardas fail-closed para tradução entre dialetos,
poda de projeção e pushdown de predicados conservadores, vinculação nomeada de
fontes cross-engine, materialização de joins cross-database com staging mínimo
(`cross_engine_exec`, `#62`), planejamento de federação BigQuery
`EXTERNAL_QUERY` (`federation`, `#63`), catálogos Trino opcionais e execução
local limitada em DuckDB (`trino_catalog` e `local_duckdb`, `#64`), planos de
explicação offline e fingerprinting de planos de execução.

Os submódulos que analisam SQL (`dialect`, `pushdown`, `cross_engine`,
`cross_engine_exec`, `federation` e `trino_catalog`) usam a
[Análise SQL](analysis.md) e o extra opcional `analysis` (`sqlglot>=30.40.0`),
enquanto a execução opcional em Trino e DuckDB local usa os extras
`airsql[trino]` (`apache-airflow-providers-trino>=6.4.0`) e `airsql[duckdb]`
(`duckdb>=1.4.4`):

```bash
uv add "airsql[analysis]"
# ou com Trino / DuckDB opcionais:
uv add "airsql[analysis,trino,duckdb]"
# ou com pip:
pip install "airsql[analysis,trino,duckdb]"
```

- **Garantia de importação preguiçosa (lazy import):** `airsql.planner`
  reexporta todos os símbolos de `dialect`, `pushdown`, `cross_engine`,
  `cross_engine_exec`, `federation`, `trino_catalog` e `local_duckdb` — além
  de `DuckDBExecutionPolicy`, `LocalFileSource` e `SpillDirectoryGuard` de
  `airsql.backends.duckdb` — sob demanda via `__getattr__` (PEP 562,
  acompanhado de `if TYPE_CHECKING:` para checagem estática de tipos). Importar
  `airsql` ou `airsql.planner` nunca importa `sqlglot`, `trino`, `duckdb` nem
  módulos opcionais baseados em `pydantic` de forma antecipada.
- **SQL nativo preservado literalmente:** Quando `authored_dialect` e
  `execution_dialect` são iguais e `DialectTranslationPolicy.preserve_native=True`
  (padrão), o guarda de dialeto devolve o SQL original sem modificações e sem
  importar ou acionar o `sqlglot`.
- **Sem vazamento de AST ou exceções do SQLGlot:** O SQLGlot fica confinado à
  fronteira interna do adaptador (`src/airsql/analysis/_adapter.py`). As APIs
  públicas do planejador retornam dataclasses imutáveis, enums e subclasses de
  `SQLAnalysisError` do próprio AirSQL (além de `CrossEnginePlanError`, subclasse
  de `ValueError` para planos negados ou irresolúveis).

## Guarda de Tradução de Dialeto (`#84`)

O guarda de tradução separa o **dialeto de autoria** (como a consulta foi
escrita) do **dialeto de execução** (onde ela roda) e recusa qualquer tradução
cuja equivalência semântica entre dialetos não possa ser comprovada.

- **`TranslationStatus`:** `preserved_native` (mesmo dialeto),
  `proven_equivalent` (traduzido sem divergências detectadas) ou `refused`
  (recusa fail-closed com `sql=None`).
- **Sete categorias de divergência semântica (`DialectCategory`):**
  `integer_division`, `decimal_precision`, `timezone`, `null_ordering`,
  `text_comparison`, `cast` e `json`. Recusas estruturais ou por recursos não
  suportados usam ainda `dialect_syntax` e `unproven_construct`.
- **Recusa fail-closed:** Chame `result.require_safe()` ou passe `strict=True`
  para lançar `UnprovenDialectTranslationError`, contendo o
  `DialectGuardResult` completo e orientações de remediação com segredos
  redatados.
- **Predicados isolados:** `guard_predicate_translation` aplica as mesmas
  verificações a um único predicado booleano antes do pushdown entre dialetos.

```python
from airsql.planner import (
    DialectTranslationPolicy,
    TranslationStatus,
    guard_dialect_translation,
    guard_predicate_translation,
)

# SQL no mesmo dialeto é preservado literalmente sem importar sqlglot.
native = guard_dialect_translation(
    'SELECT id, amount / 10 FROM raw.orders',
    authored_dialect='postgres',
    execution_dialect='postgres',
)
assert native.status is TranslationStatus.PRESERVED_NATIVE
assert native.preserved_verbatim is True

# SQL entre dialetos com semântica não comprovada é recusado em modo fail-closed.
refused = guard_dialect_translation(
    'SELECT a / b FROM raw.orders ORDER BY created_at',
    authored_dialect='postgres',
    execution_dialect='bigquery',
    schema={'raw.orders': {'a': 'int', 'b': 'int', 'created_at': 'timestamp'}},
)
assert refused.status is TranslationStatus.REFUSED
# refused.require_safe() lança UnprovenDialectTranslationError

# Verificação de predicado isolado usada antes do pushdown entre dialetos.
pred = guard_predicate_translation(
    "status = 'paid'",
    authored_dialect='postgres',
    execution_dialect='bigquery',
    policy=DialectTranslationPolicy(allow_text_equality=True),
)
assert pred.is_safe is True
```

## Poda de Projeção e Pushdown Seguro de Predicados (`#84`)

`optimize_query_pushdown` calcula reescritas estritamente conservadoras de poda
de projeção e pushdown de predicados usando schemas de tabelas conhecidos.

- **Retenção de colunas obrigatórias:** Toda coluna referenciada no escopo da
  consulta ou em subconsultas correlacionadas é mantida em projeções, joins,
  `USING`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `QUALIFY` e `WINDOW`.
  Tabelas sem schema conhecido ou bloqueadas por `SELECT *` mantêm todas as
  colunas.
- **Nulabilidade de outer joins e barreiras de cláusula:** Predicados nunca são
  empurrados para o lado anulável de um outer join (lado direito de `LEFT`,
  aliases anteriores de `RIGHT` ou ambos os lados de `FULL`), através de tipos
  de join não suportados (`LATERAL`, `NATURAL`, `SEMI`, `ANTI`), ou por
  barreiras em fontes derivadas (`GROUP`, `HAVING`, `WINDOWS`, `LIMIT`,
  `OFFSET`, `FETCH`, `DISTINCT`, `QUALIFY`, `SAMPLE`, operações de conjunto,
  agregações ou janelas).
- **Segurança de predicados e guarda entre dialetos:** Conjuntos com
  subconsultas, agregações/janelas, funções voláteis (como `NOW()`, `RANDOM()`,
  `UUID()`), múltiplas fontes ou colunas ambíguas/não resolvidas permanecem no
  `WHERE` externo com um `PushdownRejectionCode`. Quando a fonte de destino usa
  um dialeto diferente da consulta, o predicado precisa passar em
  `guard_predicate_translation` como `proven_equivalent`; caso contrário é
  mantido com `unproven_cross_dialect`.
- **Precedência de estimativa de bytes evitados (`TableStatistics`):** As
  estimativas por fonte seguem a ordem `column_bytes` (exata quando todas as
  colunas disponíveis são informadas) > `type_weighted` (`total_bytes`
  ponderado pelos tipos de coluna do schema) > `proportional` (`total_bytes`
  escalado pela razão do número de colunas) > `unavailable`. Os totais
  agregados ficam em `OptimizationMetrics` (`total_pruned_columns`,
  `estimated_bytes_avoided` e demais contadores).

```python
from airsql.planner import (
    PushdownOptions,
    TableStatistics,
    optimize_query_pushdown,
)

plan = optimize_query_pushdown(
    """
    SELECT o.order_id, c.email
    FROM raw.orders AS o
    LEFT JOIN raw.customers AS c ON c.id = o.customer_id
    WHERE o.status = 'paid' AND c.country = 'BR'
    """,
    dialect='postgres',
    schema={
        'raw.orders': {
            'order_id': 'bigint',
            'customer_id': 'bigint',
            'status': 'text',
            'notes': 'text',
        },
        'raw.customers': {
            'id': 'bigint',
            'email': 'text',
            'country': 'text',
            'bio': 'text',
        },
    },
    source_stats={
        'raw.orders': TableStatistics(
            row_count=100_000,
            column_bytes={
                'order_id': 800_000,
                'customer_id': 800_000,
                'status': 1_200_000,
                'notes': 8_000_000,
            },
        ),
    },
    options=PushdownOptions(
        enable_projection_pruning=True,
        enable_predicate_pushdown=True,
    ),
)

# o.status = 'paid' desce para raw.orders; c.country = 'BR' fica no WHERE
# porque c está no lado anulável do LEFT JOIN.
assert plan.metrics.total_pruned_columns == 2
assert plan.metrics.estimated_bytes_avoided == 8_000_000
print(plan.explain())
```

## Vinculação Cross-Engine Nomeada e Plano Explain Offline (`#61`)

A vinculação nomeada de fontes e o planejamento explain offline combinam análise
estática, guarda de dialeto, otimização por pushdown, avaliação de
capacidades/política e fingerprinting de planos (`#86`).

- **Parâmetros keyword-only de vinculação:** Todos os 13 decorators SQL de
  `SQLDecorators` (`query`, `append`, `replace`, `truncate`, `merge`,
  `delete_insert`, `ddl`, `dataframe`, `records`, `scalar`, `check`,
  `extract_and_merge` e `extract_and_load`), além de `BaseSQLOperator` e
  `SQLCheckOperator`, aceitam `sources`, `execution_engine`,
  `authored_dialect` e `execution_dialect` como argumentos nomeados
  (keyword-only). As duas classes base de operador também aceitam
  `source_schemas`, `source_stats`, `endpoint_capabilities`,
  `federation_mappings` e `planner_policy`.
- **Garantia estritamente offline:** `operator.explain(sql=...)`,
  `plan_execution(...)`, `explain(...)` e `plan_cross_engine_sql(...)` não
  fazem I/O de rede, não consultam conexões do Airflow e não leem arquivos SQL.
  O parâmetro `allow_callable` tem padrão `False` para que callables de SQL do
  usuário nunca sejam executados sem opt-in explícito (`allow_callable=True`).
- **Política padrão fail-closed:** `default_cross_engine_policy()` retorna uma
  `PlannerPolicy` com `movement=MovementMode.DENY`,
  `allow_cross_region=False`, `allow_federation=True`,
  `allow_direct_streaming=True`, `allow_staging=True` e
  `bounded_local=BoundedLocalPolicy(enabled=False)`.
- **Fingerprinting (`#86`) e redação de segredos:** Todo `SQLExecutionPlan`
  carrega um `ExecutionPlanFingerprint` (`plan.fingerprint.versioned_digest`).
  O SQL executável permanece literal nos atributos da dataclass
  (`original_sql`, `executable_sql`, `optimized_sql`), enquanto `to_dict()` e
  `explain()` redatam segredos por meio de `redact_secrets`.
- **Estimativa remota de custo opcional e separada:** O planejamento offline
  sempre define `remote_cost_estimated=False`. Quando você quiser anexar
  estimativas fornecidas por um provedor, implemente `RemoteCostEstimator` e
  chame `estimate_plan_cost(plan, estimator=...)`, que rejeita estimativas
  cujo `plan_digest` não corresponda a `plan.fingerprint.digest`.

```python
from airsql import Table
from airsql.planner import (
    CrossEnginePlanRequest,
    RemoteCostEstimate,
    SourceCostEstimate,
    default_cross_engine_policy,
    estimate_plan_cost,
    plan_cross_engine_sql,
)

orders = Table(conn_id='pg_default', table_name='raw.orders', db_type='postgres')
request = CrossEnginePlanRequest(
    sql="SELECT order_id, amount FROM orders WHERE status = 'paid'",
    sources={'orders': orders},
    execution_engine='postgres',
    planner_policy=default_cross_engine_policy(),
    schemas={
        'orders': {
            'order_id': 'bigint',
            'amount': 'numeric',
            'status': 'text',
            'notes': 'text',
        },
    },
)

plan = plan_cross_engine_sql(request).require_allowed()
print(plan.explain())


class StaticEstimator:
    def estimate(self, plan):
        return RemoteCostEstimate(
            plan_digest=plan.fingerprint.digest,
            provider='example_dry_run',
            total_estimated_bytes=1_024,
            sources=(
                SourceCostEstimate(
                    binding_name='orders',
                    conn_id='pg_default',
                    estimated_bytes_scanned=1_024,
                ),
            ),
        )


cost = estimate_plan_cost(plan, estimator=StaticEstimator())
print(cost.explain())
```

## Materialização de Joins Cross-Database com Staging Mínimo (`#62`)

`airsql.planner.cross_engine_exec` executa joins SQL cross-database planejados
movendo apenas as fontes remotas estritamente necessárias para o engine de
execução, com poda de projeção, pushdown conservador, limites de custo/volume,
limpeza idempotente e recuperação por checkpoint.

- **Preservação nativa `IN_PLACE`:** Fontes já colocalizadas no engine de
  execução ou não usadas na consulta nunca sofrem staging. Somente entradas
  remotas selecionadas como `PlacementKind.STAGED_MOVE` (após aprovação da
  política e rota) são extraídas para staging.
- **Limites estáticos e checagem fail-closed em runtime:** `PlannerPolicy`
  expõe `max_staged_rows`, `max_staged_bytes` e `max_estimated_cost_usd`.
  `enforce_cost_limits` valida estimativas remotas antes da execução (exigindo
  `estimate.plan_digest == plan.fingerprint.digest`). Em runtime,
  `build_remote_extract_sql(..., row_limit=...)` envolve a extração com
  `LIMIT (row_limit + 1)` (portanto `row_limit=0` usa `LIMIT 1` para detectar
  excesso antes da publicação). Se contagens reais retornarem `None` com um
  limite ativo (`max_staged_rows`, `max_staged_bytes` ou
  `bounded_local.max_bytes`), a execução falha fechada com
  `CrossEnginePlanError`.
- **Poda de projeção e pushdown literal (`#84`):** Apenas predicados literais
  seguros e idênticos entre todas as ocorrências da fonte descem para o
  extract remoto (`pushed_at_extract=True`). Predicados parametrizados são
  retidos fora do extract e avaliados no engine de execução, com `params`
  encaminhados ao destino na publicação.
- **Reescrita AST sem vazamento de `sqlglot.exp` (`#83`):**
  `rewrite_execution_sql` colapsa subqueries geradas pelo pushdown quando os
  predicados coincidem e reescreve referências de tabela via
  `airsql.analysis.rewrite_sql_tables` e o adaptador interno, sem expor nós
  ou exceções de `sqlglot` na API pública.
- **Staging por tentativa e limpeza idempotente:** `build_attempt_staging_table`
  gera tabelas temporárias nomeadas `_airsql_xjoin_<binding>_<hash>_<nonce>`.
  `ActiveStagingRegistry` rastreia tabelas e URIs de object storage para
  limpeza única em `finally` e em `BaseSQLOperator.on_kill()`. Em BigQuery,
  o runtime também aplica expiração de 24 h na tabela de staging como defesa
  adicional.
- **Recuperação por checkpoint (`#56`/`#86`):** Quando `durable=True` e há
  `task_state_store`, divergências de fingerprint levantam
  `RecoveryPlanMismatchError`. Um checkpoint `completed` retorna
  `CrossEngineExecutionResult.recovered_from_checkpoint=True` sem reescrever
  o destino. Se um checkpoint `submitted` existir para escrita não idempotente
  (ou se a publicação tiver sucesso e falhar ao persistir `completed`, ou em
  erro ambíguo após `submitted`), o checkpoint `submitted` é preservado sem
  rebaixar para `failed`, evitando publicação duplicada.
- **Linhagem OpenLineage da origem real:** `is_transient_staging_uri` (em
  `airsql._lineage`) filtra URIs transitórias contendo `_airsql_xjoin_` ou
  `_airsql_xstg_` para que o OpenLineage exponha apenas os assets de origem
  reais (`original_source_uris`).

Veja o exemplo executável completo em `examples/cross_db_join_revenue_dag.py`.

## Federação BigQuery `EXTERNAL_QUERY` para Cloud SQL e AlloyDB (`#63`)

`airsql.planner.federation` planeja e valida leituras federadas do BigQuery
para Cloud SQL PostgreSQL e AlloyDB PostgreSQL de forma determinística e
offline, sem chamadas de rede nem provisionamento de IAM.

- **Conexão Airflow ≠ conexão de federação BigQuery:** Um `conn_id` do Airflow
  nunca é reutilizado como conexão externa do BigQuery. Você deve fornecer um
  `FederationMapping` explícito com `approved=True`,
  `mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY` e
  `federation_conn_id` no formato
  `projects/<project>/locations/<location>/connections/<id>` ou na forma
  pontuada `<project>.<location>.<id>` (validado por
  `parse_bigquery_connection_id` / `BigQueryConnectionId`).
- **Validação simétrica de `FederationSourceType`:** O tipo declarado precisa
  bater com o engine da origem (`CLOUD_SQL_POSTGRES` ↔ `EngineKind.POSTGRES` e
  `ALLOYDB_POSTGRES` ↔ `EngineKind.ALLOYDB`). Conflitos em qualquer direção
  são rejeitados com `FederationRejectionCode.SOURCE_TYPE_MISMATCH`.
- **Verificação obrigatória de região:** As comparações `connection.location`
  vs `target.region` e `connection.location` vs `mapping.region` são sempre
  obrigatórias — mesmo quando `PlannerPolicy.allow_cross_region=True` — porque
  o BigQuery não executa conexões externas em uma location diferente.
- **Compatibilidade de tipos PG→BQ:** `validate_postgres_to_bigquery_type`
  valida `NUMERIC`/`BIGNUMERIC` (limites `38, 9` e `76, 38`), emite aviso para
  uso explícito de `PARSE_JSON()` em `json`/`jsonb` (retornados como `STRING`),
  aceita arrays 1-D (`ARRAY<...>`) e rejeita arrays multidimensionais e tipos
  sem suporte. Colunas não suportadas podadas são permitidas quando há poda
  de projeção; colunas selecionadas ou `SELECT *` com tipo incompatível falham
  fechadas com `UNSUPPORTED_TYPE`.
- **Quoting, escaping e parênteses em `WHERE`:** Identificadores PostgreSQL
  são escapados via `quote_postgres_identifier` e strings BigQuery via
  `escape_bigquery_string_literal`. Quando múltiplos predicados são empurrados
  para a consulta remota, cada predicado é envolvido em parênteses antes do
  `AND` (`(p1) AND (p2)`).
- **Sem provisionamento de IAM (`provisions_iam=False`):** `FederatedSourcePlan`
  sempre mantém `provisions_iam=False` (levantando `ValueError` se forçado a
  `True`) e informa o papel exigido em `required_iam_roles`
  (`('roles/bigquery.connectionUser',)`).
- **Política fail-closed sem fallback silencioso:** Quando a federação é negada
  ou incompatível, o planejador nunca faz fallback silencioso para staging.
  Para usar staging, altere explicitamente a política para
  `allow_federation=False`, `movement=MovementMode.ALLOW`, `allow_staging=True`
  e configure uma `StagingRoute`.

Veja exemplos de Cloud SQL e AlloyDB em `examples/cross_db_join_revenue_dag.py`.

## Tabelas Externas BigQuery e Fontes BigLake (`#92`)

`airsql.planner.external_tables` valida e planeja leituras e escritas em
tabelas externas do BigQuery, definições temporárias e tabelas BigLake/Iceberg
de forma determinística e offline, sem chamadas de rede nem provisionamento de
IAM.

- **Tabelas externas permanentes e temporárias sobre GCS:** Suporta definições
  permanentes (`ExternalTableKind.STANDARD_EXTERNAL`) e
  `CREATE TEMP EXTERNAL TABLE` (`ExternalTableKind.TEMP_EXTERNAL`) sobre URIs
  `gs://` nos formatos `CSV`, `NEWLINE_DELIMITED_JSON` (com aliases `jsonl`,
  `ndjson` e `json`), `AVRO`, `ORC` e `PARQUET` (`STANDARD_EXTERNAL_FORMATS` /
  `normalize_external_table_format`). Particionamento Hive
  (`HivePartitioningConfig`) suporta modos `AUTO`, `STRINGS` e `CUSTOM` com
  limite máximo de `10` chaves (`MAX_HIVE_PARTITION_KEYS`); configurações com
  `>10` chaves são rejeitadas com
  `ExternalTableRejectionCode.TOO_MANY_HIVE_PARTITION_KEYS`.
  `HivePartitionPruningMetadata` registra chaves podadas e projetadas e
  valida `require_partition_filter` em modo *fail-closed* quando o plano de
  otimização não comprova filtro sobre ao menos uma chave de partição.
- **Rejeição e redação de URIs GCS com query ou fragmento:** URIs `gs://`
  contendo query string (`?`) ou fragmento (`#`) são rejeitadas em validação
  (`INVALID_GCS_URI` / `ValueError`) e sempre redigidas nos diagnósticos como
  `?[REDACTED]` ou `#[REDACTED]`.
- **Delegação BigLake via `connection_id` vs permissões diretas no GCS:**
  Tabelas BigLake (`BIGLAKE_EXTERNAL`, `BIGLAKE_ICEBERG_EXTERNAL` e
  `BIGLAKE_MANAGED_ICEBERG`) usam `AccessDelegationMode.BIGLAKE_CONNECTION`,
  exigem `connection_id` válido do BigQuery Cloud Resource com
  `connection.location == target.region` obrigatório (sem provisionamento de
  IAM — `provisions_iam=False`, informando
  `roles/bigquery.connectionUser` em `BIGLAKE_REQUIRED_IAM_ROLES`). Já tabelas
  externas padrão e temporárias usam
  `AccessDelegationMode.DIRECT_GCS_PERMISSIONS` e exigem
  `roles/storage.objectViewer` (`DIRECT_GCS_REQUIRED_IAM_ROLES`) diretamente
  para o principal chamador.
- **Matriz `#82` `RelationCapabilityProfile`:** `get_relation_capabilities` e
  `DEFAULT_RELATION_CAPABILITIES` modelam `EXTERNAL_TABLE`,
  `TEMP_EXTERNAL_TABLE`, `BIGLAKE_EXTERNAL_TABLE` e
  `BIGLAKE_ICEBERG_EXTERNAL` como estritamente somente leitura (`read_only=True`),
  sem suporte a DML, `export_job`, `copy_job` ou `clustering`. Em contraste,
  `BIGLAKE_MANAGED_ICEBERG` é gravável (`CREATE TABLE ... WITH CONNECTION ...
  OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG' ...)`), mas
  rejeita `temporary=True`, `len(uris) > 1`, `READER_SAFE_REPLACE` e
  `PARTITION_SWAP`. `BIGLAKE_TABLE` permanece gravável a menos que
  `read_only=True` seja informado explicitamente.
- **Rejeição antecipada de destinos somente leitura e bloqueio de exportação:**
  `validate_bigquery_external_target` rejeita qualquer destino de escrita
  somente leitura com `ExternalTableRejectionCode.READ_ONLY_WRITE_TARGET` —
  inclusive quando `write_mode=None`. No roteamento de transferência
  (`airsql.planner.routing`), `BQ_TO_PG_GCS_STAGING` também é rejeitado quando
  a fonte é uma tabela externa ou BigLake somente leitura (onde `export_job`
  é `UNSUPPORTED`).
- **Limpeza por tentativa de definições externas temporárias:**
  `TempExternalTableRegistry`, `ActiveStagingRegistry.register_temp_external`,
  `BigQueryBackend.temporary_external_table` e
  `BigQueryBackend.execute_with_temp_external_tables` registram cada tabela
  externa temporária **antes** de executar `CREATE TEMP EXTERNAL TABLE`,
  garantindo `DROP TABLE IF EXISTS` idempotente ao fim da execução ou em
  falhas parciais.

## Tabelas Estrangeiras do AlloyDB e Avaliação do BigQuery Sync (`#93`)

`airsql.planner.alloydb_fdw` planeja leituras federadas no AlloyDB via
Foreign Data Wrappers (`bigquery_fdw` e `postgres_fdw`) e aplica avaliação de
segurança *fail-closed* para a estratégia opt-in `alloydb_sync`, sem chamadas
de rede nem provisionamento de extensões ou IAM.

- **`bigquery_fdw`, `postgres_fdw` e introspecção de catálogo:**
  `plan_alloydb_fdw_source` planeja leituras via `bigquery_fdw` (Lakehouse
  Federation em tempo real sobre tabelas gerenciadas do BigQuery e
  BigLake/Iceberg) e `postgres_fdw`, gera `explain()` determinístico e se
  integra a `rewrite_sql_with_fdw_tables` (que falha fechado com `ValueError`
  quando `foreign_table_ref_sql` está ausente). No `PostgresBackend`, a
  introspecção opt-in de catálogo (`is_foreign_table`,
  `get_foreign_table_metadata`, `list_installed_fdw_extensions` e
  `describe_foreign_table_capabilities`) consulta apenas metadados estruturais,
  nunca lê `pg_user_mapping` e redige entradas sensíveis em `ftoptions`.
- **Compatibilidade e validação de tipos:**
  `validate_bigquery_to_alloydb_type` mapeia tipos escalares e arrays 1-D do
  BigQuery para AlloyDB, emite aviso de precisão em `BIGNUMERIC`/`BIGDECIMAL`
  (e em `NUMERIC`/`DECIMAL` acima de `(38, 9)`), e rejeita `GEOGRAPHY`,
  `STRUCT`, `RECORD`, `INTERVAL`, `RANGE` e arrays aninhados — respeitando a
  poda de projeção (colunas incompatíveis podadas não bloqueiam a consulta).
  `validate_postgres_fdw_type` valida estritamente modificadores de
  `numeric`/`decimal` (`1..1000`, escala `0..precision`), comprimento (`>= 1`),
  precisão temporal (`0..6`), `float(1..53)` e rejeita pseudo-tipos e arrays
  multidimensionais.
- **Limites de pushdown e custo:** `FDWPushdownBoundary` e
  `get_fdw_pushdown_boundary` expõem os limites de pushdown de cada extensão
  (projeção, predicados e `LIMIT` para `bigquery_fdw`; incluindo agregação,
  join no mesmo servidor e ordenação para `postgres_fdw`), além de impor
  `max_staged_rows` e `max_staged_bytes` da `PlannerPolicy`.
  `AlloyDBFDWPlan` sempre mantém `provisions_extensions=False` e
  `provisions_iam=False`.
- **Limites de plataforma do AlloyDB:** `validate_alloydb_platform_mechanism`
  rejeita explicitamente mecanismos frequentemente confundidos com federação
  FDW no AlloyDB: o AlloyDB **não** oferece `file_fdw`
  (`PLATFORM_UNSUPPORTED_FILE_FDW`) nem tabelas externas nativas sobre GCS
  (`PLATFORM_UNSUPPORTED_GCS_EXTERNAL` — acesso ao GCS ocorre apenas por
  importação/exportação em lote); e `google_columnar_engine` é um cache
  colunar HTAP em memória para tabelas locais, **não** um mecanismo de tabela
  externa ou federação (`MISCONCEPTION_COLUMNAR_ENGINE`). Essas rejeições se
  aplicam tanto via `ForeignTableMetadata.extension` quanto via
  `FederationMapping`, mesmo quando origem e destino estão na mesma região.
- **`alloydb_sync` opt-in e rejeição *fail-closed* de `reader_safe_replace`:**
  Por padrão `PlannerPolicy.allow_alloydb_sync=False` e
  `TRANSFER_ROUTE_PROFILES` preserva exatamente os 4 perfis padrão; o perfil
  `ALLOYDB_SYNC_ROUTE_PROFILE` só entra quando `include_opt_in=True` (ou
  `route=TransferRouteKind.ALLOYDB_SYNC`) em `get_transfer_route_profiles`.
  `evaluate_alloydb_sync_strategy` (e `ALLOYDB_SYNC_STRATEGY_DESCRIPTOR`)
  rejeita em modo *fail-closed* com
  `AlloyDBSyncRejectionCode.READER_SAFE_REPLACE_UNSUPPORTED` (e
  `RejectionCode.UNSAFE_REPLACE_STRATEGY` na avaliação de plano) sempre que
  substituição segura para leitores (`#77`: `Replace(reader_safe=True)`,
  `LoadReaderSafeReplace()`, `WriteModeKind.READER_SAFE_REPLACE` ou
  `require_reader_safe_replace=True`) for exigida, pois o replace do
  `alloydb_sync` remove e recria a tabela de destino antecipadamente, expondo
  uma tabela vazia ou parcial a leitores concorrentes durante a importação.
  Nesses casos, recomenda explicitamente `bq_to_pg_direct_arrow` ou
  `bq_to_pg_gcs_staging` com `Replace(reader_safe=True)`.

## Catálogos Trino Opcionais e DuckDB Local Limitado (`#64`)

Os extras opcionais `airsql[trino]` (`apache-airflow-providers-trino>=6.4.0`) e
`airsql[duckdb]` (`duckdb>=1.4.4`) mantêm o core do AirSQL leve e livre de
imports antecipados no topo dos módulos, adicionando federação por catálogos
Trino (`airsql.planner.trino_catalog`) e execução analítica local limitada em
DuckDB (`airsql.planner.local_duckdb` e `airsql.backends.duckdb`).

- **Extras opcionais, carregamento preguiçoso e URI canônica:**
  - Nem `airsql` nem `airsql.planner` importam `trino`,
    `airflow.providers.trino.hooks.trino` ou `duckdb` no carregamento do
    módulo. (Observe que a descoberta de provedores do Apache Airflow 3 pode
    carregar apenas `airflow.providers.trino.get_provider_info` quando o pacote
    estiver instalado no ambiente, enquanto os hooks, o cliente `trino` e
    `duckdb` permanecem estritamente preguiçosos até o uso.)
  - Quando um extra obrigatório não está instalado, `require_module` /
    `require_attr` levantam `MissingExtraError` com o comando exato de
    instalação (`pip install "airsql[trino]"` ou `pip install "airsql[duckdb]"`).
  - `Table(db_type='trino' | 'duckdb')` funciona sem consultas a conexões e
    preserva a URI canônica zero-I/O `airsql://database/<conn_id>/<fq_table>`
    (via `build_asset_uri`).
- **Federação por catálogos Trino (`airsql.planner.trino_catalog`):**
  - `TrinoCatalogMapping` declara um mapeamento aprovado (`approved=True`) de
    uma conexão de origem (`source_conn_id`) para uma referência qualificada
    por catálogo em um `trino_conn_id` (`catalog`, `schema` opcional e `table`
    opcional, todos validados contra segredos e pontos embutidos).
  - `plan_trino_catalog_source` valida alvo Trino, disponibilidade do extra,
    `PlannerPolicy.movement` e `allow_federation`, resolve a referência
    `catalog[.schema].table` com aspas duplas via `build_trino_qualified_table`
    e expõe o status de placement (`PlacementKind.FEDERATED_READ`) em
    `SQLExecutionPlan.explain()` por meio de `SourceBindingPlan.trino_catalog_plan`.
  - `rewrite_sql_with_trino_catalogs` reescreve vinculações lógicas ou tabelas
    físicas para identificadores de catálogo Trino. Como `cross_engine.py`
    mapeia `EngineKind.TRINO` e `EngineKind.DUCKDB` para o dialeto ANSI
    `'postgres'` (identificadores entre aspas duplas) durante a análise, **omita
    `execution_dialect`** ao chamar `plan_cross_engine_sql`.
  - `validate_trino_write_target` e `TrinoBackend` validam os modos de escrita
    suportados pelo Trino (`append`, `replace`, `replace_truncate`,
    `fail_if_exists`, `delete_insert` e `execute_ddl`), rejeitando
    `reader_safe_replace`, `merge` e `partition_swap`. Em
    `TrinoBackend.execute_sql_to_table` e `TrinoBackend.write_dataframe`,
    `DeleteInsert.where` é validado sintaticamente (sem `;`, sem caracteres de
    controle, com aspas e parênteses balanceados) **antes** do retorno de
    `dry_run=True`.
- **Execução local limitada em DuckDB (`airsql.planner.local_duckdb`):**
  - **Somente arquivos locais explicitamente aprovados:** `LocalFileSource`
    aceita apenas caminhos locais (`parquet`, `csv` ou `json`) dentro de
    `DuckDBExecutionPolicy.allowed_directories` (validados por
    `validate_approved_local_path`, rejeitando esquemas de URI, globs e bytes
    nulos). Downloads locais implícitos de GCS ou warehouses remotos são
    rejeitados em modo *fail-closed* com
    `RejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN` (e
    `LocalDuckDBRejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN`).
  - **Sequência de lockdown em 3 etapas (`#87`):** Antes de registrar views de
    leitura, `DuckDBBackend` desabilita instalação e carregamento de extensões
    (`allow_community_extensions=False`, `autoinstall_known_extensions=False`,
    `autoload_known_extensions=False`), fixa `memory_limit`, `threads`,
    `temp_directory` e `max_temp_directory_size` via `build_duckdb_connect_config`
    e executa `build_duckdb_hardening_statements` na ordem obrigatória:
    `SET allowed_directories = ?` → `SET enable_external_access = false` →
    `SET lock_configuration = true`.
  - **Folga de memória do SO de +160–270 MiB *fail-closed*:**
    `validate_duckdb_os_headroom()` exige ao menos `memory_limit_mb + 160` MiB
    (faixa recomendada de `+160–270 MiB` em `DUCKDB_OS_HEADROOM_MIN_MIB` /
    `DUCKDB_OS_HEADROOM_MAX_MIB`) usando `available_os_memory_mb` explícito ou
    `detect_available_os_memory_mb()` em tempo de execução. No planejamento
    offline, quando `available_os_memory_mb is None`, `plan_local_duckdb_source`
    emite um aviso explícito de que o runtime medirá a memória do SO e aplicará
    a folga *fail-closed*.
  - **Limites streaming de linhas e bytes e limpeza de spill:** `DuckDBBackend`
    aplica `max_rows` e `max_bytes` em streaming por chunks (`_fetch_chunks`, com
    estimativa recursiva segura contra ciclos via `_estimate_value_bytes`) e em
    lotes Arrow em `read_arrow` (`_collect_arrow_batches`). Cada execução cria um
    diretório de spill exclusivo por tentativa sob posse do processo pai com
    `SpillDirectoryGuard` em `try...finally`, registrando `peak_spill_bytes`,
    `residual_spill_files` e `residual_spill_bytes` em
    `LocalDuckDBExecutionResult`.
  - Verificações de arquivo com DataFusion permanecem fora de escopo na `#64`
    (reservadas para `#49` na `0.25`). Veja a decisão de arquitetura completa em
    [Engines Locais de Execução: DuckDB vs DataFusion](../architecture/local-engines.md).

### Matriz de Suporte de Modos de Escrita por Destino

| `WriteModeKind` | `postgres` | `alloydb` | `bigquery` | `trino` | `duckdb` |
| --- | --- | --- | --- | --- | --- |
| `append` | Suportado | Suportado | Suportado | Suportado | Não suportado |
| `replace` | Suportado | Suportado | Suportado | Suportado | Não suportado |
| `replace_truncate` | Suportado | Suportado | Suportado | Suportado | Não suportado |
| `reader_safe_replace` | Suportado | Suportado *(rejeitado no `alloydb_sync`)* | Não suportado | Não suportado | Não suportado |
| `fail_if_exists` | Suportado | Suportado | Suportado | Suportado | Não suportado |
| `merge` | Suportado | Suportado | Suportado | Não suportado | Não suportado |
| `delete_insert` | Suportado | Suportado | Suportado | Suportado | Não suportado |
| `partition_swap` | Suportado | Suportado | Não suportado | Não suportado | Não suportado |
| `execute_ddl` | Suportado | Suportado | Suportado | Suportado | Não suportado |

- **`alloydb`:** O perfil de engine aceita os 9 modos, porém a estratégia opt-in
  `alloydb_sync` rejeita `reader_safe_replace` em modo *fail-closed* (`#77`),
  recomendando `bq_to_pg_direct_arrow` ou `bq_to_pg_gcs_staging` com
  `Replace(reader_safe=True)`.
- **`duckdb`:** É estritamente somente leitura nesta integração — todos os 9
  valores de `WriteModeKind` falham fechados tanto no planejador
  (`validate_duckdb_write_target`) quanto em `DuckDBBackend`.

## Referência da API

### Guarda de Tradução de Dialeto (`airsql.planner.dialect`)

## guard_dialect_translation

::: airsql.planner.guard_dialect_translation
    options:
      show_root_heading: false
      show_source: false
      members: false

## guard_predicate_translation

::: airsql.planner.guard_predicate_translation
    options:
      show_root_heading: false
      show_source: false
      members: false

## DialectCategory

::: airsql.planner.DialectCategory
    options:
      show_root_heading: false
      show_source: false
      members: false

## DialectDivergence

::: airsql.planner.DialectDivergence
    options:
      show_root_heading: false
      show_source: false
      members: false

## DialectGuardResult

::: airsql.planner.DialectGuardResult
    options:
      show_root_heading: false
      show_source: false
      members: false

## DialectTranslationPolicy

::: airsql.planner.DialectTranslationPolicy
    options:
      show_root_heading: false
      show_source: false
      members: false

## TranslationStatus

::: airsql.planner.TranslationStatus
    options:
      show_root_heading: false
      show_source: false
      members: false

## UnprovenDialectTranslationError

::: airsql.planner.UnprovenDialectTranslationError
    options:
      show_root_heading: false
      show_source: false
      members: false

### Poda de Projeção e Pushdown de Predicados (`airsql.planner.pushdown`)

## optimize_query_pushdown

::: airsql.planner.optimize_query_pushdown
    options:
      show_root_heading: false
      show_source: false
      members: false

## OptimizationMetrics

::: airsql.planner.OptimizationMetrics
    options:
      show_root_heading: false
      show_source: false
      members: false

## PredicateDecision

::: airsql.planner.PredicateDecision
    options:
      show_root_heading: false
      show_source: false
      members: false

## PushdownOptions

::: airsql.planner.PushdownOptions
    options:
      show_root_heading: false
      show_source: false
      members: false

## PushdownRejectionCode

::: airsql.planner.PushdownRejectionCode
    options:
      show_root_heading: false
      show_source: false
      members: false

## QueryOptimizationPlan

::: airsql.planner.QueryOptimizationPlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## SourceOptimizationPlan

::: airsql.planner.SourceOptimizationPlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## TableStatistics

::: airsql.planner.TableStatistics
    options:
      show_root_heading: false
      show_source: false
      members: false

### Vinculação Cross-Engine e Planos Explain (`airsql.planner.cross_engine`)

## plan_cross_engine_sql

::: airsql.planner.plan_cross_engine_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

## plan_execution

::: airsql.planner.plan_execution
    options:
      show_root_heading: false
      show_source: false
      members: false

## explain

::: airsql.planner.explain
    options:
      show_root_heading: false
      show_source: false
      members: false

## default_cross_engine_policy

::: airsql.planner.default_cross_engine_policy
    options:
      show_root_heading: false
      show_source: false
      members: false

## estimate_plan_cost

::: airsql.planner.estimate_plan_cost
    options:
      show_root_heading: false
      show_source: false
      members: false

## AmbiguousSourceBindingError

::: airsql.planner.AmbiguousSourceBindingError
    options:
      show_root_heading: false
      show_source: false
      members: false

## CrossEnginePlanError

::: airsql.planner.CrossEnginePlanError
    options:
      show_root_heading: false
      show_source: false
      members: false

## CrossEnginePlanRequest

::: airsql.planner.CrossEnginePlanRequest
    options:
      show_root_heading: false
      show_source: false
      members: false

## DestinationWritePlan

::: airsql.planner.DestinationWritePlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## PlacementKind

::: airsql.planner.PlacementKind
    options:
      show_root_heading: false
      show_source: false
      members: false

## PlanDependencies

::: airsql.planner.PlanDependencies
    options:
      show_root_heading: false
      show_source: false
      members: false

## RemoteCostEstimate

::: airsql.planner.RemoteCostEstimate
    options:
      show_root_heading: false
      show_source: false
      members: false

## RemoteCostEstimator

::: airsql.planner.RemoteCostEstimator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLExecutionPlan

::: airsql.planner.SQLExecutionPlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## SourceBindingPlan

::: airsql.planner.SourceBindingPlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## SourceCostEstimate

::: airsql.planner.SourceCostEstimate
    options:
      show_root_heading: false
      show_source: false
      members: false

## StaticCostSummary

::: airsql.planner.StaticCostSummary
    options:
      show_root_heading: false
      show_source: false
      members: false

## UnboundSourceError

::: airsql.planner.UnboundSourceError
    options:
      show_root_heading: false
      show_source: false
      members: false

### Materialização Cross-Engine (`airsql.planner.cross_engine_exec`)

## execute_cross_engine_materialization

::: airsql.planner.execute_cross_engine_materialization
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_attempt_staging_table

::: airsql.planner.build_attempt_staging_table
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_remote_extract_sql

::: airsql.planner.build_remote_extract_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

## rewrite_execution_sql

::: airsql.planner.rewrite_execution_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

## enforce_cost_limits

::: airsql.planner.enforce_cost_limits
    options:
      show_root_heading: false
      show_source: false
      members: false

## ActiveStagingRegistry

::: airsql.planner.ActiveStagingRegistry
    options:
      show_root_heading: false
      show_source: false
      members: false

## CrossEngineExecutionResult

::: airsql.planner.CrossEngineExecutionResult
    options:
      show_root_heading: false
      show_source: false
      members: false

## StagedSourceSpec

::: airsql.planner.StagedSourceSpec
    options:
      show_root_heading: false
      show_source: false
      members: false

### Federação BigQuery `EXTERNAL_QUERY` (`airsql.planner.federation`)

## plan_bigquery_federated_source

::: airsql.planner.plan_bigquery_federated_source
    options:
      show_root_heading: false
      show_source: false
      members: false

## rewrite_sql_with_external_queries

::: airsql.planner.rewrite_sql_with_external_queries
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_external_query_sql

::: airsql.planner.build_external_query_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

## parse_bigquery_connection_id

::: airsql.planner.parse_bigquery_connection_id
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_postgres_to_bigquery_type

::: airsql.planner.validate_postgres_to_bigquery_type
    options:
      show_root_heading: false
      show_source: false
      members: false

## quote_postgres_identifier

::: airsql.planner.quote_postgres_identifier
    options:
      show_root_heading: false
      show_source: false
      members: false

## escape_bigquery_string_literal

::: airsql.planner.escape_bigquery_string_literal
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryConnectionId

::: airsql.planner.BigQueryConnectionId
    options:
      show_root_heading: false
      show_source: false
      members: false

## FederatedColumnTypeCheck

::: airsql.planner.FederatedColumnTypeCheck
    options:
      show_root_heading: false
      show_source: false
      members: false

## FederatedSourcePlan

::: airsql.planner.FederatedSourcePlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## FederationPlanError

::: airsql.planner.FederationPlanError
    options:
      show_root_heading: false
      show_source: false
      members: false

## FederationRejection

::: airsql.planner.FederationRejection
    options:
      show_root_heading: false
      show_source: false
      members: false

## FederationRejectionCode

::: airsql.planner.FederationRejectionCode
    options:
      show_root_heading: false
      show_source: false
      members: false

## InvalidFederationConnectionError

::: airsql.planner.InvalidFederationConnectionError
    options:
      show_root_heading: false
      show_source: false
      members: false

### Capacidades de Relação e Perfil AlloyDB Sync (`airsql.planner.capabilities`)

## get_relation_capabilities

::: airsql.planner.get_relation_capabilities
    options:
      show_root_heading: false
      show_source: false
      members: false

## RelationCapabilityProfile

::: airsql.planner.RelationCapabilityProfile
    options:
      show_root_heading: false
      show_source: false
      members: false

## DEFAULT_RELATION_CAPABILITIES

::: airsql.planner.DEFAULT_RELATION_CAPABILITIES
    options:
      show_root_heading: false
      show_source: false
      members: false

## ALLOYDB_SYNC_ROUTE_PROFILE

::: airsql.planner.ALLOYDB_SYNC_ROUTE_PROFILE
    options:
      show_root_heading: false
      show_source: false
      members: false

### Tabelas Externas BigQuery e Fontes BigLake (`airsql.planner.external_tables`)

## plan_bigquery_external_source

::: airsql.planner.plan_bigquery_external_source
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_bigquery_external_target

::: airsql.planner.validate_bigquery_external_target
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_hive_partitioning

::: airsql.planner.validate_hive_partitioning
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_create_external_table_sql

::: airsql.planner.build_create_external_table_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_drop_temp_external_table_sql

::: airsql.planner.build_drop_temp_external_table_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_attempt_temp_external_table_name

::: airsql.planner.build_attempt_temp_external_table_name
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_bigquery_external_config

::: airsql.planner.build_bigquery_external_config
    options:
      show_root_heading: false
      show_source: false
      members: false

## connector_capabilities_from_external_spec

::: airsql.planner.connector_capabilities_from_external_spec
    options:
      show_root_heading: false
      show_source: false
      members: false

## normalize_external_table_format

::: airsql.planner.normalize_external_table_format
    options:
      show_root_heading: false
      show_source: false
      members: false

## ExternalTableSpec

::: airsql.planner.ExternalTableSpec
    options:
      show_root_heading: false
      show_source: false
      members: false

## ExternalTablePlan

::: airsql.planner.ExternalTablePlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## ExternalTablePlanError

::: airsql.planner.ExternalTablePlanError
    options:
      show_root_heading: false
      show_source: false
      members: false

## ExternalTableRejection

::: airsql.planner.ExternalTableRejection
    options:
      show_root_heading: false
      show_source: false
      members: false

## ExternalTableRejectionCode

::: airsql.planner.ExternalTableRejectionCode
    options:
      show_root_heading: false
      show_source: false
      members: false

## ExternalTableFormat

::: airsql.planner.ExternalTableFormat
    options:
      show_root_heading: false
      show_source: false
      members: false

## ExternalTableKind

::: airsql.planner.ExternalTableKind
    options:
      show_root_heading: false
      show_source: false
      members: false

## AccessDelegationMode

::: airsql.planner.AccessDelegationMode
    options:
      show_root_heading: false
      show_source: false
      members: false

## HivePartitioningConfig

::: airsql.planner.HivePartitioningConfig
    options:
      show_root_heading: false
      show_source: false
      members: false

## HivePartitionMode

::: airsql.planner.HivePartitionMode
    options:
      show_root_heading: false
      show_source: false
      members: false

## HivePartitionPruningMetadata

::: airsql.planner.HivePartitionPruningMetadata
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigLakeGovernanceMetadata

::: airsql.planner.BigLakeGovernanceMetadata
    options:
      show_root_heading: false
      show_source: false
      members: false

## TempExternalTableRegistry

::: airsql.planner.TempExternalTableRegistry
    options:
      show_root_heading: false
      show_source: false
      members: false

## BIGLAKE_EXTERNAL_FORMATS

::: airsql.planner.BIGLAKE_EXTERNAL_FORMATS
    options:
      show_root_heading: false
      show_source: false
      members: false

## BIGLAKE_REQUIRED_IAM_ROLES

::: airsql.planner.BIGLAKE_REQUIRED_IAM_ROLES
    options:
      show_root_heading: false
      show_source: false
      members: false

## DIRECT_GCS_REQUIRED_IAM_ROLES

::: airsql.planner.DIRECT_GCS_REQUIRED_IAM_ROLES
    options:
      show_root_heading: false
      show_source: false
      members: false

## ICEBERG_FORMATS

::: airsql.planner.ICEBERG_FORMATS
    options:
      show_root_heading: false
      show_source: false
      members: false

## MAX_HIVE_PARTITION_KEYS

::: airsql.planner.MAX_HIVE_PARTITION_KEYS
    options:
      show_root_heading: false
      show_source: false
      members: false

## STANDARD_EXTERNAL_FORMATS

::: airsql.planner.STANDARD_EXTERNAL_FORMATS
    options:
      show_root_heading: false
      show_source: false
      members: false

### Tabelas Estrangeiras do AlloyDB e BigQuery Sync (`airsql.planner.alloydb_fdw`)

## plan_alloydb_fdw_source

::: airsql.planner.plan_alloydb_fdw_source
    options:
      show_root_heading: false
      show_source: false
      members: false

## rewrite_sql_with_fdw_tables

::: airsql.planner.rewrite_sql_with_fdw_tables
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_foreign_table_ddl_hint

::: airsql.planner.build_foreign_table_ddl_hint
    options:
      show_root_heading: false
      show_source: false
      members: false

## get_fdw_pushdown_boundary

::: airsql.planner.get_fdw_pushdown_boundary
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_alloydb_platform_mechanism

::: airsql.planner.validate_alloydb_platform_mechanism
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_bigquery_to_alloydb_type

::: airsql.planner.validate_bigquery_to_alloydb_type
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_postgres_fdw_type

::: airsql.planner.validate_postgres_fdw_type
    options:
      show_root_heading: false
      show_source: false
      members: false

## evaluate_alloydb_sync_strategy

::: airsql.planner.evaluate_alloydb_sync_strategy
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBFDWExtension

::: airsql.planner.AlloyDBFDWExtension
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBUnsupportedMechanism

::: airsql.planner.AlloyDBUnsupportedMechanism
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBFDWPlan

::: airsql.planner.AlloyDBFDWPlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBFDWPlanError

::: airsql.planner.AlloyDBFDWPlanError
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBFDWRejection

::: airsql.planner.AlloyDBFDWRejection
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBFDWRejectionCode

::: airsql.planner.AlloyDBFDWRejectionCode
    options:
      show_root_heading: false
      show_source: false
      members: false

## FDWColumnTypeCheck

::: airsql.planner.FDWColumnTypeCheck
    options:
      show_root_heading: false
      show_source: false
      members: false

## FDWPushdownBoundary

::: airsql.planner.FDWPushdownBoundary
    options:
      show_root_heading: false
      show_source: false
      members: false

## ForeignTableMetadata

::: airsql.planner.ForeignTableMetadata
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBSyncStrategyDescriptor

::: airsql.planner.AlloyDBSyncStrategyDescriptor
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBSyncEvaluation

::: airsql.planner.AlloyDBSyncEvaluation
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBSyncRejection

::: airsql.planner.AlloyDBSyncRejection
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBSyncRejectionCode

::: airsql.planner.AlloyDBSyncRejectionCode
    options:
      show_root_heading: false
      show_source: false
      members: false

## AlloyDBSyncSafetyError

::: airsql.planner.AlloyDBSyncSafetyError
    options:
      show_root_heading: false
      show_source: false
      members: false

## ALLOYDB_SYNC_STRATEGY_DESCRIPTOR

::: airsql.planner.ALLOYDB_SYNC_STRATEGY_DESCRIPTOR
    options:
      show_root_heading: false
      show_source: false
      members: false

### Catálogos Trino (`airsql.planner.trino_catalog`)

## plan_trino_catalog_source

::: airsql.planner.plan_trino_catalog_source
    options:
      show_root_heading: false
      show_source: false
      members: false

## rewrite_sql_with_trino_catalogs

::: airsql.planner.rewrite_sql_with_trino_catalogs
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_trino_write_target

::: airsql.planner.validate_trino_write_target
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_trino_qualified_table

::: airsql.planner.build_trino_qualified_table
    options:
      show_root_heading: false
      show_source: false
      members: false

## TrinoCatalogMapping

::: airsql.planner.TrinoCatalogMapping
    options:
      show_root_heading: false
      show_source: false
      members: false

## TrinoCatalogPlan

::: airsql.planner.TrinoCatalogPlan
    options:
      show_root_heading: false
      show_source: false
      members: false

## TrinoCatalogPlanError

::: airsql.planner.TrinoCatalogPlanError
    options:
      show_root_heading: false
      show_source: false
      members: false

## TrinoCatalogRejection

::: airsql.planner.TrinoCatalogRejection
    options:
      show_root_heading: false
      show_source: false
      members: false

## TrinoCatalogRejectionCode

::: airsql.planner.TrinoCatalogRejectionCode
    options:
      show_root_heading: false
      show_source: false
      members: false

### DuckDB Local Limitado (`airsql.planner.local_duckdb` e `airsql.backends.duckdb`)

## plan_local_duckdb_source

::: airsql.planner.plan_local_duckdb_source
    options:
      show_root_heading: false
      show_source: false
      members: false

## execute_local_duckdb_query

::: airsql.planner.execute_local_duckdb_query
    options:
      show_root_heading: false
      show_source: false
      members: false

## validate_duckdb_write_target

::: airsql.planner.validate_duckdb_write_target
    options:
      show_root_heading: false
      show_source: false
      members: false

## DuckDBExecutionPolicy

::: airsql.planner.DuckDBExecutionPolicy
    options:
      show_root_heading: false
      show_source: false
      members: false

## LocalFileSource

::: airsql.planner.LocalFileSource
    options:
      show_root_heading: false
      show_source: false
      members: false

## SpillDirectoryGuard

::: airsql.planner.SpillDirectoryGuard
    options:
      show_root_heading: false
      show_source: false
      members: false

## LocalDuckDBExecutionResult

::: airsql.planner.LocalDuckDBExecutionResult
    options:
      show_root_heading: false
      show_source: false
      members: false

## LocalDuckDBPlanError

::: airsql.planner.LocalDuckDBPlanError
    options:
      show_root_heading: false
      show_source: false
      members: false

## LocalDuckDBRejection

::: airsql.planner.LocalDuckDBRejection
    options:
      show_root_heading: false
      show_source: false
      members: false

## LocalDuckDBRejectionCode

::: airsql.planner.LocalDuckDBRejectionCode
    options:
      show_root_heading: false
      show_source: false
      members: false

## LocalDuckDBSourcePlan

::: airsql.planner.LocalDuckDBSourcePlan
    options:
      show_root_heading: false
      show_source: false
      members: false
