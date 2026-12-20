---
icon: lucide/route
description: "Referência da API para guardas de tradução de dialeto, poda de projeção, pushdown seguro de predicados, vinculação cross-engine nomeada, materialização com staging mínimo, federação BigQuery EXTERNAL_QUERY e planos explain offline."
---

# Referência da API do Planejador

`airsql.planner` oferece guardas fail-closed para tradução entre dialetos,
poda de projeção e pushdown de predicados conservadores, vinculação nomeada de
fontes cross-engine, materialização de joins cross-database com staging mínimo
(`cross_engine_exec`, `#62`), planejamento de federação BigQuery
`EXTERNAL_QUERY` (`federation`, `#63`), planos de explicação offline e
fingerprinting de planos de execução.

Os submódulos que analisam SQL (`dialect`, `pushdown`, `cross_engine`,
`cross_engine_exec` e `federation`) usam a
[Análise SQL](analysis.md) e o extra opcional `analysis` (`sqlglot>=30.40.0`):

```bash
uv add "airsql[analysis]"
# ou
pip install "airsql[analysis]"
```

- **Garantia de importação preguiçosa (lazy import):** `airsql.planner`
  reexporta todos os símbolos de `dialect`, `pushdown`, `cross_engine`,
  `cross_engine_exec` e `federation` sob demanda via `__getattr__` (PEP 562,
  acompanhado de `if TYPE_CHECKING:` para checagem estática de tipos). Importar
  `airsql` ou `airsql.planner` nunca importa `sqlglot` nem módulos opcionais
  baseados em `pydantic` de forma antecipada.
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
