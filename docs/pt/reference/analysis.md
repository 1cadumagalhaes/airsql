---
icon: lucide/git-branch
description: "Referência da API para análise estática opcional de SQL baseada em SQLGlot: vinculação de tabelas, reescrita e linhagem de colunas."
---

# Referência da API de Análise SQL

A análise estática de SQL é fornecida por `airsql.analysis` por meio do extra
opcional `analysis` (`sqlglot>=30.40.0`). Instale-o quando você precisar de
vinculação de tabelas, reescrita com escopo ou linhagem em nível de coluna:

```bash
uv add "airsql[analysis]"
# ou
pip install "airsql[analysis]"
```

- **Importação preguiçosa (lazy import):** Nem `import airsql` nem
  `import airsql.analysis` importam `sqlglot` antecipadamente. O SQLGlot é
  carregado apenas quando uma função de análise é chamada.
- **Fronteira de adaptador interno:** O SQLGlot é usado estritamente por meio
  de suas APIs publicadas dentro de `src/airsql/analysis/_adapter.py`. Nós de
  AST e exceções do SQLGlot nunca vazam para a API pública do AirSQL; quem chama
  recebe dataclasses imutáveis, enums e subclasses de `SQLAnalysisError` do
  próprio AirSQL.
- **Escopo de instruções:** A execução nativa explícita de DDL (`@sql.ddl`)
  permanece inalterada. Os caminhos automáticos de planejamento e análise
  aceitam uma única consulta `SELECT` ou operação de conjunto em um dialeto
  suportado (`postgres` ou `bigquery`).

## Exemplo Rápido

```python
from airsql import Table
from airsql.analysis import (
    analyze_sql,
    extract_column_lineage,
    rewrite_sql_tables,
)

orders = Table(conn_id='pg_default', table_name='raw.orders')
customers = Table(conn_id='pg_default', table_name='raw.customers')

sql = """
WITH active_orders AS (
    SELECT o.order_id, o.customer_id, o.amount
    FROM raw.orders AS o
    WHERE o.status = 'paid'
)
SELECT
    c.email,
    a.order_id,
    a.amount * 1.1 AS gross_amount
FROM active_orders AS a
JOIN raw.customers AS c ON c.id = a.customer_id
"""

schema = {
    'raw.orders': {
        'order_id': 'int',
        'customer_id': 'int',
        'amount': 'numeric',
        'status': 'text',
    },
    'raw.customers': {'id': 'int', 'email': 'text'},
}

result = analyze_sql(
    sql,
    dialect='postgres',
    schema=schema,
    table_bindings={'orders': orders, 'customers': customers},
)

rewritten = rewrite_sql_tables(
    sql,
    [(orders, 'staging.orders_snapshot')],
    dialect='postgres',
)

edges = extract_column_lineage(
    sql,
    dialect='postgres',
    schema=schema,
    table_bindings={'orders': orders, 'customers': customers},
)
```

Instâncias de `Table` não são hashable porque contêm campos de lista mutáveis;
por isso, passe-as para `rewrite_sql_tables` como uma sequência de pares
`(source, target)` (ou use strings ou `TableIdentifier` como chaves de um
mapeamento).

## Avaliação do Parser SQL do OpenLineage

O AirSQL avaliou duas opções para extrair linhagem em nível de coluna para
`postgres` e `bigquery` em planos de execução cross-engine e com staging:

- **`openlineage-sql` / `apache-airflow-providers-openlineage` (`SQLParser`)**:
  parser baseado em Rust (`sqlparser-rs`) utilizado pela integração OpenLineage
  do Airflow.
- **`airsql.analysis` (`SQLGlot>=30.40.0`) + rastreamento consciente de staging**:
  camada de análise estática SQL já existente no AirSQL combinada com
  `trace_staged_column_lineage` e `trace_plan_column_lineage`.

| Dimensão | `openlineage-sql` / `SQLParser` (`sqlparser-rs`) | `airsql.analysis` (`SQLGlot>=30.40.0`) + Rastreador de Staging |
| --- | --- | --- |
| **Cobertura de dialeto e consistência de AST** | Faz parsing básico de `SELECT`, joins, CTEs, aliases e expressões em `postgres` e `bigquery` usando uma AST Rust separada. | Faz parsing de `postgres` e `bigquery` com a mesma AST do SQLGlot que sustenta todo o pipeline estático do AirSQL (vinculação de tabelas, reescrita com escopo, guardas de tradução de dialeto, predicate pushdown, projection pruning e CLI offline) — evitando divergência entre o SQL reescrito para staging e a linhagem de colunas. |
| **Consciência de schema offline** | `airflow.providers.openlineage.sqlparser.SQLParser.generate_openlineage_metadata_from_sql` depende de hooks ativos do Airflow e consultas a `information_schema` (`use_connection=True`) para expandir `SELECT *` e desambiguar colunas não qualificadas em joins, violando o contrato offline do AirSQL. | Consome snapshots estáticos `SchemaCatalogInput` sem consultas a bancos ou ao Airflow e reporta incerteza explicitamente (`lineage_level='dataset_only'`, `lineage_complete=False`, diagnósticos `partial_lineage` / `DiagnosticCode.PARTIAL_LINEAGE`). |
| **Resolução de staging e vinculações lógicas** | Não conhece vinculações lógicas `sources={'alias': Table(...)}` do AirSQL, `StagedSourceSpec` nem tabelas transitórias `_airsql_xjoin_*` / `_airsql_xstg_*`. | `trace_staged_column_lineage` e `trace_plan_column_lineage` rastreiam tabelas de staging multi-hop, extrações podadas (pruned extracts) e aliases vinculados de volta às fontes lógicas canônicas (`airsql://database/<conn_id>/<fq_table>`). |
| **Empacotamento e opcionalidade estrita** | Exigir `openlineage-sql` (wheel de extensão Rust) duplicaria o parsing SQL no pacote. | Mantém **ambos** `airsql[analysis]` (`sqlglot>=30.40.0`) e `airsql[openlineage]` (`apache-airflow-providers-openlineage>=2.10.0`) estritamente opcionais, com zero importações antecipadas no topo do módulo. |
| **Postura diante de incerteza e não divulgação** | Emite a saída do parser diretamente; exige wrappers do chamador para suprimir SQL bruto ou lidar com tabelas transitórias do AirSQL. | Nunca fabrica arestas de coluna em parses incertos, `SELECT *` não resolvido, colunas ambíguas, projeções sintéticas `__airsql_row` ou tabelas `_airsql_xjoin_*` / `_airsql_xstg_*` não mapeadas, preservando a linhagem em nível de dataset. Os metadados serializados (`StagedColumnLineageResult`, `TracedOutputColumn`, `StagingSourceMapping.to_dict()`, `ColumnLineageDatasetFacet` do OpenLineage) nunca expõem expressões SQL brutas, predicados ou segredos (`transformationDescription=''`, apenas tipos estáticos `IDENTITY`/`TRANSFORMATION`, com redação de segredos aplicada). |

### Decisão

Você deve usar `airsql.analysis` (SQLGlot) como o extrator primário e offline
de SQL e linhagem de colunas, aplicar `trace_staged_column_lineage` e
`trace_plan_column_lineage` por cima para resolver planos cross-engine com
staging de volta às fontes lógicas canônicas e emitir
`ColumnLineageDatasetFacet` do OpenLineage de forma preguiçosa via
`airsql._lineage` (`build_column_lineage_facet`,
`build_openlineage_facets(..., column_lineage=...)` e
`build_openlineage_facets_from_sql`) somente quando `airsql[openlineage]`
estiver instalado.

## Exemplo de Linhagem de Colunas com Staging e OpenLineage

```python
from airflow.sdk import Asset

from airsql import Table
from airsql._lineage import (
    build_openlineage_facets,
    build_openlineage_facets_from_sql,
)
from airsql.analysis import (
    StagingSourceMapping,
    trace_plan_column_lineage,
    trace_staged_column_lineage,
)

orders = Table(conn_id='pg_default', table_name='raw.orders')
customers = Table(conn_id='bq_default', table_name='analytics.customers')
dest = Table(conn_id='bq_default', table_name='analytics.revenue_summary')

staged_sql = """
SELECT
    c.email,
    o.order_id,
    o.amount * 1.1 AS gross_amount
FROM _airsql_xjoin_orders AS o
JOIN analytics.customers AS c ON c.id = o.customer_id
"""

schema = {
    'raw.orders': {
        'order_id': 'int',
        'customer_id': 'int',
        'amount': 'numeric',
    },
    'analytics.customers': {'id': 'INT64', 'email': 'STRING'},
}

mapping = StagingSourceMapping(
    staging_table='_airsql_xjoin_orders',
    source_table=orders,
    binding_name='orders',
    source_dialect='postgres',
    extract_sql='SELECT order_id, customer_id, amount FROM raw.orders',
    projected_columns=('order_id', 'customer_id', 'amount'),
    mode='staged',
)

traced = trace_staged_column_lineage(
    staged_sql,
    dialect='bigquery',
    schema=schema,
    table_bindings={'customers': customers},
    staging_mappings=[mapping],
    destination=dest,
)

# Ou rastreie diretamente a partir de um objeto ExecutionPlan / resultado de execução:
# plan_traced = trace_plan_column_lineage(
#     execution_result,
#     sources={'orders': orders, 'customers': customers},
#     schema=schema,
#     destination=dest,
# )

# Emissão opcional para OpenLineage (retorna None se airsql[openlineage] não estiver instalado):
inputs = [Asset(uri=orders.get_asset_uri()), Asset(uri=customers.get_asset_uri())]
outputs = [Asset(uri=dest.get_asset_uri())]

facets = build_openlineage_facets(inputs, outputs, column_lineage=traced)
facets_from_sql = build_openlineage_facets_from_sql(
    staged_sql,
    dialect='bigquery',
    inputs=inputs,
    outputs=outputs,
    analysis_schema=schema,
    table_bindings={'customers': customers},
    staging_mappings=[mapping],
)
```

## Constantes e Aliases de Tipo

| Símbolo | Definição |
| --- | --- |
| `SUPPORTED_DIALECTS` | `frozenset({'postgres', 'bigquery'})` |
| `AnalysisDialect` | `Literal['postgres', 'bigquery']` |
| `TableColumnsInput` | `SchemaSpec \| Sequence[str] \| Mapping[str, str]` |
| `SchemaCatalogInput` | `Mapping[str \| TableIdentifier, TableColumnsInput \| Mapping[str, Any]] \| Sequence[tuple[Table \| TableIdentifier \| str, TableColumnsInput]]` |

## analyze_sql

::: airsql.analysis.analyze_sql
    options:
      show_root_heading: false
      show_source: false
      members: false

## bind_sql_sources

::: airsql.analysis.bind_sql_sources
    options:
      show_root_heading: false
      show_source: false
      members: false

## extract_column_lineage

::: airsql.analysis.extract_column_lineage
    options:
      show_root_heading: false
      show_source: false
      members: false

## rewrite_sql_tables

::: airsql.analysis.rewrite_sql_tables
    options:
      show_root_heading: false
      show_source: false
      members: false

## trace_staged_column_lineage

::: airsql.analysis.trace_staged_column_lineage
    options:
      show_root_heading: false
      show_source: false
      members: false

## trace_plan_column_lineage

::: airsql.analysis.trace_plan_column_lineage
    options:
      show_root_heading: false
      show_source: false
      members: false

## is_transient_staging_table

::: airsql.analysis.is_transient_staging_table
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLAnalysisResult

::: airsql.analysis.SQLAnalysisResult
    options:
      show_root_heading: false
      show_source: false
      members: false

## RewriteResult

::: airsql.analysis.RewriteResult
    options:
      show_root_heading: false
      show_source: false
      members: false

## BoundSource

::: airsql.analysis.BoundSource
    options:
      show_root_heading: false
      show_source: false
      members: false

## TableIdentifier

::: airsql.analysis.TableIdentifier
    options:
      show_root_heading: false
      show_source: false
      members: false

## CTEDefinition

::: airsql.analysis.CTEDefinition
    options:
      show_root_heading: false
      show_source: false
      members: false

## ColumnReference

::: airsql.analysis.ColumnReference
    options:
      show_root_heading: false
      show_source: false
      members: false

## OutputColumn

::: airsql.analysis.OutputColumn
    options:
      show_root_heading: false
      show_source: false
      members: false

## ColumnLineageEdge

::: airsql.analysis.ColumnLineageEdge
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLParameter

::: airsql.analysis.SQLParameter
    options:
      show_root_heading: false
      show_source: false
      members: false

## AnalysisDiagnostic

::: airsql.analysis.AnalysisDiagnostic
    options:
      show_root_heading: false
      show_source: false
      members: false

## TableRewrite

::: airsql.analysis.TableRewrite
    options:
      show_root_heading: false
      show_source: false
      members: false

## StagingSourceMapping

::: airsql.analysis.StagingSourceMapping
    options:
      show_root_heading: false
      show_source: false
      members: false

## LogicalDatasetRef

::: airsql.analysis.LogicalDatasetRef
    options:
      show_root_heading: false
      show_source: false
      members: false

## LogicalColumnLineageEdge

::: airsql.analysis.LogicalColumnLineageEdge
    options:
      show_root_heading: false
      show_source: false
      members: false

## TracedOutputColumn

::: airsql.analysis.TracedOutputColumn
    options:
      show_root_heading: false
      show_source: false
      members: false

## StagingTraceStep

::: airsql.analysis.StagingTraceStep
    options:
      show_root_heading: false
      show_source: false
      members: false

## StagedColumnLineageResult

::: airsql.analysis.StagedColumnLineageResult
    options:
      show_root_heading: false
      show_source: false
      members: false

## StatementKind

::: airsql.analysis.StatementKind
    options:
      show_root_heading: false
      show_source: false
      members: false

## ScopeKind

::: airsql.analysis.ScopeKind
    options:
      show_root_heading: false
      show_source: false
      members: false

## DiagnosticSeverity

::: airsql.analysis.DiagnosticSeverity
    options:
      show_root_heading: false
      show_source: false
      members: false

## DiagnosticCode

::: airsql.analysis.DiagnosticCode
    options:
      show_root_heading: false
      show_source: false
      members: false

## ParameterStyle

::: airsql.analysis.ParameterStyle
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLAnalysisError

::: airsql.analysis.SQLAnalysisError
    options:
      show_root_heading: false
      show_source: false
      members: false

## UnsupportedDialectError

::: airsql.analysis.UnsupportedDialectError
    options:
      show_root_heading: false
      show_source: false
      members: false

## MultiStatementSQLError

::: airsql.analysis.MultiStatementSQLError
    options:
      show_root_heading: false
      show_source: false
      members: false

## UnsupportedStatementError

::: airsql.analysis.UnsupportedStatementError
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLParseError

::: airsql.analysis.SQLParseError
    options:
      show_root_heading: false
      show_source: false
      members: false

## AmbiguousColumnError

::: airsql.analysis.AmbiguousColumnError
    options:
      show_root_heading: false
      show_source: false
      members: false

## UnresolvedStarError

::: airsql.analysis.UnresolvedStarError
    options:
      show_root_heading: false
      show_source: false
      members: false

## UnresolvedColumnError

::: airsql.analysis.UnresolvedColumnError
    options:
      show_root_heading: false
      show_source: false
      members: false
