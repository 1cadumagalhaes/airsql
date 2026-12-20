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
