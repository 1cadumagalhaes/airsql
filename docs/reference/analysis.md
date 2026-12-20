---
icon: lucide/git-branch
description: "API reference for optional SQLGlot-backed static SQL analysis: table binding, rewriting, and column lineage."
---

# SQL Analysis API Reference

Static SQL analysis is provided by `airsql.analysis` behind the optional
`analysis` extra (`sqlglot>=30.40.0`). Install it when you need query binding,
scoped table rewriting, or column-level lineage:

```bash
uv add "airsql[analysis]"
# or
pip install "airsql[analysis]"
```

- **Lazy import:** Neither `import airsql` nor `import airsql.analysis` imports
  `sqlglot` eagerly. SQLGlot is loaded only when an analysis function is called.
- **Internal adapter boundary:** SQLGlot is used strictly through its published
  APIs inside `src/airsql/analysis/_adapter.py`. SQLGlot AST nodes and
  exceptions never leak into AirSQL's public API; callers receive immutable
  AirSQL dataclasses, enums, and `SQLAnalysisError` subclasses.
- **Statement scope:** Native explicit DDL execution (`@sql.ddl`) is unchanged.
  Automatic planning and analysis paths accept a single `SELECT` or
  set-operation query in a supported dialect (`postgres` or `bigquery`).

## Quick Example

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

`Table` instances are unhashable because they carry mutable list fields, so pass
them to `rewrite_sql_tables` as a sequence of `(source, target)` pairs (or key a
mapping by string or `TableIdentifier`).

## Constants and Type Aliases

| Symbol | Definition |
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
