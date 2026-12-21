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

## OpenLineage SQL Parser Evaluation

AirSQL evaluated two options for extracting `postgres` and `bigquery`
column-level lineage across cross-engine and staged execution plans:

- **`openlineage-sql` / `apache-airflow-providers-openlineage` (`SQLParser`)**:
  Rust `sqlparser-rs`-backed parser used by Airflow's OpenLineage integration.
- **`airsql.analysis` (`SQLGlot>=30.40.0`) + staging-aware lineage tracing**:
  AirSQL's existing static SQL analysis layer paired with
  `trace_staged_column_lineage` and `trace_plan_column_lineage`.

| Dimension | `openlineage-sql` / `SQLParser` (`sqlparser-rs`) | `airsql.analysis` (`SQLGlot>=30.40.0`) + Staging Tracer |
| --- | --- | --- |
| **Dialect coverage & AST consistency** | Parses core `postgres` and `bigquery` `SELECT`, joins, CTEs, aliases, and expressions via a separate Rust AST. | Parses `postgres` and `bigquery` using the same SQLGlot AST that powers AirSQL's table binding, scoped rewriting, dialect translation guards, predicate pushdown, projection pruning, and offline CLI — preventing drift between rewritten staging SQL and lineage. |
| **Offline schema awareness** | `airflow.providers.openlineage.sqlparser.SQLParser.generate_openlineage_metadata_from_sql` relies on live Airflow hooks and `information_schema` (`use_connection=True`) to expand `SELECT *` and disambiguate unqualified join columns, violating AirSQL's offline contract. | Consumes static `SchemaCatalogInput` snapshots with zero database or Airflow lookups and explicitly reports uncertainty (`lineage_level='dataset_only'`, `lineage_complete=False`, `partial_lineage` / `DiagnosticCode.PARTIAL_LINEAGE` diagnostics). |
| **Staging & logical-binding resolution** | Has no awareness of AirSQL's `sources={'alias': Table(...)}` bindings, `StagedSourceSpec`, or transient `_airsql_xjoin_*` / `_airsql_xstg_*` tables. | `trace_staged_column_lineage` and `trace_plan_column_lineage` trace multi-hop staging tables, pruned extracts, and bound aliases back to canonical logical sources (`airsql://database/<conn_id>/<fq_table>`). |
| **Packaging & strict optionality** | Requiring `openlineage-sql` (Rust extension wheel) would duplicate SQL parsing across the project. | Keeps **both** `airsql[analysis]` (`sqlglot>=30.40.0`) and `airsql[openlineage]` (`apache-airflow-providers-openlineage>=2.10.0`) strictly optional with zero eager top-level imports. |
| **Uncertainty & non-disclosure posture** | Emits parser output directly; requires caller wrappers to suppress raw SQL text or handle AirSQL-specific transient tables. | Never fabricates column edges on uncertain parses, unresolved `SELECT *`, ambiguous columns, synthetic `__airsql_row` projections, or unmapped `_airsql_xjoin_*` / `_airsql_xstg_*` tables, falling back to dataset-level lineage. Serialized outputs (`StagedColumnLineageResult`, `TracedOutputColumn`, `StagingSourceMapping.to_dict()`, OpenLineage `ColumnLineageDatasetFacet`) omit raw SQL expressions and predicates (`transformationDescription=''`, static `IDENTITY`/`TRANSFORMATION` types only, with secret redaction applied). |

### Decision

Use `airsql.analysis` (SQLGlot) as the primary offline SQL and column-lineage
extractor, layer `trace_staged_column_lineage` and `trace_plan_column_lineage`
on top to resolve staged cross-engine execution plans back to canonical logical
sources, and emit OpenLineage `ColumnLineageDatasetFacet` lazily through
`airsql._lineage` (`build_column_lineage_facet`,
`build_openlineage_facets(..., column_lineage=...)`, and
`build_openlineage_facets_from_sql`) only when `airsql[openlineage]` is
installed.

## Staging-Aware Column Lineage & OpenLineage Example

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

# Or trace directly from an ExecutionPlan / execution result object:
# plan_traced = trace_plan_column_lineage(
#     execution_result,
#     sources={'orders': orders, 'customers': customers},
#     schema=schema,
#     destination=dest,
# )

# Optional OpenLineage emission (returns None if airsql[openlineage] is absent):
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
