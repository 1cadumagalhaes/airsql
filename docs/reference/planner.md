---
icon: lucide/route
description: "API reference for dialect translation guards, projection pruning, safe predicate pushdown, named cross-engine binding, and offline explain plans."
---

# Planner API Reference

`airsql.planner` provides fail-closed cross-dialect guards, sound projection
pruning and predicate pushdown, named cross-engine source binding, offline
explain plans, and execution-plan fingerprinting.

The SQL-parsing submodules (`dialect`, `pushdown`, and `cross_engine`) build on
[SQL Analysis](analysis.md) and the optional `analysis` extra
(`sqlglot>=30.40.0`):

```bash
uv add "airsql[analysis]"
# or
pip install "airsql[analysis]"
```

- **Lazy import guarantee:** `airsql.planner` re-exports all `dialect`,
  `pushdown`, and `cross_engine` symbols lazily via PEP 562 module
  `__getattr__` (paired with `if TYPE_CHECKING:` for static typing). Importing
  `airsql` or `airsql.planner` never eagerly imports `sqlglot` or optional
  `pydantic`-backed analysis modules.
- **Verbatim native SQL:** When `authored_dialect` and `execution_dialect`
  match and `DialectTranslationPolicy.preserve_native=True` (the default), the
  dialect guard returns the original SQL verbatim without importing or invoking
  `sqlglot`.
- **No AST or SQLGlot exception leakage:** SQLGlot is confined to the internal
  adapter boundary (`src/airsql/analysis/_adapter.py`). Public planner APIs
  return immutable AirSQL dataclasses, enums, and `SQLAnalysisError` subclasses
  (plus `CrossEnginePlanError`, a `ValueError` subclass for denied or
  unresolvable plans).

## Dialect Translation Guard (`#84`)

The dialect translation guard separates the **authored dialect** (how the query
was written) from the **execution dialect** (where it runs) and refuses any
translation whose cross-dialect equivalence cannot be proven.

- **`TranslationStatus`:** `preserved_native` (same dialect),
  `proven_equivalent` (translated with zero detected divergences), or `refused`
  (fail-closed refusal with `sql=None`).
- **Seven semantic divergence categories (`DialectCategory`):**
  `integer_division`, `decimal_precision`, `timezone`, `null_ordering`,
  `text_comparison`, `cast`, and `json`. Structural and unsupported-feature
  refusals additionally use `dialect_syntax` and `unproven_construct`.
- **Fail-closed enforcement:** Call `result.require_safe()` or pass
  `strict=True` to raise `UnprovenDialectTranslationError`, carrying the full
  `DialectGuardResult` and redacted remediation guidance.
- **Standalone predicates:** `guard_predicate_translation` applies the same
  checks to a single boolean predicate before cross-dialect pushdown.

```python
from airsql.planner import (
    DialectTranslationPolicy,
    TranslationStatus,
    guard_dialect_translation,
    guard_predicate_translation,
)

# Same-dialect SQL is returned verbatim without importing sqlglot.
native = guard_dialect_translation(
    'SELECT id, amount / 10 FROM raw.orders',
    authored_dialect='postgres',
    execution_dialect='postgres',
)
assert native.status is TranslationStatus.PRESERVED_NATIVE
assert native.preserved_verbatim is True

# Cross-dialect SQL with unproven semantics is refused fail-closed.
refused = guard_dialect_translation(
    'SELECT a / b FROM raw.orders ORDER BY created_at',
    authored_dialect='postgres',
    execution_dialect='bigquery',
    schema={'raw.orders': {'a': 'int', 'b': 'int', 'created_at': 'timestamp'}},
)
assert refused.status is TranslationStatus.REFUSED
# refused.require_safe() raises UnprovenDialectTranslationError

# Standalone predicate check used before cross-dialect pushdown.
pred = guard_predicate_translation(
    "status = 'paid'",
    authored_dialect='postgres',
    execution_dialect='bigquery',
    policy=DialectTranslationPolicy(allow_text_equality=True),
)
assert pred.is_safe is True
```

## Projection Pruning & Safe Predicate Pushdown (`#84`)

`optimize_query_pushdown` computes strictly conservative projection-pruning and
predicate-pushdown rewrites over known table schemas.

- **Required-column retention:** Every column referenced in the query scope or
  correlated subqueries is retained across projection, joins, `USING`, `WHERE`,
  `GROUP BY`, `HAVING`, `ORDER BY`, `QUALIFY`, and `WINDOW` expressions. Tables
  with unknown schemas or `SELECT *` blockers keep all columns.
- **Outer-join nullability & clause barriers:** Predicates are never pushed
  onto the nullable side of an outer join (`LEFT` right-hand side, `RIGHT`
  prior aliases, or both sides of `FULL`), across unsupported join kinds
  (`LATERAL`, `NATURAL`, `SEMI`, `ANTI`), or through derived-source clause
  barriers (`GROUP`, `HAVING`, `WINDOWS`, `LIMIT`, `OFFSET`, `FETCH`,
  `DISTINCT`, `QUALIFY`, `SAMPLE`, set operations, aggregates, or windows).
- **Predicate safety & cross-dialect guard:** Conjuncts containing subqueries,
  aggregates/windows, volatile functions (such as `NOW()`, `RANDOM()`, `UUID()`),
  multiple sources, or unresolved/ambiguous columns are retained in the outer
  `WHERE` with a machine-readable `PushdownRejectionCode`. When a target source
  uses a different dialect than the query, the conjunct must pass
  `guard_predicate_translation` as `proven_equivalent`; otherwise it is
  retained with `unproven_cross_dialect`.
- **Byte-avoidance precedence (`TableStatistics`):** Per-source byte estimates
  follow the precedence order `column_bytes` (exact when all available columns
  are provided) > `type_weighted` (`total_bytes` weighted by column types from
  the schema) > `proportional` (`total_bytes` scaled by column count ratio) >
  `unavailable`. Aggregate totals are reported on `OptimizationMetrics`
  (`total_pruned_columns`, `estimated_bytes_avoided`, and related counters).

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

# o.status = 'paid' pushes to raw.orders; c.country = 'BR' stays in WHERE
# because c is on the nullable side of the LEFT JOIN.
assert plan.metrics.total_pruned_columns == 2
assert plan.metrics.estimated_bytes_avoided == 8_000_000
print(plan.explain())
```

## Named Cross-Engine Binding & Offline Explain Plan (`#61`)

Named source binding and offline explain planning compose static analysis,
dialect guarding, pushdown optimization, capability/policy evaluation, and
execution-plan fingerprinting (`#86`).

- **Keyword-only binding parameters:** All 13 SQL decorators in
  `SQLDecorators` (`query`, `append`, `replace`, `truncate`, `merge`,
  `delete_insert`, `ddl`, `dataframe`, `records`, `scalar`, `check`,
  `extract_and_merge`, and `extract_and_load`), plus `BaseSQLOperator` and
  `SQLCheckOperator`, accept keyword-only `sources`, `execution_engine`,
  `authored_dialect`, and `execution_dialect`. Both operator base classes also
  accept `source_schemas`, `source_stats`, `endpoint_capabilities`,
  `federation_mappings`, and `planner_policy`.
- **Strict offline explain guarantee:** `operator.explain(sql=...)`,
  `plan_execution(...)`, `explain(...)`, and `plan_cross_engine_sql(...)`
  perform zero network I/O, zero Airflow connection lookups, and no SQL file
  reads. `allow_callable` defaults to `False` so user SQL callables are never
  executed unless you explicitly opt in (`allow_callable=True`).
- **Fail-closed default policy:** `default_cross_engine_policy()` returns a
  `PlannerPolicy` with `movement=MovementMode.DENY`,
  `allow_cross_region=False`, `allow_federation=True`,
  `allow_direct_streaming=True`, `allow_staging=True`, and
  `bounded_local=BoundedLocalPolicy(enabled=False)`.
- **Plan fingerprinting (`#86`) and secret redaction:** Every
  `SQLExecutionPlan` carries an `ExecutionPlanFingerprint`
  (`plan.fingerprint.versioned_digest`). Executable SQL is preserved verbatim on
  dataclass attributes (`original_sql`, `executable_sql`, `optimized_sql`),
  while `to_dict()` and `explain()` redact secrets via `redact_secrets`.
- **Separate opt-in remote cost estimation:** Offline planning always sets
  `remote_cost_estimated=False`. To attach provider-supplied cost estimates,
  implement `RemoteCostEstimator` and call `estimate_plan_cost(plan,
  estimator=...)`, which rejects estimates whose `plan_digest` does not match
  `plan.fingerprint.digest`.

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

## API Reference

### Dialect Translation Guard (`airsql.planner.dialect`)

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

### Projection Pruning & Predicate Pushdown (`airsql.planner.pushdown`)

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

### Cross-Engine Binding & Explain Plans (`airsql.planner.cross_engine`)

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
