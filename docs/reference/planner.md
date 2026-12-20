---
icon: lucide/route
description: "API reference for dialect translation guards, projection pruning, safe predicate pushdown, named cross-engine binding, cross-database join materialization, BigQuery EXTERNAL_QUERY federation, and offline explain plans."
---

# Planner API Reference

`airsql.planner` provides fail-closed cross-dialect guards, sound projection
pruning and predicate pushdown, named cross-engine source binding,
cross-database join materialization (`cross_engine_exec`, `#62`), BigQuery
`EXTERNAL_QUERY` federation planning (`federation`, `#63`), offline explain
plans, and execution-plan fingerprinting.

The SQL-parsing submodules (`dialect`, `pushdown`, `cross_engine`,
`cross_engine_exec`, and `federation`) build on
[SQL Analysis](analysis.md) and the optional `analysis` extra
(`sqlglot>=30.40.0`):

```bash
uv add "airsql[analysis]"
# or
pip install "airsql[analysis]"
```

- **Lazy import guarantee:** `airsql.planner` re-exports all `dialect`,
  `pushdown`, `cross_engine`, `cross_engine_exec`, and `federation` symbols
  lazily via PEP 562 module `__getattr__` (paired with `if TYPE_CHECKING:` for
  static typing). Importing `airsql` or `airsql.planner` never eagerly imports
  `sqlglot` or optional extras (`pydantic`, `pyarrow`, `psycopg`, or
  `google.cloud.bigquery`).
- **Verbatim native SQL:** When `authored_dialect` and `execution_dialect`
  match and `DialectTranslationPolicy.preserve_native=True` (the default), the
  dialect guard returns the original SQL verbatim without importing or invoking
  `sqlglot`.
- **No AST or SQLGlot exception leakage:** SQLGlot is confined to the internal
  adapter boundary (`src/airsql/analysis/_adapter.py`). Public planner APIs
  return immutable AirSQL dataclasses, enums, and `SQLAnalysisError` subclasses
  (plus `CrossEnginePlanError`, a `ValueError` subclass for denied or
  unresolvable plans, and `FederationPlanError` /
  `InvalidFederationConnectionError`, `ValueError` subclasses for rejected
  federation plans and invalid connection IDs).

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

## Cross-Database Join Materialization with Minimal Staging (`#62`)

`airsql.planner.cross_engine_exec` executes planned cross-database SQL joins by
materializing only the remote inputs selected for movement into the execution
engine, leaving native inputs untouched.

- **Minimal staging (`IN_PLACE` preservation):** Sources placed as
  `PlacementKind.IN_PLACE` and unused bindings are never staged. Only bindings
  marked `used=True` and `placement=PlacementKind.STAGED_MOVE` are extracted
  into the execution engine.
- **Static and fail-closed runtime limits:** `enforce_cost_limits()` enforces
  `PlannerPolicy.max_staged_rows`, `max_staged_bytes`, and
  `max_estimated_cost_usd` against a `RemoteCostEstimate` whose `plan_digest`
  matches `plan.fingerprint.digest`. At runtime, `build_remote_extract_sql()`
  wraps staged extracts with `LIMIT row_limit + 1` (so `row_limit=0` executes
  `LIMIT 1` to detect overflow before publish), and staging fails closed with
  `CrossEnginePlanError` whenever an enforced limit is exceeded or an actual
  row/byte count is `None`.
- **Projection pruning & literal pushdown (`#84`):** Only required columns and
  safe non-parameterized predicates are pushed into the remote extract SQL.
  Parameterized predicates are kept out of the remote extract
  (`pushed_at_extract=False`) and forwarded via `params` to the destination
  execution.
- **AST rewriting without `sqlglot.exp` leakage (`#83`):**
  `rewrite_execution_sql()` collapses pushed wrapper subqueries and rewrites
  table bindings to attempt-scoped staging/native tables via
  `airsql.analysis.rewrite_sql_tables` and the internal adapter boundary,
  never exposing raw `sqlglot.exp` objects or exceptions.
- **Attempt-scoped naming and cleanup:** `build_attempt_staging_table()` names
  staging tables `_airsql_xjoin_<binding>_<attempt_hash>_<nonce>` (BigQuery
  staging tables also get a 24-hour expiration best effort).
  `ActiveStagingRegistry` tracks tables and object-storage URIs thread-safely
  and drops them idempotently in `finally` and from operator `on_kill()`.
- **Durable checkpoint recovery (`#56` / `#86`):** When `durable=True` and
  Airflow 3.3+ `task_state_store` is active, checkpoints bind to
  `plan.fingerprint`. Plan drift raises `RecoveryPlanMismatchError`, completed
  runs return `CrossEngineExecutionResult(recovered_from_checkpoint=True)`,
  and the `submitted` / `published` guard preserves the checkpoint instead of
  marking it failed on ambiguous publication or completion-checkpoint errors,
  preventing duplicate writes for non-idempotent modes.
- **Original-source OpenLineage filtering:** `is_transient_staging_uri()` in
  `airsql._lineage` excludes internal `_airsql_xjoin_*` and `_airsql_xstg_*`
  staging URIs from OpenLineage datasets so lineage records original source
  tables only.

See `examples/cross_db_join_revenue_dag.py` for an end-to-end offline-inspectable
Airflow 3 DAG combining PostgreSQL and BigQuery joins with explicit
`StagingRoute`, `PlannerPolicy`, and `#84` schemas.

## BigQuery `EXTERNAL_QUERY` Federation for Cloud SQL & AlloyDB (`#63`)

`airsql.planner.federation` plans read-only BigQuery `EXTERNAL_QUERY(...)`
reads against Cloud SQL PostgreSQL and AlloyDB PostgreSQL with zero network I/O
and zero IAM provisioning.

- **Explicit connection IDs (not Airflow `conn_id`):** An Airflow `conn_id` is
  never a BigQuery federation connection. Supply an approved
  `FederationMapping` with a `federation_conn_id` formatted as
  `projects/<project>/locations/<location>/connections/<id>` or dotted
  `<project>.<location>.<id>`; `parse_bigquery_connection_id()` and
  `BigQueryConnectionId` reject bare Airflow IDs, whitespace, unsafe
  characters, and secrets with `InvalidFederationConnectionError`.
- **Symmetric `FederationSourceType` validation:** `FederationSourceType`
  enforces exact pairing between engine kind and declared source type:
  `CLOUD_SQL_POSTGRES` <-> `EngineKind.POSTGRES` and `ALLOYDB_POSTGRES` <->
  `EngineKind.ALLOYDB`. Mismatches fail with
  `FederationRejectionCode.SOURCE_TYPE_MISMATCH`.
- **Mandatory location checks:** `connection.location` must always match both
  `target.region` and `mapping.region`, even when
  `PlannerPolicy.allow_cross_region=True`. Setting `allow_cross_region=True`
  only relaxes region checks involving the remote database `source` region.
- **PostgreSQL -> BigQuery type validation:**
  `validate_postgres_to_bigquery_type()` validates `NUMERIC`/`DECIMAL`
  (`NUMERIC` up to `(38, 9)`, `BIGNUMERIC` up to `(76, 38)`), maps `json` and
  `jsonb` to `STRING` with a `PARSE_JSON()` warning, supports 1-D arrays (rejecting
  multi-dimensional arrays and unsupported scalar/range types), and respects
  pruning: unsupported columns that are pruned away are allowed, while selected
  or unpruned `SELECT *` columns fail closed.
- **Safe quoting, escaping, and multi-predicate `WHERE`:**
  `quote_postgres_identifier()` quotes identifiers for PostgreSQL,
  `escape_bigquery_string_literal()` escapes backslashes, single quotes, and
  control whitespace for BigQuery string literals, `build_external_query_sql()`
  re-parses `remote_sql` as a single PostgreSQL `SELECT`, and multiple pushed
  predicates are parenthesized with `AND` (`(p1) AND (p2)`).
- **No IAM provisioning:** `FederatedSourcePlan.provisions_iam` is always
  `False` (passing `True` raises `ValueError`); callers must pre-provision
  `roles/bigquery.connectionUser` externally.
- **Fail-closed (no silent fallback to staging):** Denied, mismatched, or
  unsupported federation plans return `is_allowed=False` (or raise
  `FederationPlanError` via `require_allowed()`) and are never silently
  switched to physical staging. To stage instead, explicitly set
  `PlannerPolicy(allow_federation=False, movement=MovementMode.ALLOW)` and
  configure a `StagingRoute`.

See `examples/cross_db_join_revenue_dag.py` for both Cloud SQL and AlloyDB
`EXTERNAL_QUERY` DAG and factory examples.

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

### Cross-Engine Join Materialization (`airsql.planner.cross_engine_exec`)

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

### BigQuery Federation (`airsql.planner.federation`)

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
