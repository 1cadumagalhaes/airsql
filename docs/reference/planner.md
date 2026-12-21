---
icon: lucide/route
description: "API reference for dialect translation guards, projection pruning, safe predicate pushdown, named cross-engine binding, cross-database join materialization, BigQuery EXTERNAL_QUERY federation, optional Trino catalogs, bounded local DuckDB execution, and offline explain plans."
---

# Planner API Reference

`airsql.planner` provides fail-closed cross-dialect guards, sound projection
pruning and predicate pushdown, named cross-engine source binding,
cross-database join materialization (`cross_engine_exec`, `#62`), BigQuery
`EXTERNAL_QUERY` federation planning (`federation`, `#63`), optional Trino
catalog federation (`trino_catalog`, `#64`), bounded local DuckDB execution
(`local_duckdb`, `#64`), offline explain plans, and execution-plan
fingerprinting.

The SQL-parsing submodules (`dialect`, `pushdown`, `cross_engine`,
`cross_engine_exec`, `federation`, and `trino_catalog` rewrites) build on
[SQL Analysis](analysis.md) and the optional `analysis` extra
(`sqlglot>=30.40.0`). Optional engine integrations live in `airsql[trino]`
(`apache-airflow-providers-trino>=6.4.0`) and `airsql[duckdb]`
(`duckdb>=1.4.4`):

```bash
uv add "airsql[analysis]"
uv add "airsql[trino]"
uv add "airsql[duckdb]"
# or
pip install "airsql[analysis]" "airsql[trino]" "airsql[duckdb]"
```

- **Lazy import guarantee:** `airsql.planner` re-exports all `dialect`,
  `pushdown`, `cross_engine`, `cross_engine_exec`, `federation`,
  `trino_catalog`, and `local_duckdb` symbols — plus `DuckDBExecutionPolicy`,
  `LocalFileSource`, and `SpillDirectoryGuard` from `airsql.backends.duckdb` —
  lazily via PEP 562 module `__getattr__` (paired with `if TYPE_CHECKING:` for
  static typing). Importing `airsql` or `airsql.planner` never eagerly imports
  `sqlglot` or optional extras (`pydantic`, `pyarrow`, `psycopg`,
  `google.cloud.bigquery`, `trino`, or `duckdb`).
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

## BigQuery External Tables & BigLake Sources (`#92`)

`airsql.planner.external_tables` plans and validates BigQuery external tables,
temporary external tables, and BigLake/Iceberg tables over Google Cloud Storage
(GCS) with zero network I/O and zero IAM provisioning.

- **Permanent and temporary GCS external tables:** Supports `CSV`,
  `NEWLINE_DELIMITED_JSON` (aliases `jsonl`, `ndjson`, `json`), `AVRO`, `ORC`,
  and `PARQUET` (normalized via `normalize_external_table_format()`). Both
  permanent definitions and session-scoped `CREATE TEMP EXTERNAL TABLE`
  definitions avoid BigQuery load jobs when queried directly.
- **Hive partitioning (max `10` keys):** `HivePartitioningConfig` supports
  `HivePartitionMode.AUTO`, `HivePartitionMode.STRINGS`, and
  `HivePartitionMode.CUSTOM` (requiring explicit BigQuery types for every key).
  `MAX_HIVE_PARTITION_KEYS = 10`; declaring more than `10` keys is rejected with
  `ExternalTableRejectionCode.TOO_MANY_HIVE_PARTITION_KEYS`.
  `HivePartitionPruningMetadata` records pruned partition keys, projected
  partition/data columns, and `require_partition_filter` satisfaction (failing
  with `ExternalTableRejectionCode.PARTITION_FILTER_REQUIRED` when a required
  filter is absent in a matched optimization plan). Hive partitioning is
  rejected for Iceberg table kinds.
- **URI validation and redaction:** GCS URIs must use the `gs://` scheme without
  whitespace, NUL bytes, or unsafe quoting characters. Query strings and
  fragments (`?` / `#`) are rejected and redacted as `?[REDACTED]` /
  `#[REDACTED]`. Wildcards are disallowed in `HivePartitioningConfig.source_uri_prefix`.
- **Storage access delegation (no IAM provisioning):**
  - **BigLake Cloud Resource connection (`AccessDelegationMode.BIGLAKE_CONNECTION`):**
    Required for `BIGLAKE_EXTERNAL`, `BIGLAKE_ICEBERG_EXTERNAL`, and
    `BIGLAKE_MANAGED_ICEBERG`. Expects `roles/bigquery.connectionUser`
    (`BIGLAKE_REQUIRED_IAM_ROLES`) and enforces `connection.location == target.region`
    even when `PlannerPolicy.allow_cross_region=True`.
  - **Direct GCS permissions (`AccessDelegationMode.DIRECT_GCS_PERMISSIONS`):**
    Used for `STANDARD_EXTERNAL` and `TEMP_EXTERNAL`. Expects
    `roles/storage.objectViewer` (`DIRECT_GCS_REQUIRED_IAM_ROLES`). Any
    `connection_id` supplied on these kinds is ignored with a warning.
  - `ExternalTablePlan.provisions_iam` is always `False` (passing `True` raises
    `ValueError`).
- **Relation capability matrix (`#82`):** `DEFAULT_RELATION_CAPABILITIES` and
  `get_relation_capabilities()` govern write/job operations by `RelationKind`:

| `RelationKind` | `read_only` | DML | Export Job | Copy Job | Clustering | RLS/CLS | Delegates Storage | Requires `connection_id` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `MANAGED_TABLE` | `False` | `supported` | `supported` | `supported` | `supported` | `supported` | `False` | `False` |
| `TEMP_TABLE` | `False` | `supported` | `supported` | `supported` | `supported` | `unsupported` | `False` | `False` |
| `EXTERNAL_TABLE` | `True` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `False` | `False` |
| `TEMP_EXTERNAL_TABLE` | `True` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `False` | `False` |
| `BIGLAKE_EXTERNAL_TABLE` | `True` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `supported` | `True` | `True` |
| `BIGLAKE_ICEBERG_EXTERNAL` | `True` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `supported` | `True` | `True` |
| `BIGLAKE_MANAGED_ICEBERG` | `False` | `supported` | `supported` | `supported` | `supported` | `supported` | `True` | `True` |
| `BIGLAKE_TABLE` | `False` | `supported` | `supported` | `supported` | `supported` | `supported` | `True` | `True` |
| `FOREIGN_TABLE` | `True` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `unsupported` | `False` | `False` |
| `UNKNOWN` | `False` | `unknown` | `unknown` | `unknown` | `unknown` | `unknown` | `False` | `False` |

  `BIGLAKE_MANAGED_ICEBERG` is writable and emits
  `CREATE TABLE ... WITH CONNECTION ... OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG'...)`;
  it rejects `temporary=True`, more than one URI (`len(uris) > 1`),
  `READER_SAFE_REPLACE`, and `PARTITION_SWAP`. `BIGLAKE_TABLE` stays writable
  unless `read_only=True` is passed to `get_relation_capabilities()`, which
  flips `read_only=True` and marks DML, export jobs, copy jobs, and clustering
  `unsupported`.
- **Upfront read-only target & export-job rejection:**
  `validate_bigquery_external_target()` rejects read-only external/BigLake
  targets upfront with `ExternalTableRejectionCode.READ_ONLY_WRITE_TARGET`,
  even when `write_mode=None`. In `airsql.planner.routing`, the
  `ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING` strategy rejects BigQuery export
  jobs on read-only external/BigLake sources when `export_job` is `unsupported`.
- **Attempt-scoped temporary external table cleanup:**
  `build_attempt_temp_external_table_name()` builds deterministic or
  nonce-suffixed names (`_airsql_ext_<binding>_<hash8>_<nonce>`).
  `TempExternalTableRegistry`, `ActiveStagingRegistry.register_temp_external()`,
  `BigQueryBackend.temporary_external_table()`, and
  `BigQueryBackend.execute_with_temp_external_tables()` handle idempotent
  cleanup. In `execute_with_temp_external_tables()` and cross-engine
  execution, each temporary table is registered before executing
  `CREATE TEMP EXTERNAL TABLE` so partial creation failures still trigger
  `DROP TABLE IF EXISTS`.

## AlloyDB Foreign Tables & BigQuery Sync Evaluation (`#93`)

`airsql.planner.alloydb_fdw` plans read-only AlloyDB foreign table federation
(`bigquery_fdw` and `postgres_fdw`) and performs fail-closed safety evaluation
for the opt-in `alloydb_sync` transfer strategy without provisioning extensions
or IAM roles.

- **Supported FDW extensions & introspection:**
  - `AlloyDBFDWExtension.BIGQUERY_FDW`: Real-time Lakehouse Federation from
    AlloyDB over BigQuery managed tables and BigLake/Iceberg tables.
  - `AlloyDBFDWExtension.POSTGRES_FDW`: Foreign table reads from AlloyDB or
    PostgreSQL over remote PostgreSQL or AlloyDB tables.
  - Integrated into `plan_cross_engine_sql()`, `explain()`, and
    `rewrite_sql_with_fdw_tables()` (which fails closed with `ValueError` when
    `foreign_table_ref_sql` is missing).
  - `PostgresBackend` provides opt-in catalog introspection
    (`is_foreign_table()`, `get_foreign_table_metadata()`,
    `list_installed_fdw_extensions()`, `describe_foreign_table_capabilities()`).
    It reads `pg_foreign_table`, `pg_class`, `pg_namespace`, `pg_foreign_server`,
    and `pg_foreign_data_wrapper`, never queries `pg_user_mapping`, and redacts
    secret-like `ftoptions` keys (for example `password`, `token`, `secret`,
    `key`, `credential`, `dsn`, `private`).
- **Data type validation:**
  - `validate_bigquery_to_alloydb_type()` returns
    `(alloydb_type, reason, warning)`, emits an overflow warning for
    `BIGNUMERIC`/`BIGDECIMAL` (and precision/scale above standard
    `NUMERIC(38, 9)`), and rejects `GEOGRAPHY`, `STRUCT`/`RECORD`, `INTERVAL`,
    `RANGE`, and nested arrays. In `plan_alloydb_fdw_source()`, unsupported
    columns that are pruned by projection pruning are allowed, while selected
    or unpruned columns fail closed with
    `AlloyDBFDWRejectionCode.UNSUPPORTED_TYPE`.
  - `validate_postgres_fdw_type()` validates strict modifier bounds:
    `numeric`/`decimal` (`precision 1..1000`, `0 <= scale <= precision`),
    length types (`varchar`/`character varying`/`char`/`character`/`bpchar`/`bit`/`bit varying`/`varbit`,
    integer `>= 1`), time/timestamp/interval precision (`0..6`), `float(1..53)`,
    multi-dimensional arrays (rejected), and pseudo/internal types
    (`regclass`, `trigger`, `event_trigger`, `internal`, `void`, `any*`,
    `opaque`, `record`, `cstring`, `unknown`, `pg_lsn`, handler types).
- **Pushdown, cost, and provisioning boundaries:**
  `get_fdw_pushdown_boundary()` returns an `FDWPushdownBoundary`:

| Extension | Projection | Predicate | Limit | Aggregate | Join | Sort | Writes | Recommended Thresholds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `bigquery_fdw` | `True` | `True` | `True` | `False` | `False` | `False` | `False` | `5_000_000` rows, `2 GiB` |
| `postgres_fdw` | `True` | `True` | `True` | `True` | `True` | `True` | `False` | None |

  `PlannerPolicy.max_staged_rows` and `max_staged_bytes` are enforced as hard
  rejections (`AlloyDBFDWRejectionCode.COST_OR_ROW_LIMIT_EXCEEDED`), while
  recommended thresholds emit warnings. Both `provisions_extensions` and
  `provisions_iam` are always `False` (passing `True` raises `ValueError`).
- **AlloyDB platform boundaries:** `validate_alloydb_platform_mechanism()`
  rejects unsupported mechanisms whether supplied on
  `ForeignTableMetadata.extension` or on `FederationMapping` (even when
  colocated):
  - `file_fdw` (`PLATFORM_UNSUPPORTED_FILE_FDW`): AlloyDB does NOT provide
    `file_fdw`.
  - `native_gcs_external_table` / `gcs_external_table` / `gcs_fdw`
    (`PLATFORM_UNSUPPORTED_GCS_EXTERNAL`): AlloyDB has no native GCS external
    tables; GCS access is batch import/export only.
  - `google_columnar_engine` / `columnar_engine`
    (`MISCONCEPTION_COLUMNAR_ENGINE`): `google_columnar_engine` is an in-memory
    HTAP columnar cache for local AlloyDB tables, NOT an external table or
    federation mechanism.
- **`alloydb_sync` opt-in transfer strategy:** Disabled by default
  (`PlannerPolicy.allow_alloydb_sync=False`). `TRANSFER_ROUTE_PROFILES` keeps
  its 4 default entries; opt in to inspect the route profile via
  `ALLOYDB_SYNC_ROUTE_PROFILE` or
  `get_transfer_route_profiles(..., include_opt_in=True)`.
  `evaluate_alloydb_sync_strategy()` (and `airsql.planner.policies`) reject
  `alloydb_sync` **fail-closed** with
  `AlloyDBSyncRejectionCode.READER_SAFE_REPLACE_UNSUPPORTED` (policy
  `RejectionCode.UNSAFE_REPLACE_STRATEGY`) whenever reader-safe replacement
  (`#77`, `Replace(reader_safe=True)` / `LoadReaderSafeReplace()` /
  `WriteModeKind.READER_SAFE_REPLACE` / `require_reader_safe_replace=True`) is
  required, because `alloydb_sync` replace drops and recreates the target table
  upfront, exposing an empty or partial table to concurrent readers during
  import. Recommended alternative: `bq_to_pg_direct_arrow` or
  `bq_to_pg_gcs_staging` with `Replace(reader_safe=True)`.

## Optional Trino Catalogs & Bounded Local DuckDB Execution (`#64`)

`airsql.planner.trino_catalog` and `airsql.planner.local_duckdb` add optional
catalog-qualified Trino federation and hardened, local-only DuckDB execution
with zero eager provider imports.

- **Optional extras & zero-I/O Asset URIs:**
  - Install `airsql[trino]` (`apache-airflow-providers-trino>=6.4.0`) for
    `TrinoBackend` and `airsql[duckdb]` (`duckdb>=1.4.4`) for `DuckDBBackend`.
    Missing optional dependencies raise `MissingExtraError` with install
    guidance.
  - Importing `airsql`, `airsql.planner`, `airsql.backends.trino`, or
    `airsql.backends.duckdb` never eagerly imports `trino`,
    `airflow.providers.trino.hooks.trino`, or `duckdb`. When
    `apache-airflow-providers-trino` is installed, Airflow 3 provider discovery
    may load `airflow.providers.trino.get_provider_info`, while `hooks`,
    `trino`, and `duckdb` remain lazy.
  - `Table(db_type='trino' | 'duckdb')` preserves the zero-I/O canonical
    `airsql://database/<conn_id>/<fq_table>` Asset URI.
- **Trino catalog federation (`airsql.planner.trino_catalog`):**
  - Declare approved catalog bindings with `TrinoCatalogMapping` and validate
    them via `plan_trino_catalog_source()`, `build_trino_qualified_table()`,
    `rewrite_sql_with_trino_catalogs()`, and `validate_trino_write_target()`.
  - `cross_engine.py` maps both `EngineKind.TRINO` and `EngineKind.DUCKDB` to
    the `'postgres'` ANSI double-quoted dialect for analysis; omit
    `execution_dialect` when calling `plan_cross_engine_sql()`.
  - `SQLExecutionPlan.explain()` and `to_dict()` include per-source
    `trino_catalog_plan` placement details (and `local_duckdb_plan` for DuckDB
    sources).
  - `TrinoBackend` validates `DeleteInsert.where` (rejecting empty predicates,
    control characters, semicolons, unclosed quotes, and unbalanced parentheses)
    before `dry_run=True` returns in both `execute_sql_to_table()` and
    `write_dataframe()`.
- **Bounded local DuckDB execution (`airsql.planner.local_duckdb`):**
  - `DuckDBExecutionPolicy`, `LocalFileSource`, `SpillDirectoryGuard`,
    `plan_local_duckdb_source()`, and `execute_local_duckdb_query()` operate
    exclusively on explicitly approved local files and directories (`parquet`,
    `csv`, `json`).
  - Implicit local downloads from GCS or remote warehouses are rejected
    fail-closed (`RejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN` in
    `airsql.planner.policies`, and
    `LocalDuckDBRejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN` in
    `local_duckdb`).
  - Every `DuckDBBackend` session disables community/auto-installed/auto-loaded
    extensions, sets explicit `memory_limit`, `threads`, `temp_directory`, and
    `max_temp_directory_size`, and applies the `#87` 3-step lockdown sequence
    required by DuckDB `2.0.1`:
    1. `SET allowed_directories = ?`
    2. `SET enable_external_access = false`
    3. `SET lock_configuration = true`
  - **OS memory headroom (`#87`):** Reserve **`+160–270 MiB`** of OS memory
    headroom above `memory_limit_mb`. `detect_available_os_memory_mb()` reads
    Linux cgroup v2, `/proc/meminfo`, or `os.sysconf` and
    `validate_duckdb_os_headroom()` fails closed when available memory is below
    `memory_limit_mb + 160 MiB` (or unknown). When
    `available_os_memory_mb is None` during offline planning,
    `plan_local_duckdb_source()` emits a warning noting runtime enforcement.
  - **Streaming bounds & spill cleanup:** `DuckDBBackend` enforces `max_rows`
    and recursive, cycle-safe `max_bytes` checks during chunked cursor fetches
    and batched `read_arrow()` reads. `SpillDirectoryGuard` creates a
    per-attempt writable spill directory under `spill_parent_dir` (or temp) and
    cleans it up in `try...finally`, recording `peak_spill_bytes`,
    `residual_spill_files`, and `residual_spill_bytes`.
  - DataFusion file checks remain out of scope for `#64` (reserved for `#49` in
    `0.25`).
- **Target Write-Mode Support Matrix:**

| `WriteModeKind` | `postgres` | `alloydb` | `bigquery` | `trino` | `duckdb` |
| --- | --- | --- | --- | --- | --- |
| `append` | `supported` | `supported` | `supported` | `supported` | `unsupported` |
| `replace` | `supported` | `supported` | `supported` | `supported` | `unsupported` |
| `replace_truncate` | `supported` | `supported` | `supported` | `supported` | `unsupported` |
| `reader_safe_replace` | `supported` | `supported`\* | `unsupported` | `unsupported` | `unsupported` |
| `fail_if_exists` | `supported` | `supported` | `supported` | `supported` | `unsupported` |
| `merge` | `supported` | `supported` | `supported` | `unsupported` | `unsupported` |
| `delete_insert` | `supported` | `supported` | `supported` | `supported` | `unsupported` |
| `partition_swap` | `supported` | `supported` | `unsupported` | `unsupported` | `unsupported` |
| `execute_ddl` | `supported` | `supported` | `supported` | `supported` | `unsupported` |

  \*`alloydb_sync` rejects `reader_safe_replace` fail-closed (`#77`); use
  `bq_to_pg_direct_arrow` or `bq_to_pg_gcs_staging` instead. `duckdb` is
  read-only: all 9 `WriteModeKind` values fail closed in both
  `validate_duckdb_write_target()` / `airsql.planner` and `DuckDBBackend`.

See [Local Execution Engines: DuckDB vs DataFusion](../architecture/local-engines.md)
for the benchmark methodology, DuckDB `2.0.1` lockdown details, and spill
telemetry behind these defaults.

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

### Relation Capabilities & Opt-In Route Profile (`airsql.planner.capabilities`)

## ALLOYDB_SYNC_ROUTE_PROFILE

::: airsql.planner.ALLOYDB_SYNC_ROUTE_PROFILE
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

## RelationCapabilityProfile

::: airsql.planner.RelationCapabilityProfile
    options:
      show_root_heading: false
      show_source: false
      members: false

## get_relation_capabilities

::: airsql.planner.get_relation_capabilities
    options:
      show_root_heading: false
      show_source: false
      members: false

### BigQuery External Tables & BigLake (`airsql.planner.external_tables`)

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

## AccessDelegationMode

::: airsql.planner.AccessDelegationMode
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

## ExternalTableSpec

::: airsql.planner.ExternalTableSpec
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

## TempExternalTableRegistry

::: airsql.planner.TempExternalTableRegistry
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

### AlloyDB Foreign Tables & BigQuery Sync (`airsql.planner.alloydb_fdw`)

## ALLOYDB_SYNC_STRATEGY_DESCRIPTOR

::: airsql.planner.ALLOYDB_SYNC_STRATEGY_DESCRIPTOR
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

## AlloyDBSyncStrategyDescriptor

::: airsql.planner.AlloyDBSyncStrategyDescriptor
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

## build_foreign_table_ddl_hint

::: airsql.planner.build_foreign_table_ddl_hint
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

## get_fdw_pushdown_boundary

::: airsql.planner.get_fdw_pushdown_boundary
    options:
      show_root_heading: false
      show_source: false
      members: false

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

### Trino Catalog Federation (`airsql.planner.trino_catalog`)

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

## build_trino_qualified_table

::: airsql.planner.build_trino_qualified_table
    options:
      show_root_heading: false
      show_source: false
      members: false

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

### Bounded Local DuckDB (`airsql.planner.local_duckdb` & `airsql.backends.duckdb`)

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

## execute_local_duckdb_query

::: airsql.planner.execute_local_duckdb_query
    options:
      show_root_heading: false
      show_source: false
      members: false

## plan_local_duckdb_source

::: airsql.planner.plan_local_duckdb_source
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
