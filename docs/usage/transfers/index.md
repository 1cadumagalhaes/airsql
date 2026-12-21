---
icon: lucide/arrow-right-left
description: "Move data between PostgreSQL, BigQuery and Google Cloud Storage — four routes, one operator each."
---

# Transfer Operators Guide

AirSQL provides operators for transferring data between different systems, particularly BigQuery, PostgreSQL, and Google Cloud Storage.

## Overview

Transfer operators handle ETL workflows with built-in validation, automatic format conversion, and error handling.

## Available Operators

| Operator | Source | Destination | Description |
|----------|--------|-------------|-------------|
| [`BigQueryToPostgresOperator`](bigquery-to-postgres.md) | BigQuery | PostgreSQL | Transfer via GCS |
| [`PostgresToBigQueryOperator`](postgres-to-bigquery.md) | PostgreSQL | BigQuery | Transfer via GCS |
| [`PostgresToGCSOperator`](postgres-to-gcs.md) | PostgreSQL | GCS | Export to files |
| [`GCSToPostgresOperator`](gcs-to-postgres.md) | GCS | PostgreSQL | Import from files |
| [`MultiTransferOperator`](#multitransferoperator) | Mixed | Mixed | Batch heterogeneous transfers in one task |
| [`MultiTransferTaskGroup`](#watcher-execution-mode-multitransfertaskgroup) / [`build_multi_transfer`](#watcher-execution-mode-multitransfertaskgroup) | Mixed | Mixed | Opt-in watcher topology: one producer plus one watcher sensor per item |
| [`BigQueryCopyTableOperator`](bigquery-copy-load.md) | BigQuery | BigQuery | Direct BigQuery-to-BigQuery table copy |
| [`BigQueryLoadRecordsOperator`](bigquery-copy-load.md) | Records / GCS | BigQuery | Load Python records or GCS URIs into BigQuery |

## Quick Example

```python
from airsql.transfers import PostgresToBigQueryOperator

transfer = PostgresToBigQueryOperator(
    task_id='export_to_bq',
    sql='SELECT * FROM orders WHERE date = {{ ds }}',
    destination_project_dataset_table='my-project.staging.orders',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
)
```

## Capability-Based Routing from SQL Operators

`@sql.*` table-write decorators and `SQLToTableOperator` with distinct source and target connections route automatically through the capability planner instead of always falling back to bounded streaming. The selected route depends on declared capabilities, write mode, feature constraints, size estimates, and configured staging routes; see [Automatic Cross-Connection Strategy Routing](../query/index.md#automatic-cross-connection-strategy-routing) for the full precedence matrix and guarantees.

| Selected strategy | Concrete execution path |
| --- | --- |
| `bq_to_pg_direct_arrow` | Delegates to `BigQueryToPostgresOperator(transfer_mode='direct_arrow')` |
| `bq_to_pg_gcs_staging` | Delegates to `BigQueryToPostgresOperator(transfer_mode='gcs_staging')` using the selected staging bucket with attempt-scoped temp paths and `cleanup_temp_files=True` |
| `pg_to_bq_gcs_staging` | Delegates to `PostgresToBigQueryOperator` with the selected staging bucket, attempt-scoped temp paths, and `cleanup_temp_files=True` |
| `object_storage_staged` | Streams through the `ObjectStoragePath` Parquet staging path (`@sql.export`/`@sql.load` machinery) using the selected staging route |
| `bounded_generic` | Runs the bounded cross-connection streaming writer (`#41`) with incremental row estimates |

Delegated child operators preserve parity with explicit transfer operators: write modes map to the transfer operator's native arguments (for example `replace`/`truncate`/`reader_safe`/`merge`/`delete_insert` for BigQuery-to-PostgreSQL and `write_disposition` for PostgreSQL-to-BigQuery), schema contracts and batch sizes are forwarded where supported, child asset emission is disabled while the outer SQL operator emits its own outlet, and automatic temporary table tracking is preserved. Configure behavior with the shared keyword-only options `batch_size`, `staging_path`, `staging_routes`, `planner_policy`, `source_capabilities`, `target_capabilities`, `schema_contract`, `estimated_rows`, and `estimated_bytes`.

## Common Features

### Dry Run Mode

All transfer operators support dry run mode:

```python
transfer = PostgresToBigQueryOperator(
    task_id='test_transfer',
    sql='SELECT * FROM large_table',
    destination_project_dataset_table='project.staging.data',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    dry_run=True,
)
```

When `dry_run=True` (or when `BigQueryLoadRecordsOperator(records=[])` runs as an empty no-op), AirSQL suppresses AirSQL-managed auto-outlets before returning so **zero** AirSQL asset events are emitted and downstream asset-scheduled DAGs are **not** triggered—even when destinations use Jinja templates. Explicit user-supplied `outlets` are preserved untouched without fabricated AirSQL write metrics. By contrast, an executed zero-row write (`dry_run=False`, `rows_loaded=0`) is a real write and **does** emit an `AssetEvent` with `rows: 0`.

### Automatic Cleanup & Attempt-Scoped Staging

When `gcs_temp_path` is omitted, staging routes write to an attempt-scoped path (`temp/<route>/<dag_id>/<task_id>/<run_id>/map_<map_index>/try_<try_number>/data.<ext>`) and clean up temporary GCS files automatically when `cleanup_temp_files=True`:

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer',
    source_project_dataset_table='project.dataset.table',
    destination_table='staging.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    cleanup_temp_files=True,
)
```

### Error Handling

Built-in retry logic:

```python
from datetime import timedelta

transfer = PostgresToGCSOperator(
    task_id='export',
    sql='SELECT * FROM data',
    postgres_conn_id='postgres_default',
    bucket_name='export-bucket',
    object_name='data.csv',
    retries=3,
    retry_delay=timedelta(minutes=5),
)
```

### Supported Formats, Assets, and Helpers

- **Supported formats**: `parquet`, `csv`, and `jsonl` (Avro is not supported and is rejected).
- **Canonical Asset URI contract (`emit_asset=True`)**: By default (`emit_asset=True`), transfer operators emit Airflow `inlets`/`outlets` using the deterministic, context-independent URI format **`airsql://database/<conn_id>/<fq_table>`**—identical to `Table.as_asset()` across all SQL decorators and transfer operators, computed without calling `BaseHook.get_connection()`.
    - *Legacy URI migration*: Older versions could emit dialect-prefixed URIs (`airsql://postgres/...`, `airsql://bigquery/...`). Downstream DAGs scheduled on literal URI strings should migrate to `Table(...).as_asset()` or `airsql://database/<conn_id>/<fq_table>`; internal OpenLineage URI parsing (`_parse_asset_uri`) remains backwards-compatible with legacy dialect-prefixed URIs.
- **Write metrics on `outlet_events[asset].extra`**: Successful real writes attach measured `operation`, `rows` (`rows_extracted` for `PostgresToGCSOperator`, `rows_loaded` for load and write operators), `duration`, and `bytes` (when available from `bytes_processed` or `file_size_mb`). SQL text, secrets/credentials (redacted), and unmeasured defaults are never emitted.
- **Logical asset partition keys (`asset_partition_key`)**: All transfer operators (`GCSToPostgresOperator`, `PostgresToGCSOperator`, `BigQueryToPostgresOperator`, `PostgresToBigQueryOperator`, `BigQueryCopyTableOperator`, and `BigQueryLoadRecordsOperator`) accept opt-in `asset_partition_key` (`str`, Jinja template, `Sequence[str]`, 1-arg callable `(context) -> str | Sequence[str] | None`, or `None` default). Requires Apache Airflow `>= 3.4.0` (`apache-airflow-task-sdk >= 1.4.0`; raises `UnsupportedAirflowPartitioningError` on older versions). It is strictly separated from physical table partitioning (`partition_by`/`partition_column`) and is suppressed on `dry_run=True` and empty `BigQueryLoadRecordsOperator(records=[])` no-ops (without invoking callables). See [Logical Asset Partition Keys](../../core-concepts.md#logical-asset-partition-keys) and [Multi-Source Partition Alignment](../../core-concepts.md#multi-source-partition-alignment).
- **Optional lazy OpenLineage (`airsql[openlineage]`)**: When installed, OpenLineage emits `Dataset` and schema facets (`SchemaDatasetFacet`) across raw-cursor transfer operators without importing `openlineage` at DAG parse time, and unconditionally strips transient staging URIs (`_airsql_xstg_*`, `_airsql_xjoin_*`) from both inferred and explicit `inlets`/`outlets`.
- **Incremental predicates**: Use `lookback_where(column, lookback_days=..., start_date=..., end_date=..., dialect=...)` from `airsql.transfers` to build safe incremental `where` filters for PostgreSQL or BigQuery.
- **Batch & BigQuery-native operators**: Use [`MultiTransferOperator`](#multitransferoperator) to run a batch of heterogeneous transfers in one task with checkpointing, optional bounded concurrency, and `on_item_failure='fail_fast' | 'continue'`; use `BigQueryCopyTableOperator` for direct BigQuery table copies and `BigQueryLoadRecordsOperator` to load in-memory records or GCS URIs directly into BigQuery.

## MultiTransferOperator

`MultiTransferOperator` runs a batch of heterogeneous transfers (`bigquery_to_postgres`, `postgres_to_bigquery`, `gcs_to_postgres`, `postgres_to_gcs`) in a single Airflow task. Shared defaults are passed as keyword arguments and applied to every item whose direction accepts them; per-item values override the shared defaults.

### Batch Usage

```python
from airsql.transfers import MultiTransferOperator

batch = MultiTransferOperator(
    task_id='nightly_transfers',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-bucket',
    on_item_failure='continue',
    dry_run=False,
    max_workers=1,
    durable=True,
    non_idempotent_retry_policy='fail',
    transfers=[
        {
            'direction': 'bigquery_to_postgres',
            'item_id': 'orders_bq_to_pg',
            'source_project_dataset_table': 'project.analytics.orders_{{ ds_nodash }}',
            'destination_table': 'warehouse.orders',
            'emit_asset': False,
        },
        {
            'direction': 'postgres_to_bigquery',
            'item_id': 'customers_pg_to_bq',
            'sql': "SELECT * FROM warehouse.customers WHERE date = '{{ ds }}'",
            'destination_project_dataset_table': 'project.staging.customers_{{ ds_nodash }}',
            'postgres_conn_id': 'postgres_reporting',
        },
        {
            'direction': 'gcs_to_postgres',
            'item_id': 'rates_gcs_to_pg',
            'bucket_name': 'source-bucket',
            'object_name': 'rates/{{ ds_nodash }}.csv',
            'target_table_name': 'warehouse.rates',
            'replace': True,
        },
        {
            'direction': 'postgres_to_gcs',
            'item_id': 'audit_pg_to_gcs',
            'sql': "SELECT * FROM warehouse.audit WHERE date = '{{ ds }}'",
            'bucket_name': 'export-bucket',
            'object_name': 'audit/{{ ds_nodash }}.csv',
        },
    ],
)
```

- **Static list only**: `transfers` must be a non-empty static sequence of mappings. An `XComArg` is rejected at parse time.
- **Parse-time and runtime validation**: unknown shared or per-item keys raise at parse time. `direction` must be one of the four routes, and optional `item_id` must be a unique string of up to 64 characters matching `[A-Za-z0-9._-]+`. After template rendering, runtime validation rejects duplicate normalized PostgreSQL, BigQuery, or GCS destinations, duplicate normalized `gcs_temp_path` values, and cross-kind GCS write collisions in the same bucket before any item runs.
- **Automatic per-item staging**: staging routes (`bigquery_to_postgres`, `postgres_to_bigquery`) without an explicit `gcs_temp_path` receive an automatic per-item attempt-scoped `gcs_temp_path`, so items do not overwrite each other's temporary files.
- **Per-item templating**: Jinja template fields in each item (SQL, table names, object names, and so on) are rendered individually with the task context.
- **Assets and lineage**: `emit_asset=True` (default) aggregates and deduplicates child `inlets`/`outlets` and OpenLineage facets across the batch (stripping transient `_airsql_xstg_*` and `_airsql_xjoin_*` URIs unconditionally). In mixed batches (such as `on_item_failure='continue'` with `fail_on_item_failure=False`, or batches containing `dry_run=True` or skipped items), `MultiTransferOperator` publishes write metrics on `outlet_events[asset].extra` **only** for non-dry-run succeeded items and suppresses AirSQL auto-outlets for failed, skipped, or dry-run items. `asset_partition_key` is accepted both as a shared default and as a per-item override, and is emitted **only** for non-dry-run succeeded items (never failed, skipped, or dry-run items). Explicit user-supplied `inlets`/`outlets` on the task are preserved untouched.
- **Result schema**: the task returns (and exposes via XCom) a list in input order where each item contains `index`, `item_id`, `direction`, `task_id`, `destination`, `status`, `duration_seconds`, `dry_run`, `rows_loaded`, `summary`, `result`, and `error`, plus `reason` on `'skipped'`. With `on_item_failure='continue'`, failures are collected until the batch ends, results are pushed to the `multi_transfer_results` XCom key before an aggregated `RuntimeError` is raised; `'fail_fast'` aborts on the first failure and raises the child exception.

### Operational Caveats

- Retry, alerting, and SLA granularity become per task instance rather than per table: the batch is one Airflow task.
- Airflow emits `Asset` `outlet_events` only when the whole task succeeds, so a partially successful batch that fails (`fail_on_item_failure=True` or `on_item_failure='fail_fast'`) writes data without emitting any asset events (zero events emitted). When a mixed batch succeeds as a task (`fail_on_item_failure=False`), only succeeded non-dry-run items emit auto-outlets and write metrics.
- One long task runs under a single `execution_timeout`, worker heartbeat, and restart boundary.
- Best suited for many narrow tables; keep large or wide tables as individual tasks.
- Non-idempotent `append` / `WRITE_APPEND` semantics emit parse-time warnings and fail closed on ambiguous retry unless configured explicitly.

### Checkpointing and Recovery

- `durable=True` (default) persists bounded checkpoints in the Airflow `>= 3.3` `task_state_store`, keyed by task identity (excluding `try_number`, and isolating `map_index` for dynamic task mapping), item identity (auto-derived or explicit `item_id`), and the rendered plan fingerprint.
- Completed items are restored without replaying. No row payloads or secrets are persisted: error/reason/scalar results are bounded and credential patterns are redacted, and non-scalar results are omitted.
- Plan changes on retry raise `CheckpointPlanMismatchError` without mutating stored checkpoints. Avoid putting `{{ try_number }}` inside an explicit `gcs_temp_path` when checkpoints are enabled, because it changes the rendered plan fingerprint on every retry; omit `gcs_temp_path` to use automatic attempt-scoped staging, which is excluded from the fingerprint.
- Deferred child resumption (`execute_complete`) resumes deferred children on a fresh worker while preserving prior completed items (and prior failed items under `on_item_failure='continue'`); it requires an active `task_state_store` when resuming past item 0.
- `non_idempotent_retry_policy='fail' | 'replay' | 'skip'` controls retries for non-idempotent items. The default `'fail'` raises `AmbiguousNonIdempotentRetryError` when a non-idempotent `append` / `WRITE_APPEND` item stopped in `preparing`, `failed`, or unresumed `deferred`; `'replay'` re-runs with a duplicate warning, and `'skip'` marks the item skipped with a reason.
- Behavior degrades gracefully when `durable=False`, `task_state_store` is absent, or Airflow is `< 3.3`; items simply execute without durable resume.

#### Execution Plan Fingerprinting

- **Versioned SHA-256 fingerprint**: Recovery (`#56`) and `MultiTransferOperator` (`#58`) use versioned SHA-256 execution plan fingerprints (`PLAN_FINGERPRINT_VERSION = 1`, `PLAN_FINGERPRINT_SCHEMA = 'airsql.execution_plan_fingerprint.v1'`, `PLAN_FINGERPRINT_ALGORITHM = 'sha256'`) in `airsql.planner`, replacing ad-hoc tuple hashing.
- **Tracked components and semantic SQL normalization**: Every fingerprint hashes seven named `PlanComponent`s: `sql`, `bindings`, `schema`, `policy`, `engine`, `write_mode`, and `artifacts`. SQL normalization (`normalize_semantic_sql`) strips comments and superfluous whitespace outside string literals and quoted identifiers, treats `#` as a comment on BigQuery versus an operator on PostgreSQL, and falls back conservatively under `EngineKind.UNKNOWN` to prevent cross-dialect collisions.
- **Structured mismatch diagnostics and bounded checkpoints**: `CheckpointPlanMismatchError` exposes `.comparison` (`PlanComparison | None`) and `.changed_components` (`tuple[PlanComponent, ...]`). In shared recovery, `RecoveryPlanMismatchError` is raised when `reject_on_plan_mismatch=True`; otherwise stale checkpoints are ignored and `plan_mismatch` is attached to `ReconciledJob`. Plan checkpoints omit `component_digests` to stay bounded, while item checkpoints store bounded `short_component_digests` (`16`-character hex prefixes) and preserve the v0.22 checkpoint prefix for fail-closed mid-run upgrades.
- **Secret protection**: `redact_secrets` and `SensitiveParameterPolicy` keep raw credentials, tokens, PEM blocks, and URI passwords out of serialized payloads and diagnostics. `SensitiveParameterPolicy.HASH` (default) hashes sensitive values with a domain separator, `EXCLUDE` omits sensitive keys, and `REDACT` replaces sensitive values with `'[REDACTED]'`.
- **Three-way identity separation**: Fingerprinting separates `DefinitionIdentity` (static transformation definition), `ExecutionPlanFingerprint` (concrete rendered plan for retries and approvals), and `RunFreshnessIdentity` (`dag_id`, `run_id`, `task_id`, `map_index`, logical/interval dates, and source freshness, excluding `try_number`). **Identical SQL or plan fingerprints NEVER skip a new DAG run.**
- **HITL approval token primitives (`#73`)**: `create_approval_token` and `verify_approval_token` bind approvals to the plan digest, fingerprint version, component digests, and optional run/freshness identity, returning structured `ApprovalStatus` values (`VALID`, `STALE_PLAN`, `VERSION_MISMATCH`, `EXPIRED`, `RUN_MISMATCH`, `MAP_INDEX_MISMATCH`, `FRESHNESS_MISMATCH`, `INVALID_TOKEN`). Without `secret_key`, `token_id` is an unkeyed integrity checksum only; pass non-empty `secret_key` bytes to enforce HMAC-SHA256 authenticity.

### Bounded Concurrency

- Sequential execution is the default (`max_workers=1`) for compatibility. Opt in with `max_workers=N` (a positive `int`, for example `max_workers=4`).
- Each item uses isolated child operator instances, hooks, DB connections, and staging paths. Duplicate destinations and same-bucket GCS write collisions are rejected before item 0 starts.
- Airflow ownership stays strictly on the coordinator thread: template rendering, `task_state_store` checkpoints, XCom pushes, callbacks, and asset publication. Worker threads receive an immutable read-only context proxy (`MappingProxyType`) stripped of live `ti`/`task_state_store`/`outlet_events` handles, and child `_render_hints` are scrubbed of live handles.
- Results are returned in input order regardless of completion order. `fail_fast`, `continue`, cooperative `on_kill()` cancellation (sequential and concurrent), and `BaseException` drain in-flight work and checkpoint committed items so retries never replay committed items.
- Unsupported deferral is rejected: `deferrable=True` combined with `max_workers > 1` raises `ValueError` before starting; use `max_workers=1` for deferrable items.

### Pool and Connection Budgets

- One `MultiTransferOperator` task instance with `max_workers=W` holds 1 Airflow task slot by default (set `pool_slots=W` so the Airflow pool accounts for concurrent DB slots) while opening up to `W` simultaneous DB connections and `W` concurrent streaming buffers (`~W × single-transfer working set`).
- Sizing rule: `concurrent_tasks × max_workers <= database / PgBouncer connection budget`. For PostgreSQL, reserve headroom under `max_connections` and account for other DAG workloads.

### Measured 30-Transfer PostgreSQL 16 Benchmark

Workload and environment: 30 independent `gcs_to_postgres` tables × 2,000 rows each (60,000 rows total, CSV, `replace=True`), in-memory `FakeGCSStore`, PostgreSQL 16.16 (`postgres:16-alpine` container), Python 3.12.16, 2 vCPUs, 1 warmup + 3 timed runs per configuration in isolated subprocesses, connection count tracked via `PostgresHook.get_conn`.

| Configuration | Wall median (s) | Wall min–max (s) | Peak PG conns | Tracemalloc median (MiB) | Subprocess `ru_maxrss` (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `serial_baseline_gcs_op` (30 sequential `GCSToPostgresOperator`) | 2.0684 | 1.5667–2.7220 | 1 | 0.126 (0.125–0.129) | 209.69 |
| `MultiTransferOperator(max_workers=1)` | 2.4401 | 2.1858–2.6506 | 1 | 0.700 (0.695–0.725) | 211.39 |
| `threaded_baseline_max_workers_4` (`ThreadPoolExecutor(max_workers=4)`) | 2.4942 | 1.6630–2.5817 | 4 | 0.340 (0.337–0.348) | 217.61 |
| `MultiTransferOperator(max_workers=4)` | 2.3442 | 2.0181–2.3918 | 4 | 0.698 (0.697–0.745) | 212.50 |

On this local 2-vCPU container with in-memory GCS (zero remote network latency) and `n=3` runs, wall-time intervals overlap across configurations and local CPU/GIL contention limits speedup. We cannot attribute the small median difference between serial and `max_workers=1` solely to checkpointing, and `max_workers=4` is not faster than serial in this local in-memory workload. This benchmark does **not** promise a fixed speedup. What it proves is the strict connection cap (`1` vs `4`), concurrent overlap matching an equivalent raw-threaded baseline (`2.3442 s` vs `2.4942 s`), and bounded Python heap overhead (`~0.70 MiB` traced vs `~210–218 MiB` process RSS baseline). Actual throughput depends on remote GCS/BigQuery/database I/O latency and available connection budgets.

### Watcher Execution Mode (`MultiTransferTaskGroup`)

Single-task bounded concurrency (`MultiTransferOperator`, `execution_mode='single_task'`) remains the **cost-optimal default**: it emits per-table `Asset`s and OpenLineage datasets from one task instance and avoids extra task/pod startups. Opt in to watcher mode with `MultiTransferTaskGroup` (or `build_multi_transfer(..., execution_mode=MultiTransferExecutionMode.WATCHER)`) when you need per-table scheduling visibility, per-table downstream fan-out, per-table asset events, or single-item retries.

How watcher mode works:

- **One producer task** (`producer_task_id='producer'`) is a `MultiTransferOperator` forced to `emit_asset=False`, `publish_item_xcom=True`, and `fail_on_item_failure` resolved from `fail_producer_on_item_failure` (which defaults to `on_item_failure == 'fail_fast'`). It runs the transfers concurrently with `max_workers=N` and publishes each finished item under a bounded, credential-safe XCom key `airsql_mt_item_<item_id>`.
- **N lightweight watcher sensors** (`MultiTransferWatcherSensor`, task IDs `<watcher_task_id_prefix><item_id>`, default `watch_<item_id>`) track per-item completion. There are **no** `producer >> watcher` edges; each watcher waits on its item XCom key (and producer terminal state), emits its per-table `Asset` outlets and OpenLineage datasets, and enables per-table downstream fan-out via `group.watchers['orders_bq_to_pg'] >> ...` (or `group['orders_bq_to_pg']`).

```python
from airflow.sdk import dag, task
from airsql.transfers import MultiTransferTaskGroup

TRANSFERS = [
    {
        'direction': 'bigquery_to_postgres',
        'item_id': 'orders_bq_to_pg',
        'source_project_dataset_table': 'project.analytics.orders',
        'destination_table': 'warehouse.orders',
    },
    {
        'direction': 'gcs_to_postgres',
        'item_id': 'rates_gcs_to_pg',
        'bucket_name': 'source-bucket',
        'object_name': 'rates/{{ ds_nodash }}.csv',
        'target_table_name': 'warehouse.rates',
        'replace': True,
    },
]


@dag(schedule='@daily')
def nightly_transfers():
    group = MultiTransferTaskGroup(
        group_id='nightly_transfers',
        transfers=TRANSFERS,
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        gcs_bucket='temp-bucket',
        max_workers=4,
        on_item_failure='continue',
        fail_producer_on_item_failure=False,
        producer_executor='KubernetesExecutor',
        watcher_executor='CeleryExecutor',  # or 'LocalExecutor'
        producer_executor_config={
            'pod_template_file': '/opt/airflow/pods/transfers.yaml'
        },
        watcher_executor_config={'queue': 'transfers-watchers'},
        producer_kwargs={'retries': 0},
        watcher_kwargs={'retries': 2},
        start_from_trigger=True,
    )

    @task
    def after_orders(): ...

    @task
    def after_rates(): ...

    # Per-table downstream fan-out
    group.watchers['orders_bq_to_pg'] >> after_orders()
    group.watchers['rates_gcs_to_pg'] >> after_rates()


nightly_transfers()
```

Or select the topology with `build_multi_transfer`:

```python
from airsql.transfers import MultiTransferExecutionMode, build_multi_transfer

group = build_multi_transfer(
    task_id='nightly_transfers',
    transfers=TRANSFERS,
    execution_mode=MultiTransferExecutionMode.WATCHER,
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-bucket',
    max_workers=4,
    on_item_failure='continue',
    fail_producer_on_item_failure=False,
    producer_executor='KubernetesExecutor',
    watcher_executor='LocalExecutor',
    producer_executor_config={'pod_template_file': '/opt/airflow/pods/transfers.yaml'},
    watcher_executor_config={},
    producer_kwargs={'retries': 0},
    watcher_kwargs={'retries': 2},
)
```

- `build_multi_transfer` returns a `MultiTransferOperator` in `'single_task'` mode and a `MultiTransferTaskGroup` in `'watcher'` mode. In `'single_task'` mode it rejects watcher-only options (`watcher_executor`, `watcher_executor_config`, `producer_executor`, `producer_executor_config`, `start_from_trigger`, `fail_producer_on_item_failure`, `producer_kwargs`, `watcher_kwargs`, `poke_interval`, `timeout`, `producer_task_id`, `watcher_task_id_prefix`, `prefix_group_id`, `parent_group`, `tooltip`, `ui_color`) unless left at their defaults. An invalid `execution_mode` raises `ValueError`.
- `deferrable` behavior depends on the execution mode:
    - In `'single_task'` mode, `deferrable` is forwarded as a shared transfer default and validated against accepted direction parameters, so it is only accepted when a direction in `transfers` declares it (and raises `ValueError` when combined with `max_workers > 1`).
    - In `'watcher'` mode (`MultiTransferTaskGroup`), `deferrable` (default `True`) is an explicit watcher-sensor parameter controlling whether watchers defer to the triggerer, and is always accepted regardless of transfer directions.
- In watcher mode, `on_item_failure` defaults to `'continue'` (and `fail_producer_on_item_failure` defaults to `on_item_failure == 'fail_fast'`), whereas `'single_task'` mode defaults to `on_item_failure='fail_fast'`.

#### `start_from_trigger=True` (Airflow 2.10+/3.x)

By default (`start_from_trigger=None`), watcher sensors automatically enable `start_from_trigger=True` when `deferrable=True` on Airflow 2.10+/3.x (when `StartTriggerArgs` is available), starting directly inside the triggerer instead of launching a cold worker/pod just to call `defer()`. This survives a `DagSerialization` round-trip because the trigger payload is JSON primitives only. On Airflow versions older than 2.10 (or builds without `StartTriggerArgs`), leaving `start_from_trigger=None` (or setting `start_from_trigger=False` / `deferrable=False`) falls back cleanly to normal sensor deferral/polling; passing explicit `start_from_trigger=True` without `StartTriggerArgs` or with `deferrable=False` raises `ValueError`.

#### Per-Item Retry Fallback

- On retry (`try_number > 1`), the `MultiTransferWatcherTrigger` immediately emits `retry_fallback` (and `execute()` / `execute_complete()` also guard `try_number > 1`), so **only the failed transfer re-runs** — never the whole batch or sibling items.
- Fallback uses isolated attempt-scoped staging (`temp/multi_transfer_watcher/...`), forces `deferrable=False` on child configs (converting any unexpected `TaskDeferred` into `AirflowException`), propagates `on_kill()` to the active child, and returns a schema-compatible dict with `fallback_executed=True` (the returned `task_id` is `<watcher>_item_<n>`).
- **Retry coordination caveat:** set `producer_kwargs={'retries': 0}` when relying on per-watcher retries (`watcher_kwargs={'retries': 2}`), otherwise a producer retry and a watcher fallback can run the same item twice. A watcher retry goes straight to fallback without re-checking whether the producer already succeeded after a trigger error or timeout.

#### Producer Skip/Failure/Crash, Cancellation & Checkpoint Reuse

- When the producer reaches a terminal state, the trigger re-checks the per-item XCom **and** the fallback batch XComs (`multi_transfer_results`, `return_value`) to avoid XCom visibility races.
- It handles `producer_skipped` (skip), `producer_failed` (fail), `missing_result` (fail), `timeout` (`AirflowSensorTimeout`, or skip when `soft_fail=True`), and credential-redacted trigger errors.
- Checkpoint reuse: on producer retry, completed items restored from `task_state_store` are re-published to XCom with `from_checkpoint=True` without re-executing.
- Cooperative cancellation (`on_kill()`): the producer publishes `'cancelled'` payloads with an accurate `not_started` flag (and raises `AirflowException` even when `fail_on_item_failure=False`). Non-idempotent (`append` / `WRITE_APPEND`) fallback enforces `non_idempotent_retry_policy='fail' | 'replay' | 'skip'`, skipping ambiguity **only** when the prior status is `'cancelled'` and `not_started=True`.

#### Asset & OpenLineage Parity

`producer.inlets` and `producer.outlets` stay empty (`emit_asset=False`). The union of watcher `inlets`/`outlets` and OpenLineage facets matches single-task `MultiTransferOperator` output (respecting per-item `emit_asset=False` and stripping transient `_airsql_xstg_*` / `_airsql_xjoin_*` URIs). Each `MultiTransferWatcherSensor` publishes write metrics to `outlet_events[asset].extra` on real item success and suppresses its AirSQL auto-outlet when `dry_run=True` (while preserving explicit user-supplied `outlets`). `asset_partition_key` works both as a shared default and as a per-item override, and is emitted **only** for non-dry-run succeeded items (never failed, skipped, or dry-run items).

!!! warning "KubernetesExecutor caveat"
    Even with `start_from_trigger=True`, Airflow **still spawns a Kubernetes pod for every watcher's `execute_complete()`** once its trigger fires. Simultaneous consumer wake-ups across many tables can bottleneck pod scheduling and high concurrency. Keep the default single-task `MultiTransferOperator` on pure `KubernetesExecutor`, or use Airflow Multi-Executor (`producer_executor='KubernetesExecutor'`, `watcher_executor='CeleryExecutor'` or `'LocalExecutor'`).

#### Measured 30-Transfer PostgreSQL 16 Topology Benchmark

Environment: PostgreSQL 16.16 (`postgres:16-alpine`), Python 3.12.16, Airflow 3.4.1, 2 vCPUs, 30 independent `gcs_to_postgres` tables × 2,000 rows each (60,000 rows total, CSV, `replace=True`), in-memory `FakeGCSStore`, 1 warmup + 3 timed runs in isolated subprocesses.

| Configuration | Wall median (s) | Wall min–max (s) | Peak PG conns | Tracemalloc median (MiB) | Subprocess `ru_maxrss` (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `n_independent_serial` (30 sequential `GCSToPostgresOperator`) | 1.6887 | 1.4467–1.7999 | 1 | 0.106 (0.104–0.118) | 255.14 |
| `n_independent_mw4` (30 `GCSToPostgresOperator`, `ThreadPoolExecutor(max_workers=4)`) | 1.1535 | 1.0687–1.6212 | 4 | 0.315 (0.313–0.323) | 259.46 |
| `single_task_mw1` (`MultiTransferOperator(max_workers=1)`) | 1.8808 | 1.8284–1.8827 | 1 | 0.599 (0.597–0.605) | 255.80 |
| `single_task_mw4` (`MultiTransferOperator(max_workers=4)`) | 1.2997 | 1.1926–1.3765 | 4 | 0.637 (0.619–0.752) | 262.21 |
| `watcher_mw4` (`MultiTransferTaskGroup(max_workers=4)`) | 1.3041 | 1.2970–1.3928 | 4 | 0.814 (0.800–0.937) | 262.12 |

For `watcher_mw4`, the producer median is `1.2476 s`, and the in-process overhead of 30 watcher triggers plus `execute_complete` is median `4.13 ms` (`4.03–5.48 ms`). These are local **in-process** timings: they exclude Airflow scheduler, executor, and pod startup latency, and they do **not** promise a fixed speedup.

#### Executor Topology Comparison (`N=30` Transfers)

| Aspect | `single_task` (`MultiTransferOperator`) | `watcher` (`MultiTransferTaskGroup`, `start_from_trigger=True`) | `N` independent tasks |
| --- | --- | --- | --- |
| `LocalExecutor` startups | `1` task | `1` producer + `30` lightweight watcher wake-ups | `30` tasks |
| `CeleryExecutor` startups | `1` task | `1` producer + `30` lightweight Celery wake-ups | `30` tasks |
| `KubernetesExecutor` startups | `1` pod | `1 + 30 = 31` pods (producer pod + a pod for every watcher `execute_complete()`) | `30` heavy pods |
| Multi-Executor (`KubernetesExecutor` producer + `CeleryExecutor`/`LocalExecutor` watchers) | `1` K8s pod | `1` K8s pod + `30` lightweight Celery/Local wake-ups | `30` heavy pods |
| Per-table DAG graph visibility | No (one node hides all items) | Yes (one watcher node per item) | Yes |
| Per-table downstream fan-out | No | Yes | Yes |
| Single-item retry | No (retries the task; `#58` checkpoints skip completed items on Airflow >= 3.3) | Yes (only the failed item re-runs) | Yes |
| Best fit | Cost-optimal default; pure `KubernetesExecutor`; many narrow tables | Multi-Executor or `CeleryExecutor`/`LocalExecutor`; per-table visibility, fan-out, and retries | Small N, per-table heterogeneous config, or when batch helpers are unnecessary |

## Transfer Patterns

### Full Pipeline: PostgreSQL to BigQuery

```python
from airflow.sdk import dag
from airsql.transfers import PostgresToBigQueryOperator
from airsql.sensors import BigQuerySqlSensor


@dag(schedule='@daily')
def etl_pipeline():

    export = PostgresToBigQueryOperator(
        task_id='export_to_bq',
        sql='SELECT * FROM source WHERE date = {{ ds }}',
        destination_project_dataset_table='project.staging.data_{{ ds_nodash }}',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = BigQuerySqlSensor(
        task_id='validate_data',
        sql='SELECT COUNT(*) > 0 FROM project.staging.data_{{ ds_nodash }}',
        conn_id='bigquery_default',
    )

    export >> validate


etl_pipeline()
```

### Full Pipeline: BigQuery to PostgreSQL

```python
from airflow.sdk import dag
from airsql.transfers import BigQueryToPostgresOperator
from airsql.sensors import PostgresSqlSensor


@dag(schedule='@daily')
def bq_to_pg_pipeline():

    transfer = BigQueryToPostgresOperator(
        task_id='bq_to_pg',
        source_project_dataset_table='project.analytics.data_{{ ds_nodash }}',
        destination_table='warehouse.daily_data',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = PostgresSqlSensor(
        task_id='validate_transfer',
        sql='SELECT COUNT(*) > 0 FROM warehouse.daily_data WHERE date = {{ ds }}',
        conn_id='postgres_default',
    )

    transfer >> validate


bq_to_pg_pipeline()
```