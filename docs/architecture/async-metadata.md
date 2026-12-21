---
icon: lucide/zap
description: "Bounded native asyncio execution for independent metadata I/O with per-connection caps, anti-starvation ordering, non-blocking sync hook offloading, and secret-redacted error semantics (#72)."
---

# Bounded Async Metadata I/O

`airsql.async_metadata` overlaps independent, short-lived metadata I/O—multi-source schema introspection, table existence checks, and schema catalog resolution—using bounded native `asyncio` concurrency (AirSQL issue `#72`).

## Scope Boundary & Non-Goals

- **Strictly for independent, short-lived metadata I/O.** Use this layer to overlap schema lookups, existence checks, and catalog resolution across tables and connections without serializing round trips.
- **Does not replace Airflow deferrable triggers.** Long-running remote warehouse jobs and sensors stay on deferrable triggers (`BigQueryInsertJobTrigger`, `PostgresSqlSensorTrigger`, and watcher triggers).
- **Zero new runtime dependencies.** Built exclusively on the Python standard library (`asyncio`, `concurrent.futures`, `contextlib`, `contextvars`, `functools`, `inspect`) plus AirSQL's existing `redact_secret_text()` helper.
- **Zero eager optional imports.** Importing `airsql.async_metadata` never imports `sqlglot`, `psycopg`, `google.cloud.bigquery`, `duckdb`, `trino`, or `datafusion`. Default backend resolution (`airsql.backends.resolve_backend`) runs lazily only when no custom `fetcher`/`checker` is supplied.

## Concurrency & Anti-Starvation Model

Every batch is governed by `BoundedAsyncConfig`:

- **Per-connection cap:** `max_concurrency_per_conn` (default `DEFAULT_MAX_CONCURRENCY_PER_CONN = 4`) creates one `asyncio.Semaphore` per distinct `conn_id` in the batch.
- **Optional global cap:** `max_total_concurrency` (default `None`) creates one shared `asyncio.Semaphore` across all connections when configured.
- **Hierarchical acquisition order:** Each task always acquires its `conn_sem` **before** `global_sem` via `contextlib.AsyncExitStack`. This fixed lock ordering is deadlock-free and prevents a single hot connection from queuing behind the global semaphore and causing head-of-line starvation across other connections.
- **Strict input ordering:** Regardless of completion order, `MetadataBatchResult.items` preserves the exact order and indices of the input `tasks` (or `tables`) sequence.

`MetadataBatchResult` also exposes observed concurrency telemetry (`peak_concurrency_by_conn`, `peak_total_concurrency`, `wall_ms`, `thread_pool_workers`, `timed_out`) so callers and benchmarks can verify caps were enforced.

## Non-Blocking Synchronous Hook Offloading

- **Async-native path:** `is_async_callable()` unwraps nested `functools.partial` layers and detects both coroutine functions and async callable objects (`__call__` coroutine functions). Native async callables run directly on the event loop with `offloaded=False`; async-only batches allocate zero worker threads (`thread_pool_workers=0`).
- **Bounded thread-pool offloading:** Synchronous callables and hooks—including the default `resolve_backend` path and synchronous drivers such as `PostgresHook`, `BigQueryHook`, `TrinoBackend`, and `DuckDBBackend`—run inside a per-batch `ThreadPoolExecutor` (`thread_name_prefix='airsql-meta'`).
- **Pool sizing:** Worker count is computed from per-connection demand (`sum(min(sync_count_for_conn, max_concurrency_per_conn))`), capped by `max_total_concurrency`, `max_thread_workers`, or `DEFAULT_MAX_THREAD_WORKERS = 32` (at least `1` when any sync task is present). When both `max_total_concurrency` and `max_thread_workers` are set, the smaller cap applies.
- **Context propagation:** Each offloaded call runs via `contextvars.copy_context().run`, preserving Airflow/logging/tracing context variables across worker threads.
- **Abandoned thread safety:** Python cannot forcibly terminate a running OS thread on timeout or cancellation. When futures remain unfinished after `per_item_timeout`, `overall_timeout`, or cancellation, AirSQL calls `executor.shutdown(wait=False, cancel_futures=True)` (and `wait=True` only when every future has already completed) so the event loop never blocks. Always pair AirSQL timeouts with backend/driver timeouts (such as PostgreSQL `statement_timeout` or BigQuery `job_timeout_ms`).

## Error, Timeout, Cancellation & Sync Compatibility Semantics

### Error Policies (`on_error`)

`on_error` accepts `MetadataErrorMode` or matching string literals:

| Policy | Behavior on item failure or timeout |
| --- | --- |
| `'collect'` (`MetadataErrorMode.COLLECT`, **default**) | Records each outcome (`SUCCEEDED`, `FAILED`, `TIMED_OUT`, `CANCELLED`) in `MetadataBatchResult.items` without aborting healthy siblings. Calling `result.values()` raises `MetadataBatchError` if any item did not succeed. |
| `'fail_fast'` (`MetadataErrorMode.FAIL_FAST`) | Cancels remaining sibling tasks on the first failure or timeout, drains them cleanly, and raises `MetadataBatchError` (or `MetadataTimeoutError` when triggered by a timeout). |

### Timeouts

- **`per_item_timeout`:** Applied *inside* the acquired semaphores around task execution only. Tasks waiting in the queue for a connection or global slot do **not** spuriously time out.
- **`overall_timeout`:** Bounds total batch wall-clock time via `asyncio.wait(..., timeout=cfg.overall_timeout)`. In `'collect'` mode, unfinished items are marked `TIMED_OUT` and `MetadataBatchResult.timed_out` is `True`. In `'fail_fast'` mode, AirSQL raises `MetadataTimeoutError` (a subclass of both `MetadataBatchError` and `TimeoutError`).

### Secret Redaction

Before exposing error text, `MetadataItemResult.error_message` and `MetadataBatchError` messages pass through `redact_secret_text()` from `airsql._assets`. `MetadataItemResult.to_dict()` and `MetadataBatchResult.to_dict()` omit raw exception objects.

### Cancellation & `BaseException` Safety

The coordinator waits with `asyncio.wait(..., return_when=asyncio.FIRST_EXCEPTION)`. External `asyncio.CancelledError` or any non-`Exception` `BaseException` wakes the coordinator immediately, cancels and drains every child task (`asyncio.gather(*unfinished, return_exceptions=True)`), leaving zero dangling tasks, and re-raises cleanly.

### Synchronous Wrapper Safety

All synchronous entry points—`run_bounded`, `lookup_table_schemas`, `check_tables_exist`, `BoundedAsyncMetadataRunner.{run,lookup_table_schemas,check_tables_exist}`, `NormalizedSchemaCatalog.from_tables`, and `resolve_schema_catalog`—work outside an event loop via `asyncio.run(...)`. Calling any of them inside an already running event loop raises `RunningEventLoopError` (a subclass of `AsyncMetadataError`) naming the corresponding `*_async` method to `await` instead.

## API Overview & Usage Examples

### Generic Bounded Tasks (`run_bounded_async` / `run_bounded`)

```python
import asyncio

from airsql.async_metadata import (
    BoundedAsyncConfig,
    MetadataTask,
    run_bounded,
    run_bounded_async,
)

config = BoundedAsyncConfig(
    max_concurrency_per_conn=4,
    max_total_concurrency=8,
    per_item_timeout=5.0,
    overall_timeout=15.0,
    on_error='collect',
)

tasks = [
    MetadataTask(conn_id='pg_warehouse', operation=lambda: 1, key='orders'),
    MetadataTask(conn_id='bq_analytics', operation=lambda: 2, key='events'),
]

# Synchronous (outside an event loop)
sync_result = run_bounded(tasks, config=config)
assert sync_result.all_succeeded
print(sync_result.values())  # (1, 2) in input order

# Asynchronous (inside an event loop)
async_result = asyncio.run(run_bounded_async(tasks, config=config))
```

### Table Schema Lookups & Existence Checks

```python
from airsql import Table
from airsql.async_metadata import (
    BoundedAsyncConfig,
    BoundedAsyncMetadataRunner,
    check_tables_exist,
    check_tables_exist_async,
    lookup_table_schemas,
    lookup_table_schemas_async,
)

tables = [
    Table(conn_id='pg_warehouse', table_name='public.orders'),
    Table(conn_id='bq_analytics', table_name='analytics.events'),
]

# Direct helpers (default backend resolution runs lazily in worker threads)
schemas = lookup_table_schemas(tables, max_concurrency_per_conn=4)
exists = check_tables_exist(tables, max_concurrency_per_conn=4)

# Reusable runner with bound configuration
runner = BoundedAsyncMetadataRunner(
    BoundedAsyncConfig(max_concurrency_per_conn=3, max_total_concurrency=6)
)
runner_schemas = runner.lookup_table_schemas(tables)
runner_exists = runner.check_tables_exist(tables)


async def inspect_async():
    s = await lookup_table_schemas_async(tables, max_concurrency_per_conn=4)
    e = await check_tables_exist_async(tables, max_concurrency_per_conn=4)
    rs = await runner.lookup_table_schemas_async(tables)
    re = await runner.check_tables_exist_async(tables)
    return s, e, rs, re
```

### Schema Catalog Resolution for SQL Analysis

`resolve_schema_catalog_async` / `resolve_schema_catalog` (exported from `airsql.analysis`) wrap `NormalizedSchemaCatalog.from_tables_async` / `from_tables` and return a `SchemaCatalogLookupResult` pairing the immutable `NormalizedSchemaCatalog` with the underlying `MetadataBatchResult`. Failed or empty table lookups are omitted from `catalog` while remaining visible in `batch` and `failed_tables`:

```python
from airsql import Table
from airsql.analysis import (
    NormalizedSchemaCatalog,
    analyze_sql,
    resolve_schema_catalog,
    resolve_schema_catalog_async,
)
from airsql.async_metadata import BoundedAsyncConfig

tables = [
    Table(conn_id='pg_warehouse', table_name='public.orders'),
    Table(conn_id='pg_warehouse', table_name='public.customers'),
]
config = BoundedAsyncConfig(max_concurrency_per_conn=4, max_total_concurrency=8)


# Async flow
async def analyze_with_catalog():
    res = await resolve_schema_catalog_async(
        tables,
        dialect='postgres',
        config=config,
    )
    # Equivalent classmethod entry point:
    # res = await NormalizedSchemaCatalog.from_tables_async(
    #     tables, dialect='postgres', config=config
    # )
    return analyze_sql(
        'SELECT o.id, c.email FROM public.orders o JOIN public.customers c ON o.customer_id = c.id',
        dialect='postgres',
        schema=res.catalog.to_schema_input(),
    )


# Sync wrapper (outside an event loop)
res = resolve_schema_catalog(tables, dialect='postgres', config=config)
analysis = analyze_sql(
    'SELECT o.id FROM public.orders o',
    dialect='postgres',
    schema=res.catalog.to_schema_input(),
)
```

### Exported Symbols (`airsql.async_metadata`)

| Category | Symbols |
| --- | --- |
| Constants | `DEFAULT_MAX_CONCURRENCY_PER_CONN` (`4`), `DEFAULT_MAX_THREAD_WORKERS` (`32`) |
| Functions | `run_bounded_async`, `run_bounded`, `lookup_table_schemas_async`, `lookup_table_schemas`, `check_tables_exist_async`, `check_tables_exist`, `is_async_callable` |
| Runner & models | `BoundedAsyncMetadataRunner`, `BoundedAsyncConfig`, `MetadataTask`, `MetadataItemResult`, `MetadataBatchResult` |
| Enums & aliases | `MetadataErrorMode`, `MetadataItemStatus`, `ErrorMode`, `TableSchemaValue`, `TableSchemaFetcher`, `TableExistsChecker`, `BackendResolver` |
| Exceptions | `AsyncMetadataError`, `RunningEventLoopError`, `MetadataBatchError`, `MetadataTimeoutError` |

## Measured Benchmark Results

All numbers below are recorded verbatim from:

```bash
uv run python benchmarks/async_metadata_benchmark.py
```

| Field | Value |
| --- | --- |
| Timestamp (UTC) | `2026-12-21T06:46:03.599188+00:00` |
| Python | `3.12.16` |
| Platform | `Linux-7.0.0-1017-oracle-aarch64-with-glibc2.43` |
| CPUs | `2` |
| Fixture | `3` connections (`pg_warehouse`, `pg_billing`, `bq_analytics`) x `6` tables = `18` tables |
| Repeats | `3` |
| Simulated I/O sum | `375` ms (`12 + ((idx * 7) % 19)` ms per table) |

| Scenario | Median (ms) | Speedup | Peak Total | Peak by Conn | Workers | Order | Heartbeat |
| --- | ---: | ---: | ---: | --- | ---: | :---: | --- |
| `async_sequential` | 382.324 | 1.00x | 1 | bq_analytics=1, pg_billing=1, pg_warehouse=1 | 0 | ok | - |
| `async_per_conn_bounded` | 53.410 | 7.16x | 9 | bq_analytics=3, pg_billing=3, pg_warehouse=3 | 0 | ok | - |
| `async_global_bounded` | 106.013 | 3.61x | 4 | bq_analytics=2, pg_billing=2, pg_warehouse=2 | 0 | ok | - |
| `sync_hook_sequential` | 382.457 | 1.00x | 1 | bq_analytics=1, pg_billing=1, pg_warehouse=1 | 1 | ok | - |
| `sync_hook_offloaded_bounded` | 79.707 | 4.80x | 6 | bq_analytics=3, pg_billing=3, pg_warehouse=3 | 6 | ok | 15 ticks, max lag 1.067 ms |

See [Core Concepts](../core-concepts.md#bounded-async-metadata-io) for how bounded async metadata execution fits alongside AirSQL's broader execution and security model.
