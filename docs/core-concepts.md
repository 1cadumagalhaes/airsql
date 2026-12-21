---
icon: lucide/lightbulb
description: "Tables, connections, decorators and SQL files — the four pieces every AirSQL DAG is built from."
---

# Core Concepts

Understanding the fundamental concepts of AirSQL is essential for effective usage.

## Tables

The `Table` class is central to AirSQL's approach to database interactions. Unlike traditional approaches that use plain string table names, AirSQL's `Table` objects encapsulate both the table reference and connection information.

### Basic Table Usage

```python
from airsql import Table

# Simple table reference
users_table = Table(conn_id='postgres_conn', table_name='public.users')

# BigQuery table with advanced configuration
analytics_table = Table(
    conn_id='bigquery_conn',
    table_name='analytics.user_events',
    project='my-gcp-project',
    partition_by='event_date',
    cluster_by=['user_id', 'event_type'],
    location='US',
)
```

### Table Properties

Tables can represent various database objects:

- Regular tables
- Views
- Temporary tables (`temporary=True`): schema-scoped by default with `temporary_mode='schema'` (optionally `temp_schema`), or PostgreSQL connection-scoped with `temporary_mode='session'` — see [PostgreSQL Temporary Tables](#postgresql-temporary-tables)
- Partitioned tables (BigQuery `partition_by`/`partition_type` and PostgreSQL `postgres_partition_by`/`postgres_partition_type`)
- Sharded tables

Every `Table` also builds an Airflow `Asset` via `.as_asset()` / `.get_asset_uri()` using the canonical URI format `airsql://database/<conn_id>/<fq_table>` — see [Asset Lineage, Write Metrics, and Dry-Run Semantics](#asset-lineage-write-metrics-and-dry-run-semantics) — and can optionally carry a `schema_contract` enforced before materialization — see [Schema Contracts](#schema-contracts).

### Cross-Database References

Pass `Table` objects as template variables or `source_table` to reference tables cleanly in SQL and emit Airflow `inlets`/`outlets`:

```python
@sql.dataframe(source_conn='postgres_conn')
def summarize_users(postgres_users):
    return """
    SELECT
        u.id,
        u.name
    FROM {{ postgres_users }} u
    WHERE u.active = true
    """


# Usage in DAG
summary = summarize_users(
    postgres_users=Table(conn_id='postgres_conn', table_name='public.users'),
)
```

For moving query results across different connections, use `@sql.extract_and_load`, `@sql.extract_and_merge`, or the GCS-staged [transfer operators](usage/transfers/index.md).

## Asset Lineage, Write Metrics, and Dry-Run Semantics

### Canonical Asset URI Contract

`Table.get_asset_uri()`, `Table.as_asset()`, `build_asset_uri()`, and all AirSQL transfer operators emit the canonical, deterministic, context-independent URI format:

```text
airsql://database/<conn_id>/<fq_table>
```

- **No parse-time connection lookups:** URIs are computed identically at DAG parse time, in unit tests, and at task runtime without calling `BaseHook.get_connection()` or guessing dialect from `conn_id` substrings.
- **BigQuery `project` normalization:** When `project` is set on a non-PostgreSQL table, `build_asset_uri()` normalizes 2-part (`dataset.table`) and 3-part (`old_project.dataset.table`) names to `<project>.<dataset>.<table>`. For PostgreSQL (`dialect='postgres'`), `project` is ignored.
- **Connection isolation:** Two tables with the same `table_name` on different `conn_id`s always produce distinct URIs (`airsql://database/conn_a/public.orders` vs `airsql://database/conn_b/public.orders`).

!!! note "Legacy URI migration"
    Earlier versions could produce dialect-prefixed URIs such as `airsql://postgres/...` or `airsql://bigquery/...`. Downstream asset-scheduled DAGs referencing literal URI strings should migrate to `Table(...).as_asset()` or `airsql://database/<conn_id>/<fq_table>`. Internal OpenLineage URI parsing (`_parse_asset_uri`) remains backwards-compatible with legacy dialect-prefixed URIs.

### Write Metrics on `outlet_events`

On real, successful writes, AirSQL attaches measured metadata to the matching `outlet_events[asset].extra` mapping:

| Key | Description |
|-----|-------------|
| `operation` | Operation name (e.g., `load`, `export`, `bigquery_copy`, `bigquery_load`, `postgres_to_bigquery`, `bigquery_to_postgres`). |
| `rows` | Measured row count (`rows_extracted` on export operators; `rows_loaded` on writes and loads). |
| `duration` | Measured execution duration in seconds, rounded to 4 decimal places. |
| `bytes` | Measured byte count when available from `bytes_processed` or `file_size_mb` (converted with `1024 * 1024`). |

SQL text and credentials/secrets are never emitted (operation strings containing SQL statement prefixes or semicolons are dropped, and common secret patterns are redacted). Unmeasured or fabricated defaults are omitted — for example, DDL statements and unmeasured copy operations do not emit `rows`.

### Dry-Run, No-Op, Zero-Row, Failure, Skip, and Explicit Outlets

- **Dry runs and empty no-ops:** `dry_run=True` (and `BigQueryLoadRecordsOperator(records=[])`) suppresses AirSQL-managed auto-outlets before returning, so Airflow emits **zero** AirSQL asset events and does **not** trigger downstream asset-scheduled consumer DAGs (including with Jinja-templated destinations).
- **Failures and skips:** Failed tasks and skipped tasks (`AirflowSkipException`) emit zero asset events. Airflow only emits `outlet_events` on task success (if a task writes partially before failing, no outlet event is emitted).
- **Zero-row real writes:** Real executed writes that affect 0 rows (`dry_run=False`, `rows_loaded=0`) **do** emit an `AssetEvent` with `rows: 0`.
- **Explicit user outlets:** User-supplied `outlets=[...]` are always preserved — AirSQL never removes them on `dry_run=True` and never attaches fabricated metrics to them during dry runs.

### Optional Lazy OpenLineage (`airsql[openlineage]`)

OpenLineage integration is strictly optional and lazily imported (`openlineage` is never imported at DAG parse time). When `airsql[openlineage]` is installed, SQL, DataFrame, and transfer operators emit OpenLineage `Dataset` objects with `SchemaDatasetFacet` when column schemas are available, while unconditionally filtering transient `_airsql_xstg_*` and `_airsql_xjoin_*` staging URIs.

### Logical Asset Partition Keys

All 13 `@sql.*` write decorators (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.load_dataframe`, `@sql.merge_dataframe`, `@sql.extract_and_load`, `@sql.extract_and_merge`, `@sql.export`, and `@sql.load`), SQL/DataFrame/export/load operators, and transfer operators accept an opt-in `asset_partition_key` parameter:

- `None` (default): unpartitioned asset event behavior (unchanged, compatible with Apache Airflow `>= 3.3.1`).
- `str`: a literal partition key (e.g., `'2026-01-15'`) or Jinja template (e.g., `'{{ ds }}'`). Concrete keys must be non-empty, contain no control characters, and stay within 250 characters (`MAX_PARTITION_KEY_LENGTH`).
- `Sequence[str]`: one or more keys (or Jinja templates) for selective multi-partition backfills (e.g., `['2026-01-15', '2026-01-16']`).
- `Callable[[Mapping[str, Any]], str | Sequence[str] | None]`: a 1-argument callable invoked with the task context (for example, `extract_partition_key` from `airsql.partitions`). Returning `None` emits no partition key.

!!! warning "Apache Airflow version requirement"
    Logical asset partition keys and multi-source partition alignment require **Apache Airflow >= 3.4.0** (`apache-airflow-task-sdk >= 1.4.0`, verified on Airflow 3.4.1 via `OutletEventAccessor.add_partitions`). When requested on an older Airflow version lacking native partition support, AirSQL fails clearly with `UnsupportedAirflowPartitioningError` (importable from `airsql._assets` or `airsql.partitions`). Default unpartitioned behavior (`asset_partition_key=None`) remains compatible with Airflow `>= 3.3.1`.

#### Separation from Physical Table Partitioning

`asset_partition_key` is strictly a **logical Airflow event partition key**. AirSQL **never** infers physical table partition overwrites (`partition_by`, `partition_type`, `partition_column`, `postgres_partition_by`, `$YYYYMMDD` table decorators, or write-mode rewrites) from it. Asset URIs remain canonical: `airsql://database/<conn_id>/<fq_table>`.

#### Dry-Run, Failure, Skip, Retry, and Routing Semantics

- **Dry runs and empty no-ops:** `dry_run=True` (and `BigQueryLoadRecordsOperator(records=[])`) suppresses auto-outlets, emits zero partition events, and **never invokes** an `asset_partition_key` callable.
- **Failures and skips:** Failed tasks and skipped tasks (`AirflowSkipException`) emit zero partition events.
- **Retries:** Partition events are emitted only on the succeeding attempt (and on deferrable BigQuery tasks, only in `execute_complete()`).
- **Selective backfills:** Passing a single key or a `Sequence[str]` emits only the requested partition key(s), deduplicated in order.
- **Airflow 3.4 routing nuance:** Partitioned events (`partition_key != None`) queue `PartitionedAssetTimetable` consumers via Airflow's Asset Partitioned Dag Run (APDR) mechanism, whereas unpartitioned events (`partition_key=None`) queue standard asset-triggered consumers via `AssetDagRunQueue`.

### Multi-Source Partition Alignment

`airsql.partitions` wraps Airflow 3.4+ native partitioning timetables and mappers so downstream DAGs only trigger once every required upstream source has reported a matching partition window:

| Helper | Purpose |
|--------|---------|
| `align_daily_assets(sources, *, input_format='...', output_format='...', timezone='UTC', identity=False)` | Align one or more sources onto daily partition keys. When passing a per-source `input_format` mapping, key entries by `table.as_asset()` because `Table` is unhashable. |
| `align_hourly_to_daily_rollup(*, hourly_sources, daily_sources=(), hourly_input_format='...', daily_input_format='...', output_format='...', timezone='UTC', wait_policy=None, min_hours=None, max_missing_hours=None)` | Roll up hourly source partitions into daily windows and optionally align them with matching daily sources. |
| `align_partitioned_assets(sources, *, mappers=None, default_mapper=None, batch_asset_events=True)` | Lower-level builder returning a validated `PartitionedAssetTimetable` over `AssetAll` (key any `mappers` dict by `table.as_asset()` because `Table` is unhashable). |
| `daily_partition_mapper(...)` | Wraps `StartOfDayMapper` with validated format strings and timezone (`DAILY_PARTITION_KEY_FORMAT = '%Y-%m-%d'`). |
| `hourly_to_daily_rollup_mapper(...)` | Wraps `RollupMapper` + `DayWindow` over `StartOfDayMapper` (`HOURLY_PARTITION_KEY_FORMAT = '%Y-%m-%dT%H:%M:%S'`, `COMPACT_HOURLY_PARTITION_KEY_FORMAT = '%Y-%m-%dT%H'`). |
| `identity_partition_mapper(...)` | Wraps `IdentityMapper` for pass-through keys. |
| `daily_partition_schedule(...)` / `hourly_partition_schedule(...)` | Wrap `CronPartitionTimetable` to schedule partitioned producers on daily (`'0 0 * * *'`) or hourly (`'0 * * * *'`) cadences. |
| `extract_partition_key(context, *, required=False)` | Extract and validate `partition_key` from the Airflow task context or `dag_run`. |
| `supports_asset_partition_keys()` / `require_asset_partition_keys()` | Probe or assert support for `OutletEventAccessor.add_partitions`. |
| `supports_partition_alignment()` / `require_partition_alignment()` | Probe or assert support for the Airflow 3.4+ partition alignment SDK symbols. |

```python
from datetime import UTC, datetime

from airflow.sdk import DAG

from airsql import Table
from airsql.decorators import sql
from airsql.partitions import (
    align_daily_assets,
    align_hourly_to_daily_rollup,
    extract_partition_key,
)

DAILY_ORDERS = Table(
    conn_id='pg_analytics', table_name='analytics.daily_orders', db_type='postgres'
)
DAILY_PAYMENTS = Table(
    conn_id='pg_analytics', table_name='analytics.daily_payments', db_type='postgres'
)
DAILY_RECONCILIATION = Table(
    conn_id='pg_analytics',
    table_name='analytics.daily_reconciliation',
    db_type='postgres',
)
HOURLY_EVENTS = Table(
    conn_id='bq_analytics',
    table_name='analytics.hourly_events',
    project='example-analytics',
    location='US',
    db_type='bigquery',
)
DAILY_EVENTS_ROLLUP = Table(
    conn_id='bq_analytics',
    table_name='analytics.daily_events_rollup',
    project='example-analytics',
    location='US',
    db_type='bigquery',
)

# 1. Matching daily sources (never mixes day D with day D+1)
with DAG(
    dag_id='daily_reconciliation',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=align_daily_assets([DAILY_ORDERS, DAILY_PAYMENTS]),
    catchup=False,
) as daily_dag:

    @sql.replace(
        DAILY_RECONCILIATION,
        source_table=[DAILY_ORDERS, DAILY_PAYMENTS],
        asset_partition_key=extract_partition_key,
    )
    def reconcile() -> str:
        return """
        SELECT o.order_date, COUNT(*) AS order_count
        FROM analytics.daily_orders AS o
        LEFT JOIN analytics.daily_payments AS p
            ON o.order_id = p.order_id
           AND p.payment_date = CAST('{{ partition_key }}' AS DATE)
        WHERE o.order_date = CAST('{{ partition_key }}' AS DATE)
        GROUP BY o.order_date
        """

    reconcile()

# 2. Hourly-to-daily rollup paired with a daily source
with DAG(
    dag_id='daily_events_rollup',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=align_hourly_to_daily_rollup(
        hourly_sources=[HOURLY_EVENTS],
        daily_sources=[DAILY_ORDERS],
        # Optional tolerance: max_missing_hours=1 or min_hours=22 (defaults to WaitForAll)
    ),
    catchup=False,
) as rollup_dag:

    @sql.replace(
        DAILY_EVENTS_ROLLUP,
        source_table=[HOURLY_EVENTS, DAILY_ORDERS],
        asset_partition_key=extract_partition_key,
    )
    def rollup() -> str:
        return """
        SELECT DATE('{{ partition_key }}') AS event_date, COUNT(*) AS event_count
        FROM `example-analytics.analytics.hourly_events`
        WHERE DATE(event_hour) = DATE('{{ partition_key }}')
        GROUP BY event_date
        """

    rollup()
```

See `examples/partition_alignment_dag.py` for a complete offline-importable reference containing both producers and aligned consumers.

#### Late, Missing, and Duplicate Events

| Event condition | Runtime behavior |
|-----------------|------------------|
| **Late events** (out-of-order arrival) | An event for an earlier partition key joins or creates that specific key's pending `AssetPartitionDagRun` (APDR) independently of newer partitions, without blocking or corrupting newer days. If that partition already fired (for example, under `MinimumCount`), a late event starts a new pending APDR rather than mutating the already-created `DagRun`. |
| **Missing events** | Under `AssetAll` (`&`) and the default `WaitForAll()` policy, any missing source or missing hourly partition keeps the APDR pending (`created_dag_run_id IS NULL`), so incomplete or mismatched windows **never** trigger or publish a downstream result. To tolerate bounded dropouts in hourly-to-daily rollups, configure `MinimumCount` via `max_missing_hours` (e.g., `max_missing_hours=1` tolerates up to 1 missing hour) or `min_hours` (e.g., `min_hours=22`). |
| **Duplicate events** | While an APDR is pending, Airflow deduplicates logged source keys per asset using a set of distinct keys — so emitting the same hour twice never satisfies a 24-hour rollup when another hour is missing. Re-emitting a partition key *after* an APDR has already been consumed creates a fresh pending APDR, enabling intentional single-partition backfills and refreshes. |

## PostgreSQL Temporary Tables

`Table(temporary=True, ...)` marks a PostgreSQL working table. Two modes control where the table lives, how it is named, and what cleans it up:

- `temporary_mode='schema'` (default) creates a regular table in a dedicated schema, optionally named by `temp_schema`.
- `temporary_mode='session'` creates a PostgreSQL `TEMP` table in the connection-local `pg_temp_*` schema.

Both modes work with AirSQL write modes (`Append`, `Replace`, `Merge`, `DeleteInsert`, `FailIfExists`), `backend.truncate_table`, and schema contracts.

### Schema-scoped temporary tables (`temporary_mode='schema'`)

When `temporary_mode='schema'` and `temp_schema` is set, the table is created as a regular PostgreSQL table named `<temp_schema>.<table>`: the last dot-separated segment of `table_name` is used as the table name, and the earlier schema prefix is ignored. Without `temp_schema`, `temporary=True` keeps the `table_name` as written (for example `public.staging`).

- `str(table)` renders `<temp_schema>.<table>` (for example `tmp_etl.stage_orders`); `split_postgres_name()` and `effective_postgres_name()` return `(temp_schema, table)`.
- AirSQL creates the schema automatically with `CREATE SCHEMA IF NOT EXISTS <temp_schema>` before creating the table.
- The table is a real table in a real schema, so it is visible to other connections and sessions with appropriate privileges while it exists.
- Cleanup is operator-managed: AirSQL operators drop a schema-scoped temporary table at the end of the task that created it, only when the table did not already exist beforehand. Preexisting tables are preserved, and the schema itself is never dropped by the operator. Use `backend.drop_table(table)` to drop it manually and `DROP SCHEMA ... CASCADE` if you want to remove the schema.
- `temp_schema` is validated when the `Table` is built: empty strings, whitespace-only values, values with leading or trailing whitespace, and values containing a dot (such as `'a.b'`) raise a Pydantic `ValidationError`.

```python
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

stage = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='schema',
    temp_schema='tmp_etl',
)
assert str(stage) == 'tmp_etl.stage_orders'

backend = PostgresBackend('postgres_conn')
backend.execute_sql_to_table(
    'SELECT id, amount FROM raw.orders WHERE processed = false',
    stage,
    modes.Replace(truncate=True),
)
backend.truncate_table(stage)
backend.execute_sql_to_table(
    'SELECT id, amount FROM raw.orders WHERE amount > 0',
    stage,
    modes.Append(),
)
rows = backend.read_records(f'SELECT id, amount FROM {stage} ORDER BY id')
backend.drop_table(stage)
```

Because the table is visible across connections, a schema-scoped temporary table can be shared by multiple tasks in a DAG. AirSQL decorators and operators drop temporary tables they create at the end of the producing task, so for a multi-task staging lifecycle manage it with the backend directly and drop it explicitly in a final task:

```python
from airflow.decorators import task
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

stage = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='schema',
    temp_schema='tmp_etl',
)
final = Table(conn_id='postgres_conn', table_name='reports.orders_today')


@task
def build_stage():
    PostgresBackend('postgres_conn').execute_sql_to_table(
        'SELECT id, amount FROM raw.orders WHERE processed = false',
        stage,
        modes.Replace(truncate=True),
    )


@task
def publish_stage():
    PostgresBackend('postgres_conn').execute_sql_to_table(
        f'SELECT id, amount FROM {stage} WHERE amount > 0',
        final,
        modes.Replace(truncate=True),
    )


@task
def drop_stage():
    PostgresBackend('postgres_conn').drop_table(stage)


build_stage() >> publish_stage() >> drop_stage()
```

### Session-scoped temporary tables (`temporary_mode='session'`)

With `temporary_mode='session'`, AirSQL emits PostgreSQL `CREATE TEMP TABLE` statements. PostgreSQL creates the table inside the connection's `pg_temp_*` schema, and drops it automatically when that connection/session ends.

- `str(table)` renders the unqualified table name (`<table>`), for example `stage_orders`. `effective_postgres_name()` returns `(None, 'stage_orders')`. `temp_schema` is not used for naming in session mode.
- Session temporary tables are visible only to the connection that created them. Use `with backend.session():` to pin one psycopg connection and transaction across multiple backend calls. The context manager commits on normal exit and rolls back on exceptions; nested `backend.session()` blocks reuse the active session.
- `backend.in_session` is `True` while a `backend.session()` block holds the pinned connection, and `False` otherwise.
- Writing to a session-scoped temporary table outside `backend.session()` logs a warning. Without a pinned session, each operation may acquire a different pooled connection, so the `TEMP` table created by one call may not be visible to the next.
- Cleanup is automatic in PostgreSQL at the end of the connection/session. AirSQL operators do not issue a `DROP TABLE` for session-scoped temporary tables.
- A `PostgresBackend` instance that holds an active session stores the connection on the instance and must not be shared across concurrent threads. Keep session-scoped workflows single-threaded.
- Session-scoped operations resolve the table only through PostgreSQL's current temporary schema (`pg_my_temp_schema()`). `backend.drop_table(tbl)` is a no-op when no session temp table exists, `backend.truncate_table(tbl)` raises `ValueError` when it does not exist, and `Replace`/`DeleteInsert`/`Merge` target only the session temp table. A permanent table with the same name in `public` (or another schema) is never modified.

```python
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

sess = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='session',
)
assert str(sess) == 'stage_orders'

backend = PostgresBackend('postgres_conn')
assert backend.in_session is False

with backend.session():
    assert backend.in_session is True
    backend.execute_sql_to_table(
        'SELECT id, amount FROM raw.orders',
        sess,
        modes.Append(),
    )
    backend.truncate_table(sess)
    backend.execute_sql_to_table(
        'SELECT id, amount FROM raw.orders WHERE amount > 0',
        sess,
        modes.Replace(truncate=True),
    )
    rows = backend.read_records(f'SELECT id, amount FROM {sess} ORDER BY id')

assert backend.in_session is False
# PostgreSQL dropped the TEMP table when the pinned connection closed.
# A permanent public.stage_orders table, if present, was never touched.
```

```python
# Outside backend.session(): logs a warning because the TEMP table cannot stay
# visible across separate pooled connections.
backend.execute_sql_to_table('SELECT 1 AS id', sess, modes.Append())
```

### Mode trade-offs

| Aspect | `temporary_mode='schema'` | `temporary_mode='session'` |
|--------|---------------------------|----------------------------|
| Mode | Schema-scoped temporary table (default) | Session-scoped PostgreSQL `TEMP` table |
| SQL created | `CREATE TABLE "<temp_schema>"."<table>" ...` (or the given schema when `temp_schema` is unset) | `CREATE TEMP TABLE "<table>" ...` inside `pg_temp_*` |
| `str(table)` | `<temp_schema>.<table>` when `temp_schema` is set; otherwise `table_name` as written | Unqualified `<table>` |
| Schema creation | AirSQL runs `CREATE SCHEMA IF NOT EXISTS <temp_schema>` before creating the table | None; PostgreSQL manages the per-session `pg_temp_*` schema |
| Connection affinity | None; any connection can read/write the table while it exists | Pinned to one connection via `backend.session()` / `backend.in_session` |
| Cross-connection visibility | Yes, while the table exists | No; visible only to the creating connection |
| Cleanup mechanism | Operator-managed drop after the task when AirSQL created the table (plus explicit `backend.drop_table`); schema is not dropped | Automatic PostgreSQL cleanup at session/connection end; AirSQL skips operator DROP |
| Multi-task workflows | Visible across tasks/connections; share via `temp_schema` and manage lifecycle explicitly | Not shareable across tasks/processes; use within one task's `backend.session()` |

### Migrating from legacy `temporary=True`

1. **Legacy `temporary=True` (no `temp_schema`)** — Uses schema mode and the `table_name` as written (for example `public.staging`). It is visible across connections while it exists, and operators drop it at the end of the task that created it (preexisting namesakes are preserved). No change is required if this behavior is what you want.
2. **Add an explicit `temp_schema`** — Set `temporary=True, temp_schema='tmp_etl'` (still `temporary_mode='schema'`). The table now lives at `tmp_etl.<table>` and the schema is auto-created. Update raw SQL/templates that hardcoded the old qualified name to render `str(table)` instead. Cleanup remains operator-managed drop after the task; drop the schema manually if you retire all tables in it.
3. **Switch to session scope** — Set `temporary=True, temporary_mode='session'` (drop or leave `temp_schema` unused). `str(table)` becomes unqualified `<table>`. Wrap every operation on that table in `with backend.session():` so the `TEMP` table stays visible, and do not rely on cross-connection or cross-task access. PostgreSQL drops the table when the session ends; remove manual cleanup code that assumed a schema-resident table.

## Schema Contracts

A schema contract compares the source schema of a write against the existing target table before writing. It can reject destructive drift with `SchemaContractError`, apply lossless casts, ignore or add new columns, and report differences during a dry run. Contracts are opt-in: when no contract is configured (`schema_contract=None` on both `Table` and the call/options), existing behavior is unchanged — no schema inspection, DDL, or cast rewriting is added.

### Configuring a contract

- Attach a contract to the target table: `Table(..., schema_contract=SchemaContract.compatible())`.
- Or pass a per-call override directly to:
  - `PostgresBackend.execute_sql_to_table(..., schema_contract=...)` and `PostgresBackend.write_dataframe(..., schema_contract=...)`
  - `BigQueryBackend.execute_sql_to_table(..., schema_contract=...)` and `BigQueryBackend.write_dataframe(..., schema_contract=...)`
  - `BigQuerySubmitOptions(schema_contract=...)` for `BigQueryBackend.submit_sql_to_table` / `submit_load_dataframe` (including durable/deferred jobs)
  - `load_gcs_to_postgres(..., schema_contract=...)` (keyword-only) for GCS → PostgreSQL `COPY` loads
- An explicit call/options contract takes precedence over `Table.schema_contract`.
- Contracts are evaluated when the target table already exists; creating a fresh table proceeds without a target diff.

### Policies

| Policy | Values (default marked) | Behavior |
|--------|-------------------------|----------|
| `new_columns` | `ignore` **default**, `fail`, `evolve` | A source column absent from the target: `fail` raises an error; `ignore` warns and excludes the column from the write; `evolve` reports info and adds the column to the target when target DDL is allowed (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` on PostgreSQL, schema update on BigQuery). |
| `missing_columns` | `allow_defaulted` **default**, `fail`, `allow_defaulted`, `allow_nullable`, `ignore` | A target column absent from the source. Columns with a default, `BIGSERIAL`, `IDENTITY`, or generated expression are allowed as `OMITTED_DEFAULTED_COLUMN` (info unless `fail`). Nullable columns without a default raise an error under `fail`/`allow_defaulted` and warn under `allow_nullable`/`ignore` (`MISSING_NULLABLE_COLUMN`). `NOT NULL` columns without a default raise an error under every policy except `ignore`, which warns (`MISSING_REQUIRED_COLUMN`). |
| `changed_columns` | `safe_cast` **default**, `fail`, `safe_cast` | Matched column type changes. Under `safe_cast`, lossless built-in casts (integer widening, `INT16` to `FLOAT32`/`FLOAT64`, `INT32` to `FLOAT64`, `FLOAT32` to `FLOAT64`, integer to decimal/bigdecimal when integer digits fit, decimal to bigdecimal when bounds fit, date to timestamp, JSON to string) become info-level `CAST` actions; `fail` turns even those into errors. Incompatible changes are always `TYPE_INCOMPATIBLE` errors. |
| `nullability` | `allow_widening` **default**, `strict`, `allow_widening`, `ignore` | Nullable target vs `NOT NULL` source (widening): error under `strict`, info otherwise. `NOT NULL` target vs nullable source (narrowing): error under `strict`/`allow_widening`, warning under `ignore`. Unknown source nullability against a `NOT NULL` target: error under `strict`, warning under `allow_widening`, info under `ignore`. |
| `precision` | `allow_widening` **default**, `strict`, `allow_widening`, `ignore` | Decimal precision/scale and string/bytes maximum length changes. Widening: error under `strict`, info otherwise. Narrowing: error under `strict`/`allow_widening`, warning under `ignore`. |

Additional `SchemaContract` fields:

| Field | Default | Behavior |
|-------|---------|----------|
| `allow_column_reordering` | `True` | Common columns in a different order emit info when `True`, error (`COLUMN_REORDERED`) when `False`. |
| `type_overrides` | `{}` | Per-column type overrides applied to the source schema before comparison and used when creating/evolving target columns, e.g. `{'amount': 'NUMERIC(12,2)'}`. |
| `safe_casts` | `()` | Explicit `(source_type, target_type)` pairs treated as safe casts when `changed_columns='safe_cast'`, e.g. `(('timestamptz', 'timestamp'),)`. |

### Presets

| Preset | Effective settings |
|--------|--------------------|
| `SchemaContract.compatible()` | Defaults: `new_columns='ignore'`, `missing_columns='allow_defaulted'`, `changed_columns='safe_cast'`, `nullability='allow_widening'`, `precision='allow_widening'`, reordering allowed. |
| `SchemaContract.strict()` | `new_columns='fail'`, `missing_columns='allow_defaulted'`, `changed_columns='fail'`, `nullability='strict'`, `precision='strict'`. Omitted defaulted columns (including `BIGSERIAL`/`IDENTITY`/generated) are still allowed; pass `missing_columns='fail'` to reject those too. |
| `SchemaContract.evolve()` | `new_columns='evolve'` with compatible defaults for the other policies. |

All presets accept keyword overrides, such as `SchemaContract.compatible(missing_columns='ignore')` or `SchemaContract.strict(changed_columns='safe_cast', safe_casts=(('timestamptz', 'timestamp'),))`.

### Omitted defaulted columns vs destructive missing-column drift

The evaluator distinguishes non-destructive omissions from data-losing drift:

- `OMITTED_DEFAULTED_COLUMN` — the target column is missing from the source but has a default or is server-generated: a PostgreSQL `DEFAULT`, `BIGSERIAL` (`nextval(...)`), `GENERATED ALWAYS AS IDENTITY`, or generated column. PostgreSQL fills the value, so this is info (listed in `diff.omitted_defaulted_columns`) unless `missing_columns='fail'`, which makes it an error.
- `MISSING_NULLABLE_COLUMN` — a nullable target column with no default is omitted. It is an error under `fail` and `allow_defaulted`, and a warning under `allow_nullable` and `ignore`.
- `MISSING_REQUIRED_COLUMN` — a `NOT NULL` target column with no default is omitted, which would lose required data. It is an error under `fail`, `allow_defaulted`, and `allow_nullable`, and a warning only under `ignore`.

BigQuery fields have no defaults; an omitted field is classified by its mode (`NULLABLE` → `MISSING_NULLABLE_COLUMN`, `REQUIRED` → `MISSING_REQUIRED_COLUMN`).

### Decimal precision, timezone safety, and explicit casts

- **Decimal precision/scale**: widening compares integer digits (`precision - scale`) and scale. `NUMERIC(10,2)` → `NUMERIC(18,4)` is widening (8 → 14 integer digits, scale 2 → 4) and is accepted as info by default. `NUMERIC(10,2)` → `NUMERIC(10,4)` narrows integer digits from 8 to 6 (integer-digit overflow) and is `PRECISION_NARROWED` — an error under `allow_widening`. `NUMERIC(18,4)` → `NUMERIC(10,2)` also narrows and errors under `allow_widening` (warning only under `precision='ignore'`).
- **Timestamp timezone safety**: `TIMESTAMP` (naive) and `TIMESTAMPTZ` (timezone-aware) are distinct canonical types. BigQuery `DATETIME` maps to canonical `timestamp`, while BigQuery `TIMESTAMP` maps to canonical `timestamptz`. Converting between them is not a built-in safe cast, so it raises `TYPE_INCOMPATIBLE` by default instead of silently shifting timezones. To permit it intentionally, set `changed_columns='safe_cast'` and add the pair to `safe_casts`, for example `safe_casts=(('timestamptz', 'timestamp'),)` on PostgreSQL or `safe_casts=(('TIMESTAMP', 'DATETIME'),)` on BigQuery.
- **`safe_casts` and precision-sensitive casts**: explicit pairs match source/target canonical names or raw types for the active dialect. They only take effect when `changed_columns='safe_cast'`; with `changed_columns='fail'` they remain errors. Built-in integer-to-decimal and decimal-to-bigdecimal casts still verify bounds unless `precision='ignore'`.

### BigQuery schema evolution behavior

- `Append` with `new_columns='evolve'` sets `schema_update_options=[ALLOW_FIELD_ADDITION]` on the query job and load job so new columns are appended to the destination schema (DataFrame load schemas keep new fields as `NULLABLE` when `target.schema_fields` is configured).
- `Replace(truncate=True)` with `new_columns='evolve'` uses `WRITE_TRUNCATE`, which replaces the destination schema with the new query/load schema. It intentionally does **not** set `ALLOW_FIELD_ADDITION`; columns present in the source become part of the recreated table, and columns absent from the source are dropped.
- `Merge` and `DeleteInsert` with `new_columns='evolve'` add new columns before DML through BigQuery `update_table` with `['schema']`; added fields are always `NULLABLE`.

### `LoadReaderSafeReplace` no-DDL guard

`replace_mode='reader_safe'` (`LoadReaderSafeReplace`) forbids target DDL: combining it with `create_if_missing`, `create_if_empty`, `evolve_schema`, or `CreateTable` is rejected with `ValueError` during validation. Inside a schema contract the diff is evaluated with `allow_target_ddl=False`, so `new_columns='evolve'` becomes an error (`requires adding to target, but target DDL is forbidden`) and raises `SchemaContractError` before locking or touching the target. Use `new_columns='ignore'` or `'fail'` for reader-safe loads; dry runs report the same error.

### Dry-run reporting and safe rejection

- With `dry_run=True` and a contract, the backend returns an `OperationSummary` with `dry_run=True`, `rows_loaded=0`, and the diff's `validation_errors` and `validation_warnings`. The check is read-only and performs zero mutations: PostgreSQL SQL dry runs use a read-only transaction (`SET LOCAL TRANSACTION READ ONLY`) or a rolled-back savepoint inside an active `backend.session()`; PostgreSQL DataFrame dry runs use a non-committing cursor; BigQuery SQL dry runs execute a `dry_run=True` query job and inspect its schema; BigQuery DataFrame dry runs inspect the target schema without jobs; GCS load dry runs use a read-only rolled-back transaction. For DataFrame dry runs (PostgreSQL and BigQuery), `timestamp_column` auto-population is applied before contract evaluation so the evaluated schema matches the real write.
- A rejected write raises `SchemaContractError` (a `ValueError` subclass) with `.diff` (`SchemaDiff`) and `.target` attributes. Evaluation happens before destructive DML/DDL, so the destination table and rows remain intact for `Append`, `Replace(truncate=True)`, `Replace(truncate=False)`, `DeleteInsert`, `Merge`, and loader strategies `LoadReplace`, `LoadReaderSafeReplace`, `LoadUpsert`, and `LoadDeleteInsert`. Successful writes surface `validation_warnings` on the summary.
- `SchemaDiff` exposes `changes`, `errors`, `warnings`, `is_compatible`, `format_report()`, `to_dict()`, `matched_columns`, `columns_to_add`, `ignored_source_columns`, `omitted_defaulted_columns`, `cast_columns`, and `reordered`; `SchemaContractError.diff.format_report()` gives a human-readable report.

### PostgreSQL `Replace(truncate=False)` DataFrame note

When `Replace(truncate=False)` recreates an existing PostgreSQL table under a contract, the DataFrame path (`write_dataframe`) derives column types from pandas dtypes plus `type_overrides`, whereas the SQL path materializes from the projected query and casts columns to target types as needed.

### Examples

#### PostgreSQL

```python
import pandas as pd
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend
from airsql.schema import SchemaContract, SchemaContractError

orders = Table(
    conn_id='postgres_conn',
    table_name='analytics.orders',
    schema_contract=SchemaContract.compatible(),
)
backend = PostgresBackend('postgres_conn')

# Strict override: drift raises before writing; destination stays intact.
try:
    backend.execute_sql_to_table(
        'SELECT id, amount FROM raw.orders',
        orders,
        modes.Append(),
        schema_contract=SchemaContract.strict(),
    )
except SchemaContractError as exc:
    print(exc.diff.format_report())

# Evolve: new source columns are added to the target before inserting.
summary = backend.execute_sql_to_table(
    'SELECT id, amount, currency FROM raw.orders',
    orders,
    modes.Append(),
    schema_contract=SchemaContract.evolve(),
)
print(summary.validation_warnings)

# Dry run: reports errors/warnings without mutating the target.
df = pd.DataFrame({'id': [2], 'amount': [99.5]})
dry = backend.write_dataframe(
    df,
    orders,
    modes.Append(),
    dry_run=True,
    schema_contract=SchemaContract.strict(),
)
assert dry.dry_run is True
print(dry.validation_errors, dry.validation_warnings)
```

#### BigQuery

```python
import pandas as pd
from airsql import Table, modes
from airsql.backends.bigquery import BigQueryBackend, BigQuerySubmitOptions
from airsql.schema import SchemaContract

orders = Table(
    conn_id='bigquery_conn',
    table_name='analytics.orders',
    project='my-gcp-project',
    schema_contract=SchemaContract.evolve(),
)
backend = BigQueryBackend('bigquery_conn')

# Append + evolve uses ALLOW_FIELD_ADDITION.
backend.execute_sql_to_table(
    'SELECT id, amount, currency FROM raw.orders',
    orders,
    modes.Append(),
)

# Strict override via call argument.
strict_summary = backend.write_dataframe(
    pd.DataFrame({'id': [2], 'amount': [99.5]}),
    orders,
    modes.Append(),
    schema_contract=SchemaContract.strict(),
)
print(strict_summary.validation_warnings)

# Strict override via BigQuerySubmitOptions for submit_* APIs.
options = BigQuerySubmitOptions(schema_contract=SchemaContract.strict())
handle, job = backend.submit_sql_to_table(
    'SELECT id, amount FROM raw.orders',
    orders,
    modes.Append(),
    options=options,
)

# Dry-run inspection.
dry = backend.execute_sql_to_table(
    'SELECT id, amount FROM raw.orders',
    orders,
    modes.Append(),
    dry_run=True,
    schema_contract=SchemaContract.strict(),
)
assert dry.dry_run is True
print(dry.validation_errors, dry.validation_warnings)
```

#### GCS to PostgreSQL (`load_gcs_to_postgres`)

```python
from airsql import modes
from airsql.schema import SchemaContract
from airsql.transfers.gcs_postgres import load_gcs_to_postgres

# Strict validation: drift raises SchemaContractError before COPY.
strict_summary = load_gcs_to_postgres(
    'postgres_conn',
    'google_cloud_default',
    'analytics.orders',
    'my-bucket',
    'orders/2026-12-20.parquet',
    modes.LoadAppend(),
    modes.RequireExisting(),
    schema_contract=SchemaContract.strict(),
)
print(strict_summary.validation_warnings)

# Evolve: adds new columns to the target before loading.
evolve_summary = load_gcs_to_postgres(
    'postgres_conn',
    'google_cloud_default',
    'analytics.orders',
    'my-bucket',
    'orders/2026-12-21.parquet',
    modes.LoadAppend(),
    modes.RequireExisting(),
    schema_contract=SchemaContract.evolve(),
)

# Dry-run inspection: no COPY/DDL writes; errors and warnings on the summary.
dry = load_gcs_to_postgres(
    'postgres_conn',
    'google_cloud_default',
    'analytics.orders',
    'my-bucket',
    'orders/2026-12-22.parquet',
    modes.LoadAppend(),
    modes.RequireExisting(),
    dry_run=True,
    schema_contract=SchemaContract.evolve(),
)
assert dry.dry_run is True
print(dry.validation_errors, dry.validation_warnings)
```

## Staged Validation Before Publishing

Staged validation lets `Replace` operations materialize new data into an attempt-isolated candidate relation, validate it before live consumers see it, optionally verify an execution approval token, and promote to the live target only after every gate passes. It adds no new `@sql.*` decorator (the decorator inventory remains at 17); existing `@sql.check` definitions and `SQLCheckOperator` instances are reused directly.

### Virtual-to-Physical Relation Binding

During `pre_publish`, AirSQL binds references to the destination table onto the candidate relation so checks validate the staged snapshot rather than the live table:

- **Template and callable bindings:** `{{ table }}`, `{{ target }}`, `{{ target_table }}`, and `{{ source_table }}` (when not overridden) resolve to the candidate in `pre_publish` and to the live target in `post_publish`. `pre_publish` also exposes `{{ candidate }}` and `{{ candidate_table }}`. `Table` values nested in `template_vars`, `source_table`, or `File.variables` are rebound automatically.
- **SQL rewriting (`sqlglot` + core-safe fallback):** When `sqlglot` is available, `bind_check_sql_to_candidate()` uses AST-scoped rewriting (`rewrite_sql_tables`), passing explicit `pg_temp` for PostgreSQL session-temp candidates and avoiding a forced `'public'` default for unqualified or non-`public` targets. Without `sqlglot`, a core-safe lexer fallback rewrites matching target references while preserving CTE names, string literals, dollar-quoted strings, comments (including nested PostgreSQL block comments), and implicit aliases.

### Explicit `pre_publish` vs Opt-In `post_publish_checks`

Validation phases are strictly separated and never conflated:

- `checks=` runs in `pre_publish` against the candidate relation before promotion.
- `post_publish_checks=` is strictly opt-in and runs against the live target only after promotion succeeds.
- Passing a `post_publish_check(...)` in `checks=`, a `pre_publish_check(...)` in `post_publish_checks=`, or overriding `phase` to the opposite value raises `ValueError`.
- A post-publish failure (`StagedCheckFailedError`), timeout (`StagedCheckTimeoutError`), or unexpected error (wrapped in `StagedValidationError`) never rolls back the already-committed live target. The exception carries `promoted=True` and `publish_result` (also recorded on `op.last_staged_result`), and auto-outlets remain suppressed.

### Attempt Isolation, Identifier Bounds, and Cleanup

Each execution computes an `AttemptStagingIdentity` from `(dag_id, run_id, task_id, map_index, try_number)` plus a random nonce, hashed into a 16-character token:

- **PostgreSQL:** Candidate tables use `_airsql_stg_<slug>_<token>` with the slug capped at 28 characters (keeping identifiers at most 57 bytes, strictly `<= 63` bytes). Swap backups use `_airsql_bak_<12-hex>` (24 bytes, strictly `<= 63` bytes).
- **BigQuery:** Candidate tables use `_airsql_stg_<slug>_<token>` with the slug capped at 48 characters in `staging_dataset` or the target dataset.
- **Guaranteed cleanup & redaction:** Candidates are dropped on success and on failure (unless `cleanup_on_failure=False`), while uncommitted PostgreSQL session-temp candidates are removed on transaction rollback. Cleanup failures log warnings without masking the primary error, and error messages, check results, and logs pass through `redact_secret_text()`.

### Engine-Specific Promotion Guarantees

- **PostgreSQL stable relation identity:** With `'auto'`, `'in_place'`, or `reader_safe`, existing targets keep their relation identity—preserving table OID, dependent views, foreign keys, grants, and indexes—by promoting under an advisory writer lock (`pg_advisory_xact_lock`) without table renames. Target OID drift or contention under `writer_lock='fail_fast'` raises `ConcurrentSnapshotReplaceError`. Opt-in `publication_strategy='swap'` (only for `Replace(truncate=False, reader_safe=False)`) materializes the candidate with `project_to_target=False`, renames under lock, and drops the backup table without `CASCADE`.
- **BigQuery atomic promotion:** Candidate materialization evaluates any `SchemaContract` with `allow_target_ddl=False`, rejecting additive columns with `SchemaContractError` before touching the live target. Before promoting, AirSQL re-checks the target snapshot's `exists`, `etag`, `modified`, and `created` fields and raises `ConcurrentSnapshotReplaceError` on concurrent drift. Promotion runs an atomic `WRITE_TRUNCATE` copy job (`cl.copy_table`).

### Approval Gate (`#86`) and Zero-False-Update Assets

- **`ApprovalToken` / `ExecutionPlanFingerprint`:** When `approval_token` is configured, `verify_staged_approval()` checks the token (and optional HMAC `approval_secret_key`) against the plan fingerprint after `pre_publish` checks pass and before touching the live target. Invalid or stale approvals raise `StaleApprovalError`, clean up the candidate, and leave the target untouched.
- **Logical `Asset` contract:** Candidate relations are never emitted as Airflow assets. AirSQL suppresses auto-outlets before staging and on every failure (including post-publish failure), emitting the logical asset `airsql://database/<conn_id>/<fq_table>` and write metrics only after the entire staged execution succeeds.

See [Replace Usage Guide](usage/query/replace.md#staged-validation-before-publishing), [Check Usage Guide](usage/query/check.md#reusing-sqlcheck-in-staged-replacements), and [Operators API Reference](reference/operators.md#staged-validation-before-publishing-airsqlstaging).

## Durable Incremental Cursors and Lookback

AirSQL provides durable, fenced incremental cursors in `airsql.cursors` alongside stateless predicate helpers in `lookback_where` (`airsql.transfers`). Both integrate directly with `SQLToTableOperator` and the 8 write `@sql.*` decorators without adding any new decorator (the `@sql.*` inventory remains at **17**).

### 1. Stateless-First Rule

Prefer stateless interval-based `lookback_where` whenever source data aligns cleanly with Airflow intervals and no cross-run watermark state is needed:

```python
from airsql.transfers import lookback_where

where_sql = lookback_where(
    'updated_at',
    start_date='{{ data_interval_start }}',
    end_date='{{ data_interval_end }}',
    dialect='postgres',
)
# Or sliding window: lookback_where('event_date', lookback_days=3, dialect='bigquery')
```

Use durable `CursorSpec` / `IncrementalCursor` only when runs must remember the last committed watermark across runs (for example, monotonically increasing IDs, uneven arrival cadences, composite tie-breakers, or append-only tables without reliable schedule intervals).

!!! note "Why XCom and `task_state_store` are not shared incremental cursors"
    Airflow XComs and Airflow 3's `task_state_store` (`airsql._recovery.TaskStateCheckpointStore`) are scoped to a single `(dag_id, run_id, task_id, map_index)` task instance / `DagRun` for intra-run handoff and external job recovery. Neither provides a cross-run, owner-scoped, monotonically fenced watermark across sequential `DagRun`s.

### 2. Explicit Ownership and Schema Contract

- **`CursorOwnership` and `CursorSpec`:** Every `CursorSpec(name=..., column=..., owner=...)` binds the cursor to an explicit owner (`str` or `CursorOwnership(dag_id=..., task_id=..., target=..., owner_id=...)`, also constructed via `CursorOwnership.for_task(...)` or `CursorOwnership.from_context(...)`). `CursorOwnership.canonical()` produces a deterministic canonical JSON string (`json.dumps(..., sort_keys=True, separators=(',', ':'))`) so distinct DAGs, tasks, or targets cannot silently share or clobber a cursor; ownership mismatches raise `CursorOwnershipError`.
- **Typed value contract (`value_type`):** Cursors support `'timestamp'` (normalized to UTC ISO-8601 strings), `'date'` (`YYYY-MM-DD`), `'int'` (non-boolean integers), and `'string'` (non-empty safe strings; `lookback` and `max_lateness` are unsupported for `'string'`).
- **Bootstrap (`initial_value`):** When no persisted value exists yet, `initial_value` sets an inclusive lower bound (`>=`) on the first run.
- **Schema drift rejection:** Persisted `CursorRecord`s store `(column, value_type)`. Any mismatch against `CursorSpec` raises `CursorConfigurationError` rather than reading or advancing under an incompatible schema.

### 3. Lookback Overlap, Tie Handling, and Late-Arrival Policies

| Policy / Field | Behavior |
|----------------|----------|
| **`lookback`** | Optional overlap subtracted from the stored watermark (`timedelta` for `'timestamp'`, non-negative whole-day `timedelta` or `int` days for `'date'`, non-negative `int` for `'int'`). Lower bounds are clamped at `initial_value`, and persisted watermarks advance monotonically without regressing. |
| **`tie_policy='inclusive'`** | Default (`>=`). Re-reads boundary ties safely when paired with idempotent `Merge`, `DeleteInsert`, or `Replace` modes. (Combining non-zero `lookback` or `'inclusive'` with `Append` logs a warning.) |
| **`tie_policy='strict'`** | Uses strict `>` on `column`. Rejects non-zero `lookback` with `CursorConfigurationError`. |
| **`tie_policy='composite'`** | Requires `tie_column` (distinct from `column`) and emits `(col > v OR (col = v AND tie_col > tv))` for PostgreSQL and BigQuery. Applied **only** to steady-state forward runs when `previous_tie_value` is present—never leaked onto `is_backfill`, `lookback_applied`, `is_initial`, or `is_duplicate_retry` windows. |
| **`late_arrival_policy` + `max_lateness`** | Evaluates `observation.min_value` against `current_value - max_lateness` (defaulting `max_lateness` to `lookback`): `'reprocess_window'` (default) and `'warn'` log a warning; `'ignore'` is silent; `'fail'` aborts the lease without advancing and raises `LateArrivalError`. |
| **`advance_on_empty`** | Defaults to `False`, leaving the stored watermark and `last_run_id`/`last_window_*` unchanged when a run loads 0 rows or observes no `max_value`. Setting `advance_on_empty=True` advances to `window.upper_bound` only when an explicit `upper_bound` is set. |

### 4. Confirmed-Publication Advancement, Concurrency Protection, and CAS Fencing

- **Confirmed publication only:** Forward cursors advance **only** after the write succeeds (or after `execute_complete()` finalizes a deferred BigQuery job). Cursors never advance on `dry_run=True`, write failures, staged-validation failures (including `post_publish_checks`), or `AirflowSkipException`—active leases are aborted cleanly instead.
- **Leases and fencing tokens:** `CursorManager.begin_run()` acquires a time-bounded `CursorLease` (`lease_ttl`, default 1 hour) and increments both `version` and a monotonic `fencing_token`. Concurrent runs while an unexpired lease is held raise `CursorConcurrencyError`; compare-and-swap (CAS) version or fencing mismatches raise `CursorConflictError` (preventing zombie writers from committing after lease loss or reset). A retry of the **same** `run_id` and owner with a higher `try_number` can reclaim its prior attempt's lease after a worker crash.
- **Stores (`CursorStore`):** `InMemoryCursorStore` provides a thread-safe in-memory store for tests and single-process runs. `AirflowVariableCursorStore` persists canonical JSON records in Airflow Variables using a process-local lock and read-after-write verification. Because Airflow 3 Task SDK `Variable` RPC does not expose atomic server-side compare-and-swap across independent worker processes, `AirflowVariableCursorStore` provides **best-effort CAS**; configure `max_active_runs=1` on the DAG or supply a database-backed `CursorStore` when strict multi-writer distributed linearizability is required.
- **Duplicate retry policies (`duplicate_retry_policy`):** When `record.last_run_id` matches the incoming `run_id`: `'replay_window'` (default) acquires a lease and replays `last_window_lower..last_window_upper`; `'noop'` skips the duplicate write, suppresses AirSQL auto-outlets, and completes without advancing; `'fail'` raises `DuplicateCursorRunError`.

```python
from datetime import timedelta

from airflow.sdk import DAG

from airsql import Table, sql
from airsql.cursors import CursorOwnership, CursorSpec, IncrementalCursor

orders_spec = CursorSpec(
    name='orders_pg_to_bq',
    column='updated_at',
    owner=CursorOwnership.for_task(
        dag_id='orders_sync',
        task_id='merge_orders',
        target='analytics.orders',
    ),
    value_type='timestamp',
    initial_value='2026-01-01T00:00:00Z',
    lookback=timedelta(minutes=15),
    tie_policy='composite',
    tie_column='order_id',
)

orders_cursor = IncrementalCursor(
    spec=orders_spec,
    upper_bound='{{ data_interval_end }}',
)


@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.orders'),
    conflict_columns=['order_id'],
    source_conn='postgres_conn',
    cursor=orders_cursor,
)
def merge_orders():
    return """
    SELECT order_id, updated_at, total_amount
    FROM raw.orders
    WHERE {{ cursor_where }}
    """
```

### 5. Isolated Backfills and Explicit Reset

- **Backfill isolation (`BackfillRange` and `detect_backfill_range`):** Passing `IncrementalCursor(..., backfill=BackfillRange(...))` or running an Airflow backfill (`run_type == 'backfill'` or `run_id` starting with `'backfill__'` when `detect_airflow_backfill=True`) resolves an isolated `CursorWindow(is_backfill=True)` without acquiring a forward lease (`fencing_token=0`), without conflicting with active forward runs, and without modifying the stored forward watermark. `detect_backfill_range()` fails closed with `CursorConfigurationError` if `data_interval_start` or `data_interval_end` is missing or if `value_type` is `'int'` or `'string'` (pass an explicit `BackfillRange` instead).
- **Explicit reset (`reset_cursor` / `CursorManager.reset`):** Rewinding or clearing a cursor requires a non-empty `reason`, verifies ownership and ensures no unexpired lease is held (unless `force=True`), clears `last_run_id` / `last_window_*` / `active_lease`, increments `reset_count`, and bumps both `version` and `fencing_token` for anti-ABA zombie fencing.

### 6. Recovery Playbook for Non-Atomic Destinations

Because warehouse writes and `CursorStore` commits live in separate systems without two-phase commit (2PC), two failure windows can occur:

1. **Crash before cursor commit (partial or full destination write, cursor not advanced):** The lease remains until `lease_ttl` expires (or is reclaimed by the next `try_number` of the same `run_id`). On retry, the cursor re-processes the unadvanced window—safe and at-least-once with `Merge`, `DeleteInsert`, or `Replace`. For non-idempotent `Append`, deduplicate downstream or delete the partial window before retrying.
2. **Crash after cursor commit (destination write and cursor commit succeeded, worker died before Airflow marked the task `SUCCESS`):** Detected because `record.last_run_id == run_id`. Choose `duplicate_retry_policy` to match your target: `'replay_window'` for idempotent `Merge`/`DeleteInsert`/`Replace`, `'noop'` to skip the duplicate write on `Append` (suppressing duplicate auto-outlets), or `'fail'` (`DuplicateCursorRunError`) to require manual reconciliation.

**Operator reconciliation checklist:**

1. Inspect the persisted state via `record = store.get(cursor_name)` (`value`, `last_run_id`, `last_window_lower`, `last_window_upper`, `last_rows_loaded`, `active_lease`, `version`, `fencing_token`).
2. Compare `last_window_lower`..`last_window_upper` against the destination table (deduplicate or delete any duplicate/partial rows on `Append` targets).
3. Run an isolated `BackfillRange(start=..., end=...)` to repair missing historical slices without touching the forward cursor, or call `reset_cursor(spec, store=store, to_value=..., reason='...')` to move the forward watermark explicitly (wait for `active_lease.expires_at` or pass `force=True` only after confirming the previous worker is dead).

## Files and Templates

AirSQL uses `File` objects for managing SQL files with Jinja templating support.

### File Locations

SQL files can be located in several places:

- Absolute paths
- Relative to the calling DAG's directory
- In configured search paths (`dags/git_sql`, `sql/`, `dags/sql`)

### Template Variables

Templates can use variables from:

- Function arguments
- Explicitly provided template variables
- Runtime context

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    sql_file='queries/daily_report.sql',
    region='us-west',  # Available in template as {{ region }}
    environment='production',
)
def daily_report(date_param):  # Available in template as {{ date_param }}
    # Variables passed to template:
    # - date_param (from function argument)
    # - region (from decorator)
    # - environment (from decorator)
    pass
```

### DAG Bundle Version Resolution

AirSQL resolves SQL files, Jinja templates, and optional compiled manifests/artifacts relative to the active Airflow 3 `DagRun` bundle root and `bundle_version` via `airsql.bundles`:

- **Task SDK worker surface:** `resolve_active_bundle()` checks an explicit `bundle=` argument first, then inspects `context['bundle']`, `context['bundle_instance']`, `context['ti'].bundle_instance` (or `context['task_instance'].bundle_instance`), and `context['dag_run'].bundle_instance`.
- **Server/manager surface:** When no bundle instance is present in context, AirSQL reads `dag.bundle_name` (or `dag_run.bundle_name` / `context['bundle_name']`) and `dag_run.bundle_version` (or `context['bundle_version']` / `dag.bundle_version`) and resolves lazily through `DagBundlesManager.get_bundle(name=..., version=...)`.
- **Unversioned fallback inference:** Only when `DagBundlesManager.get_bundle()` raises `ValueError` for an unversioned lookup (`bundle_version` is not pinned) does AirSQL infer an unversioned bundle root from `dag.fileloc` and `dag.relative_fileloc`. When `bundle_version` is pinned, a manager lookup failure always raises `BundleResolutionError`.

Conflicting `bundle_version` values across context, pins, `get_current_version()`, or `version_data` raise `BundleVersionMismatchError`; conflicting `bundle_name` values raise `BundleArtifactMismatchError`.

#### Versioned Git Bundles vs. Unversioned Backends

AirSQL never hard-depends on `airflow.providers.git` (it is strictly optional) and relies solely on Airflow 3's `BaseDagBundle`, `BundleVersion`, and `DagBundlesManager` contract.

| Aspect | Versioned Git / Custom `BaseDagBundle` | Unversioned (`LocalDagBundle` / Local Backends) |
|--------|----------------------------------------|-------------------------------------------------|
| `supports_versioning` | `True` (`ActiveBundle.is_versioned` is `True` when a version is active) | `False` |
| Version pinning (`dag_run.bundle_version`) | Pins exact bundle version and checks declared, current, and `version_data` versions | Not supported (`version=None` when unpinned) |
| Run A → deploy B → resume A | Isolated: resumed Run A keeps reading its pinned bundle root and version | No version isolation; reads the current directory contents |
| Missing SQL file behavior | Raises `BundleResourceNotFoundError` with zero leak to CWD or external `caller_dir` | Non-manifest lookups via `resolve_sql_path()` fall back cleanly to `caller_dir`, absolute `extra_search_dirs`, and default SQL dirs (`dags/git_sql`, `sql`, `dags/sql`) |
| Pinned version request | Verified against the active bundle; mismatches raise `BundleVersionMismatchError` | Raises `BundleVersionMismatchError` immediately |

#### Explicit Path Preservation and Containment

- `resolve_sql_path(..., context=..., bundle=...)` passes `allow_external_absolute=True` to `resolve_bundle_path()` so explicit absolute SQL paths and explicit absolute `base_path` values continue to work, while relative lookups without `base_path` remain strictly isolated inside versioned bundles.
- `resolve_bundle_path()` and `ActiveBundle.resolve_path()` default to `allow_external_absolute=False`, enforcing strict containment inside `bundle.root` for both resource paths and `base_path`.
- Manifest lookups (`load_bundle_manifest()`), paired lookups (`resolve_paired_bundle_artifacts()`), and compiled artifact paths always enforce `allow_external_absolute=False`.
- Symlink escapes and `..` traversal in SQL paths, `manifest_path`, or `compiled_path` always raise `BundlePathTraversalError`.

#### Paired SQL and Compiled Manifest/Artifact Validation

Pass `bundle_manifest`, `require_manifest_version`, and `prefer_compiled_sql` to `BaseSQLOperator` (and subclasses), `SQLCheckOperator`, `_SQLExportOperator`, or the 14 SQL `@sql.*` decorators (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.check`, `@sql.extract_and_load`, `@sql.extract_and_merge`, `@sql.export` — total decorator count unchanged at 17; `@sql.load_dataframe`, `@sql.merge_dataframe`, and `@sql.load` do not execute SQL files or manifests). On `File`, the corresponding keyword-only parameters are `manifest_path`, `require_manifest_version`, and `prefer_compiled`.

Expected manifest JSON shape (UTF-8 JSON object inside the same bundle root):

```json
{
  "bundle_name": "analytics",
  "bundle_version": "a1b2c3d4",
  "metadata": {
    "compiler": "sqlc"
  },
  "artifacts": {
    "sql/daily_report.sql": {
      "sha256": "<64-char hex digest of raw SQL file>",
      "compiled_path": "compiled/daily_report.sql",
      "compiled_sha256": "<64-char hex digest of compiled SQL file>",
      "metadata": {
        "dialect": "bigquery"
      }
    }
  }
}
```

- `bundle_name` and `bundle_version` are optional at the root (and may also be read from top-level `metadata`); setting `require_manifest_version=True` rejects manifests omitting `bundle_version`.
- `artifacts` is keyed by bundle-relative POSIX SQL path.
- Strict validation rejects:
  - empty or malformed `sha256` / `compiled_sha256` values (must match a 64-character hex SHA-256 digest; uppercase hex is normalized to lowercase),
  - orphan `compiled_sha256` entries without `compiled_path`,
  - non-mapping entry `metadata` values (must be a JSON object),
  - conflicting `version_data` (`bundle_version` or `bundle_name`) prior to merging `get_current_version()` data with `bundle.version_data`,
  - conflicting `File.manifest_path` vs `bundle_manifest` values (normalized via `Path`, raising `ValueError`).

| Exception | Inherits from | When raised |
|-----------|---------------|-------------|
| `BundleResolutionError` | `RuntimeError` | Base error; missing active bundle for `bundle_manifest`, unsupported bundle object, missing `path`, or failed pinned `DagBundlesManager` lookup. |
| `BundleVersionMismatchError` | `BundleResolutionError`, `ValueError` | Active, declared, current, pinned, `version_data`, or manifest versions conflict, a version pin is requested on an unversioned bundle or without an active bundle, or a required `bundle_version` is missing. |
| `BundleArtifactMismatchError` | `BundleResolutionError`, `ValueError` | Invalid UTF-8/JSON manifest, conflicting `bundle_name`, malformed or mismatched SHA-256 digest, orphan `compiled_sha256`, invalid entry or `metadata` type, or missing required manifest entry. |
| `BundlePathTraversalError` | `BundleResolutionError`, `ValueError` | A SQL, manifest, compiled artifact, or `base_path` (including symlinks and `..` segments) escapes its permitted bundle root or search directory. |
| `BundleResourceNotFoundError` | `BundleResolutionError`, `FileNotFoundError` | The bundle root, SQL file, manifest file, or compiled artifact does not exist. |

#### Zero Parse-Time Queries and Disk I/O

- `BaseHook.get_connection()`, warehouse hooks, and `DagBundlesManager` are never called at DAG parse time; SQL files and manifests are read lazily at task render/execute time.
- `op.last_active_bundle` and `op.last_bundle_artifact` are `None` at parse time and are cleared when switching to inline SQL.
- `SQLTransformationDefinition.to_dict()` omits `manifest_path` when `None` to preserve byte-identical backward compatibility.

#### Examples

```python
from airsql import File, Table, sql
from airsql.bundles import BundleLookupOptions, render_bundle_template


# 1. Decorator with paired manifest and compiled SQL preference
@sql.query(
    output_table=Table(conn_id='bigquery_conn', table_name='reports.daily_summary'),
    source_conn='bigquery_conn',
    sql_file='sql/daily_report.sql',
    bundle_manifest='manifests/bundle.json',
    require_manifest_version=True,
    prefer_compiled_sql=True,
)
def daily_report(ds):
    pass


# 2. File with paired manifest validation
query_file = File(
    'sql/daily_report.sql',
    variables={'region': 'us-west'},
    manifest_path='manifests/bundle.json',
    require_manifest_version=True,
    prefer_compiled=True,
)

# 3. Direct helper rendering a bundle-scoped template in one Jinja pass
rendered_sql = render_bundle_template(
    'sql/daily_report.sql',
    variables={'region': 'us-west'},
    context=context,
    manifest_path='manifests/bundle.json',
    options=BundleLookupOptions(
        require_manifest_version=True,
        prefer_compiled=True,
    ),
)
```

## Connections

AirSQL leverages Airflow's connection management system. Define connections in the Airflow UI or configuration files.

### Supported Databases

Currently supported database backends:

- PostgreSQL
- BigQuery
- Google Cloud Storage (for transfers)

### Connection Configuration

Connections should be configured with appropriate credentials for each database type. AirSQL automatically detects the connection type based on the `conn_type` field.

## Logical Transformation Definitions

Both `@sql.*` decorators and direct operators share an immutable logical model from `airsql.definition`. `op.definition` (or `get_sql_definition(target)` for operators, `XComArg`s, and decorator stubs) returns a frozen `SQLTransformationDefinition` describing:

- `operation` (`write`, `ddl`, `dataframe`, `records`, `scalar`, or `check`)
- `provider`: `StaticSQL` (inline SQL), `SQLFileSource` (lazy SQL file), or `CallableSQL` (callable evaluated at runtime)
- `source_conn`, deduplicated `inputs` (`TableInput` entries), and `output`
- `write_mode` (`Append`, `Replace`, `Merge`, etc.), `policy` (`ExecutionPolicy`), `timestamp_column`, and `as_dict`
- sorted `parameter_names` (names only, never parameter values)

`to_dict()` is JSON-safe and excludes Airflow operator kwargs, secret/parameter values, host-resolution paths (`caller_dir`/`search_dirs`), and connection lookups. `inspect_static()` (or `inspect_static(target)`) returns a `StaticSQLInspection` without loading files or connections: inline SQL reports `sql_status='static'` with `is_resolved=True` (plus `has_templates`), while SQL files report `sql_status='file'` and dynamic callables report `sql_status='unresolved'`; both stay `is_resolved=False` and include an `unresolved_reason`.

```python
from airsql.definition import get_sql_definition, inspect_static
from airsql.operators import SQLQueryOperator

op = SQLQueryOperator(task_id='load', sql='SELECT 1', source_conn='postgres_conn')
get_sql_definition(op) is op.definition  # True
inspect_static(op).sql_status  # 'static'
```

## Cross-Engine Planning, Dialect Guard, and Pushdown

AirSQL builds an offline cross-engine execution plan on top of the logical definition when you bind named `sources={...}` and specify an explicit `execution_engine` (along with optional `authored_dialect` and `execution_dialect` overrides):

- **Dialect translation guard:** When `authored_dialect` and `execution_dialect` match, SQL is preserved verbatim without importing `sqlglot`. Cross-dialect translations are fail-closed and refused unless equivalence is proven across the 7 semantic divergence categories (`integer_division`, `decimal_precision`, `timezone`, `null_ordering`, `text_comparison`, `cast`, and `json`), plus `dialect_syntax` and `unproven_construct` for structural or unsupported features.
- **Projection pruning and safe predicate pushdown:** Over known schemas, required columns are retained across every referenced clause, while predicates are never pushed onto the nullable side of outer joins or across clause barriers (such as `GROUP BY`, `HAVING`, `LIMIT`, `DISTINCT`, `QUALIFY`, aggregates, windows, or set operations).
- **Offline explain and fail-closed defaults:** `.operator.explain(sql=...)` and `plan_execution(...)` perform zero network I/O and no Airflow connection lookups, keep `allow_callable=False` by default so user callables are never executed, and apply `default_cross_engine_policy()` (fail-closed, with no implicit pandas or local fallback). Every plan carries an `ExecutionPlanFingerprint` (`#86`), and `to_dict()`/`explain()` redact secrets via `redact_secrets`.
- **Opt-in remote cost estimation:** Offline planning never runs remote dry runs (`remote_cost_estimated=False`). Attach provider-supplied estimates separately with `estimate_plan_cost` and a `RemoteCostEstimator` implementation.

```python
from airsql import Table, sql

orders = Table(conn_id='pg_default', table_name='raw.orders', db_type='postgres')
out = Table(
    conn_id='bq_default',
    table_name='ds.summary',
    project='my-project',
    location='us-central1',
    db_type='bigquery',
)


@sql.query(
    output_table=out,
    source_conn='pg_default',
    sources={'orders': orders},
    execution_engine='bigquery',
    authored_dialect='postgres',
    execution_dialect='bigquery',
)
def build_summary():
    return 'SELECT order_id, amount FROM orders'


plan = build_summary().operator.explain(
    sql="SELECT order_id, amount FROM orders WHERE status = 'paid'"
)
assert plan.is_allowed is False  # fail-closed default policy denies unapproved movement
```

See the [Planner API Reference](reference/planner.md) for the full API, policy options, and pushdown rules.

## Decorators vs Direct Operators

AirSQL provides two ways to create operators:

1. **Decorators** - Higher-level, Pythonic approach
2. **Direct Operators** - Lower-level, explicit class instantiation

### Decorator Approach

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
def create_summary():
    return 'SELECT COUNT(*) as total FROM orders'
```

### Direct Operator Approach

```python
from airsql.operators import SQLQueryOperator
from airsql import Table

summary_task = SQLQueryOperator(
    task_id='create_summary',
    sql='SELECT COUNT(*) as total FROM orders',
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
```

The decorator approach is recommended for most use cases as it provides a cleaner syntax and handles many common patterns automatically.

All 13 SQL decorators (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.check`, `@sql.extract_and_load`, and `@sql.extract_and_merge`) run their callable once per task attempt at runtime, never during DAG parsing. They render Jinja in a single pass and natively support `.expand(...)`, `.partial(...).expand(...)`, `.override(...)`, and `XComArg` inputs. Calling a decorated function returns an Airflow `XComArg` wrapping the AirSQL operator; use `.operator` when you need the underlying operator.

Direct operators share the same logical definition (`op.definition` / `op.inspect_static()`) and support `sql_file` and `File` lazily at runtime.

## Dynamic Task Mapping

All `@sql.*` SQL decorators are TaskFlow-backed and support `.expand(...)`, `.partial(...).expand(...)`, `.override(...)`, and `XComArg` inputs directly. Direct operators (such as `SQLQueryOperator`) support `.partial(...).expand(...)` as well as `dynamic_params`:

```python
@sql.dataframe(source_conn='postgres_conn')
def regional_summary(region):
    return f"SELECT COUNT(*) as total FROM orders WHERE region = '{region}'"


# Dynamic mapping
regions = ['us-east', 'us-west', 'eu-central']
tasks = regional_summary.expand(region=regions)
```

Each mapped task instance evaluates its decorated callable at runtime, creating multiple task instances dynamically based on input data.

## Migration Notes

If you are upgrading from a release where decorators returned operators eagerly, review these behavior changes.

### 1. Decorators return `XComArg`

`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, and `@sql.check` now return an Airflow `XComArg` (matching `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.extract_and_load`, and `@sql.extract_and_merge`). Use `.operator` on the returned value to inspect the wrapped operator when needed. `@sql.load_dataframe` and `@sql.merge_dataframe` continue returning `DataFrameLoadOperator` and `DataFrameMergeOperator`, with lazy `dataframe_callable` execution.

### 2. SQL runs at task attempt time

SQL-producing callables and `sql_file` reads execute at task attempt runtime (once per attempt), never during DAG parsing. Side effects or validation errors inside decorated functions now run at task execution time (and again on retries).

### 3. Configure operator attributes via arguments

Pass Airflow kwargs (`retries`, `retry_delay`, `task_id`, `pool`, etc.) directly to `@sql.*(...)` or via `.override(...)` instead of mutating attributes on the returned object.

### 4. Reserved Airflow context parameter names

Per Airflow's `DecoratedOperator`, parameters named after Airflow context keys (e.g., `ds`, `ti`, `params`) cannot declare non-`None` defaults on decorated functions.

## Security & Execution Model

### SQL Trust Boundary

Raw SQL predicates (`where`, `delete_where`, `update_where`) are trusted DAG-authored SQL fragments rather than end-user inputs. By contrast, `lookback_where` restricts templated date and timestamp macros to an explicit allowlist (`ds`, `prev_ds`, `next_ds`, `yesterday_ds`, `tomorrow_ds`, `ds_nodash`, `prev_ds_nodash`, `next_ds_nodash`, `ts`, `ts_nodash`, `logical_date`, `data_interval_start`, `data_interval_end`, and `macros.ds_add(ds, <offset>)`), and cursor-aware `lookback_where` applies the same strict column identifier validation while rejecting SQL injection syntax (`'`, `"`, `` ` ``, `;`, `--`, `/*`) and control characters in string cursor literals.

### Cross-Database Memory Considerations

Cross-database `@sql.*` decorators (such as `@sql.extract_and_load` and `@sql.extract_and_merge`) materialize intermediate query results as pandas DataFrames in worker memory. For large datasets, prefer GCS-staged transfer operators (`BigQueryToPostgresOperator` and `PostgresToBigQueryOperator`).

### Bounded Async Metadata I/O

For independent, short-lived metadata lookups (schema introspection, table existence checks, and schema catalog resolution), `airsql.async_metadata` overlaps I/O using per-connection concurrency caps (`max_concurrency_per_conn`, default `4`) plus an optional global cap (`max_total_concurrency`) acquired in strict `conn_sem` → `global_sem` order to avoid head-of-line starvation. Synchronous hooks are offloaded onto a bounded `ThreadPoolExecutor` so the event loop never blocks, and error messages pass through `redact_secret_text()`. This layer never replaces Airflow deferrable triggers (`BigQueryInsertJobTrigger`, `PostgresSqlSensorTrigger`, or watcher triggers) for long-running remote jobs. See [Bounded Async Metadata I/O](architecture/async-metadata.md).