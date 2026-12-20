---
description: "Load CSV, JSONL or Parquet files from Google Cloud Storage straight into a PostgreSQL table."
---

# GCS to PostgreSQL

Import data from Google Cloud Storage files directly into PostgreSQL tables.

## Operator Usage

```python
from airsql.transfers import GCSToPostgresOperator

import_data = GCSToPostgresOperator(
    task_id='gcs_to_pg_import',
    bucket_name='data-bucket',
    object_name='exports/users.jsonl',
    target_table_name='staging.import_table',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `target_table_name` | `str` | Yes | PostgreSQL table (schema.table) |
| `bucket_name` | `str \| None` | No* | GCS bucket name (legacy GCS interface; mutually exclusive with `source_path`) |
| `object_name` | `str \| Sequence[str] \| None` | No* | GCS object path(s) (legacy GCS interface; mutually exclusive with `source_path`) |
| `source_path` | `ObjectStoragePath \| str \| Path \| Sequence[...]` | No* | Portable source path(s) (templated; mutually exclusive with `bucket_name`/`object_name`) |
| `storage_conn_id` | `str \| None` | No | Airflow connection ID resolved lazily at runtime for `source_path` when not embedded in the path |
| `postgres_conn_id` | `str` | Yes | PostgreSQL connection ID |
| `gcp_conn_id` | `str` | No | GCP connection ID |
| `conflict_columns` | `Sequence[str]` | No | Columns for upsert conflict resolution |
| `replace` | `bool` | No | Replace table content (default: `False`; legacy `TRUNCATE` when `replace_mode` is `None` or `'truncate'`) |
| `replace_mode` | `Literal['truncate', 'reader_safe'] \| None` | No | Full snapshot replace strategy (keyword-only; default: `None` → `'truncate'`; requires `replace=True`) |
| `replace_writer_lock` | `Literal['serialize', 'fail_fast'] \| None` | No | Concurrent-writer handling for `replace_mode='reader_safe'` (keyword-only; default: `None` → `'serialize'`) |
| `allow_empty_snapshot` | `bool \| None` | No | Allow a valid empty source to clear the target in `replace_mode='reader_safe'` (keyword-only; default: `None` → `True`) |
| `delete_where` | `str` | No | SQL `WHERE` predicate for delete-insert strategy |
| `partition_column` | `str` | No | Column for day-bucket partition swap (`DATE`, `TIMESTAMP`, `TIMESTAMPTZ`) |
| `create_if_missing` | `bool` | No | Create table if missing (default: `False`) |
| `create_if_empty` | `bool` | No | Create empty table if source empty (default: `False`) |
| `evolve_schema` | `bool` | No | Add missing columns to an existing target table (default: `False`) |
| `primary_key` | `Sequence[str]` | No | Primary key columns when creating a table |
| `update_where` | `str` | No | Optional `WHERE` predicate on `ON CONFLICT DO UPDATE` |
| `lock_timeout` | `int \| str` | No | PostgreSQL `lock_timeout` for the session |
| `statement_timeout` | `int \| str` | No | PostgreSQL `statement_timeout` for the session |
| `grant_table_privileges` | `bool` | No | Opt-in grant `ALL` privileges to `PUBLIC` (default: `False`) |
| `audit_cols_to_exclude` | `Iterable[str]` | No | Audit columns excluded from upsert updates |
| `source_schema` | `Mapping[str, str]` | No | Source column types for type coercion |
| `postgres_type_overrides` | `Mapping[str, str]` | No | Per-column PostgreSQL type hints used when creating destination tables |
| `batch_size` | `int` | No | Rows read and loaded per batch for append/replace imports (default: `50000`) |
| `emit_asset` | `bool` | No | Emit Airflow Asset `inlets`/`outlets` (default: `True`) |
| `dry_run` | `bool` | No | Simulate without writing (default: `False`) |

Supported file formats are `parquet`, `csv`, and `jsonl` (Avro files are rejected).

*Provide either `source_path` or both `bucket_name` and `object_name`.

## Portable Paths with `ObjectStoragePath`

`airsql.File` remains for SQL templates, while `airflow.sdk.ObjectStoragePath` is the portable boundary for transfer file I/O. Pass `source_path` to read from local filesystems, S3, Azure, in-memory filesystems, or GCS through a single interface. Legacy `bucket_name`/`object_name` remain fully supported for GCS.

### Examples

```python
from airflow.sdk import ObjectStoragePath
from airsql.transfers import GCSToPostgresOperator

# Local filesystem
local_load = GCSToPostgresOperator(
    task_id='local_to_pg',
    source_path=ObjectStoragePath('file:///data/exports/users.parquet'),
    target_table_name='staging.users',
    postgres_conn_id='postgres_default',
)

# S3 with Airflow conn_id and Jinja templating (resolved at runtime)
s3_load = GCSToPostgresOperator(
    task_id='s3_to_pg',
    source_path='s3://analytics-bucket/exports/{{ ds }}/events.jsonl',
    storage_conn_id='aws_default',
    target_table_name='staging.events',
    postgres_conn_id='postgres_default',
)

# GCS (keeps native GCSHook when no custom fsspec filesystem is attached)
gcs_load = GCSToPostgresOperator(
    task_id='gcs_to_pg_path',
    source_path=ObjectStoragePath('gs://data-bucket/exports/users.csv'),
    gcp_conn_id='google_cloud_default',
    target_table_name='staging.users',
    postgres_conn_id='postgres_default',
)
```

### Supported URI Schemes and Provider Extras

| Scheme(s) | Provider & Filesystem | Install / Extra |
|-----------|-----------------------|-----------------|
| `file` | Built-in `fsspec` (`LocalFileSystem`) | No extra cloud provider required |
| `gs`, `gcs` | `apache-airflow-providers-google` + `gcsfs` | `uv add "airsql[google]"` (or `pip install "airsql[google]"`) — native GCS hook & BigQuery URI load |
| `s3`, `s3a` | `apache-airflow-providers-amazon` + `s3fs` | `uv add apache-airflow-providers-amazon s3fs` (or `pip install "apache-airflow-providers-amazon[s3fs]"`) |
| `abfs`, `abfss`, `wasb`, `wasbs`, `az` | `apache-airflow-providers-microsoft-azure` + `adlfs` | `uv add apache-airflow-providers-microsoft-azure adlfs` (or `pip install "apache-airflow-providers-microsoft-azure" adlfs`) |
| `memory` | Built-in `fsspec` (`MemoryFileSystem`) | Register via `airflow.sdk.io.attach('memory', fs=MemoryFileSystem())` |

!!! note "Lazy resolution, missing providers, and Asset inference"
    - **Parse-time laziness**: AirSQL strips embedded `conn_id@` authorities at DAG-parse time and resolves connections and cloud filesystems lazily at runtime.
    - **`MissingStorageProviderError`**: If a scheme's provider or filesystem package is missing at runtime, AirSQL raises `MissingStorageProviderError` (a subclass of `ImportError`) with the exact install command.
    - **Native GCS fast path**: Single-bucket `gs://`/`gcs://` loads sharing one effective connection keep the native `GCSHook` path whenever no custom `fsspec` filesystem or extra storage options are attached.
    - **Automatic `Asset` inlets**: Schemeless, relative, or pure-template strings (without `://`) skip automatic `Asset` inference at DAG-parse time to avoid resolving the host working directory.

## Examples

### Basic Import

```python
import_task = GCSToPostgresOperator(
    task_id='import_data',
    bucket_name='data-bucket',
    object_name='exports/users.csv',
    target_table_name='staging.users',
    postgres_conn_id='postgres_default',
)
```

### JSONL Import

```python
import_task = GCSToPostgresOperator(
    task_id='import_jsonl',
    bucket_name='data-bucket',
    object_name='exports/events.jsonl',
    target_table_name='staging.events',
    postgres_conn_id='postgres_default',
)
```

### Parquet Import

```python
import_task = GCSToPostgresOperator(
    task_id='import_parquet',
    bucket_name='data-bucket',
    object_name='exports/data.parquet',
    target_table_name='warehouse.data',
    postgres_conn_id='postgres_default',
)
```

### With Upsert

Upserts use `conflict_columns` to identify existing rows. AirSQL stages incoming
rows in a temporary PostgreSQL table, then runs one set-based
`INSERT ... SELECT ... ON CONFLICT` statement against the target table.

```python
import_task = GCSToPostgresOperator(
    task_id='upsert_data',
    bucket_name='data-bucket',
    object_name='exports/user_updates.parquet',
    target_table_name='public.users',
    postgres_conn_id='postgres_default',
    conflict_columns=['id'],
)
```

If the incoming file contains duplicate conflict keys, AirSQL keeps the last row
before loading the staging table. This avoids PostgreSQL's
`ON CONFLICT DO UPDATE command cannot affect row a second time` error while
matching the previous practical last-write-wins behavior.

### Replace Table

```python
import_task = GCSToPostgresOperator(
    task_id='replace_table',
    bucket_name='data-bucket',
    object_name='exports/full_export.jsonl',
    target_table_name='warehouse.full_data',
    postgres_conn_id='postgres_default',
    replace=True,
)
```

### Create Table If Missing

```python
import_task = GCSToPostgresOperator(
    task_id='import_or_create',
    bucket_name='data-bucket',
    object_name='exports/new_table.csv',
    target_table_name='staging.new_table',
    postgres_conn_id='postgres_default',
    create_if_missing=True,
)
```

### Create If Empty Source

```python
import_task = GCSToPostgresOperator(
    task_id='import_empty',
    bucket_name='data-bucket',
    object_name='exports/might_be_empty.csv',
    target_table_name='staging.data',
    postgres_conn_id='postgres_default',
    create_if_empty=True,
)
```

### With Source Schema

```python
import_task = GCSToPostgresOperator(
    task_id='import_with_schema',
    bucket_name='data-bucket',
    object_name='exports/data.parquet',
    target_table_name='public.data',
    postgres_conn_id='postgres_default',
    source_schema={'id': 'INTEGER', 'amount': 'FLOAT', 'created_at': 'TIMESTAMP'},
)
```

### With PostgreSQL Type Overrides

Use `postgres_type_overrides` to force specific column types when
`create_if_missing` or `create_if_empty` needs to build the target table.

```python
import_task = GCSToPostgresOperator(
    task_id='import_with_type_hints',
    bucket_name='data-bucket',
    object_name='exports/data.parquet',
    target_table_name='public.data',
    postgres_conn_id='postgres_default',
    create_if_missing=True,
    source_schema={
        'followers_count': 'INT64',
        'account_views_count': 'INT64',
    },
    postgres_type_overrides={
        'followers_count': 'BIGINT',
        'account_views_count': 'BIGINT',
    },
)
```

### Dry Run

```python
import_task = GCSToPostgresOperator(
    task_id='test_import',
    bucket_name='data-bucket',
    object_name='exports/large_file.parquet',
    target_table_name='staging.test',
    postgres_conn_id='postgres_default',
    dry_run=True,
)
```

## How It Works

1. Downloads file from GCS
2. Detects format from file extension (csv, jsonl, parquet, avro)
3. Reads data into pandas DataFrame
4. Coerces column types to match PostgreSQL schema
5. Handles JSON columns automatically
6. Inserts, replaces, partition-exchanges, or upserts data into PostgreSQL

AirSQL streams writes to PostgreSQL using PostgreSQL `COPY` (`COPY FROM STDIN` via psycopg3) instead of relying on `pandas.to_sql` or row-by-row insertion for critical load paths. This preserves nullable integers, booleans, floats, and PyArrow-backed scalar values when loading Parquet, CSV, or JSONL files into PostgreSQL columns.

## Supported Formats

| Format | Extension | Use Case |
|--------|-----------|----------|
| CSV | `.csv` | Simple tabular data |
| JSONL | `.jsonl` | Nested data, JSON columns |
| Parquet | `.parquet` | Columnar storage, analytics |
| Avro | `.avro` | Schema evolution support |

Format is auto-detected from filename.

## Upsert Mode

Use conflict columns for merge/upsert:

```python
import_task = GCSToPostgresOperator(
    task_id='merge_updates',
    bucket_name='data-bucket',
    object_name='updates/products.csv',
    target_table_name='public.products',
    postgres_conn_id='postgres_default',
    conflict_columns=['sku'],
    # Only update these columns on conflict
)
```

Upsert mode is optimized for larger batches:

1. Rows are streamed into a temporary staging table using PostgreSQL `COPY`.
2. AirSQL deduplicates staging rows in SQL with `DISTINCT ON` by `conflict_columns` (keeping the last row in load order) and inserts into the target table with `ON CONFLICT`.
3. Existing rows are only updated when selected values are actually different.

For unchanged rows, AirSQL adds an `IS DISTINCT FROM` guard to avoid unnecessary
physical updates. This reduces WAL, dead tuples, index churn, and autovacuum work
on large PostgreSQL tables.

Generated SQL is equivalent to:

```sql
CREATE TEMP TABLE _upsert_target_xxx
(LIKE target INCLUDING DEFAULTS)
ON COMMIT DROP;

INSERT INTO target AS target (id, name, updated_at)
SELECT staging.id, staging.name, staging.updated_at
FROM _upsert_target_xxx AS staging
ON CONFLICT (id) DO UPDATE SET
    name = EXCLUDED.name,
    updated_at = EXCLUDED.updated_at
WHERE (target.name, target.updated_at)
IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.updated_at);
```

## Reader-Safe Full Snapshot Replacement

Legacy `replace=True` runs `TRUNCATE`, which takes an `AccessExclusiveLock` on the target and blocks concurrent readers (and waits for them) for the duration of the truncate. `replace_mode='reader_safe'` replaces the full target snapshot without any `AccessExclusiveLock` and without target DDL, so readers keep querying the previous snapshot until the new one is committed atomically.

```python
import_task = GCSToPostgresOperator(
    task_id='replace_table_reader_safe',
    bucket_name='data-bucket',
    object_name='exports/full_export.parquet',
    target_table_name='warehouse.full_data',
    postgres_conn_id='postgres_default',
    replace=True,
    replace_mode='reader_safe',
    replace_writer_lock='serialize',
    allow_empty_snapshot=True,
)
```

### How It Works

1. **Preflight schema validation** — validates the source columns against the existing target table before any staging or locking.
2. **Transaction-scoped advisory lock** — takes a 64-bit OID advisory lock (`pg_advisory_xact_lock` for `'serialize'`, `pg_try_advisory_xact_lock` for `'fail_fast'`) so concurrent snapshot replaces targeting the same table are coordinated.
3. **Temporary staging table** — `CREATE TEMP TABLE ... ON COMMIT DROP AS SELECT <matched_cols> FROM target WITH NO DATA` defines the staging shape from the target columns, then streams the source rows via `COPY` while the target only holds `AccessShareLock` (reader-compatible).
4. **Short atomic swap** — inside a single transaction, `DELETE FROM target` followed by `INSERT INTO target (...) SELECT ... FROM temp`. This takes only `RowExclusiveLock` on the target, which does not conflict with reader `AccessShareLock`.

No `TRUNCATE`, rename, drop, partition swap, or target DDL is ever executed. This preserves the table OID, dependent views, grants, secondary indexes, and partitioned table structure. AirSQL never silently escalates to blocking DDL.

### Legacy Flag Combinations and Migration

| Flags | Behavior | Migration target |
|-------|----------|------------------|
| `replace=False` (default) | `LoadAppend()` (unchanged) | No change |
| `replace=True` / `replace=True, replace_mode='truncate'` | `LoadReplace()` (`TRUNCATE`, `AccessExclusiveLock`, unchanged) | Add `replace_mode='reader_safe'` to drop the exclusive lock |
| `replace=True, replace_mode='reader_safe'` | `LoadReaderSafeReplace` (no `AccessExclusiveLock`, no target DDL) | Target state |
| `replace_mode` with `replace=False` | `ValueError` | Keep `replace=True` alongside `replace_mode` |
| `replace_writer_lock` / `allow_empty_snapshot` without `replace_mode='reader_safe'` | `ValueError` | Only pass them with `replace_mode='reader_safe'` |
| `replace_mode='reader_safe'` + `conflict_columns` / `delete_where` / `partition_column` | `ValueError` (mutually exclusive) | Pick either reader-safe replace or the other strategy |
| `replace_mode='reader_safe'` + `create_if_missing` / `create_if_empty` / `evolve_schema` | `ValueError` (target DDL prohibited) | Pre-create/evolve the table outside the reader-safe replace |

### Empty Snapshot vs Missing or Invalid Input

When `allow_empty_snapshot=True` (the default for `replace_mode='reader_safe'`), a **valid empty** snapshot clears the target transactionally:

- 0-row Parquet with matching schema
- Header-only CSV with matching schema
- 0-byte JSONL when `source_schema` is provided

Missing or invalid input is **rejected and the target stays untouched**:

- Missing object / unmatched wildcard → `FileNotFoundError`
- 0-byte CSV, even with `source_schema` → `ValueError`
- 0-byte JSONL without `source_schema` → `ValueError`
- Mismatched or incompatible empty schema → `ValueError`
- Valid empty source with `allow_empty_snapshot=False` → `ValueError`

!!! warning "Behavioral difference from legacy `replace=True`"
    Legacy `replace=True` (`TRUNCATE`) treats an empty source as a no-op and leaves existing rows untouched. In `replace_mode='reader_safe'`, a valid empty snapshot replaces the target with 0 rows by default. Set `allow_empty_snapshot=False` to reject empty snapshots during migration if you rely on the old behavior.

### Concurrent Writers

- `replace_writer_lock='serialize'` (default) — queues on `pg_advisory_xact_lock` and respects `lock_timeout`.
- `replace_writer_lock='fail_fast'` — uses `pg_try_advisory_xact_lock` and raises `ConcurrentSnapshotReplaceError` immediately, before any staging I/O.

### Foreign Keys, Triggers, and Sequences

**Foreign keys**

- Child target: PostgreSQL validates parent keys on insert, so a dangling reference rolls back the replace.
- Parent target referenced by `NO ACTION`: the transactional `DELETE` fails with `ForeignKeyViolation` and rolls back.
- `DEFERRABLE INITIALLY DEFERRED`: passes when referenced keys remain in the new snapshot; fails on commit when they are removed.
- `ON DELETE CASCADE` warning: the transactional `DELETE` cascades child deletions even if the same parent key is reinserted by the snapshot.

**Triggers**

- `BEFORE`/`AFTER DELETE` and `BEFORE`/`AFTER INSERT` triggers fire once on the target (never on the staging table).
- `BEFORE`/`AFTER TRUNCATE` triggers never fire.
- An all-suppressing `BEFORE INSERT` trigger (`RETURN NULL`) aborts and rolls back the replace when staged rows > 0.

**Sequences**

- `SERIAL` / `GENERATED BY DEFAULT AS IDENTITY` columns omitted from the input are never reset and advance exactly `N` (not `2*N`) for `N` inserted rows.
- Explicit IDs are inserted verbatim without advancing or resetting the sequence.

### Partitioned Targets

Works on existing `PARTITION BY RANGE` targets via transactional `DELETE + INSERT`, preserving the parent and child partition OIDs. No detach, attach, or rename DDL is executed.

### Benchmark and Operational Trade-offs vs `TRUNCATE`

Measured on PostgreSQL 16 with a 20,000-row table with a primary key and a secondary index, under continuous concurrent reads:

| Metric | `replace_mode='reader_safe'` | Legacy `replace=True` (`TRUNCATE`) |
|--------|------------------------------|------------------------------------|
| `AccessExclusiveLock` duration | `0.0 ms` (`0` sightings) | `497.3 ms` (`87` sightings) |
| Reader p95 / max latency | `17.2 ms` / `24.6 ms` (`121` queries, `0` errors) | `47.5 ms` / `498.9 ms` (`36` queries, `0` errors) |
| WAL generated | `6,240,392` bytes (~`5.95 MiB`) | `4,049,536` bytes (~`3.86 MiB`) |
| Dead tuples created | `20,000` | `0` |
| Total load time | `975.0 ms` | `756.6 ms` |

Reader-safe replace trades some extra load time and WAL/dead-tuple volume for lock-free reads. For large or frequent snapshot replaces, tune autovacuum so it keeps up with the dead tuples produced, and size WAL/checkpoints for roughly 1.5x write amplification versus `TRUNCATE`.

## Type Coercion

Automatically coerces types between BigQuery and PostgreSQL:

| BigQuery | PostgreSQL |
|----------|------------|
| INTEGER | integer |
| FLOAT | double precision |
| BOOLEAN | boolean |
| STRING | text |
| TIMESTAMP | timestamptz |
| JSON | jsonb |

### PyArrow and Nullable Types

When loading Parquet or Arrow-backed data, pandas may expose values as nullable
extension dtypes or PyArrow scalar objects. AirSQL converts these values to
native Python scalars before writing to PostgreSQL, so `BIGINT`, `BOOLEAN`,
`DOUBLE PRECISION`, and nullable columns receive typed values rather than text.
