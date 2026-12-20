---
description: "Copy BigQuery tables directly or load Python records and GCS URIs into BigQuery with Table metadata inheritance."
---

# BigQuery Copy & Load

`BigQueryCopyTableOperator` copies one or more BigQuery tables directly inside BigQuery, and `BigQueryLoadRecordsOperator` loads in-memory Python record sequences or GCS URIs into a BigQuery table.

## BigQueryCopyTableOperator

```python
from airsql import Table
from airsql.transfers import BigQueryCopyTableOperator

src = Table(
    conn_id='bigquery_conn',
    table_name='p1.raw.events',
    location='EU',
    db_type='bigquery',
)
dst = Table(
    conn_id='bigquery_conn',
    table_name='p1.mart.events',
    location='EU',
    db_type='bigquery',
)

copy_task = BigQueryCopyTableOperator(
    task_id='copy_events',
    source_tables=[src],
    destination_table=dst,
    write_disposition='WRITE_TRUNCATE',
)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `source_tables` | `Table \| str \| Sequence[Table \| str]` | Yes | One or more BigQuery source tables |
| `destination_table` | `Table \| str` | Yes | Destination BigQuery table |
| `gcp_conn_id` | `str \| None` | No | Inherits `destination_table.conn_id`, then first `Table` in `source_tables`, else `'google_cloud_default'` |
| `location` | `str \| None` | No | Inherits `destination_table.location`, then unique `Table.location` across `source_tables`, else connection `extra.location` → `'us-central1'` |
| `write_disposition` | `str` | No | `WRITE_TRUNCATE`, `WRITE_APPEND`, or `WRITE_EMPTY` (default: `'WRITE_TRUNCATE'`) |
| `create_disposition` | `str` | No | `CREATE_IF_NEEDED` or `CREATE_NEVER` (default: `'CREATE_IF_NEEDED'`) |
| `emit_asset` | `bool` | No | Emit Airflow Asset `inlets`/`outlets` (default: `True`) |
| `dry_run` | `bool` | No | Simulate without executing BigQuery copy job (default: `False`) |
| `job_timeout_ms` | `int \| None` | No | BigQuery job timeout in milliseconds |
| `deferrable` | `bool` | No | Release the Airflow worker slot using `BigQueryInsertJobTrigger` (default: `False`) |
| `durable` | `bool` | No | Enable Airflow 3.3+ task-state-store checkpointing and deterministic job ID reconciliation (default: `True`) |
| `poll_interval` | `float` | No | Trigger polling interval in seconds when `deferrable=True` (default: `4.0`) |
| `cancel_on_kill` | `bool` | No | Cancel the remote BigQuery job on kill or timeout (default: `True`) |

**Templated fields (`template_fields`)**: `('source_table_ids', 'destination_table_id')`.

## BigQueryLoadRecordsOperator

```python
from airsql import Table
from airsql.enums import PartitionType
from airsql.transfers import BigQueryLoadRecordsOperator

dst = Table(
    conn_id='bigquery_conn',
    table_name='analytics.events',
    location='EU',
    schema_fields=[
        {'name': 'id', 'type': 'INT64', 'mode': 'REQUIRED'},
        {'name': 'event_date', 'type': 'DATE'},
    ],
    partition_by='event_date',
    partition_type=PartitionType.DAY,
    cluster_by=['id'],
    db_type='bigquery',
)

load_task = BigQueryLoadRecordsOperator(
    task_id='load_events',
    destination_table=dst,
    records=[{'id': 1, 'event_date': '2026-01-15'}],
)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `destination_table` | `Table \| str` | Yes | Destination BigQuery table |
| `records` | `Sequence[Mapping] \| XComArg \| str` | Yes* | In-memory record list (or Jinja/XCom reference) |
| `source_uris` | `ObjectStoragePath \| Sequence[str \| ObjectStoragePath]` | Yes* | GCS URIs (`gs://...`/`gcs://...`) or `ObjectStoragePath` value(s) to load into BigQuery |
| `source_paths` | `ObjectStoragePath \| str \| Path \| Sequence[...]` | Yes* | Portable source path(s) (normalized into `source_uris`; mutually exclusive with `records` and `source_uris`) |
| `storage_conn_id` | `str \| None` | No | Airflow connection ID resolved lazily at runtime for `ObjectStoragePath` / non-GCS sources when not embedded |
| `source_format` | `str` | No | BigQuery source format (default: `'NEWLINE_DELIMITED_JSON'`) |
| `gcp_conn_id` | `str \| None` | No | Inherits `destination_table.conn_id` when `Table`, else `'google_cloud_default'` |
| `location` | `str \| None` | No | Inherits `destination_table.location`, else connection `extra.location` → `'us-central1'` |
| `schema_fields` | `Sequence[Mapping]` | No | Inherits `destination_table.schema_fields` when omitted |
| `partition_by` | `str \| None` | No | Inherits `destination_table.partition_by` when omitted |
| `partition_type` | `str \| None` | No | Inherits `destination_table.partition_type.value` when omitted, else `'DAY'` |
| `cluster_fields` | `Sequence[str] \| None` | No | Inherits `destination_table.cluster_by` when omitted |
| `write_disposition` | `str` | No | `WRITE_TRUNCATE`, `WRITE_APPEND`, or `WRITE_EMPTY` (default: `'WRITE_TRUNCATE'`) |
| `create_disposition` | `str` | No | `CREATE_IF_NEEDED` or `CREATE_NEVER` (default: `'CREATE_IF_NEEDED'`) |
| `emit_asset` | `bool` | No | Emit Airflow Asset `inlets`/`outlets` (default: `True`) |
| `dry_run` | `bool` | No | Simulate without executing BigQuery load job (default: `False`) |
| `job_timeout_ms` | `int \| None` | No | BigQuery job timeout in milliseconds |
| `deferrable` | `bool` | No | Release the Airflow worker slot using `BigQueryInsertJobTrigger` (default: `False`) |
| `durable` | `bool` | No | Enable Airflow 3.3+ task-state-store checkpointing and deterministic job ID reconciliation (default: `True`) |
| `poll_interval` | `float` | No | Trigger polling interval in seconds when `deferrable=True` (default: `4.0`) |
| `cancel_on_kill` | `bool` | No | Cancel the remote BigQuery job on kill or timeout (default: `True`) |

*Provide exactly one of `records`, `source_uris`, or `source_paths`. Explicit operator arguments override inherited `Table` attributes.

**Templated fields (`template_fields`)**: `('destination_table_id', 'records', 'source_uris')`. (`source_paths` is normalized into `source_uris` at initialization.)

## Portable Paths with `ObjectStoragePath`

`airsql.File` remains for SQL templates, while `airflow.sdk.ObjectStoragePath` is the portable boundary for transfer file I/O.

- **Native GCS URI loads**: `gs://` and `gcs://` sources (without a custom attached `fsspec` filesystem or extra storage options) keep native BigQuery `load_table_from_uri` jobs with `deferrable=True` and `durable=True` support. `gcs://` is normalized to `gs://`, embedded `conn_id@` authorities are stripped from `Asset` URIs and fingerprints, and the native BigQuery load uses `gcp_conn_id`.
- **Non-GCS streaming loads**: `file://`, `s3://`, `abfs://`, and other non-GCS schemes expand wildcards and stream via `load_table_from_file`. Multi-file non-GCS loads apply `write_disposition`/`create_disposition` on file `0`, then run subsequent files synchronously with `WRITE_APPEND`/`CREATE_IF_NEEDED` (each tracked under `phase_key=f'file_{idx}'`). Setting `deferrable=True` with multiple expanded non-GCS files raises `ValueError`.
- **No mixed loads**: mixing native GCS URIs and non-GCS paths in one load raises `ValueError`; templated lists defer this validation until runtime render.
- **Asset inlets**: schemeless, relative, or pure-template `source_paths` strings (without `://`) skip automatic `Asset` inlet inference at DAG-parse time to avoid resolving the host CWD.

```python
from airflow.sdk import ObjectStoragePath
from airsql.transfers import BigQueryLoadRecordsOperator

# Native GCS load (supports deferrable=True and durable=True)
gcs_load = BigQueryLoadRecordsOperator(
    task_id='load_gcs_path',
    destination_table='analytics.events',
    source_uris=ObjectStoragePath('gs://data-bucket/events/{{ ds }}/*.jsonl'),
    deferrable=True,
)

# Portable S3 streaming load via load_table_from_file
s3_load = BigQueryLoadRecordsOperator(
    task_id='load_s3_path',
    destination_table='analytics.events',
    source_paths='s3://analytics-bucket/events/{{ ds }}/events.jsonl',
    storage_conn_id='aws_default',
)
```

### Supported URI Schemes and Provider Extras

| Scheme(s) | Provider & Filesystem | Install / Extra |
|-----------|-----------------------|-----------------|
| `file` | Built-in `fsspec` (`LocalFileSystem`) | No extra cloud provider required |
| `gs`, `gcs` | `apache-airflow-providers-google` + `gcsfs` | `uv add "airsql[google]"` (or `pip install "airsql[google]"`) — native BigQuery URI load |
| `s3`, `s3a` | `apache-airflow-providers-amazon` + `s3fs` | `uv add apache-airflow-providers-amazon s3fs` (or `pip install "apache-airflow-providers-amazon[s3fs]"`) |
| `abfs`, `abfss`, `wasb`, `wasbs`, `az` | `apache-airflow-providers-microsoft-azure` + `adlfs` | `uv add apache-airflow-providers-microsoft-azure adlfs` (or `pip install "apache-airflow-providers-microsoft-azure" adlfs`) |
| `memory` | Built-in `fsspec` (`MemoryFileSystem`) | Register via `airflow.sdk.io.attach('memory', fs=MemoryFileSystem())` |

If a required provider or filesystem package is missing at runtime, AirSQL raises `MissingStorageProviderError` (a subclass of `ImportError`) with the exact install command.

## Deferrable Execution, Timeouts, and Recovery

Both operators support same-connection BigQuery deferral and Airflow 3.3+ task-state-store recovery (for both `records` and `source_uris` on `BigQueryLoadRecordsOperator`). See [BigQuery Deferrable Execution and Durable Recovery](../query/index.md#bigquery-deferrable-execution-and-durable-recovery) for the full design and upstream comparison.

- **Synchronous fallbacks**: `deferrable=False`, `dry_run=True`, and empty `records=[]` loads remain synchronous and never defer.
- **Deadlines and cancellation**: remaining deadline from `execution_timeout` / `job_timeout_ms` is carried across resume on a fresh worker; `cancel_on_kill` is forwarded to `BigQueryInsertJobTrigger` only when the installed `apache-airflow-providers-google` trigger accepts it.
- **Outlets**: when `emit_asset=True`, exactly one Airflow Asset outlet is emitted on final task success (zero on defer, error, cancel, or timeout).
- **Checkpoint safety**: only JSON primitives are persisted; raw `records` payloads and secret keys/patterns are rejected or excluded.
