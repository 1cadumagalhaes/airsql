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
| `source_uris` | `Sequence[str]` | Yes* | GCS URIs (`gs://...`) to load directly into BigQuery |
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

*Provide exactly one of `records` or `source_uris`. Explicit operator arguments override inherited `Table` attributes.

**Templated fields (`template_fields`)**: `('destination_table_id', 'records', 'source_uris')`.

## Deferrable Execution, Timeouts, and Recovery

Both operators support same-connection BigQuery deferral and Airflow 3.3+ task-state-store recovery (for both `records` and `source_uris` on `BigQueryLoadRecordsOperator`). See [BigQuery Deferrable Execution and Durable Recovery](../query/index.md#bigquery-deferrable-execution-and-durable-recovery) for the full design and upstream comparison.

- **Synchronous fallbacks**: `deferrable=False`, `dry_run=True`, and empty `records=[]` loads remain synchronous and never defer.
- **Deadlines and cancellation**: remaining deadline from `execution_timeout` / `job_timeout_ms` is carried across resume on a fresh worker; `cancel_on_kill` is forwarded to `BigQueryInsertJobTrigger` only when the installed `apache-airflow-providers-google` trigger accepts it.
- **Outlets**: when `emit_asset=True`, exactly one Airflow Asset outlet is emitted on final task success (zero on defer, error, cancel, or timeout).
- **Checkpoint safety**: only JSON primitives are persisted; raw `records` payloads and secret keys/patterns are rejected or excluded.
