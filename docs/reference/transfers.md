---
icon: lucide/arrow-right-left
description: "API reference for the transfer operators across BigQuery, PostgreSQL and Google Cloud Storage."
---

# Transfers API Reference

All transfer operators (`PostgresToGCSOperator`, `GCSToPostgresOperator`, `PostgresToBigQueryOperator`, `BigQueryToPostgresOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator`, `MultiTransferOperator`, and `MultiTransferWatcherSensor`) default to `emit_asset=True`:

- **Canonical asset URIs:** Table outlets emit `airsql://database/<conn_id>/<fq_table>` (matching `Table.as_asset()`) alongside storage URIs (`gs://...`, etc.). Transient staging URIs (`_airsql_xstg_*`, `_airsql_xjoin_*`) are stripped unconditionally from both inferred and explicit assets.
- **Write metrics and dry-run handling:** Real writes publish measured `operation`, `rows` (`rows_extracted` on `PostgresToGCSOperator`, `rows_loaded` on loads/writes), `duration`, and `bytes` to matching `outlet_events[asset].extra`. `dry_run=True`, `BigQueryLoadRecordsOperator(records=[])`, and failed, skipped, or dry-run items in `MultiTransferOperator` / `MultiTransferWatcherSensor` suppress AirSQL auto-outlets while preserving explicit user-supplied `outlets`.
- **Optional OpenLineage facets:** When `airsql[openlineage]` is installed, transfer operators lazily extract OpenLineage `Dataset` and `SchemaDatasetFacet` metadata without importing `openlineage` at DAG parse time.

See the [Transfers Guide](../usage/transfers/index.md) and [Core Concepts](../core-concepts.md#asset-lineage-write-metrics-and-dry-run-semantics) for full URI, write-metric, and migration details.

## PostgresToGCSOperator

::: airsql.transfers.postgres_gcs.PostgresToGCSOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## GCSToPostgresOperator

::: airsql.transfers.gcs_postgres.GCSToPostgresOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## PostgresToBigQueryOperator

::: airsql.transfers.postgres_bigquery.PostgresToBigQueryOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryToPostgresOperator

::: airsql.transfers.bigquery_postgres.BigQueryToPostgresOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryCopyTableOperator

::: airsql.transfers.bigquery_ops.BigQueryCopyTableOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryLoadRecordsOperator

::: airsql.transfers.bigquery_ops.BigQueryLoadRecordsOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## MultiTransferOperator

::: airsql.transfers.multi.MultiTransferOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## MultiTransferCheckpointError

::: airsql.transfers.multi.MultiTransferCheckpointError
    options:
      show_root_heading: false
      show_source: false
      members: false

## CheckpointPlanMismatchError

::: airsql.transfers.multi.CheckpointPlanMismatchError
    options:
      show_root_heading: false
      show_source: false
      members: false

## AmbiguousNonIdempotentRetryError

::: airsql.transfers.multi.AmbiguousNonIdempotentRetryError
    options:
      show_root_heading: false
      show_source: false
      members: false

## MultiTransferTaskGroup

::: airsql.transfers.watcher.MultiTransferTaskGroup
    options:
      show_root_heading: false
      show_source: false
      members: false

## MultiTransferWatcherSensor

::: airsql.transfers.watcher.MultiTransferWatcherSensor
    options:
      show_root_heading: false
      show_source: false
      members: false

## MultiTransferWatcherTrigger

::: airsql.transfers.watcher.MultiTransferWatcherTrigger
    options:
      show_root_heading: false
      show_source: false
      members: false

## MultiTransferExecutionMode

::: airsql.transfers.watcher.MultiTransferExecutionMode
    options:
      show_root_heading: false
      show_source: false
      members: false

## build_multi_transfer

::: airsql.transfers.watcher.build_multi_transfer
    options:
      show_root_heading: false
      show_source: false
      members: false

## LoadReaderSafeReplace

::: airsql.modes.LoadReaderSafeReplace
    options:
      show_root_heading: false
      show_source: false
      members: false

## ConcurrentSnapshotReplaceError

::: airsql.modes.ConcurrentSnapshotReplaceError
    options:
      show_root_heading: false
      show_source: false
      members: false

## lookback_where

Prefer stateless interval-based `lookback_where(column, start_date=..., end_date=...)` or `lookback_days=...` whenever source data aligns with Airflow intervals. When cross-run watermark state is needed, pass opt-in cursor parameters (`cursor` as a `CursorWindow`, `CursorRecord`, or `CursorSpec`, plus optional `store`, `tie_column`, `tie_value`, and `inclusive`)—see [Core Concepts](../core-concepts.md#durable-incremental-cursors-and-lookback) and [Operators API Reference](operators.md#durable-incremental-cursors-airsqlcursors).

::: airsql.transfers._common.lookback_where
    options:
      show_root_heading: false
      show_source: false
      members: false

## load_arrow_to_postgres

::: airsql.transfers._pg_copy.load_arrow_to_postgres
    options:
      show_root_heading: false
      show_source: false
      members: false

## PostgresArrowCopyWriter

::: airsql.transfers._pg_copy.PostgresArrowCopyWriter
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryStorageArrowReader

::: airsql.transfers._bq_storage_read.BigQueryStorageArrowReader
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryStorageReadConfig

::: airsql.transfers._bq_storage_read.BigQueryStorageReadConfig
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryReadSessionInfo

::: airsql.transfers._bq_storage_read.BigQueryReadSessionInfo
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryStorageReadError

::: airsql.transfers._bq_storage_read.BigQueryStorageReadError
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryStoragePermissionError

::: airsql.transfers._bq_storage_read.BigQueryStoragePermissionError
    options:
      show_root_heading: false
      show_source: false
      members: false

## BigQueryStorageUnsupportedTableError

::: airsql.transfers._bq_storage_read.BigQueryStorageUnsupportedTableError
    options:
      show_root_heading: false
      show_source: false
      members: false

## BoundedArrowBatchQueue

::: airsql.transfers._arrow.BoundedArrowBatchQueue
    options:
      show_root_heading: false
      show_source: false
      members: false

## ArrowTransportConfig

::: airsql.transfers._arrow.ArrowTransportConfig
    options:
      show_root_heading: false
      show_source: false
      members: false

## ArrowStreamStats

::: airsql.transfers._arrow.ArrowStreamStats
    options:
      show_root_heading: false
      show_source: false
      members: false

## ArrowSchemaDriftError

::: airsql.transfers._arrow.ArrowSchemaDriftError
    options:
      show_root_heading: false
      show_source: false
      members: false

## stream_arrow_batches

::: airsql.transfers._arrow.stream_arrow_batches
    options:
      show_root_heading: false
      show_source: false
      members: false