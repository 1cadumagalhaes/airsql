---
icon: lucide/arrow-right-left
description: "Referência da API para os operadores de transferência entre BigQuery, PostgreSQL e Google Cloud Storage."
---

# Referência da API de Transferências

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
