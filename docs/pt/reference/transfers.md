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
