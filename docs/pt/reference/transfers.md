---
icon: lucide/arrow-right-left
description: "Referência da API para os operadores de transferência entre BigQuery, PostgreSQL e Google Cloud Storage."
---

# Referência da API de Transferências

## Assets, Métricas de Escrita e OpenLineage

Todos os operadores de transferência (`PostgresToGCSOperator`, `GCSToPostgresOperator`, `PostgresToBigQueryOperator`, `BigQueryToPostgresOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator`, `MultiTransferOperator` e `MultiTransferWatcherSensor`) usam `emit_asset=True` por padrão:

- **URIs canônicas e filtragem de staging:** tabelas de destino emitem URIs `airsql://database/<conn_id>/<fq_table>` (idênticas a `Table.as_asset()`) junto a URIs de storage (como `gs://...`), filtrando incondicionalmente URIs transitórias (`_airsql_xstg_*` e `_airsql_xjoin_*`) tanto em ativos inferidos quanto explícitos.
- **Métricas em `outlet_events` e supressão em dry-run/no-op:** escritas reais publicam `operation`, `rows` (usando `rows_extracted` em `PostgresToGCSOperator` e `rows_loaded` nos demais), `duration` e `bytes` na entrada correspondente de `outlet_events[asset].extra`. Em `dry_run=True`, `BigQueryLoadRecordsOperator(records=[])` e itens falhos, ignorados ou em dry-run no `MultiTransferOperator` / `MultiTransferWatcherSensor`, os auto-outlets gerenciados pelo AirSQL são suprimidos enquanto `outlets` explícitos definidos por você são preservados.
- **OpenLineage sob demanda:** facets de esquema (`Dataset` + `SchemaDatasetFacet`) são extraídos de forma *lazy* apenas quando `airsql[openlineage]` está instalado, sem importações no parse da DAG.

Consulte também o [Guia de Transferências](../usage/transfers/index.md) e [Conceitos Fundamentais](../core-concepts.md).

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

Prefira `lookback_where(column, start_date=..., end_date=...)` ou `lookback_days=...` baseado em intervalos sem estado sempre que os dados de origem estiverem alinhados aos intervalos do Airflow. Quando for necessário estado de watermark entre execuções, passe os parâmetros *opt-in* de cursor (`cursor` como `CursorWindow`, `CursorRecord` ou `CursorSpec`, além dos opcionais `store`, `tie_column`, `tie_value` e `inclusive`) — consulte [Conceitos Fundamentais](../core-concepts.md#cursores-incrementais-duraveis-e-lookback) e [Referência da API de Operadores](operators.md#cursores-incrementais-duraveis-airsqlcursors).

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
