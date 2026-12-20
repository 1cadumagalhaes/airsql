"""AirSQL transfer operators for moving data between PostgreSQL, GCS, and BigQuery."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airsql.transfers._predicates import lookback_where
    from airsql.transfers.bigquery_ops import (
        BigQueryCopyTableOperator,
        BigQueryLoadRecordsOperator,
    )
    from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
    from airsql.transfers.gcs_postgres import GCSToPostgresOperator
    from airsql.transfers.multi import (
        AmbiguousNonIdempotentRetryError,
        CheckpointPlanMismatchError,
        MultiTransferCheckpointError,
        MultiTransferOperator,
    )
    from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
    from airsql.transfers.postgres_gcs import PostgresToGCSOperator
    from airsql.transfers.watcher import (
        MultiTransferExecutionMode,
        MultiTransferTaskGroup,
        MultiTransferWatcherSensor,
        MultiTransferWatcherTrigger,
        build_multi_transfer,
    )

_EXPORTS: dict[str, tuple[str, str]] = {
    'AmbiguousNonIdempotentRetryError': (
        'airsql.transfers.multi',
        'AmbiguousNonIdempotentRetryError',
    ),
    'BigQueryCopyTableOperator': (
        'airsql.transfers.bigquery_ops',
        'BigQueryCopyTableOperator',
    ),
    'BigQueryLoadRecordsOperator': (
        'airsql.transfers.bigquery_ops',
        'BigQueryLoadRecordsOperator',
    ),
    'BigQueryToPostgresOperator': (
        'airsql.transfers.bigquery_postgres',
        'BigQueryToPostgresOperator',
    ),
    'CheckpointPlanMismatchError': (
        'airsql.transfers.multi',
        'CheckpointPlanMismatchError',
    ),
    'GCSToPostgresOperator': (
        'airsql.transfers.gcs_postgres',
        'GCSToPostgresOperator',
    ),
    'MultiTransferCheckpointError': (
        'airsql.transfers.multi',
        'MultiTransferCheckpointError',
    ),
    'MultiTransferExecutionMode': (
        'airsql.transfers.watcher',
        'MultiTransferExecutionMode',
    ),
    'MultiTransferOperator': (
        'airsql.transfers.multi',
        'MultiTransferOperator',
    ),
    'MultiTransferTaskGroup': (
        'airsql.transfers.watcher',
        'MultiTransferTaskGroup',
    ),
    'MultiTransferWatcherSensor': (
        'airsql.transfers.watcher',
        'MultiTransferWatcherSensor',
    ),
    'MultiTransferWatcherTrigger': (
        'airsql.transfers.watcher',
        'MultiTransferWatcherTrigger',
    ),
    'PostgresToBigQueryOperator': (
        'airsql.transfers.postgres_bigquery',
        'PostgresToBigQueryOperator',
    ),
    'PostgresToGCSOperator': (
        'airsql.transfers.postgres_gcs',
        'PostgresToGCSOperator',
    ),
    'build_multi_transfer': (
        'airsql.transfers.watcher',
        'build_multi_transfer',
    ),
    'lookback_where': (
        'airsql.transfers._predicates',
        'lookback_where',
    ),
}

__all__ = [
    'AmbiguousNonIdempotentRetryError',
    'BigQueryCopyTableOperator',
    'BigQueryLoadRecordsOperator',
    'BigQueryToPostgresOperator',
    'CheckpointPlanMismatchError',
    'GCSToPostgresOperator',
    'MultiTransferCheckpointError',
    'MultiTransferExecutionMode',
    'MultiTransferOperator',
    'MultiTransferTaskGroup',
    'MultiTransferWatcherSensor',
    'MultiTransferWatcherTrigger',
    'PostgresToBigQueryOperator',
    'PostgresToGCSOperator',
    'build_multi_transfer',
    'lookback_where',
]


def __getattr__(name: str) -> object:
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    module_path, attr_name = target
    module = __import__(module_path, fromlist=[attr_name])
    return getattr(module, attr_name)
