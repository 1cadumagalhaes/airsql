"""AirSQL transfer operators for moving data between PostgreSQL, GCS, and BigQuery."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
    from airsql.transfers.gcs_postgres import GCSToPostgresOperator
    from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
    from airsql.transfers.postgres_gcs import PostgresToGCSOperator

_EXPORTS: dict[str, tuple[str, str]] = {
    'BigQueryToPostgresOperator': (
        'airsql.transfers.bigquery_postgres',
        'BigQueryToPostgresOperator',
    ),
    'GCSToPostgresOperator': (
        'airsql.transfers.gcs_postgres',
        'GCSToPostgresOperator',
    ),
    'PostgresToBigQueryOperator': (
        'airsql.transfers.postgres_bigquery',
        'PostgresToBigQueryOperator',
    ),
    'PostgresToGCSOperator': (
        'airsql.transfers.postgres_gcs',
        'PostgresToGCSOperator',
    ),
}

__all__ = [
    'BigQueryToPostgresOperator',
    'GCSToPostgresOperator',
    'PostgresToBigQueryOperator',
    'PostgresToGCSOperator',
]


def __getattr__(name: str) -> object:
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    module_path, attr_name = target
    module = __import__(module_path, fromlist=[attr_name])
    return getattr(module, attr_name)
