"""Centralized enums for AirSQL operators."""

from enum import StrEnum


class _AirSQLEnum(StrEnum):
    @classmethod
    def values(cls) -> list[str]:
        return [member.value for member in cls]


class PostgresExportFormat(_AirSQLEnum):
    """Supported export formats for Postgres to GCS transfer."""

    CSV = 'csv'
    JSONL = 'jsonl'


class BigQueryExportFormat(_AirSQLEnum):
    """Supported export formats for BigQuery to GCS transfer."""

    PARQUET = 'parquet'
    CSV = 'csv'
    JSONL = 'jsonl'


class WriteDisposition(_AirSQLEnum):
    """BigQuery write dispositions."""

    WRITE_TRUNCATE = 'WRITE_TRUNCATE'
    WRITE_APPEND = 'WRITE_APPEND'
    WRITE_EMPTY = 'WRITE_EMPTY'


class CreateDisposition(_AirSQLEnum):
    """BigQuery create dispositions."""

    CREATE_IF_NEEDED = 'CREATE_IF_NEEDED'
    CREATE_NEVER = 'CREATE_NEVER'


class PartitionType(_AirSQLEnum):
    """BigQuery partition types."""

    DAY = 'DAY'
    HOUR = 'HOUR'
    MONTH = 'MONTH'
    YEAR = 'YEAR'


class PostgresPartitionType(_AirSQLEnum):
    """PostgreSQL partition types."""

    RANGE = 'RANGE'
    LIST = 'LIST'
    HASH = 'HASH'


__all__ = [
    'BigQueryExportFormat',
    'CreateDisposition',
    'PartitionType',
    'PostgresExportFormat',
    'PostgresPartitionType',
    'WriteDisposition',
]
