"""AirSQL Framework.

A decorator-based SQL execution framework for Airflow providing:
- Pythonic SQL decorators (`@sql.query`, `@sql.merge`, `@sql.check`, and more)
- Typed table references with PostgreSQL and BigQuery support
- SQL file resolution with single-pass Jinja templating
- Native Airflow connection and Asset integration
"""

import sys
from importlib.metadata import PackageNotFoundError, version

from airsql._extras import MissingExtraError
from airsql.decorators import sql
from airsql.enums import PostgresPartitionType
from airsql.file import File
from airsql.modes import (
    ConcurrentSnapshotReplaceError,
    DeleteInsert,
    LoadReaderSafeReplace,
    LoadStrategy,
    OperationSummary,
    SourceSpec,
    TableCreation,
    WriteMode,
)
from airsql.table import Table
from airsql.transfers._predicates import lookback_where

try:
    __version__ = version('airsql')
except PackageNotFoundError:
    __version__ = 'unknown'

__all__ = [
    'ConcurrentSnapshotReplaceError',
    'DeleteInsert',
    'File',
    'LoadReaderSafeReplace',
    'LoadStrategy',
    'MissingExtraError',
    'OperationSummary',
    'PostgresPartitionType',
    'SourceSpec',
    'Table',
    'TableCreation',
    'WriteMode',
    'lookback_where',
    'sql',
]


def main() -> None:
    """CLI entrypoint for AirSQL."""
    sys.stdout.write(f'airsql {__version__}\n')
