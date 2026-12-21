"""AirSQL Framework.

A decorator-based SQL execution framework for Airflow providing:
- Pythonic SQL decorators (`@sql.query`, `@sql.merge`, `@sql.check`, and more)
- Typed table references with PostgreSQL and BigQuery support
- SQL file resolution with single-pass Jinja templating
- Native Airflow connection and Asset integration
"""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING

from airsql._extras import MissingExtraError
from airsql.checks import (
    FileCheckPolicy,
    FileCheckSource,
    freshness,
    not_null,
    unique,
)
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

if TYPE_CHECKING:
    from collections.abc import Sequence

try:
    __version__ = version('airsql')
except PackageNotFoundError:
    __version__ = 'unknown'

__all__ = [
    'ConcurrentSnapshotReplaceError',
    'DeleteInsert',
    'File',
    'FileCheckPolicy',
    'FileCheckSource',
    'LoadReaderSafeReplace',
    'LoadStrategy',
    'MissingExtraError',
    'OperationSummary',
    'PostgresPartitionType',
    'SourceSpec',
    'Table',
    'TableCreation',
    'WriteMode',
    'freshness',
    'lookback_where',
    'not_null',
    'sql',
    'unique',
]


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for AirSQL."""
    from airsql.cli import main as cli_main  # noqa: PLC0415

    return cli_main(argv)
