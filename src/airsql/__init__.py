"""AirSQL Framework.

A decorator-based SQL execution framework for Airflow providing:
- Pythonic SQL decorators (`@sql.query`, `@sql.merge`, `@sql.check`, and more)
- Typed table references with PostgreSQL and BigQuery support
- SQL file resolution with single-pass Jinja templating
- Native Airflow connection and Asset integration
"""

import contextlib
import sys
from importlib.metadata import PackageNotFoundError, version

from airsql.decorators import sql
from airsql.enums import PostgresPartitionType
from airsql.file import File
from airsql.modes import (
    DeleteInsert,
    LoadStrategy,
    OperationSummary,
    SourceSpec,
    TableCreation,
    WriteMode,
)
from airsql.table import Table
from airsql.transfers._predicates import lookback_where

with contextlib.suppress(ImportError):
    import airflow.sdk.serde as _airflow_serde
    from airflow.sdk.serde.serializers import pandas as _pd_serializer

    _airflow_serde._serializers['pandas.DataFrame'] = _pd_serializer
    _airflow_serde._deserializers['pandas.DataFrame'] = _pd_serializer
    _airflow_serde._extra_allowed.add('pandas.DataFrame')

try:
    __version__ = version('airsql')
except PackageNotFoundError:
    __version__ = 'unknown'

__all__ = [
    'DeleteInsert',
    'File',
    'LoadStrategy',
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
