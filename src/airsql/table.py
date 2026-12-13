"""Table reference model for the AirSQL framework."""

import logging
import re
from typing import Any, Literal

from airflow.sdk import Asset
from airflow.sdk.bases.hook import BaseHook
from pydantic import BaseModel, ConfigDict, Field

from airsql.enums import PartitionType, PostgresPartitionType

try:
    from airflow.sdk.exceptions import AirflowException
except ImportError:
    _CONN_ERRORS: tuple[type[Exception], ...] = (RuntimeError, OSError, LookupError)
else:
    _CONN_ERRORS = (AirflowException, RuntimeError, OSError, LookupError)

_logger = logging.getLogger(__name__)
_BIGQUERY_CONN_TYPES = frozenset({'google_cloud_platform', 'gcpbigquery', 'bigquery'})
_POSTGRES_CONN_TYPES = frozenset({'postgres', 'postgresql'})
_BIGQUERY_TOKENS = frozenset({'bigquery', 'bq', 'gcp'})
_POSTGRES_TOKENS = frozenset({'postgres', 'postgresql', 'pg'})
_BQ_THREE_PART = 3
_BQ_TWO_PART = 2


class Table(BaseModel):
    """Immutable database table reference with connection and layout metadata."""

    model_config = ConfigDict(extra='forbid', frozen=True)

    conn_id: str = Field(..., description='Airflow connection ID')
    table_name: str = Field(
        ...,
        description='Qualified table name (schema.table or dataset.table)',
    )
    project: str | None = Field(
        None,
        description='BigQuery project override',
    )
    schema_fields: list[dict[str, Any]] | None = Field(
        None,
        description='Explicit BigQuery schema fields',
    )
    partition_by: str | None = Field(
        None,
        description='BigQuery time partition column',
    )
    partition_type: PartitionType | None = Field(
        None,
        description='BigQuery time partition granularity',
    )
    cluster_by: list[str] = Field(
        default_factory=list,
        description='BigQuery clustering columns',
    )
    location: str | None = Field(
        None,
        description='BigQuery dataset location/region',
    )
    postgres_partition_by: str | None = Field(
        None,
        description='PostgreSQL partition column(s)',
    )
    postgres_partition_type: PostgresPartitionType | None = Field(
        None,
        description='PostgreSQL partition strategy',
    )
    postgres_partition_expression: str | None = Field(
        None,
        description='PostgreSQL partition expression for RANGE partitioning',
    )
    temporary: bool = Field(
        default=False,
        description='Whether this table is temporary',
    )
    temp_schema: str | None = Field(
        None,
        description='Schema for temporary PostgreSQL tables',
    )

    def __str__(self) -> str:
        """Return pure SQL-formatted table reference without I/O."""
        if self.project:
            return f'`{self.project}.{self.table_name}`'
        return self.table_name

    def __repr__(self) -> str:
        return f"Table(conn_id='{self.conn_id}', table_name='{self.table_name}')"

    def split_postgres_name(self) -> tuple[str, str]:
        """Return (schema, table), defaulting schema to 'public'."""
        if '.' in self.table_name:
            schema, table = self.table_name.split('.', 1)
            return schema, table
        return 'public', self.table_name

    def bigquery_table_id(self, default_project: str | None = None) -> str:
        """Resolve BigQuery table ID as project.dataset.table or dataset.table."""
        parts = self.table_name.split('.')
        if len(parts) == _BQ_THREE_PART and all(parts):
            project = self.project or parts[0]
            return f'{project}.{parts[1]}.{parts[2]}'
        if len(parts) == _BQ_TWO_PART and all(parts):
            project = self.project or default_project
            if project:
                return f'{project}.{parts[0]}.{parts[1]}'
            return f'{parts[0]}.{parts[1]}'
        raise ValueError(
            f"Invalid BigQuery table name '{self.table_name}': "
            "expected 'dataset.table' or 'project.dataset.table'"
        )

    def resolve_dialect(self) -> Literal['postgres', 'bigquery'] | None:
        """Resolve dialect from Airflow connection type or deterministic conn_id tokens."""
        try:
            conn = BaseHook.get_connection(self.conn_id)
        except _CONN_ERRORS as exc:
            _logger.debug(
                'Connection lookup failed for %s (%s); falling back to conn_id tokens',
                self.conn_id,
                exc,
            )
            return self._dialect_from_conn_id()

        conn_type = (conn.conn_type or '').lower()
        if conn_type in _BIGQUERY_CONN_TYPES:
            return 'bigquery'
        if conn_type in _POSTGRES_CONN_TYPES:
            return 'postgres'
        if conn_type:
            return None
        return self._dialect_from_conn_id()

    def _dialect_from_conn_id(self) -> Literal['postgres', 'bigquery'] | None:
        lower = self.conn_id.lower()
        tokens = set(re.split(r'[^a-z0-9]+', lower))
        if 'bigquery' in lower or bool(tokens & _BIGQUERY_TOKENS):
            return 'bigquery'
        if 'postgres' in lower or bool(tokens & _POSTGRES_TOKENS):
            return 'postgres'
        return None

    @property
    def is_bigquery(self) -> bool:
        """Return True when the table resolves to BigQuery."""
        return self.resolve_dialect() == 'bigquery'

    @property
    def is_postgres(self) -> bool:
        """Return True when the table resolves to PostgreSQL."""
        return self.resolve_dialect() == 'postgres'

    def get_asset_uri(
        self,
        dialect: Literal['postgres', 'bigquery'] | None = None,
    ) -> str:
        """Build an Airflow Asset URI for this table."""
        resolved = dialect or self.resolve_dialect() or 'database'
        return f'airsql://{resolved}/{self.table_name}'

    def as_asset(self) -> Asset:
        """Return an Airflow Asset representation of this table."""
        return Asset(uri=self.get_asset_uri())
