"""Table reference model for the AirSQL framework."""

import logging
from typing import Any, Literal

from airflow.sdk import Asset
from airflow.sdk.bases.hook import BaseHook
from pydantic import BaseModel, ConfigDict, Field, field_validator

from airsql.enums import PartitionType, PostgresPartitionType
from airsql.schema import SchemaContract

try:
    from airflow.sdk.exceptions import AirflowException
except ImportError:
    _CONN_ERRORS: tuple[type[Exception], ...] = (RuntimeError, OSError, LookupError)
else:
    _CONN_ERRORS = (AirflowException, RuntimeError, OSError, LookupError)

_logger = logging.getLogger(__name__)
_BIGQUERY_CONN_TYPES = frozenset({'google_cloud_platform', 'gcpbigquery', 'bigquery'})
_POSTGRES_CONN_TYPES = frozenset({'postgres', 'postgresql'})
_TRINO_CONN_TYPES = frozenset({'trino'})
_DUCKDB_CONN_TYPES = frozenset({'duckdb'})
_CONN_TYPE_DIALECT_MAP: tuple[
    tuple[frozenset[str], Literal['postgres', 'bigquery', 'trino', 'duckdb']], ...
] = (
    (_BIGQUERY_CONN_TYPES, 'bigquery'),
    (_POSTGRES_CONN_TYPES, 'postgres'),
    (_TRINO_CONN_TYPES, 'trino'),
    (_DUCKDB_CONN_TYPES, 'duckdb'),
)
_BQ_THREE_PART = 3
_BQ_TWO_PART = 2
_TRINO_MAX_PARTS = 3


def build_asset_uri(
    dialect: str,
    conn_id: str,
    table_name: str,
    *,
    project: str | None = None,
) -> str:
    """Build a canonical AirSQL Asset URI: ``airsql://database/{conn_id}/{fq_table}``.

    Normalizes ``project`` into ``fq_table`` when set and
    ``dialect not in {'postgres', 'trino', 'duckdb'}``.
    """
    fq_table = table_name
    if project and dialect not in {'postgres', 'trino', 'duckdb'}:
        parts = table_name.split('.')
        if len(parts) == _BQ_THREE_PART:
            fq_table = f'{project}.{parts[1]}.{parts[2]}'
        elif len(parts) == _BQ_TWO_PART:
            fq_table = f'{project}.{table_name}'
    return f'airsql://database/{conn_id}/{fq_table}'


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
    temporary_mode: Literal['schema', 'session'] = Field(
        default='schema',
        description='PostgreSQL temporary table mode: schema or session',
    )
    db_type: Literal['postgres', 'bigquery', 'trino', 'duckdb'] | None = Field(
        None,
        description='Optional explicit dialect override',
    )
    schema_contract: SchemaContract | None = Field(
        default=None,
        description='Optional schema contract enforced before materialization',
    )

    @field_validator('temp_schema')
    @classmethod
    def _validate_temp_schema(cls, value: str | None) -> str | None:
        if value is None:
            return value
        if not value.strip():
            raise ValueError('temp_schema must not be empty or whitespace-only')
        if value != value.strip():
            raise ValueError('temp_schema must not have leading or trailing whitespace')
        if '.' in value:
            raise ValueError('temp_schema must not contain dots')
        return value

    def __str__(self) -> str:
        """Return pure SQL-formatted table reference without I/O."""
        if self.project:
            return f'`{self.bigquery_table_id()}`'
        if self.temporary and self.temporary_mode == 'session':
            return self.table_name.split('.', 1)[-1]
        if self.temporary and self.temp_schema and self.temporary_mode == 'schema':
            return f'{self.temp_schema}.{self.table_name.split(".", 1)[-1]}'
        return self.table_name

    def __repr__(self) -> str:
        return f"Table(conn_id='{self.conn_id}', table_name='{self.table_name}')"

    def split_postgres_name(self) -> tuple[str, str]:
        """Return (schema, table), using temp_schema for schema-scoped temp tables."""
        if self.temporary and self.temp_schema and self.temporary_mode == 'schema':
            return self.temp_schema, self.table_name.split('.', 1)[-1]
        if '.' in self.table_name:
            schema, table = self.table_name.split('.', 1)
            return schema, table
        return 'public', self.table_name

    def effective_postgres_name(self) -> tuple[str | None, str]:
        """Return (schema | None, table) for PostgreSQL schema or session temp tables."""
        if self.temporary and self.temporary_mode == 'session':
            return None, self.table_name.split('.', 1)[-1]
        if self.temporary and self.temp_schema:
            return self.temp_schema, self.table_name.split('.', 1)[-1]
        return self.split_postgres_name()

    def split_trino_name(self) -> tuple[str | None, str | None, str]:
        """Return (catalog | None, schema | None, table) for a Trino table name."""
        parts = [part.strip() for part in self.table_name.split('.')]
        if len(parts) > _TRINO_MAX_PARTS or any(not part for part in parts):
            raise ValueError(
                f"Invalid Trino table name '{self.table_name}': "
                "expected 'table', 'schema.table', or 'catalog.schema.table'"
            )
        if len(parts) == _TRINO_MAX_PARTS:
            return parts[0], parts[1], parts[2]
        if len(parts) == _BQ_TWO_PART:
            return None, parts[0], parts[1]
        return None, None, parts[0]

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

    def resolve_dialect(
        self,
    ) -> Literal['postgres', 'bigquery', 'trino', 'duckdb'] | None:
        """Resolve dialect from explicit db_type override or Airflow connection type."""
        if self.db_type is not None:
            return self.db_type
        try:
            conn = BaseHook.get_connection(self.conn_id)
        except _CONN_ERRORS as exc:
            _logger.debug(
                'Connection lookup failed for %s (%s); returning None',
                self.conn_id,
                exc,
            )
            return None

        conn_type = (conn.conn_type or '').lower()
        return next(
            (
                dialect
                for conn_types, dialect in _CONN_TYPE_DIALECT_MAP
                if conn_type in conn_types
            ),
            None,
        )

    @property
    def is_bigquery(self) -> bool:
        """Return True when the table resolves to BigQuery."""
        return self.resolve_dialect() == 'bigquery'

    @property
    def is_postgres(self) -> bool:
        """Return True when the table resolves to PostgreSQL."""
        return self.resolve_dialect() == 'postgres'

    @property
    def is_trino(self) -> bool:
        """Return True when the table resolves to Trino."""
        return self.resolve_dialect() == 'trino'

    @property
    def is_duckdb(self) -> bool:
        """Return True when the table resolves to DuckDB."""
        return self.resolve_dialect() == 'duckdb'

    def get_asset_uri(
        self,
        dialect: Literal['postgres', 'bigquery', 'trino', 'duckdb'] | None = None,
    ) -> str:
        """Build an Airflow Asset URI for this table without I/O."""
        resolved = dialect or self.db_type or 'database'
        return build_asset_uri(
            resolved, self.conn_id, self.table_name, project=self.project
        )

    def as_asset(self) -> Asset:
        """Return an Airflow Asset representation of this table."""
        return Asset(uri=self.get_asset_uri())
