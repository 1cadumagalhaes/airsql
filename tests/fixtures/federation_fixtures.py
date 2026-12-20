"""Reusable offline fixtures and factories for BigQuery federation tests (#63).

This module performs zero network, database, or filesystem I/O at import time
and never eagerly imports ``sqlglot``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from airsql.planner.capabilities import (
    ConnectorCapabilities,
    EffectiveCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    StagingRoute,
    describe_connection,
)
from airsql.table import Table

# ---------------------------------------------------------------------------
# Canonical connection identifiers & regions
# ---------------------------------------------------------------------------

GCP_PROJECT = 'acme-analytics'
DEFAULT_REGION = 'us-central1'
OTHER_REGION = 'us-east1'
STAGING_BUCKET = 'acme-analytics-staging'

CLOUDSQL_SOURCE_CONN_ID = 'cloudsql_crm'
ALLOYDB_SOURCE_CONN_ID = 'alloydb_crm'
BQ_TARGET_CONN_ID = 'bq_mart'

CLOUDSQL_BQ_CONN_RESOURCE = (
    'projects/acme-analytics/locations/us-central1/connections/cloudsql-crm-pg'
)
CLOUDSQL_BQ_CONN_DOTTED = 'acme-analytics.us-central1.cloudsql-crm-pg'

ALLOYDB_BQ_CONN_RESOURCE = (
    'projects/acme-analytics/locations/us-central1/connections/alloydb-crm-pg'
)
ALLOYDB_BQ_CONN_DOTTED = 'acme-analytics.us-central1.alloydb-crm-pg'

DEFAULT_REQUIRED_IAM_ROLES: tuple[str, ...] = ('roles/bigquery.connectionUser',)

# ---------------------------------------------------------------------------
# Type compatibility matrices
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SupportedTypeCase:
    """One PostgreSQL type expected to map cleanly for EXTERNAL_QUERY."""

    pg_type: str
    expected_bq_type: str
    expects_warning: bool = False


@dataclass(frozen=True, slots=True)
class UnsupportedTypeCase:
    """One PostgreSQL type expected to fail closed for EXTERNAL_QUERY."""

    pg_type: str
    reason_hint: str


SUPPORTED_PG_TO_BQ_TYPES: tuple[SupportedTypeCase, ...] = (
    SupportedTypeCase('boolean', 'BOOL'),
    SupportedTypeCase('bool', 'BOOL'),
    SupportedTypeCase('smallint', 'INT64'),
    SupportedTypeCase('int2', 'INT64'),
    SupportedTypeCase('integer', 'INT64'),
    SupportedTypeCase('int', 'INT64'),
    SupportedTypeCase('int4', 'INT64'),
    SupportedTypeCase('bigint', 'INT64'),
    SupportedTypeCase('int8', 'INT64'),
    SupportedTypeCase('serial', 'INT64'),
    SupportedTypeCase('real', 'FLOAT64'),
    SupportedTypeCase('double precision', 'FLOAT64'),
    SupportedTypeCase('float8', 'FLOAT64'),
    SupportedTypeCase('text', 'STRING'),
    SupportedTypeCase('varchar(120)', 'STRING'),
    SupportedTypeCase('character varying(255)', 'STRING'),
    SupportedTypeCase('char(2)', 'STRING'),
    SupportedTypeCase('uuid', 'STRING'),
    SupportedTypeCase('bytea', 'BYTES'),
    SupportedTypeCase('date', 'DATE'),
    SupportedTypeCase('time', 'TIME'),
    SupportedTypeCase('time without time zone', 'TIME'),
    SupportedTypeCase('timestamp', 'DATETIME'),
    SupportedTypeCase('timestamp without time zone', 'DATETIME'),
    SupportedTypeCase('timestamptz', 'TIMESTAMP'),
    SupportedTypeCase('timestamp with time zone', 'TIMESTAMP'),
    SupportedTypeCase('numeric', 'NUMERIC', expects_warning=True),
    SupportedTypeCase('numeric(12, 2)', 'NUMERIC'),
    SupportedTypeCase('numeric(38, 9)', 'NUMERIC'),
    SupportedTypeCase('decimal(18, 4)', 'NUMERIC'),
    SupportedTypeCase('numeric(50, 10)', 'BIGNUMERIC'),
    SupportedTypeCase('numeric(76, 38)', 'BIGNUMERIC'),
    SupportedTypeCase('json', 'STRING', expects_warning=True),
    SupportedTypeCase('jsonb', 'STRING', expects_warning=True),
    SupportedTypeCase('text[]', 'ARRAY<STRING>'),
    SupportedTypeCase('integer[]', 'ARRAY<INT64>'),
    SupportedTypeCase('numeric(10, 2)[]', 'ARRAY<NUMERIC>'),
    SupportedTypeCase('text array', 'ARRAY<STRING>'),
    SupportedTypeCase('ARRAY<text>', 'ARRAY<STRING>'),
    SupportedTypeCase('pg_catalog.int4', 'INT64'),
    SupportedTypeCase('pg_catalog.timestamptz', 'TIMESTAMP'),
    SupportedTypeCase('pg_catalog.jsonb', 'STRING', expects_warning=True),
)

UNSUPPORTED_PG_TO_BQ_TYPES: tuple[UnsupportedTypeCase, ...] = (
    UnsupportedTypeCase('inet', 'inet'),
    UnsupportedTypeCase('cidr', 'cidr'),
    UnsupportedTypeCase('macaddr', 'macaddr'),
    UnsupportedTypeCase('interval', 'interval'),
    UnsupportedTypeCase('interval day to second', 'interval'),
    UnsupportedTypeCase('vector', 'vector'),
    UnsupportedTypeCase('tstzrange', 'tstzrange'),
    UnsupportedTypeCase('int4multirange', 'int4multirange'),
    UnsupportedTypeCase('int[][]', 'Multi-dimensional'),
    UnsupportedTypeCase('ARRAY<ARRAY<text>>', 'Multi-dimensional'),
    UnsupportedTypeCase('numeric(80,2)', '1..76'),
    UnsupportedTypeCase('numeric(40,39)', 'scale'),
    UnsupportedTypeCase('numeric(0,0)', '1..76'),
    UnsupportedTypeCase('money', 'money'),
    UnsupportedTypeCase('xml', 'xml'),
    UnsupportedTypeCase('timetz', 'timetz'),
    UnsupportedTypeCase('bit(8)', 'bit'),
    UnsupportedTypeCase('hstore', 'hstore'),
    UnsupportedTypeCase('geometry', 'geometry'),
    UnsupportedTypeCase('tsvector', 'tsvector'),
    UnsupportedTypeCase('custom_status_enum', 'custom_status_enum'),
    UnsupportedTypeCase('inet[]', 'element type'),
    UnsupportedTypeCase('integer(10)', 'modifier'),
    UnsupportedTypeCase('', 'empty'),
)

MIXED_CUSTOMER_SCHEMA: dict[str, str] = {
    'customer_id': 'integer',
    'customer_name': 'text',
    'region': 'text',
    'lifetime_value': 'numeric(12, 2)',
    'metadata': 'jsonb',
    'last_ip': 'inet',
    'tags': 'text[]',
}

SAFE_CUSTOMER_SCHEMA: dict[str, str] = {
    'customer_id': 'integer',
    'customer_name': 'text',
    'region': 'text',
    'lifetime_value': 'numeric(12, 2)',
    'tags': 'text[]',
}

# ---------------------------------------------------------------------------
# Quoting and escaping edge cases
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class StringEscapeCase:
    """One BigQuery string-literal escaping test vector."""

    raw: str
    expected_literal: str


@dataclass(frozen=True, slots=True)
class IdentifierQuoteCase:
    """One PostgreSQL identifier quoting test vector."""

    identifier: str
    expected_quoted: str
    force_quote: bool = False


BQ_STRING_ESCAPE_CASES: tuple[StringEscapeCase, ...] = (
    StringEscapeCase("O'Reilly", "'O\\'Reilly'"),
    StringEscapeCase(r'C:\data\crm\export.csv', r"'C:\\data\\crm\\export.csv'"),
    StringEscapeCase('line1\nline2\r\ttab', "'line1\\nline2\\r\\ttab'"),
    StringEscapeCase("it's \\ path", "'it\\'s \\\\ path'"),
    StringEscapeCase('plain ascii', "'plain ascii'"),
)

PG_IDENTIFIER_QUOTE_CASES: tuple[IdentifierQuoteCase, ...] = (
    IdentifierQuoteCase('customers', 'customers'),
    IdentifierQuoteCase('customer_id', 'customer_id'),
    IdentifierQuoteCase('select', '"select"'),
    IdentifierQuoteCase('order', '"order"'),
    IdentifierQuoteCase('order-items', '"order-items"'),
    IdentifierQuoteCase('MixedCase', '"MixedCase"'),
    IdentifierQuoteCase('weird"name', '"weird""name"'),
    IdentifierQuoteCase('plain', '"plain"', force_quote=True),
)

# ---------------------------------------------------------------------------
# Shared parity datasets (NULLs, duplicates, escaping, empty tables)
# ---------------------------------------------------------------------------

PARITY_CUSTOMER_ROWS: tuple[tuple[Any, ...], ...] = (
    (1, "O'Reilly", 'us', 120.50),
    (2, 'Ada Lovelace', 'us', 250.00),
    (2, 'Ada Lovelace', 'us', 250.00),  # intentional duplicate row
    (3, None, 'us', None),  # NULL name and NULL numeric
    (4, r'C:\data', 'eu', 75.00),  # backslash & non-matching region
    (5, 'Grace Hopper', None, 300.00),  # NULL region
)

PARITY_EMPTY_ROWS: tuple[tuple[Any, ...], ...] = ()

PARITY_DATASET_CASES: tuple[tuple[str, tuple[tuple[Any, ...], ...]], ...] = (
    ('nulls_and_duplicates', PARITY_CUSTOMER_ROWS),
    ('empty_table', PARITY_EMPTY_ROWS),
)

# ---------------------------------------------------------------------------
# Pure offline capability, mapping, and table factories
# ---------------------------------------------------------------------------


def _always_available(_module_name: str) -> bool:
    return True


def make_cloudsql_source_caps(
    *,
    conn_id: str = CLOUDSQL_SOURCE_CONN_ID,
    region: str | None = DEFAULT_REGION,
    check_provider: bool = False,
) -> EffectiveCapabilities:
    """Build effective capabilities for a Cloud SQL PostgreSQL source."""
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind.POSTGRES,
            region=region,
        ),
        check_provider=check_provider,
        module_checker=_always_available,
    )


def make_alloydb_source_caps(
    *,
    conn_id: str = ALLOYDB_SOURCE_CONN_ID,
    region: str | None = DEFAULT_REGION,
    check_provider: bool = False,
) -> EffectiveCapabilities:
    """Build effective capabilities for an AlloyDB PostgreSQL source."""
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind.ALLOYDB,
            region=region,
        ),
        check_provider=check_provider,
        module_checker=_always_available,
    )


def make_bq_target_caps(
    *,
    conn_id: str = BQ_TARGET_CONN_ID,
    region: str | None = DEFAULT_REGION,
    check_provider: bool = False,
) -> EffectiveCapabilities:
    """Build effective capabilities for a BigQuery execution target."""
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind.BIGQUERY,
            region=region,
        ),
        check_provider=check_provider,
        module_checker=_always_available,
    )


def make_staging_route(
    *,
    bucket: str = STAGING_BUCKET,
    scheme: str = 'gs',
    region: str | None = DEFAULT_REGION,
) -> StagingRoute:
    """Build a GCS staging route matching the BigQuery target location."""
    return StagingRoute(bucket=bucket, scheme=scheme, region=region)


def make_cloudsql_mapping(
    *,
    source_conn_id: str = CLOUDSQL_SOURCE_CONN_ID,
    target_conn_id: str = BQ_TARGET_CONN_ID,
    federation_conn_id: str = CLOUDSQL_BQ_CONN_RESOURCE,
    mechanism: FederationMechanism = FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
    region: str | None = DEFAULT_REGION,
    approved: bool = True,
    source_type: FederationSourceType | None = FederationSourceType.CLOUD_SQL_POSTGRES,
) -> FederationMapping:
    """Build a Cloud SQL PostgreSQL BigQuery EXTERNAL_QUERY mapping."""
    return FederationMapping(
        source_conn_id=source_conn_id,
        target_conn_id=target_conn_id,
        federation_conn_id=federation_conn_id,
        mechanism=mechanism,
        region=region,
        approved=approved,
        source_type=source_type,
    )


def make_alloydb_mapping(
    *,
    source_conn_id: str = ALLOYDB_SOURCE_CONN_ID,
    target_conn_id: str = BQ_TARGET_CONN_ID,
    federation_conn_id: str = ALLOYDB_BQ_CONN_RESOURCE,
    mechanism: FederationMechanism = FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
    region: str | None = DEFAULT_REGION,
    approved: bool = True,
    source_type: FederationSourceType | None = FederationSourceType.ALLOYDB_POSTGRES,
) -> FederationMapping:
    """Build an AlloyDB PostgreSQL BigQuery EXTERNAL_QUERY mapping."""
    return FederationMapping(
        source_conn_id=source_conn_id,
        target_conn_id=target_conn_id,
        federation_conn_id=federation_conn_id,
        mechanism=mechanism,
        region=region,
        approved=approved,
        source_type=source_type,
    )


def make_pg_source_table(
    *,
    conn_id: str = CLOUDSQL_SOURCE_CONN_ID,
    table_name: str = 'crm.customers',
) -> Table:
    """Build a PostgreSQL source Table reference for offline tests."""
    return Table(conn_id=conn_id, table_name=table_name, db_type='postgres')


def make_bq_target_table(
    *,
    conn_id: str = BQ_TARGET_CONN_ID,
    table_name: str = 'analytics.customer_summary',
    project: str = GCP_PROJECT,
    location: str | None = DEFAULT_REGION,
) -> Table:
    """Build a BigQuery Table reference for offline tests."""
    return Table(
        conn_id=conn_id,
        table_name=table_name,
        project=project,
        location=location,
        db_type='bigquery',
    )


__all__ = [
    'ALLOYDB_BQ_CONN_DOTTED',
    'ALLOYDB_BQ_CONN_RESOURCE',
    'ALLOYDB_SOURCE_CONN_ID',
    'BQ_STRING_ESCAPE_CASES',
    'BQ_TARGET_CONN_ID',
    'CLOUDSQL_BQ_CONN_DOTTED',
    'CLOUDSQL_BQ_CONN_RESOURCE',
    'CLOUDSQL_SOURCE_CONN_ID',
    'DEFAULT_REGION',
    'DEFAULT_REQUIRED_IAM_ROLES',
    'GCP_PROJECT',
    'MIXED_CUSTOMER_SCHEMA',
    'OTHER_REGION',
    'PARITY_CUSTOMER_ROWS',
    'PARITY_DATASET_CASES',
    'PARITY_EMPTY_ROWS',
    'PG_IDENTIFIER_QUOTE_CASES',
    'SAFE_CUSTOMER_SCHEMA',
    'STAGING_BUCKET',
    'SUPPORTED_PG_TO_BQ_TYPES',
    'UNSUPPORTED_PG_TO_BQ_TYPES',
    'IdentifierQuoteCase',
    'StringEscapeCase',
    'SupportedTypeCase',
    'UnsupportedTypeCase',
    'make_alloydb_mapping',
    'make_alloydb_source_caps',
    'make_bq_target_caps',
    'make_bq_target_table',
    'make_cloudsql_mapping',
    'make_cloudsql_source_caps',
    'make_pg_source_table',
    'make_staging_route',
]
