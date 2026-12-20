"""BigQuery EXTERNAL_QUERY federation planning for Cloud SQL PostgreSQL and AlloyDB.

All SQL parsing, parameter detection, identifier quoting checks, and AST
rewrites go through :mod:`airsql.analysis._adapter` so ``sqlglot`` stays lazy
and no SQLGlot node or exception leaks into public APIs. AirSQL never
provisions IAM roles or invents BigQuery federation connections.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from airsql.analysis._adapter import (
    extract_parameters,
    identifier_needs_quoting,
    normalize_dialect,
    parse_predicate_expression,
    parse_single_query,
    table_identifier_from_exp,
)
from airsql.analysis.types import (
    SQLAnalysisError,
    SQLParseError,
    TableIdentifier,
)
from airsql.planner.capabilities import (
    EffectiveCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    _contains_secret,
    normalize_region,
    redact_secrets,
)
from airsql.planner.policies import MovementMode, PlannerPolicy
from airsql.schema import SchemaSpec

if TYPE_CHECKING:
    from airsql.analysis._adapter import _SQLGlotRuntime
    from airsql.analysis.types import AnalysisDialect
    from airsql.planner.pushdown import SourceOptimizationPlan
    from airsql.table import Table

__all__ = [
    'BigQueryConnectionId',
    'FederatedColumnTypeCheck',
    'FederatedSourcePlan',
    'FederationPlanError',
    'FederationRejection',
    'FederationRejectionCode',
    'InvalidFederationConnectionError',
    'build_external_query_sql',
    'escape_bigquery_string_literal',
    'parse_bigquery_connection_id',
    'plan_bigquery_federated_source',
    'quote_postgres_identifier',
    'rewrite_sql_with_external_queries',
    'validate_postgres_to_bigquery_type',
]

type _Node = Any

_REQUIRED_IAM_ROLES: tuple[str, ...] = ('roles/bigquery.connectionUser',)
_ENGINE_FEDERATION_SOURCE_TYPES: dict[EngineKind, FederationSourceType] = {
    EngineKind.POSTGRES: FederationSourceType.CLOUD_SQL_POSTGRES,
    EngineKind.ALLOYDB: FederationSourceType.ALLOYDB_POSTGRES,
}
_DUMMY_ROW_ALIAS = '__airsql_row'
_THREE_PARTS = 3
_NUMERIC_MAX_PRECISION = 38
_NUMERIC_MAX_SCALE = 9
_BIGNUMERIC_MAX_PRECISION = 76
_BIGNUMERIC_MAX_SCALE = 38
_MAX_MODIFIER_ARGS = 2
_REWRITE_BARRIER_ARGS: tuple[str, ...] = (
    'group',
    'having',
    'windows',
    'limit',
    'offset',
    'fetch',
    'distinct',
    'qualify',
    'sample',
)

_GCP_RESOURCE_RE = re.compile(
    r'^projects/(?P<project>[^/]+)/locations/(?P<location>[^/]+)/connections/(?P<connection_id>[^/]+)$'
)
_GCP_PROJECT_RE = re.compile(r'^[a-z0-9][a-z0-9-]*$')
_GCP_LOCATION_RE = re.compile(r'^[a-z0-9-]+$')
_GCP_CONNECTION_ID_RE = re.compile(r'^[A-Za-z0-9_-]+$')
_FORBIDDEN_CONN_CHARS = ('\x00', "'", '"', '`', ';', '\\')
_WHITESPACE_RE = re.compile(r'\s')

_ANGLE_ARRAY_RE = re.compile(r'^array\s*<\s*(?P<inner>.+)\s*>$', re.IGNORECASE)
_BRACKET_SUFFIX_RE = re.compile(r'(?:\[\s*\d*\s*\])+$')
_SINGLE_BRACKET_RE = re.compile(r'\[\s*\d*\s*\]')
_MODIFIER_RE = re.compile(
    r'^(?P<base>[a-z][a-z0-9_ ]*?)'
    r'(?:\(\s*(?P<args>[^()]*)\s*\))?'
    r'(?P<suffix>\s+(?:with|without)\s+time\s+zone)?$'
)

_SIMPLE_PG_TO_BQ: dict[str, str] = {
    'boolean': 'BOOL',
    'bool': 'BOOL',
    'smallint': 'INT64',
    'int2': 'INT64',
    'integer': 'INT64',
    'int': 'INT64',
    'int4': 'INT64',
    'bigint': 'INT64',
    'int8': 'INT64',
    'smallserial': 'INT64',
    'serial': 'INT64',
    'bigserial': 'INT64',
    'real': 'FLOAT64',
    'float4': 'FLOAT64',
    'double precision': 'FLOAT64',
    'float8': 'FLOAT64',
    'text': 'STRING',
    'varchar': 'STRING',
    'character varying': 'STRING',
    'char': 'STRING',
    'character': 'STRING',
    'bpchar': 'STRING',
    'name': 'STRING',
    'citext': 'STRING',
    'uuid': 'STRING',
    'bytea': 'BYTES',
    'date': 'DATE',
    'time': 'TIME',
    'time without time zone': 'TIME',
    'timestamp': 'DATETIME',
    'timestamp without time zone': 'DATETIME',
    'timestamptz': 'TIMESTAMP',
    'timestamp with time zone': 'TIMESTAMP',
}
_JSON_PG_TYPES = frozenset({'json', 'jsonb'})
_JSON_WARNING = (
    'JSON/JSONB is returned as STRING by EXTERNAL_QUERY; '
    'parse explicitly with PARSE_JSON() in BigQuery if needed'
)
_UNBOUNDED_NUMERIC_WARNING = (
    'Unbounded PostgreSQL NUMERIC maps to BigQuery NUMERIC; values exceeding '
    '38 digits or 9 fractional digits require casting or BIGNUMERIC'
)
_LENGTH_OR_PRECISION_TYPES = frozenset({
    'varchar',
    'character varying',
    'char',
    'character',
    'bpchar',
    'time',
    'time without time zone',
    'timestamp',
    'timestamp without time zone',
    'timestamptz',
    'timestamp with time zone',
})
_EXPLICIT_UNSUPPORTED_PG_TYPES = frozenset({
    'interval',
    'timetz',
    'time with time zone',
    'bit',
    'bit varying',
    'varbit',
    'money',
    'xml',
    'inet',
    'cidr',
    'macaddr',
    'macaddr8',
    'point',
    'line',
    'lseg',
    'box',
    'path',
    'polygon',
    'circle',
    'geometry',
    'geography',
    'tsvector',
    'tsquery',
    'hstore',
    'oid',
    'regclass',
    'regproc',
    'regtype',
    'xid',
    'cid',
    'tid',
    'pg_lsn',
    'vector',
})
_DEFAULT_TYPE_REMEDIATION = (
    'cast the column to TEXT in PostgreSQL, exclude it from the query, '
    'or materialize the table via staging'
)


class FederationRejectionCode(StrEnum):
    """Machine-readable reasons BigQuery federation planning rejected a source."""

    MISSING_MAPPING = 'missing_mapping'
    UNAPPROVED_MAPPING = 'unapproved_mapping'
    INVALID_CONNECTION_ID = 'invalid_connection_id'
    UNSUPPORTED_MECHANISM = 'unsupported_mechanism'
    UNSUPPORTED_SOURCE_ENGINE = 'unsupported_source_engine'
    UNSUPPORTED_TARGET_ENGINE = 'unsupported_target_engine'
    SOURCE_TYPE_MISMATCH = 'source_type_mismatch'
    REGION_MISMATCH = 'region_mismatch'
    UNKNOWN_REGION = 'unknown_region'
    UNSUPPORTED_TYPE = 'unsupported_type'
    UNKNOWN_SCHEMA = 'unknown_schema'
    UNSAFE_IDENTIFIER_OR_SQL = 'unsafe_identifier_or_sql'
    POLICY_DENIED = 'policy_denied'


class InvalidFederationConnectionError(ValueError):
    """Raised when a BigQuery federation connection identifier is invalid."""

    def __init__(self, message: str) -> None:
        super().__init__(redact_secrets(message))


class FederationPlanError(ValueError):
    """Raised when a :class:`FederatedSourcePlan` is rejected."""

    def __init__(self, plan: FederatedSourcePlan) -> None:
        self.plan = plan
        super().__init__(plan.explain())


def _validate_conn_segment(value: str, name: str, pattern: re.Pattern[str]) -> str:
    if not isinstance(value, str) or not value:
        raise InvalidFederationConnectionError(
            f'BigQuery connection {name} must be a non-empty string'
        )
    if _contains_secret(value):
        raise InvalidFederationConnectionError(
            f'BigQuery connection {name} must not contain secret material'
        )
    if (
        _WHITESPACE_RE.search(value) is not None
        or '..' in value
        or '/' in value
        or any(ch in value for ch in _FORBIDDEN_CONN_CHARS)
    ):
        raise InvalidFederationConnectionError(
            f'BigQuery connection {name} contains unsafe characters'
        )
    if pattern.match(value) is None:
        raise InvalidFederationConnectionError(
            f'Invalid BigQuery connection {name}: {value!r}'
        )
    return value


@dataclass(frozen=True, slots=True)
class BigQueryConnectionId:
    """Parsed BigQuery external connection identifier.

    Accepts ``projects/<project>/locations/<location>/connections/<id>`` or
    normalized three-part ``<project>.<location>.<id>`` identifiers. Bare
    Airflow connection IDs are rejected.
    """

    project: str
    location: str
    connection_id: str

    def __post_init__(self) -> None:
        project = _validate_conn_segment(self.project, 'project', _GCP_PROJECT_RE)
        raw_location = (
            normalize_region(self.location) if isinstance(self.location, str) else None
        )
        if not isinstance(self.location, str) or _WHITESPACE_RE.search(self.location):
            raise InvalidFederationConnectionError(
                'BigQuery connection location must not contain whitespace'
            )
        location = _validate_conn_segment(
            raw_location or '', 'location', _GCP_LOCATION_RE
        )
        connection_id = _validate_conn_segment(
            self.connection_id, 'connection_id', _GCP_CONNECTION_ID_RE
        )
        object.__setattr__(self, 'project', project)
        object.__setattr__(self, 'location', location)
        object.__setattr__(self, 'connection_id', connection_id)

    @property
    def resource_name(self) -> str:
        """Return the canonical GCP connection resource name."""
        return (
            f'projects/{self.project}/locations/{self.location}'
            f'/connections/{self.connection_id}'
        )

    @property
    def normalized_id(self) -> str:
        """Return the dotted ``project.location.connection_id`` form."""
        return f'{self.project}.{self.location}.{self.connection_id}'

    @classmethod
    def parse(cls, raw: str) -> BigQueryConnectionId:
        """Parse and validate a BigQuery federation connection identifier."""
        if not isinstance(raw, str) or not raw:
            raise InvalidFederationConnectionError(
                'BigQuery federation connection ID must be a non-empty string; '
                'expected projects/<project>/locations/<location>/connections/<id> '
                'or <project>.<location>.<id>'
            )
        if _contains_secret(raw):
            raise InvalidFederationConnectionError(
                'BigQuery federation connection ID must not contain secret material'
            )
        if (
            _WHITESPACE_RE.search(raw) is not None
            or '..' in raw
            or any(ch in raw for ch in _FORBIDDEN_CONN_CHARS)
        ):
            raise InvalidFederationConnectionError(
                f'Invalid BigQuery federation connection ID {raw!r}: contains '
                'whitespace or unsafe characters'
            )
        match = _GCP_RESOURCE_RE.match(raw)
        if match is not None:
            return cls(
                project=match.group('project'),
                location=match.group('location'),
                connection_id=match.group('connection_id'),
            )
        if '/' in raw:
            raise InvalidFederationConnectionError(
                f'Malformed BigQuery federation connection resource path {raw!r}; '
                'expected projects/<project>/locations/<location>/connections/<id> '
                'or <project>.<location>.<id>'
            )
        parts = raw.split('.')
        if len(parts) == _THREE_PARTS:
            return cls(project=parts[0], location=parts[1], connection_id=parts[2])
        raise InvalidFederationConnectionError(
            f'Invalid BigQuery federation connection ID {raw!r}: an Airflow '
            'connection is NOT a BigQuery federation connection; provide '
            'projects/<project>/locations/<location>/connections/<id> or '
            '<project>.<location>.<id>'
        )

    def to_dict(self) -> dict[str, str]:
        """Return a JSON-safe dictionary representation."""
        return {
            'project': self.project,
            'location': self.location,
            'connection_id': self.connection_id,
            'resource_name': self.resource_name,
            'normalized_id': self.normalized_id,
        }


def parse_bigquery_connection_id(raw: str) -> BigQueryConnectionId:
    """Parse a BigQuery federation connection identifier.

    Args:
        raw: Full GCP connection resource name or ``project.location.id``.

    Returns:
        A validated :class:`BigQueryConnectionId`.
    """
    return BigQueryConnectionId.parse(raw)


@dataclass(frozen=True, slots=True, kw_only=True)
class FederatedColumnTypeCheck:
    """Compatibility check result for one PostgreSQL column read via federation."""

    column_name: str
    postgres_type: str
    bigquery_type: str | None = None
    supported: bool
    reason: str
    warning: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'reason', redact_secrets(self.reason))
        if self.warning is not None:
            object.__setattr__(self, 'warning', redact_secrets(self.warning))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'column_name': redact_secrets(self.column_name),
            'postgres_type': redact_secrets(self.postgres_type),
            'bigquery_type': self.bigquery_type,
            'supported': self.supported,
            'reason': self.reason,
            'warning': self.warning,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class FederationRejection:
    """Actionable rejection emitted while planning a federated source."""

    code: FederationRejectionCode
    message: str
    subject: str | None = None
    remediation: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', FederationRejectionCode(self.code))
        object.__setattr__(self, 'message', redact_secrets(self.message))
        if self.subject is not None:
            object.__setattr__(self, 'subject', redact_secrets(self.subject))
        if self.remediation is not None:
            object.__setattr__(self, 'remediation', redact_secrets(self.remediation))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'code': self.code.value,
            'message': self.message,
            'subject': self.subject,
            'remediation': self.remediation,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class FederatedSourcePlan:
    """Deterministic BigQuery ``EXTERNAL_QUERY`` federation plan for one source."""

    is_allowed: bool
    binding_name: str
    source_table: Table
    source_conn_id: str
    target_conn_id: str
    source_type: FederationSourceType | None = None
    source_type_inferred: bool = False
    connection: BigQueryConnectionId | None = None
    external_query_sql: str | None = None
    remote_sql: str | None = None
    projected_columns: tuple[str, ...] = ()
    pushed_predicates: tuple[str, ...] = ()
    retained_predicates: tuple[str, ...] = ()
    column_type_checks: tuple[FederatedColumnTypeCheck, ...] = ()
    rejections: tuple[FederationRejection, ...] = ()
    warnings: tuple[str, ...] = ()
    provisions_iam: bool = False
    required_iam_roles: tuple[str, ...] = _REQUIRED_IAM_ROLES

    def __post_init__(self) -> None:
        if self.provisions_iam:
            raise ValueError(
                'AirSQL never provisions IAM for BigQuery federation connections'
            )
        object.__setattr__(self, 'projected_columns', tuple(self.projected_columns))
        object.__setattr__(self, 'pushed_predicates', tuple(self.pushed_predicates))
        object.__setattr__(self, 'retained_predicates', tuple(self.retained_predicates))
        object.__setattr__(self, 'column_type_checks', tuple(self.column_type_checks))
        object.__setattr__(self, 'rejections', tuple(self.rejections))
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(warning) for warning in self.warnings),
        )
        object.__setattr__(self, 'required_iam_roles', tuple(self.required_iam_roles))

    def explain(self) -> str:
        """Return a deterministic, redacted human-readable plan explanation."""
        status = 'ALLOWED' if self.is_allowed else 'REJECTED'
        source_type_label = (
            self.source_type.value if self.source_type is not None else 'unknown'
        )
        inferred_suffix = ' (inferred)' if self.source_type_inferred else ''
        conn_label = (
            self.connection.resource_name if self.connection is not None else 'none'
        )
        supported_count = sum(1 for item in self.column_type_checks if item.supported)
        unsupported_count = len(self.column_type_checks) - supported_count
        lines = [
            f'Federation plan [{status}]: binding={self.binding_name} '
            f'source={self.source_conn_id}:{self.source_table.table_name} '
            f'target={self.target_conn_id}',
            f'source_type={source_type_label}{inferred_suffix} connection={conn_label}',
            f'provisions_iam={self.provisions_iam} '
            f'required_iam_roles={", ".join(self.required_iam_roles)}',
            f'type_checks: checked={len(self.column_type_checks)} '
            f'supported={supported_count} unsupported={unsupported_count}',
        ]
        if self.projected_columns:
            lines.append(f'projected_columns: {", ".join(self.projected_columns)}')
        if self.pushed_predicates:
            lines.append(f'pushed_predicates: {" AND ".join(self.pushed_predicates)}')
        if self.retained_predicates:
            lines.append(
                f'retained_predicates: {" AND ".join(self.retained_predicates)}'
            )
        for rejection in self.rejections:
            subject = f' [{rejection.subject}]' if rejection.subject else ''
            lines.append(
                f'rejection {rejection.code.value}{subject}: {rejection.message}'
            )
            if rejection.remediation:
                lines.append(f'  remediation: {rejection.remediation}')
        lines.extend(f'warning: {warning}' for warning in self.warnings)
        if self.external_query_sql is not None:
            lines.append(f'external_query_sql: {self.external_query_sql}')
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'is_allowed': self.is_allowed,
            'binding_name': redact_secrets(self.binding_name),
            'source_table': self.source_table.table_name,
            'source_conn_id': redact_secrets(self.source_conn_id),
            'target_conn_id': redact_secrets(self.target_conn_id),
            'source_type': (
                self.source_type.value if self.source_type is not None else None
            ),
            'source_type_inferred': self.source_type_inferred,
            'connection': (
                self.connection.to_dict() if self.connection is not None else None
            ),
            'external_query_sql': (
                redact_secrets(self.external_query_sql)
                if self.external_query_sql is not None
                else None
            ),
            'remote_sql': (
                redact_secrets(self.remote_sql) if self.remote_sql is not None else None
            ),
            'projected_columns': list(self.projected_columns),
            'pushed_predicates': [redact_secrets(p) for p in self.pushed_predicates],
            'retained_predicates': [
                redact_secrets(p) for p in self.retained_predicates
            ],
            'column_type_checks': [item.to_dict() for item in self.column_type_checks],
            'rejections': [item.to_dict() for item in self.rejections],
            'warnings': list(self.warnings),
            'provisions_iam': self.provisions_iam,
            'required_iam_roles': list(self.required_iam_roles),
        }

    def require_allowed(self) -> FederatedSourcePlan:
        """Return self when allowed, otherwise raise :class:`FederationPlanError`."""
        if not self.is_allowed:
            raise FederationPlanError(self)
        return self


def _parse_numeric_type(
    pg_type: str, raw_args: str | None
) -> tuple[str | None, str | None, str | None]:
    if raw_args is None:
        return 'NUMERIC', None, _UNBOUNDED_NUMERIC_WARNING
    parts = [part.strip() for part in raw_args.split(',')]
    if len(parts) not in {1, _MAX_MODIFIER_ARGS} or not all(
        part.isdigit() for part in parts
    ):
        return (
            None,
            f'Invalid numeric modifier in PostgreSQL type {pg_type!r}; '
            f'{_DEFAULT_TYPE_REMEDIATION}',
            None,
        )
    precision = int(parts[0])
    scale = int(parts[1]) if len(parts) == _MAX_MODIFIER_ARGS else 0
    if not (1 <= precision <= _BIGNUMERIC_MAX_PRECISION and 0 <= scale <= precision):
        return (
            None,
            f'PostgreSQL type {pg_type!r} has precision/scale outside BigQuery '
            f'NUMERIC/BIGNUMERIC limits (1..76, 0..precision); '
            f'{_DEFAULT_TYPE_REMEDIATION}',
            None,
        )
    if precision <= _NUMERIC_MAX_PRECISION and scale <= _NUMERIC_MAX_SCALE:
        return 'NUMERIC', None, None
    if precision <= _BIGNUMERIC_MAX_PRECISION and scale <= _BIGNUMERIC_MAX_SCALE:
        return 'BIGNUMERIC', None, None
    return (
        None,
        f'PostgreSQL type {pg_type!r} exceeds BigQuery BIGNUMERIC(76, 38) scale '
        f'limits; {_DEFAULT_TYPE_REMEDIATION}',
        None,
    )


def _multi_dim_array_error(original: str) -> tuple[None, str, bool]:
    return (
        None,
        f'Multi-dimensional array type {original!r} is not supported by '
        f'BigQuery EXTERNAL_QUERY; {_DEFAULT_TYPE_REMEDIATION}',
        True,
    )


def _strip_array_dimension(
    normalized: str, original: str
) -> tuple[str | None, str | None, bool]:
    """Return ``(element_type, error_reason, is_array)`` for 1-D arrays."""
    element: str | None = None
    is_multi = False
    angle_match = _ANGLE_ARRAY_RE.match(normalized)
    if angle_match is not None:
        element = angle_match.group('inner').strip()
        is_multi = (
            _ANGLE_ARRAY_RE.match(element) is not None
            or _BRACKET_SUFFIX_RE.search(element) is not None
            or element.endswith(' array')
        )
    elif (bracket_match := _BRACKET_SUFFIX_RE.search(normalized)) is not None:
        dims = len(_SINGLE_BRACKET_RE.findall(bracket_match.group(0)))
        element = normalized[: bracket_match.start()].strip()
        is_multi = dims > 1 or element.endswith(' array')
    elif normalized.endswith(' array'):
        element = normalized[: -len(' array')].strip()
        is_multi = (
            element.endswith(' array') or _BRACKET_SUFFIX_RE.search(element) is not None
        )
    if element is None:
        return None, None, False
    if is_multi:
        return _multi_dim_array_error(original)
    return element, None, True


def _unsupported_type_result(original: str, detail: str) -> tuple[None, str, None]:
    return (
        None,
        f'{detail} {original!r} for EXTERNAL_QUERY; {_DEFAULT_TYPE_REMEDIATION}',
        None,
    )


def _lookup_scalar_pg_type(
    normalized: str, original: str
) -> tuple[str | None, str | None, str | None]:
    stripped = normalized.removeprefix('pg_catalog.')
    match = _MODIFIER_RE.match(stripped)
    if match is None:
        return _unsupported_type_result(
            original, 'Unsupported or unknown PostgreSQL type'
        )
    base = match.group('base').strip()
    raw_args = match.group('args')
    suffix = ' '.join((match.group('suffix') or '').split())
    full_base = f'{base} {suffix}'.strip()
    if full_base in {'numeric', 'decimal'} and not suffix:
        return _parse_numeric_type(original, raw_args)
    if (
        full_base in _EXPLICIT_UNSUPPORTED_PG_TYPES
        or base in _EXPLICIT_UNSUPPORTED_PG_TYPES
        or base.startswith('interval ')
        or full_base.endswith(('range', 'multirange'))
    ):
        error_detail = 'Unsupported PostgreSQL type'
    elif raw_args is not None and full_base not in _LENGTH_OR_PRECISION_TYPES:
        error_detail = 'Unsupported modifier on PostgreSQL type'
    elif full_base in _JSON_PG_TYPES:
        return 'STRING', None, _JSON_WARNING
    elif (bq_type := _SIMPLE_PG_TO_BQ.get(full_base)) is not None:
        return bq_type, None, None
    else:
        error_detail = 'Unsupported or unknown PostgreSQL type'
    return _unsupported_type_result(original, error_detail)


def validate_postgres_to_bigquery_type(
    pg_type: str,
) -> tuple[str | None, str | None, str | None]:
    """Validate PostgreSQL to BigQuery type compatibility for ``EXTERNAL_QUERY``.

    Returns:
        A 3-tuple ``(bigquery_type, reason, warning)``. When supported,
        ``bigquery_type`` is populated and ``reason`` is ``None``. When
        unsupported, ``bigquery_type`` is ``None`` and ``reason`` describes
        the failure and remediation.
    """
    if not isinstance(pg_type, str) or not pg_type.strip():
        return (
            None,
            f'Missing or empty PostgreSQL type; {_DEFAULT_TYPE_REMEDIATION}',
            None,
        )
    normalized = ' '.join(pg_type.strip().lower().split())
    element, array_error, is_array = _strip_array_dimension(normalized, pg_type)
    if is_array:
        if array_error is not None or element is None:
            return None, array_error, None
        elem_bq, elem_reason, elem_warning = validate_postgres_to_bigquery_type(element)
        if elem_bq is None:
            return (
                None,
                f'Unsupported array element type in {pg_type!r}: {elem_reason}',
                None,
            )
        return f'ARRAY<{elem_bq}>', None, elem_warning
    return _lookup_scalar_pg_type(normalized, pg_type)


def quote_postgres_identifier(identifier: str, *, force_quote: bool = False) -> str:
    """Quote a PostgreSQL identifier safely when required or forced."""
    if not isinstance(identifier, str) or not identifier:
        raise ValueError('PostgreSQL identifier must be a non-empty string')
    if '\x00' in identifier:
        raise ValueError('PostgreSQL identifier must not contain NUL bytes')
    if force_quote or identifier_needs_quoting(identifier, dialect='postgres'):
        return '"' + identifier.replace('"', '""') + '"'
    return identifier


def escape_bigquery_string_literal(value: str) -> str:
    """Escape a Python string as a single-quoted BigQuery string literal."""
    if not isinstance(value, str):
        raise TypeError('BigQuery string literal value must be a string')
    if '\x00' in value:
        raise ValueError('BigQuery string literal must not contain NUL bytes')
    escaped = (
        value
        .replace('\\', '\\\\')
        .replace("'", "\\'")
        .replace('\n', '\\n')
        .replace('\r', '\\r')
        .replace('\t', '\\t')
    )
    return f"'{escaped}'"


def build_external_query_sql(
    connection: BigQueryConnectionId | str, remote_sql: str
) -> str:
    """Build a BigQuery ``EXTERNAL_QUERY(...)`` table-valued function call."""
    conn = (
        connection
        if isinstance(connection, BigQueryConnectionId)
        else BigQueryConnectionId.parse(connection)
    )
    if not isinstance(remote_sql, str) or not remote_sql.strip():
        raise ValueError('remote_sql must be a non-empty SQL query string')
    if '\x00' in remote_sql:
        raise ValueError('remote_sql must not contain NUL bytes')
    try:
        parse_single_query(remote_sql, dialect='postgres')
    except (SQLAnalysisError, ValueError) as exc:
        raise ValueError(
            redact_secrets(f'Invalid remote_sql for EXTERNAL_QUERY: {exc}')
        ) from None
    return (
        'EXTERNAL_QUERY('
        f'{escape_bigquery_string_literal(conn.resource_name)}, '
        f'{escape_bigquery_string_literal(remote_sql)}'
        ')'
    )


def _dedupe_ordered(values: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for value in values:
        if value not in seen:
            seen.add(value)
            ordered.append(value)
    return tuple(ordered)


def _table_normalized_keys(
    table: Table, dialect: AnalysisDialect = 'postgres'
) -> set[tuple[str | None, str | None, str]]:
    keys: set[tuple[str | None, str | None, str]] = set()
    identifier = TableIdentifier.from_table(table, dialect=dialect)
    keys.add(identifier.normalized_key(dialect))
    if identifier.schema is None:
        keys.add(
            identifier.with_defaults(default_schema='public').normalized_key(dialect)
        )
    return keys


def _check_policy_mapping_engines(
    *,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: FederationMapping | None,
    policy: PlannerPolicy | None,
    rejections: list[FederationRejection],
) -> None:
    if policy is not None:
        if not policy.allow_federation:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.POLICY_DENIED,
                    message='PlannerPolicy.allow_federation is False',
                    subject=source_caps.conn_id,
                    remediation='Enable allow_federation in PlannerPolicy or use staging.',
                )
            )
        if policy.movement is MovementMode.DENY:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.POLICY_DENIED,
                    message='MovementMode.DENY forbids federated queries',
                    subject=source_caps.conn_id,
                    remediation='Use MovementMode.FEDERATED_ONLY or MovementMode.ALLOW.',
                )
            )
    if mapping is None:
        rejections.append(
            FederationRejection(
                code=FederationRejectionCode.MISSING_MAPPING,
                message=(
                    f'No explicit FederationMapping for {source_caps.conn_id!r} -> '
                    f'{target_caps.conn_id!r}; an Airflow connection is NOT a '
                    'BigQuery federation connection'
                ),
                subject=source_caps.conn_id,
                remediation=(
                    'Provide an approved FederationMapping with mechanism '
                    'bigquery_external_query and a BigQuery connection resource name '
                    '(projects/<project>/locations/<location>/connections/<id>).'
                ),
            )
        )
    else:
        if not mapping.approved:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.UNAPPROVED_MAPPING,
                    message=(
                        f'FederationMapping for {source_caps.conn_id!r} -> '
                        f'{target_caps.conn_id!r} is not approved'
                    ),
                    subject=mapping.federation_conn_id,
                    remediation='Set approved=True only after verifying the connection.',
                )
            )
        if mapping.mechanism is not FederationMechanism.BIGQUERY_EXTERNAL_QUERY:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.UNSUPPORTED_MECHANISM,
                    message=(
                        f'Unsupported federation mechanism {mapping.mechanism.value!r}; '
                        'expected bigquery_external_query'
                    ),
                    subject=mapping.federation_conn_id,
                    remediation='Use FederationMechanism.BIGQUERY_EXTERNAL_QUERY.',
                )
            )
    if source_caps.engine_kind not in {EngineKind.POSTGRES, EngineKind.ALLOYDB}:
        rejections.append(
            FederationRejection(
                code=FederationRejectionCode.UNSUPPORTED_SOURCE_ENGINE,
                message=(
                    f'Unsupported federation source engine '
                    f'{source_caps.engine_kind.value!r}; expected postgres or alloydb'
                ),
                subject=source_caps.conn_id,
                remediation='Use a Cloud SQL PostgreSQL or AlloyDB source connection.',
            )
        )
    if target_caps.engine_kind is not EngineKind.BIGQUERY:
        rejections.append(
            FederationRejection(
                code=FederationRejectionCode.UNSUPPORTED_TARGET_ENGINE,
                message=(
                    f'Unsupported federation target engine '
                    f'{target_caps.engine_kind.value!r}; expected bigquery'
                ),
                subject=target_caps.conn_id,
                remediation='Target execution connection must use BigQuery.',
            )
        )


def _resolve_connection_and_source_type(
    *,
    source_table: Table,
    source_caps: EffectiveCapabilities,
    mapping: FederationMapping | None,
    rejections: list[FederationRejection],
) -> tuple[BigQueryConnectionId | None, FederationSourceType | None, bool]:
    connection: BigQueryConnectionId | None = None
    if mapping is not None:
        if mapping.federation_conn_id == source_table.conn_id:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.INVALID_CONNECTION_ID,
                    message=(
                        f'Airflow connection ID {source_table.conn_id!r} cannot be '
                        'reused as a BigQuery federation connection ID'
                    ),
                    subject=mapping.federation_conn_id,
                    remediation=(
                        'Set federation_conn_id to '
                        'projects/<project>/locations/<location>/connections/<id> '
                        'or <project>.<location>.<id>.'
                    ),
                )
            )
        else:
            try:
                connection = parse_bigquery_connection_id(mapping.federation_conn_id)
            except InvalidFederationConnectionError as exc:
                rejections.append(
                    FederationRejection(
                        code=FederationRejectionCode.INVALID_CONNECTION_ID,
                        message=str(exc),
                        subject=mapping.federation_conn_id,
                        remediation=(
                            'Provide projects/<project>/locations/<location>/'
                            'connections/<id> or <project>.<location>.<id>.'
                        ),
                    )
                )
    expected = _ENGINE_FEDERATION_SOURCE_TYPES.get(source_caps.engine_kind)
    if mapping is not None and mapping.source_type is not None:
        source_type = mapping.source_type
        if expected is not None and source_type is not expected:
            if (
                source_type is FederationSourceType.ALLOYDB_POSTGRES
                and source_caps.engine_kind is EngineKind.POSTGRES
            ):
                remediation = (
                    'Declare ConnectorCapabilities(..., engine=EngineKind.ALLOYDB) '
                    'for AlloyDB sources or set '
                    'source_type=FederationSourceType.CLOUD_SQL_POSTGRES for '
                    'Cloud SQL PostgreSQL.'
                )
            else:
                remediation = f'Set source_type=FederationSourceType.{expected.name}.'
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.SOURCE_TYPE_MISMATCH,
                    message=(
                        f'FederationMapping source_type {source_type.value} conflicts '
                        f'with source engine {source_caps.engine_kind.value}'
                    ),
                    subject=source_caps.conn_id,
                    remediation=remediation,
                )
            )
        return connection, source_type, False
    return connection, expected, expected is not None


def _check_regions(
    *,
    connection: BigQueryConnectionId | None,
    mapping: FederationMapping | None,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    policy: PlannerPolicy | None,
    rejections: list[FederationRejection],
    warnings: list[str],
) -> None:
    regions: dict[str, str | None] = {
        'mapping': normalize_region(mapping.region) if mapping is not None else None,
        'target': target_caps.normalized_region,
        'source': source_caps.normalized_region,
    }
    require_known = policy is not None and policy.require_known_region
    if require_known:
        for label in ('mapping', 'target', 'source'):
            if label == 'mapping' and mapping is None:
                continue
            if regions[label] is None:
                rejections.append(
                    FederationRejection(
                        code=FederationRejectionCode.UNKNOWN_REGION,
                        message=(
                            f'Region for {label} is unknown and '
                            'PlannerPolicy.require_known_region is True'
                        ),
                        subject=label,
                        remediation=f'Declare an explicit region for {label}.',
                    )
                )
    elif connection is not None and target_caps.normalized_region is None:
        warnings.append(
            'Target BigQuery region is unknown; could not verify compatibility '
            f'with federation connection location ({connection.location})'
        )
    conn_region = connection.location if connection is not None else None
    all_regions: dict[str, str | None] = {'connection': conn_region, **regions}
    mandatory_pairs = (
        ('connection', 'target'),
        ('connection', 'mapping'),
    )
    relaxed_pairs = (
        ('connection', 'source'),
        ('mapping', 'target'),
        ('mapping', 'source'),
        ('source', 'target'),
    )
    allow_cross_region = policy is not None and policy.allow_cross_region
    pairs = (
        mandatory_pairs if allow_cross_region else (*mandatory_pairs, *relaxed_pairs)
    )
    seen: set[tuple[str, str, str, str]] = set()
    for left, right in pairs:
        left_val = all_regions[left]
        right_val = all_regions[right]
        if left_val is not None and right_val is not None and left_val != right_val:
            key = (left, left_val, right, right_val)
            if key in seen:
                continue
            seen.add(key)
            if (left, right) in mandatory_pairs:
                remediation = (
                    'BigQuery cannot execute an external connection in a different '
                    'location; co-locate the BigQuery dataset, connection, and '
                    'mapping in the same location.'
                )
            else:
                remediation = (
                    'Co-locate the BigQuery dataset, connection, mapping, and '
                    'database instance in the same region or set '
                    'allow_cross_region=True.'
                )
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.REGION_MISMATCH,
                    message=(
                        f'Region mismatch between {left} ({left_val}) '
                        f'and {right} ({right_val})'
                    ),
                    subject=f'{left}:{right}',
                    remediation=remediation,
                )
            )


def _predicate_has_parameters(predicate_sql: str, dialect: AnalysisDialect) -> bool:
    try:
        expr, rt = parse_predicate_expression(predicate_sql, dialect=dialect)
        return bool(extract_parameters(expr, dialect=dialect, rt=rt))
    except SQLAnalysisError:
        return True


def _split_optimization_predicates(
    optimization_plans: Sequence[SourceOptimizationPlan],
) -> tuple[tuple[str, ...], tuple[str, ...], bool]:
    """Return ``(pushed_predicates, retained_predicates, has_retained)``."""
    per_occ_safe: list[tuple[str, ...]] = []
    retained: list[str] = []
    for opt in optimization_plans:
        safe: list[str] = []
        for pred in opt.pushed_predicates:
            if _predicate_has_parameters(pred, opt.dialect):
                retained.append(pred)
            else:
                safe.append(pred)
        per_occ_safe.append(_dedupe_ordered(safe))
    first_set = frozenset(per_occ_safe[0])
    all_identical = all(frozenset(item) == first_set for item in per_occ_safe[1:])
    if not all_identical:
        for item in per_occ_safe:
            retained.extend(item)
        return (), _dedupe_ordered(retained), True
    return per_occ_safe[0], _dedupe_ordered(retained), bool(retained)


def _resolve_pushdown_details(
    *,
    binding_name: str,
    source_table: Table,
    optimization_plans: Sequence[SourceOptimizationPlan],
) -> tuple[bool, tuple[str, ...], tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """Return ``(can_prune, projected, pushed, retained, predicate_cols)``."""
    source_keys = _table_normalized_keys(source_table, dialect='postgres')
    matching: list[SourceOptimizationPlan] = []
    for opt in optimization_plans:
        opt_key = opt.source.normalized_key('postgres')
        opt_default_key = (
            opt.source.with_defaults(default_schema='public').normalized_key('postgres')
            if opt.source.schema is None
            else opt_key
        )
        if (
            opt.binding_name == binding_name
            or opt_key in source_keys
            or opt_default_key in source_keys
        ):
            matching.append(opt)
    if not matching:
        return False, (), (), (), ()
    pushed, retained, has_retained = _split_optimization_predicates(matching)
    all_prunable = all(opt.projection_pruned for opt in matching)
    pred_cols = _dedupe_ordered([
        col for opt in matching for col in opt.predicate_columns
    ])
    if not all_prunable:
        return False, (), pushed, retained, pred_cols
    if has_retained:
        projected = _dedupe_ordered([
            col
            for opt in matching
            for col in (
                *opt.required_columns,
                *opt.projected_columns,
                *opt.predicate_columns,
            )
        ])
    else:
        projected = _dedupe_ordered([
            col
            for opt in matching
            for col in (opt.projected_columns or opt.required_columns)
        ])
    return True, projected, pushed, retained, pred_cols


def _normalize_source_schema(
    source_schema: Mapping[str, str] | Sequence[str] | SchemaSpec | None,
) -> tuple[tuple[str, str], ...]:
    if source_schema is None:
        return ()
    if isinstance(source_schema, SchemaSpec):
        return tuple(
            (col.name, (col.raw_type or col.canonical_type.value).strip() or 'UNKNOWN')
            for col in source_schema.columns
        )
    if isinstance(source_schema, Mapping):
        return tuple(
            (str(name), (str(col_type).strip() or 'UNKNOWN'))
            for name, col_type in source_schema.items()
        )
    if isinstance(source_schema, Sequence) and not isinstance(
        source_schema, (str, bytes, bytearray)
    ):
        return tuple((str(name), 'UNKNOWN') for name in source_schema)
    raise TypeError(f'Unsupported source_schema type: {type(source_schema).__name__}')


def _resolve_schema_entry(
    schema_map: Mapping[str, str],
    lower_map: Mapping[str, tuple[str, str]],
    col_name: str,
) -> tuple[str, str] | None:
    if col_name in schema_map:
        return col_name, schema_map[col_name]
    return lower_map.get(col_name.lower())


def _select_columns_to_check(
    entries: tuple[tuple[str, str], ...],
    *,
    can_prune: bool,
    projected_columns: tuple[str, ...],
    predicate_columns: tuple[str, ...],
    strict_type_validation: bool,
    rejections: list[FederationRejection],
    warnings: list[str],
) -> list[tuple[str, str]]:
    if not can_prune:
        return list(entries)
    schema_map = dict(entries)
    lower_map = {name.lower(): (name, pg_type) for name, pg_type in entries}
    to_check: list[tuple[str, str]] = []
    for col in _dedupe_ordered((*projected_columns, *predicate_columns)):
        resolved = _resolve_schema_entry(schema_map, lower_map, col)
        if resolved is not None:
            to_check.append(resolved)
        elif strict_type_validation:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.UNKNOWN_SCHEMA,
                    message=(
                        f'Column {col!r} is missing from source_schema and '
                        'strict_type_validation is enabled'
                    ),
                    subject=col,
                    remediation='Include the column type in source_schema.',
                )
            )
        else:
            warnings.append(
                f'Column {col!r} was not found in source_schema; '
                'type compatibility could not be verified'
            )
    return to_check


def _run_column_type_checks(
    to_check: Sequence[tuple[str, str]],
    *,
    rejections: list[FederationRejection],
    warnings: list[str],
) -> tuple[FederatedColumnTypeCheck, ...]:
    checks: list[FederatedColumnTypeCheck] = []
    for col_name, pg_type in to_check:
        bq_type, reason, warning = validate_postgres_to_bigquery_type(pg_type)
        if bq_type is not None:
            checks.append(
                FederatedColumnTypeCheck(
                    column_name=col_name,
                    postgres_type=pg_type,
                    bigquery_type=bq_type,
                    supported=True,
                    reason=f'Maps to BigQuery {bq_type}',
                    warning=warning,
                )
            )
            if warning:
                warnings.append(f'{col_name}: {warning}')
        else:
            err_reason = (
                reason or f'Unsupported PostgreSQL type {pg_type!r} for EXTERNAL_QUERY'
            )
            checks.append(
                FederatedColumnTypeCheck(
                    column_name=col_name,
                    postgres_type=pg_type,
                    bigquery_type=None,
                    supported=False,
                    reason=err_reason,
                )
            )
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.UNSUPPORTED_TYPE,
                    message=err_reason,
                    subject=col_name,
                    remediation=(
                        'Cast the column to TEXT in PostgreSQL, exclude it from '
                        'the query, or materialize the table via staging.'
                    ),
                )
            )
    return tuple(checks)


def _validate_read_columns(
    *,
    source_schema: Mapping[str, str] | Sequence[str] | SchemaSpec | None,
    can_prune: bool,
    projected_columns: tuple[str, ...],
    predicate_columns: tuple[str, ...],
    strict_type_validation: bool,
    rejections: list[FederationRejection],
    warnings: list[str],
) -> tuple[FederatedColumnTypeCheck, ...]:
    entries = _normalize_source_schema(source_schema)
    if not entries:
        if strict_type_validation:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.UNKNOWN_SCHEMA,
                    message=(
                        'Source schema is unknown and strict_type_validation is enabled'
                    ),
                    remediation=(
                        'Provide source_schema with PostgreSQL column types or '
                        'disable strict_type_validation.'
                    ),
                )
            )
        else:
            warnings.append(
                'Source schema unknown; PostgreSQL->BigQuery type compatibility '
                'could not be verified offline'
            )
        return ()
    to_check = _select_columns_to_check(
        entries,
        can_prune=can_prune,
        projected_columns=projected_columns,
        predicate_columns=predicate_columns,
        strict_type_validation=strict_type_validation,
        rejections=rejections,
        warnings=warnings,
    )
    return _run_column_type_checks(to_check, rejections=rejections, warnings=warnings)


def _build_remote_select_sql(
    source_table: Table,
    *,
    can_prune: bool,
    projected_columns: tuple[str, ...],
    pushed_predicates: tuple[str, ...],
) -> str:
    identifier = TableIdentifier.from_table(source_table, dialect='postgres')
    parts: list[str] = []
    if identifier.catalog is not None:
        parts.append(quote_postgres_identifier(identifier.catalog))
    schema = identifier.schema or 'public'
    parts.append(quote_postgres_identifier(schema))
    parts.append(quote_postgres_identifier(identifier.name))
    table_sql = '.'.join(parts)
    if not can_prune:
        select_list = '*'
    elif not projected_columns:
        select_list = f'1 AS {_DUMMY_ROW_ALIAS}'
    else:
        select_list = ', '.join(
            quote_postgres_identifier(col) for col in projected_columns
        )
    # Identifiers are quoted with quote_postgres_identifier and the assembled
    # SQL is re-parsed as a single SELECT statement by build_external_query_sql.
    sql = f'SELECT {select_list} FROM {table_sql}'  # noqa: S608
    if pushed_predicates:
        where_expr = (
            pushed_predicates[0]
            if len(pushed_predicates) == 1
            else ' AND '.join(f'({p})' for p in pushed_predicates)
        )
        sql = f'{sql} WHERE {where_expr}'
    return sql


def plan_bigquery_federated_source(  # noqa: PLR0913
    *,
    binding_name: str,
    source_table: Table,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: FederationMapping | None,
    policy: PlannerPolicy | None = None,
    source_schema: Mapping[str, str] | Sequence[str] | SchemaSpec | None = None,
    optimization_plans: Sequence[SourceOptimizationPlan] = (),
    strict_type_validation: bool = False,
) -> FederatedSourcePlan:
    """Plan BigQuery ``EXTERNAL_QUERY`` federation for one PostgreSQL/AlloyDB source.

    Evaluates all policy, mapping, engine, connection, region, pushdown,
    parameter, and type-compatibility checks without performing network calls
    or IAM provisioning.
    """
    rejections: list[FederationRejection] = []
    warnings: list[str] = []
    _check_policy_mapping_engines(
        source_caps=source_caps,
        target_caps=target_caps,
        mapping=mapping,
        policy=policy,
        rejections=rejections,
    )
    connection, source_type, source_type_inferred = _resolve_connection_and_source_type(
        source_table=source_table,
        source_caps=source_caps,
        mapping=mapping,
        rejections=rejections,
    )
    _check_regions(
        connection=connection,
        mapping=mapping,
        source_caps=source_caps,
        target_caps=target_caps,
        policy=policy,
        rejections=rejections,
        warnings=warnings,
    )
    can_prune, projected_cols, pushed_preds, retained_preds, pred_cols = (
        _resolve_pushdown_details(
            binding_name=binding_name,
            source_table=source_table,
            optimization_plans=optimization_plans,
        )
    )
    type_checks = _validate_read_columns(
        source_schema=source_schema,
        can_prune=can_prune,
        projected_columns=projected_cols,
        predicate_columns=pred_cols,
        strict_type_validation=strict_type_validation,
        rejections=rejections,
        warnings=warnings,
    )
    remote_sql: str | None = None
    external_query_sql: str | None = None
    if not rejections and connection is not None:
        try:
            remote_sql = _build_remote_select_sql(
                source_table,
                can_prune=can_prune,
                projected_columns=projected_cols,
                pushed_predicates=pushed_preds,
            )
            external_query_sql = build_external_query_sql(connection, remote_sql)
        except ValueError as exc:
            rejections.append(
                FederationRejection(
                    code=FederationRejectionCode.UNSAFE_IDENTIFIER_OR_SQL,
                    message=str(exc),
                    subject=binding_name,
                    remediation=(
                        'Ensure table/column identifiers and pushed predicates '
                        'contain valid single-statement PostgreSQL SQL without NUL bytes.'
                    ),
                )
            )
            remote_sql = None
            external_query_sql = None
    return FederatedSourcePlan(
        is_allowed=not rejections,
        binding_name=binding_name,
        source_table=source_table,
        source_conn_id=source_caps.conn_id,
        target_conn_id=target_caps.conn_id,
        source_type=source_type,
        source_type_inferred=source_type_inferred,
        connection=connection,
        external_query_sql=external_query_sql,
        remote_sql=remote_sql,
        projected_columns=projected_cols,
        pushed_predicates=pushed_preds,
        retained_predicates=retained_preds,
        column_type_checks=type_checks,
        rejections=tuple(rejections),
        warnings=_dedupe_ordered(warnings),
        provisions_iam=False,
        required_iam_roles=_REQUIRED_IAM_ROLES,
    )


def _register_table_keys(
    by_key: dict[tuple[str | None, str | None, str], FederatedSourcePlan],
    table: Table,
    plan: FederatedSourcePlan,
    dialect: AnalysisDialect,
) -> None:
    for tbl_key in _table_normalized_keys(table, dialect=dialect):
        by_key.setdefault(tbl_key, plan)
    for tbl_key in _table_normalized_keys(table, dialect='postgres'):
        by_key.setdefault(tbl_key, plan)


def _register_binding_keys(
    by_key: dict[tuple[str | None, str | None, str], FederatedSourcePlan],
    binding_name: str,
    plan: FederatedSourcePlan,
    dialect: AnalysisDialect,
) -> None:
    try:
        logical = TableIdentifier.parse(binding_name, dialect=dialect)
    except ValueError:
        return
    by_key.setdefault(logical.normalized_key(dialect), plan)
    if logical.schema is None:
        by_key.setdefault(
            logical.with_defaults(default_schema='public').normalized_key(dialect),
            plan,
        )


def _index_federated_plans(
    federated_plans: Mapping[str, FederatedSourcePlan] | Sequence[FederatedSourcePlan],
    sources: Mapping[str, Table],
    dialect: AnalysisDialect,
) -> tuple[
    dict[str, FederatedSourcePlan],
    dict[tuple[str | None, str | None, str], FederatedSourcePlan],
]:
    by_binding: dict[str, FederatedSourcePlan] = {}
    by_key: dict[tuple[str | None, str | None, str], FederatedSourcePlan] = {}
    items = (
        list(federated_plans.items())
        if isinstance(federated_plans, Mapping)
        else [(plan.binding_name, plan) for plan in federated_plans]
    )
    for key_name, plan in items:
        if not plan.is_allowed or plan.external_query_sql is None:
            continue
        by_binding[key_name] = plan
        by_binding[plan.binding_name] = plan
        _register_table_keys(by_key, plan.source_table, plan, dialect)
    for binding_name, table in sources.items():
        plan = by_binding.get(binding_name)
        if plan is None:
            continue
        _register_table_keys(by_key, table, plan, dialect)
        _register_binding_keys(by_key, binding_name, plan, dialect)
    return by_binding, by_key


def _match_table_plan(
    table_expr: _Node,
    cte_names: frozenset[str],
    by_key: Mapping[tuple[str | None, str | None, str], FederatedSourcePlan],
    dialect: AnalysisDialect,
) -> FederatedSourcePlan | None:
    if not table_expr.name:
        return None
    if (
        not table_expr.db
        and not table_expr.catalog
        and table_expr.name.lower() in cte_names
    ):
        return None
    raw_id = table_identifier_from_exp(table_expr, dialect=dialect)
    plan = by_key.get(raw_id.normalized_key(dialect))
    if plan is not None:
        return plan
    plan = by_key.get(raw_id.normalized_key('postgres'))
    if plan is not None:
        return plan
    if raw_id.schema is None:
        return by_key.get(
            raw_id.with_defaults(default_schema='public').normalized_key(dialect)
        )
    return None


def _split_conjuncts(node: _Node, rt: _SQLGlotRuntime) -> list[_Node]:
    current = node
    while isinstance(current, rt.exp.Paren) and current.this is not None:
        current = current.this
    if isinstance(current, rt.exp.And):
        return [
            *_split_conjuncts(current.this, rt),
            *_split_conjuncts(current.expression, rt),
        ]
    return [current]


def _normalize_predicate_key(
    node: _Node, dialect: AnalysisDialect, rt: _SQLGlotRuntime
) -> str:
    copied = node.copy()
    for col in copied.find_all(rt.exp.Column):
        col.set('table', None)
        col.set('db', None)
        col.set('catalog', None)
    return str(copied.sql(dialect=dialect))


def _pushed_predicate_keys(
    plan: FederatedSourcePlan, dialect: AnalysisDialect
) -> frozenset[str] | None:
    keys: set[str] = set()
    for pred in plan.pushed_predicates:
        expr: _Node | None = None
        rt: _SQLGlotRuntime | None = None
        for parse_dialect in ('postgres', dialect):
            try:
                expr, rt = parse_predicate_expression(pred, dialect=parse_dialect)
                break
            except SQLAnalysisError:
                continue
        if expr is None or rt is None:
            return None
        keys.add(_normalize_predicate_key(expr, dialect, rt))
    return frozenset(keys)


def _select_has_simple_projections(select_expr: _Node, rt: _SQLGlotRuntime) -> bool:
    for item in select_expr.expressions:
        if isinstance(item, (rt.exp.Star, rt.exp.Column)):
            continue
        return False
    return True


def _can_collapse_subquery(
    inner: _Node,
    plan: FederatedSourcePlan,
    dialect: AnalysisDialect,
    rt: _SQLGlotRuntime,
) -> bool:
    has_barrier = (
        not isinstance(inner, rt.exp.Select)
        or bool(inner.args.get('joins'))
        or any(inner.args.get(arg) for arg in _REWRITE_BARRIER_ARGS)
        or not _select_has_simple_projections(inner, rt)
    )
    if has_barrier:
        return False
    where = inner.args.get('where')
    if where is None or where.this is None:
        return not plan.pushed_predicates
    expected = _pushed_predicate_keys(plan, dialect)
    if expected is None:
        return False
    actual = frozenset(
        _normalize_predicate_key(conj, dialect, rt)
        for conj in _split_conjuncts(where.this, rt)
    )
    return actual == expected


def _build_external_query_alias_node(
    plan: FederatedSourcePlan,
    alias_name: str,
    *,
    alias_quoted: bool,
    dialect: AnalysisDialect,
    rt: _SQLGlotRuntime,
) -> _Node:
    assert plan.external_query_sql is not None  # noqa: S101
    ext_expr = rt.sqlglot.parse_one(plan.external_query_sql, read=dialect)
    alias_id = rt.exp.to_identifier(
        alias_name,
        quoted=identifier_needs_quoting(
            alias_name, dialect=dialect, quoted=alias_quoted
        ),
    )
    return rt.exp.Alias(this=ext_expr, alias=alias_id)


def _normalize_scope_column_qualifiers(
    scope: _Node,
    replaced_table_id: TableIdentifier,
    dialect: AnalysisDialect,
) -> None:
    if not replaced_table_id.schema and not replaced_table_id.catalog:
        return
    target_key = replaced_table_id.normalized_key(dialect)
    for col in getattr(scope, 'columns', ()):
        if not col.db and not col.catalog:
            continue
        col_table_key = TableIdentifier(
            name=col.table or '',
            schema=col.db or None,
            catalog=col.catalog or None,
        ).normalized_key(dialect)
        if col_table_key == target_key:
            col.set('catalog', None)
            col.set('db', None)


def _collect_select_scopes(root_scope: _Node) -> list[_Node]:
    scopes: list[_Node] = [root_scope]
    for attr in ('cte_scopes', 'derived_table_scopes', 'subquery_scopes'):
        for child in getattr(root_scope, attr, ()):
            scopes.extend(_collect_select_scopes(child))
    branches = getattr(root_scope, 'set_operation_scopes', None)
    if branches is None:
        branches = getattr(root_scope, 'union_scopes', ())
    for branch in branches:
        scopes.extend(_collect_select_scopes(branch))
    return scopes


def _source_alias_info(node: _Node, fallback_name: str) -> tuple[str, bool]:
    alias_arg = node.args.get('alias')
    if alias_arg is not None:
        alias_this = getattr(alias_arg, 'this', alias_arg)
        name = getattr(alias_this, 'name', '') or str(alias_this)
        return name, bool(getattr(alias_this, 'quoted', False))
    return fallback_name, False


def _rewrite_derived_subquery(
    source_node: _Node,
    cte_names: frozenset[str],
    by_key: Mapping[tuple[str | None, str | None, str], FederatedSourcePlan],
    dialect: AnalysisDialect,
    rt: _SQLGlotRuntime,
) -> bool:
    inner = source_node.this
    from_clause = inner.args.get('from_')
    if (
        from_clause is None
        or not isinstance(from_clause.this, rt.exp.Table)
        or inner.args.get('joins')
    ):
        return False
    inner_table = from_clause.this
    plan = _match_table_plan(inner_table, cte_names, by_key, dialect)
    if plan is None or not _can_collapse_subquery(inner, plan, dialect, rt):
        return False
    outer_alias, outer_quoted = _source_alias_info(source_node, inner_table.name)
    replacement = _build_external_query_alias_node(
        plan,
        outer_alias,
        alias_quoted=outer_quoted,
        dialect=dialect,
        rt=rt,
    )
    source_node.replace(replacement)
    return True


def _rewrite_source_node(
    source_node: _Node,
    scope: _Node,
    cte_names: frozenset[str],
    by_key: Mapping[tuple[str | None, str | None, str], FederatedSourcePlan],
    dialect: AnalysisDialect,
    rt: _SQLGlotRuntime,
) -> bool:
    if isinstance(source_node, rt.exp.Table):
        plan = _match_table_plan(source_node, cte_names, by_key, dialect)
        if plan is None:
            return False
        raw_id = table_identifier_from_exp(source_node, dialect=dialect)
        alias_name, alias_quoted = _source_alias_info(source_node, source_node.name)
        replacement = _build_external_query_alias_node(
            plan,
            alias_name,
            alias_quoted=alias_quoted,
            dialect=dialect,
            rt=rt,
        )
        source_node.replace(replacement)
        _normalize_scope_column_qualifiers(scope, raw_id, dialect)
        return True
    if isinstance(source_node, rt.exp.Subquery) and isinstance(
        source_node.this, rt.exp.Select
    ):
        return _rewrite_derived_subquery(source_node, cte_names, by_key, dialect, rt)
    return False


def rewrite_sql_with_external_queries(
    sql: str,
    federated_plans: Mapping[str, FederatedSourcePlan] | Sequence[FederatedSourcePlan],
    *,
    sources: Mapping[str, Table],
    execution_dialect: str = 'bigquery',
) -> str:
    """Rewrite federated source references in SQL to ``EXTERNAL_QUERY(...)`` calls.

    Derived table wrappers are collapsed into ``EXTERNAL_QUERY(...) AS alias``
    only when all inner projections are simple columns and the inner ``WHERE``
    exactly matches the plan's pushed predicates; otherwise only the inner
    physical ``FROM`` table is replaced so retained predicates (such as
    parameterized filters) continue executing in BigQuery.
    """
    dialect = normalize_dialect(execution_dialect)
    by_binding, by_key = _index_federated_plans(federated_plans, sources, dialect)
    if not by_binding and not by_key:
        return sql
    expr, _kind, rt = parse_single_query(sql, dialect=dialect)
    try:
        root_scope = rt.build_scope(expr)
        if root_scope is None:
            return sql
        modified = False
        for scope in _collect_select_scopes(root_scope):
            select_expr = scope.expression
            if not isinstance(select_expr, rt.exp.Select):
                continue
            cte_names = frozenset(
                str(name).lower()
                for name in (getattr(scope, 'cte_sources', None) or {})
            )
            candidates: list[_Node] = []
            from_clause = select_expr.args.get('from_')
            if from_clause is not None and from_clause.this is not None:
                candidates.append(from_clause.this)
            candidates.extend(
                join.this
                for join in select_expr.args.get('joins') or ()
                if join.this is not None
            )
            for node in candidates:
                if _rewrite_source_node(node, scope, cte_names, by_key, dialect, rt):
                    modified = True
        return str(expr.sql(dialect=dialect)) if modified else sql
    except SQLAnalysisError:
        raise
    except (rt.parse_error, rt.optimize_error, rt.sqlglot_error) as exc:
        raise SQLParseError(
            redact_secrets(f'Failed to rewrite SQL with BigQuery EXTERNAL_QUERY: {exc}')
        ) from None
