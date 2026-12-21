"""AlloyDB FDW federation planning and AlloyDB sync safety evaluation.

All SQL parsing, parameter detection, and table rewrites delegate lazily to
:mod:`airsql.analysis` so ``sqlglot``, ``psycopg``, and
``google.cloud.bigquery`` are never imported at module load time, and no
SQLGlot node or exception leaks into public APIs. AirSQL never provisions FDW
extensions or IAM roles.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from airsql.analysis._adapter import extract_parameters, parse_predicate_expression
from airsql.analysis.types import AnalysisDialect, SQLAnalysisError, TableIdentifier
from airsql.planner.capabilities import (
    EffectiveCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    RelationKind,
    WriteModeKind,
    _contains_secret,
    normalize_region,
    redact_secrets,
    write_mode_kind,
)
from airsql.planner.federation import quote_postgres_identifier
from airsql.planner.policies import MovementMode, PlannerPolicy
from airsql.schema import SchemaSpec

if TYPE_CHECKING:
    from airsql.modes import LoadStrategy, WriteMode
    from airsql.planner.pushdown import SourceOptimizationPlan
    from airsql.table import Table

__all__ = [
    'ALLOYDB_SYNC_STRATEGY_DESCRIPTOR',
    'AlloyDBFDWExtension',
    'AlloyDBFDWPlan',
    'AlloyDBFDWPlanError',
    'AlloyDBFDWRejection',
    'AlloyDBFDWRejectionCode',
    'AlloyDBSyncEvaluation',
    'AlloyDBSyncRejection',
    'AlloyDBSyncRejectionCode',
    'AlloyDBSyncSafetyError',
    'AlloyDBSyncStrategyDescriptor',
    'AlloyDBUnsupportedMechanism',
    'FDWColumnTypeCheck',
    'FDWPushdownBoundary',
    'ForeignTableMetadata',
    'build_foreign_table_ddl_hint',
    'evaluate_alloydb_sync_strategy',
    'get_fdw_pushdown_boundary',
    'plan_alloydb_fdw_source',
    'rewrite_sql_with_fdw_tables',
    'validate_alloydb_platform_mechanism',
    'validate_bigquery_to_alloydb_type',
    'validate_postgres_fdw_type',
]

_BQ_FDW_RECOMMENDED_MAX_ROWS = 5_000_000
_BQ_FDW_RECOMMENDED_MAX_BYTES = 2 * 1024**3
_PG_NUMERIC_MAX_PRECISION = 1000
_MAX_MODIFIER_ARGS = 2
_QUALIFIED_PARTS = 2
_BQ_NUMERIC_MAX_PRECISION = 38
_BQ_NUMERIC_MAX_SCALE = 9

_SECRET_OPTION_KEY_RE = re.compile(
    r'(?:password|passwd|pwd|passphrase|secret|token|key|credential|dsn|private)',
    re.IGNORECASE,
)
_ANGLE_ARRAY_RE = re.compile(r'^array\s*<\s*(?P<inner>.+)\s*>$', re.IGNORECASE)
_BRACKET_SUFFIX_RE = re.compile(r'(?:\[\s*\d*\s*\])+$')
_SINGLE_BRACKET_RE = re.compile(r'\[\s*\d*\s*\]')
_MODIFIER_RE = re.compile(
    r'^(?P<base>[a-z][a-z0-9_ ]*?)'
    r'(?:\(\s*(?P<args>[^()]*)\s*\))?'
    r'(?P<suffix>\s+(?:with|without)\s+time\s+zone)?$'
)
_UNSUPPORTED_GCS_MECHANISMS = frozenset({
    'native_gcs_external_table',
    'gcs_external_table',
    'gcs_fdw',
    'gcs_external',
})
_COLUMNAR_ENGINE_MECHANISMS = frozenset({
    'google_columnar_engine',
    'columnar_engine',
})

_SIMPLE_BQ_TO_ALLOYDB: dict[str, str] = {
    'bool': 'boolean',
    'boolean': 'boolean',
    'int64': 'bigint',
    'int': 'bigint',
    'integer': 'bigint',
    'smallint': 'bigint',
    'bigint': 'bigint',
    'tinyint': 'bigint',
    'byteint': 'bigint',
    'float64': 'double precision',
    'float': 'double precision',
    'string': 'text',
    'bytes': 'bytea',
    'date': 'date',
    'time': 'time without time zone',
    'datetime': 'timestamp without time zone',
    'timestamp': 'timestamp with time zone',
    'json': 'jsonb',
}
_BQ_LENGTH_MODIFIER_TYPES = frozenset({'string', 'bytes'})
_BQ_UNSUPPORTED_TYPES = frozenset({
    'geography',
    'struct',
    'record',
    'interval',
    'range',
})
_BQ_TYPE_REMEDIATION = (
    'cast the column to STRING in BigQuery, exclude it from the query, '
    'or materialize via staging'
)

_PG_FDW_SUPPORTED_SCALAR_TYPES = frozenset({
    'boolean',
    'bool',
    'smallint',
    'int2',
    'integer',
    'int',
    'int4',
    'bigint',
    'int8',
    'smallserial',
    'serial',
    'bigserial',
    'real',
    'float4',
    'double precision',
    'float8',
    'float',
    'numeric',
    'decimal',
    'text',
    'varchar',
    'character varying',
    'char',
    'character',
    'bpchar',
    'name',
    'citext',
    'uuid',
    'bytea',
    'date',
    'time',
    'time without time zone',
    'timetz',
    'time with time zone',
    'timestamp',
    'timestamp without time zone',
    'timestamptz',
    'timestamp with time zone',
    'interval',
    'json',
    'jsonb',
    'inet',
    'cidr',
    'macaddr',
    'macaddr8',
    'xml',
    'money',
    'bit',
    'bit varying',
    'varbit',
    'point',
    'line',
    'lseg',
    'box',
    'path',
    'polygon',
    'circle',
    'int4range',
    'int8range',
    'numrange',
    'tsrange',
    'tstzrange',
    'daterange',
    'int4multirange',
    'int8multirange',
    'nummultirange',
    'tsmultirange',
    'tstzmultirange',
    'datemultirange',
})
_PG_FDW_MODIFIER_TYPES = frozenset({
    'numeric',
    'decimal',
    'varchar',
    'character varying',
    'char',
    'character',
    'bpchar',
    'bit',
    'bit varying',
    'varbit',
    'time',
    'time without time zone',
    'timetz',
    'time with time zone',
    'timestamp',
    'timestamp without time zone',
    'timestamptz',
    'timestamp with time zone',
    'interval',
    'float',
})
_PG_NUMERIC_MODIFIER_TYPES = frozenset({'numeric', 'decimal'})
_PG_LENGTH_MODIFIER_TYPES = frozenset({
    'varchar',
    'character varying',
    'char',
    'character',
    'bpchar',
    'bit',
    'bit varying',
    'varbit',
})
_PG_TIME_PRECISION_MODIFIER_TYPES = frozenset({
    'time',
    'timetz',
    'time without time zone',
    'time with time zone',
    'timestamp',
    'timestamptz',
    'timestamp without time zone',
    'timestamp with time zone',
    'interval',
})
_PG_TIME_MAX_PRECISION = 6
_PG_FLOAT_MODIFIER_TYPES = frozenset({'float'})
_PG_FLOAT_MAX_PRECISION = 53
_PG_PSEUDO_OR_INTERNAL_TYPES = frozenset({
    'regclass',
    'regproc',
    'regprocedure',
    'regoper',
    'regoperator',
    'regconfig',
    'regdictionary',
    'regnamespace',
    'regcollation',
    'regtype',
    'regrole',
    'trigger',
    'event_trigger',
    'internal',
    'void',
    'anyelement',
    'anyarray',
    'anynonarray',
    'anycompatible',
    'anycompatiblearray',
    'anycompatiblenonarray',
    'anycompatiblerange',
    'anycompatiblemultirange',
    'anyenum',
    'anyrange',
    'anymultirange',
    'any',
    'opaque',
    'record',
    'cstring',
    'unknown',
    'pg_lsn',
    'language_handler',
    'fdw_handler',
    'index_am_handler',
    'tsm_handler',
    'table_am_handler',
})
_PG_TYPE_REMEDIATION = (
    'cast the column to text on the remote PostgreSQL server, exclude it '
    'from the query, or replicate it via logical replication/staging'
)

_SYNC_SUPPORTED_WRITE_MODES = (
    WriteModeKind.APPEND,
    WriteModeKind.REPLACE,
    WriteModeKind.REPLACE_TRUNCATE,
)
_SYNC_ALLOWED_EVAL_MODES = frozenset({
    *_SYNC_SUPPORTED_WRITE_MODES,
    WriteModeKind.READER_SAFE_REPLACE,
})
_SYNC_ALTERNATIVE = (
    'bq_to_pg_direct_arrow or bq_to_pg_gcs_staging with Replace(reader_safe=True)'
)
_SYNC_CONCURRENT_HAZARD = (
    'alloydb_sync replace drops and recreates the target table upfront, '
    'exposing an empty or partial table to concurrent readers during import.'
)

_BIGLAKE_SOURCE_TYPES = frozenset({
    FederationSourceType.BIGLAKE_ICEBERG,
})
_BIGQUERY_RELATION_KINDS = frozenset({
    RelationKind.MANAGED_TABLE,
    RelationKind.TEMP_TABLE,
    RelationKind.BIGLAKE_TABLE,
    RelationKind.BIGLAKE_EXTERNAL_TABLE,
    RelationKind.BIGLAKE_ICEBERG_EXTERNAL,
    RelationKind.BIGLAKE_MANAGED_ICEBERG,
})

_SOURCE_STATS_ROW_KEYS = ('estimated_rows', 'row_count', 'num_rows', 'rows')
_SOURCE_STATS_BYTE_KEYS = (
    'estimated_bytes',
    'bytes',
    'size_bytes',
    'total_logical_bytes',
)


class AlloyDBFDWExtension(StrEnum):
    """Supported foreign data wrapper extensions for AlloyDB planning."""

    BIGQUERY_FDW = 'bigquery_fdw'
    POSTGRES_FDW = 'postgres_fdw'


class AlloyDBUnsupportedMechanism(StrEnum):
    """Mechanisms commonly conflated with AlloyDB external-table federation."""

    FILE_FDW = 'file_fdw'
    NATIVE_GCS_EXTERNAL_TABLE = 'native_gcs_external_table'
    GOOGLE_COLUMNAR_ENGINE = 'google_columnar_engine'


class AlloyDBFDWRejectionCode(StrEnum):
    """Machine-readable reasons AlloyDB FDW planning rejected a source."""

    MISSING_MAPPING = 'missing_mapping'
    UNAPPROVED_MAPPING = 'unapproved_mapping'
    UNSUPPORTED_EXTENSION = 'unsupported_extension'
    UNSUPPORTED_SOURCE_ENGINE = 'unsupported_source_engine'
    UNSUPPORTED_TARGET_ENGINE = 'unsupported_target_engine'
    PLATFORM_UNSUPPORTED_FILE_FDW = 'platform_unsupported_file_fdw'
    PLATFORM_UNSUPPORTED_GCS_EXTERNAL = 'platform_unsupported_gcs_external'
    MISCONCEPTION_COLUMNAR_ENGINE = 'misconception_columnar_engine'
    INVALID_SERVER_OR_TABLE = 'invalid_server_or_table'
    REGION_MISMATCH = 'region_mismatch'
    UNKNOWN_REGION = 'unknown_region'
    UNSUPPORTED_TYPE = 'unsupported_type'
    UNKNOWN_SCHEMA = 'unknown_schema'
    READ_ONLY_FOREIGN_TABLE = 'read_only_foreign_table'
    UNSAFE_IDENTIFIER_OR_SQL = 'unsafe_identifier_or_sql'
    POLICY_DENIED = 'policy_denied'
    COST_OR_ROW_LIMIT_EXCEEDED = 'cost_or_row_limit_exceeded'


class AlloyDBSyncRejectionCode(StrEnum):
    """Machine-readable reasons AlloyDB BigQuery sync evaluation rejected a run."""

    READER_SAFE_REPLACE_UNSUPPORTED = 'reader_safe_replace_unsupported'
    UNSUPPORTED_ENGINE_PAIR = 'unsupported_engine_pair'
    UNSUPPORTED_WRITE_MODE = 'unsupported_write_mode'
    READ_ONLY_TARGET = 'read_only_target'
    REGION_MISMATCH = 'region_mismatch'
    UNKNOWN_REGION = 'unknown_region'
    SYNC_NOT_OPTED_IN = 'sync_not_opted_in'
    POLICY_DENIED = 'policy_denied'


def _validate_safe_identifier_field(value: str, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{name} must be a non-empty string')
    cleaned = value.strip()
    if '\x00' in cleaned or ';' in cleaned:
        raise ValueError(f'{name} must not contain NUL bytes or semicolons')
    if _contains_secret(cleaned):
        raise ValueError(f'{name} must not contain secret material')
    return cleaned


def _redact_option_value(key: str, value: str) -> str:
    if _SECRET_OPTION_KEY_RE.search(key) is not None:
        return '[REDACTED]'
    return redact_secrets(value)


def _dedupe_ordered(values: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for value in values:
        if value not in seen:
            seen.add(value)
            ordered.append(value)
    return tuple(ordered)


def _coerce_fdw_extension(extension: AlloyDBFDWExtension | str) -> AlloyDBFDWExtension:
    if isinstance(extension, AlloyDBFDWExtension):
        return extension
    normalized = str(extension).strip().lower()
    rejection = validate_alloydb_platform_mechanism(normalized)
    if rejection is not None:
        raise ValueError(rejection.message)
    try:
        return AlloyDBFDWExtension(normalized)
    except ValueError as exc:
        raise ValueError(
            f'Unsupported AlloyDB FDW extension {extension!r}; '
            'expected bigquery_fdw or postgres_fdw'
        ) from exc


@dataclass(frozen=True, slots=True, kw_only=True)
class ForeignTableMetadata:
    """Catalog metadata describing an existing PostgreSQL/AlloyDB foreign table."""

    foreign_table_name: str
    server_name: str
    extension: str
    remote_table: str
    remote_relation_kind: RelationKind = RelationKind.MANAGED_TABLE
    read_only: bool = True
    options: Mapping[str, str] = field(default_factory=dict)
    schema: str | None = None
    location: str | None = None

    def __post_init__(self) -> None:
        ft_name = _validate_safe_identifier_field(
            self.foreign_table_name, 'foreign_table_name'
        )
        srv_name = _validate_safe_identifier_field(self.server_name, 'server_name')
        ext = _validate_safe_identifier_field(self.extension, 'extension').lower()
        remote = _validate_safe_identifier_field(self.remote_table, 'remote_table')
        schema: str | None = None
        if self.schema is not None and self.schema.strip():
            schema = _validate_safe_identifier_field(self.schema, 'schema')
        location = normalize_region(self.location)
        if location is not None and _contains_secret(location):
            raise ValueError('location must not contain secret material')
        normalized_opts: dict[str, str] = {}
        for key, value in self.options.items():
            key_str = str(key)
            val_str = str(value)
            if '\x00' in key_str or '\x00' in val_str:
                raise ValueError('Foreign table options must not contain NUL bytes')
            normalized_opts[key_str] = val_str
        object.__setattr__(self, 'foreign_table_name', ft_name)
        object.__setattr__(self, 'server_name', srv_name)
        object.__setattr__(self, 'extension', ext)
        object.__setattr__(self, 'remote_table', remote)
        object.__setattr__(
            self, 'remote_relation_kind', RelationKind(self.remote_relation_kind)
        )
        object.__setattr__(self, 'options', MappingProxyType(normalized_opts))
        object.__setattr__(self, 'schema', schema)
        object.__setattr__(self, 'location', location)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'foreign_table_name': redact_secrets(self.foreign_table_name),
            'server_name': redact_secrets(self.server_name),
            'extension': self.extension,
            'remote_table': redact_secrets(self.remote_table),
            'remote_relation_kind': self.remote_relation_kind.value,
            'read_only': self.read_only,
            'options': {
                redact_secrets(k): _redact_option_value(k, self.options[k])
                for k in sorted(self.options)
            },
            'schema': redact_secrets(self.schema) if self.schema is not None else None,
            'location': self.location,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class FDWColumnTypeCheck:
    """Compatibility check result for one column read through an FDW."""

    column_name: str
    source_type: str
    alloydb_type: str | None = None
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
            'source_type': redact_secrets(self.source_type),
            'alloydb_type': self.alloydb_type,
            'supported': self.supported,
            'reason': self.reason,
            'warning': self.warning,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class FDWPushdownBoundary:
    """Declared pushdown and cost boundary for a supported FDW extension."""

    extension: AlloyDBFDWExtension
    supports_projection_pushdown: bool
    supports_predicate_pushdown: bool
    supports_limit_pushdown: bool
    supports_aggregate_pushdown: bool
    supports_join_pushdown: bool
    supports_sort_pushdown: bool
    supports_writes: bool
    cost_model_notes: tuple[str, ...] = ()
    recommended_max_rows: int | None = None
    recommended_max_bytes: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'extension', AlloyDBFDWExtension(self.extension))
        object.__setattr__(self, 'cost_model_notes', tuple(self.cost_model_notes))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'extension': self.extension.value,
            'supports_projection_pushdown': self.supports_projection_pushdown,
            'supports_predicate_pushdown': self.supports_predicate_pushdown,
            'supports_limit_pushdown': self.supports_limit_pushdown,
            'supports_aggregate_pushdown': self.supports_aggregate_pushdown,
            'supports_join_pushdown': self.supports_join_pushdown,
            'supports_sort_pushdown': self.supports_sort_pushdown,
            'supports_writes': self.supports_writes,
            'cost_model_notes': list(self.cost_model_notes),
            'recommended_max_rows': self.recommended_max_rows,
            'recommended_max_bytes': self.recommended_max_bytes,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class AlloyDBFDWRejection:
    """Actionable rejection emitted while planning an AlloyDB FDW source."""

    code: AlloyDBFDWRejectionCode
    message: str
    subject: str | None = None
    remediation: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', AlloyDBFDWRejectionCode(self.code))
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
class AlloyDBFDWPlan:
    """Deterministic AlloyDB FDW federation plan for a single source."""

    is_allowed: bool
    binding_name: str
    extension: str | None
    foreign_table: ForeignTableMetadata | None
    source_conn_id: str
    target_conn_id: str
    remote_relation_kind: RelationKind
    pushdown_boundary: FDWPushdownBoundary | None
    projected_columns: tuple[str, ...] = ()
    pushed_predicates: tuple[str, ...] = ()
    retained_predicates: tuple[str, ...] = ()
    column_type_checks: tuple[FDWColumnTypeCheck, ...] = ()
    foreign_table_ref_sql: str | None = None
    setup_ddl_hint: str | None = None
    provisions_extensions: bool = False
    provisions_iam: bool = False
    required_extensions: tuple[str, ...] = ()
    rejections: tuple[AlloyDBFDWRejection, ...] = ()
    warnings: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.provisions_extensions:
            raise ValueError(
                'AirSQL never auto-provisions FDW extensions on AlloyDB/PostgreSQL'
            )
        if self.provisions_iam:
            raise ValueError(
                'AirSQL never auto-provisions IAM roles for AlloyDB FDW access'
            )
        object.__setattr__(
            self, 'remote_relation_kind', RelationKind(self.remote_relation_kind)
        )
        object.__setattr__(self, 'projected_columns', tuple(self.projected_columns))
        object.__setattr__(self, 'pushed_predicates', tuple(self.pushed_predicates))
        object.__setattr__(self, 'retained_predicates', tuple(self.retained_predicates))
        object.__setattr__(self, 'column_type_checks', tuple(self.column_type_checks))
        object.__setattr__(self, 'required_extensions', tuple(self.required_extensions))
        object.__setattr__(self, 'rejections', tuple(self.rejections))
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(warning) for warning in self.warnings),
        )
        if self.setup_ddl_hint is not None:
            object.__setattr__(
                self, 'setup_ddl_hint', redact_secrets(self.setup_ddl_hint)
            )

    def explain(self) -> str:
        """Return a deterministic, redacted human-readable plan explanation."""
        status = 'ALLOWED' if self.is_allowed else 'REJECTED'
        ext_label = self.extension or 'none'
        supported_count = sum(1 for item in self.column_type_checks if item.supported)
        unsupported_count = len(self.column_type_checks) - supported_count
        lines = [
            f'AlloyDB FDW plan [{status}]: binding={self.binding_name} '
            f'source={self.source_conn_id} target={self.target_conn_id}',
            f'extension={ext_label} relation_kind={self.remote_relation_kind.value}',
            f'provisions_extensions={self.provisions_extensions} '
            f'provisions_iam={self.provisions_iam} '
            f'required_extensions={", ".join(self.required_extensions) or "none"}',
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
        if self.foreign_table_ref_sql is not None:
            lines.append(f'foreign_table_ref_sql: {self.foreign_table_ref_sql}')
        for rejection in self.rejections:
            subject = f' [{rejection.subject}]' if rejection.subject else ''
            lines.append(
                f'rejection {rejection.code.value}{subject}: {rejection.message}'
            )
            if rejection.remediation:
                lines.append(f'  remediation: {rejection.remediation}')
        lines.extend(f'warning: {warning}' for warning in self.warnings)
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'is_allowed': self.is_allowed,
            'binding_name': redact_secrets(self.binding_name),
            'extension': self.extension,
            'foreign_table': (
                self.foreign_table.to_dict() if self.foreign_table is not None else None
            ),
            'source_conn_id': redact_secrets(self.source_conn_id),
            'target_conn_id': redact_secrets(self.target_conn_id),
            'remote_relation_kind': self.remote_relation_kind.value,
            'pushdown_boundary': (
                self.pushdown_boundary.to_dict()
                if self.pushdown_boundary is not None
                else None
            ),
            'projected_columns': list(self.projected_columns),
            'pushed_predicates': [redact_secrets(p) for p in self.pushed_predicates],
            'retained_predicates': [
                redact_secrets(p) for p in self.retained_predicates
            ],
            'column_type_checks': [item.to_dict() for item in self.column_type_checks],
            'foreign_table_ref_sql': (
                redact_secrets(self.foreign_table_ref_sql)
                if self.foreign_table_ref_sql is not None
                else None
            ),
            'setup_ddl_hint': (
                redact_secrets(self.setup_ddl_hint)
                if self.setup_ddl_hint is not None
                else None
            ),
            'provisions_extensions': self.provisions_extensions,
            'provisions_iam': self.provisions_iam,
            'required_extensions': list(self.required_extensions),
            'rejections': [item.to_dict() for item in self.rejections],
            'warnings': list(self.warnings),
        }

    def require_allowed(self) -> AlloyDBFDWPlan:
        """Return self when allowed, otherwise raise :class:`AlloyDBFDWPlanError`."""
        if not self.is_allowed:
            raise AlloyDBFDWPlanError(self)
        return self


class AlloyDBFDWPlanError(ValueError):
    """Raised when an :class:`AlloyDBFDWPlan` is rejected."""

    def __init__(self, plan: AlloyDBFDWPlan) -> None:
        self.plan = plan
        super().__init__(plan.explain())


@dataclass(frozen=True, slots=True, kw_only=True)
class AlloyDBSyncStrategyDescriptor:
    """Safety descriptor for the opt-in ``alloydb_sync`` transfer strategy."""

    strategy_name: str = 'alloydb_sync'
    source_engine: EngineKind = EngineKind.BIGQUERY
    target_engine: EngineKind = EngineKind.ALLOYDB
    supported_write_modes: tuple[WriteModeKind, ...] = _SYNC_SUPPORTED_WRITE_MODES
    supports_reader_safe_replace: bool = False
    drops_and_recreates_on_replace: bool = True
    concurrent_reader_hazard: str = _SYNC_CONCURRENT_HAZARD
    safety_notes: tuple[str, ...] = (
        'Opt-in only via PlannerPolicy(allow_alloydb_sync=True).',
        'Cannot satisfy reader-safe replacement (#77); use '
        'bq_to_pg_direct_arrow or bq_to_pg_gcs_staging with '
        'Replace(reader_safe=True) instead.',
        'Replace drops and recreates the target table upfront, exposing an '
        'empty or partial table to concurrent readers during import.',
    )

    def __post_init__(self) -> None:
        object.__setattr__(self, 'source_engine', EngineKind(self.source_engine))
        object.__setattr__(self, 'target_engine', EngineKind(self.target_engine))
        object.__setattr__(
            self,
            'supported_write_modes',
            tuple(WriteModeKind(m) for m in self.supported_write_modes),
        )
        object.__setattr__(self, 'safety_notes', tuple(self.safety_notes))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'strategy_name': self.strategy_name,
            'source_engine': self.source_engine.value,
            'target_engine': self.target_engine.value,
            'supported_write_modes': [m.value for m in self.supported_write_modes],
            'supports_reader_safe_replace': self.supports_reader_safe_replace,
            'drops_and_recreates_on_replace': self.drops_and_recreates_on_replace,
            'concurrent_reader_hazard': self.concurrent_reader_hazard,
            'safety_notes': list(self.safety_notes),
        }


ALLOYDB_SYNC_STRATEGY_DESCRIPTOR = AlloyDBSyncStrategyDescriptor()


@dataclass(frozen=True, slots=True, kw_only=True)
class AlloyDBSyncRejection:
    """Actionable rejection emitted while evaluating ``alloydb_sync`` safety."""

    code: AlloyDBSyncRejectionCode
    message: str
    subject: str | None = None
    remediation: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', AlloyDBSyncRejectionCode(self.code))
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
class AlloyDBSyncEvaluation:
    """Fail-closed eligibility and safety evaluation for ``alloydb_sync``."""

    eligible: bool
    descriptor: AlloyDBSyncStrategyDescriptor
    source_conn_id: str
    target_conn_id: str
    write_mode: WriteModeKind | None
    reader_safe_required: bool
    rejections: tuple[AlloyDBSyncRejection, ...] = ()
    warnings: tuple[str, ...] = ()
    recommended_alternative: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'rejections', tuple(self.rejections))
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(warning) for warning in self.warnings),
        )
        if self.recommended_alternative is not None:
            object.__setattr__(
                self,
                'recommended_alternative',
                redact_secrets(self.recommended_alternative),
            )

    def explain(self) -> str:
        """Return a deterministic, redacted human-readable summary."""
        status = 'ELIGIBLE' if self.eligible else 'REJECTED'
        mode_label = self.write_mode.value if self.write_mode is not None else 'none'
        lines = [
            f'alloydb_sync evaluation [{status}]: '
            f'{self.source_conn_id} -> {self.target_conn_id} '
            f'write_mode={mode_label} reader_safe_required={self.reader_safe_required}',
        ]
        for rejection in self.rejections:
            subject = f' [{rejection.subject}]' if rejection.subject else ''
            lines.append(
                f'rejection {rejection.code.value}{subject}: {rejection.message}'
            )
            if rejection.remediation:
                lines.append(f'  remediation: {rejection.remediation}')
        lines.extend(f'warning: {warning}' for warning in self.warnings)
        if self.recommended_alternative:
            lines.append(f'recommended_alternative: {self.recommended_alternative}')
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'eligible': self.eligible,
            'descriptor': self.descriptor.to_dict(),
            'source_conn_id': redact_secrets(self.source_conn_id),
            'target_conn_id': redact_secrets(self.target_conn_id),
            'write_mode': (
                self.write_mode.value if self.write_mode is not None else None
            ),
            'reader_safe_required': self.reader_safe_required,
            'rejections': [item.to_dict() for item in self.rejections],
            'warnings': list(self.warnings),
            'recommended_alternative': self.recommended_alternative,
        }

    def require_eligible(self) -> AlloyDBSyncEvaluation:
        """Return self when eligible, otherwise raise :class:`AlloyDBSyncSafetyError`."""
        if not self.eligible:
            raise AlloyDBSyncSafetyError(self)
        return self


class AlloyDBSyncSafetyError(ValueError):
    """Raised when an :class:`AlloyDBSyncEvaluation` is rejected."""

    def __init__(self, evaluation: AlloyDBSyncEvaluation) -> None:
        self.evaluation = evaluation
        super().__init__(evaluation.explain())


_PUSHDOWN_BOUNDARIES: dict[AlloyDBFDWExtension, FDWPushdownBoundary] = {
    AlloyDBFDWExtension.BIGQUERY_FDW: FDWPushdownBoundary(
        extension=AlloyDBFDWExtension.BIGQUERY_FDW,
        supports_projection_pushdown=True,
        supports_predicate_pushdown=True,
        supports_limit_pushdown=True,
        supports_aggregate_pushdown=False,
        supports_join_pushdown=False,
        supports_sort_pushdown=False,
        supports_writes=False,
        recommended_max_rows=_BQ_FDW_RECOMMENDED_MAX_ROWS,
        recommended_max_bytes=_BQ_FDW_RECOMMENDED_MAX_BYTES,
        cost_model_notes=(
            'Uses the BigQuery Storage Read API; queries are billed by bytes '
            'scanned in BigQuery after projection and filter pushdown.',
            'Read-only federation covering BigQuery managed tables and '
            'BigLake/Iceberg tables; writes are not supported.',
        ),
    ),
    AlloyDBFDWExtension.POSTGRES_FDW: FDWPushdownBoundary(
        extension=AlloyDBFDWExtension.POSTGRES_FDW,
        supports_projection_pushdown=True,
        supports_predicate_pushdown=True,
        supports_limit_pushdown=True,
        supports_aggregate_pushdown=True,
        supports_join_pushdown=True,
        supports_sort_pushdown=True,
        supports_writes=False,
        cost_model_notes=(
            'Same-server joins can be pushed down when foreign tables share '
            'the same postgres_fdw server.',
            'Configure use_remote_estimate for planner accuracy and tune '
            'fetch_size for round-trip overhead; AirSQL plans reads only.',
        ),
    ),
}


def get_fdw_pushdown_boundary(
    extension: AlloyDBFDWExtension | str,
) -> FDWPushdownBoundary:
    """Return the pushdown and cost boundary for a supported FDW extension."""
    ext = _coerce_fdw_extension(extension)
    return _PUSHDOWN_BOUNDARIES[ext]


def validate_alloydb_platform_mechanism(
    mechanism: str,
) -> AlloyDBFDWRejection | None:
    """Return a platform-boundary rejection for unsupported AlloyDB mechanisms."""
    if not isinstance(mechanism, str):
        return None
    normalized = mechanism.strip().lower()
    if normalized == AlloyDBUnsupportedMechanism.FILE_FDW.value:
        return AlloyDBFDWRejection(
            code=AlloyDBFDWRejectionCode.PLATFORM_UNSUPPORTED_FILE_FDW,
            message=(
                'AlloyDB does NOT provide file_fdw; local filesystem foreign '
                'tables are unavailable on AlloyDB.'
            ),
            subject=normalized,
            remediation=(
                'Use GCS batch import/export for files, or federate via '
                'bigquery_fdw or postgres_fdw.'
            ),
        )
    if normalized in _UNSUPPORTED_GCS_MECHANISMS:
        return AlloyDBFDWRejection(
            code=AlloyDBFDWRejectionCode.PLATFORM_UNSUPPORTED_GCS_EXTERNAL,
            message=(
                'AlloyDB has no native GCS external tables; GCS access is '
                'batch import/export only.'
            ),
            subject=normalized,
            remediation=(
                'Use GCS batch import/export, or expose GCS data as a '
                'BigQuery external/BigLake table and query it via bigquery_fdw.'
            ),
        )
    if normalized in _COLUMNAR_ENGINE_MECHANISMS:
        return AlloyDBFDWRejection(
            code=AlloyDBFDWRejectionCode.MISCONCEPTION_COLUMNAR_ENGINE,
            message=(
                'google_columnar_engine is an in-memory HTAP columnar cache '
                'for local AlloyDB tables, NOT an external table or federation '
                'mechanism.'
            ),
            subject=normalized,
            remediation=(
                'Use bigquery_fdw or postgres_fdw for foreign tables; reserve '
                'google_columnar_engine for accelerating local analytical scans.'
            ),
        )
    return None


def _parse_bq_numeric_type(
    original: str, base: str, raw_args: str | None
) -> tuple[str | None, str | None, str | None]:
    warning: str | None = None
    if base in {'bignumeric', 'bigdecimal'}:
        warning = (
            'BigQuery BIGNUMERIC/BIGDECIMAL maps to PostgreSQL numeric; '
            'values exceeding PostgreSQL precision/scale limits may overflow'
        )
    if raw_args is None:
        return 'numeric', None, warning
    parts = [part.strip() for part in raw_args.split(',')]
    if len(parts) not in {1, _MAX_MODIFIER_ARGS} or not all(
        part.isdigit() for part in parts
    ):
        return (
            None,
            f'Invalid numeric modifier in BigQuery type {original!r}; '
            f'{_BQ_TYPE_REMEDIATION}',
            None,
        )
    precision = int(parts[0])
    scale = int(parts[1]) if len(parts) == _MAX_MODIFIER_ARGS else 0
    if not (1 <= precision <= _PG_NUMERIC_MAX_PRECISION and 0 <= scale <= precision):
        return (
            None,
            f'BigQuery type {original!r} precision/scale exceeds PostgreSQL '
            f'NUMERIC limits (1..{_PG_NUMERIC_MAX_PRECISION}, 0..precision); '
            f'{_BQ_TYPE_REMEDIATION}',
            None,
        )
    if (
        precision > _BQ_NUMERIC_MAX_PRECISION or scale > _BQ_NUMERIC_MAX_SCALE
    ) and warning is None:
        warning = (
            'Precision/scale exceeds standard BigQuery NUMERIC(38, 9); '
            'verify AlloyDB numeric storage range'
        )
    formatted = (
        f'numeric({precision}, {scale})'
        if len(parts) == _MAX_MODIFIER_ARGS
        else f'numeric({precision})'
    )
    return formatted, None, warning


def _validate_bq_array_type(
    inner: str, original: str
) -> tuple[str | None, str | None, str | None]:
    stripped = inner.strip()
    if not stripped:
        return (
            None,
            f'Empty ARRAY element type in {original!r}; {_BQ_TYPE_REMEDIATION}',
            None,
        )
    if _ANGLE_ARRAY_RE.match(stripped) is not None:
        return (
            None,
            f'Nested ARRAY type {original!r} is not supported by bigquery_fdw; '
            f'{_BQ_TYPE_REMEDIATION}',
            None,
        )
    if stripped.startswith(('struct<', 'struct ', 'record<', 'record ', 'range<')):
        return (
            None,
            f'Unsupported ARRAY element type in {original!r} for bigquery_fdw; '
            f'{_BQ_TYPE_REMEDIATION}',
            None,
        )
    elem_pg, elem_reason, elem_warning = validate_bigquery_to_alloydb_type(stripped)
    if elem_pg is None:
        return (
            None,
            f'Unsupported ARRAY element type in {original!r}: {elem_reason}',
            None,
        )
    return f'{elem_pg}[]', None, elem_warning


def _lookup_scalar_bq_type(
    normalized: str, original: str
) -> tuple[str | None, str | None, str | None]:
    error_detail: str | None = None
    if normalized.startswith(('struct<', 'record<', 'range<')):
        error_detail = f'Unsupported BigQuery type {original!r} for bigquery_fdw'
    elif (match := _MODIFIER_RE.match(normalized)) is None:
        error_detail = (
            f'Unsupported or unknown BigQuery type {original!r} for bigquery_fdw'
        )
    else:
        base = match.group('base').strip()
        raw_args = match.group('args')
        if base in {'numeric', 'decimal', 'bignumeric', 'bigdecimal'}:
            return _parse_bq_numeric_type(original, base, raw_args)
        if base in _BQ_UNSUPPORTED_TYPES:
            error_detail = f'Unsupported BigQuery type {original!r} for bigquery_fdw'
        elif raw_args is not None and base not in _BQ_LENGTH_MODIFIER_TYPES:
            error_detail = f'Unsupported modifier on BigQuery type {original!r}'
        elif (pg_type := _SIMPLE_BQ_TO_ALLOYDB.get(base)) is not None:
            return pg_type, None, None
        else:
            error_detail = (
                f'Unsupported or unknown BigQuery type {original!r} for bigquery_fdw'
            )
    return None, f'{error_detail}; {_BQ_TYPE_REMEDIATION}', None


def validate_bigquery_to_alloydb_type(
    bq_type: str,
) -> tuple[str | None, str | None, str | None]:
    """Validate BigQuery to AlloyDB type mapping for ``bigquery_fdw``.

    Returns:
        A 3-tuple ``(alloydb_type, reason, warning)``.
    """
    if not isinstance(bq_type, str) or not bq_type.strip():
        return (
            None,
            f'Missing or empty BigQuery type; {_BQ_TYPE_REMEDIATION}',
            None,
        )
    normalized = ' '.join(bq_type.strip().lower().split())
    array_match = _ANGLE_ARRAY_RE.match(normalized)
    if array_match is not None:
        return _validate_bq_array_type(array_match.group('inner'), bq_type)
    return _lookup_scalar_bq_type(normalized, bq_type)


def _strip_pg_array(
    normalized: str, original: str
) -> tuple[str | None, str | None, bool]:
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
        return (
            None,
            f'Multi-dimensional array type {original!r} is not supported for '
            f'postgres_fdw; {_PG_TYPE_REMEDIATION}',
            True,
        )
    return element, None, True


def _is_ascii_digits(value: str) -> bool:
    return bool(value) and value.isascii() and value.isdigit()


def _validate_pg_fdw_modifier(
    full_base: str, raw_args: str, original: str
) -> str | None:
    parts = [part.strip() for part in raw_args.split(',')]
    if full_base in _PG_NUMERIC_MODIFIER_TYPES:
        if len(parts) not in {1, _MAX_MODIFIER_ARGS} or not all(
            _is_ascii_digits(part) for part in parts
        ):
            return (
                f'Invalid numeric modifier in PostgreSQL type {original!r}; '
                f'{_PG_TYPE_REMEDIATION}'
            )
        precision = int(parts[0])
        scale = int(parts[1]) if len(parts) == _MAX_MODIFIER_ARGS else 0
        if not (
            1 <= precision <= _PG_NUMERIC_MAX_PRECISION and 0 <= scale <= precision
        ):
            return (
                f'Invalid numeric precision/scale in PostgreSQL type {original!r} '
                f'(expected 1..{_PG_NUMERIC_MAX_PRECISION}, 0..precision); '
                f'{_PG_TYPE_REMEDIATION}'
            )
    elif full_base in _PG_LENGTH_MODIFIER_TYPES:
        if len(parts) != 1 or not _is_ascii_digits(parts[0]) or int(parts[0]) < 1:
            return (
                f'Invalid length modifier in PostgreSQL type {original!r} '
                f'(expected integer >= 1); {_PG_TYPE_REMEDIATION}'
            )
    elif full_base in _PG_TIME_PRECISION_MODIFIER_TYPES and (
        len(parts) != 1
        or not _is_ascii_digits(parts[0])
        or not (0 <= int(parts[0]) <= _PG_TIME_MAX_PRECISION)
    ):
        return (
            f'Invalid precision modifier in PostgreSQL type {original!r} '
            f'(expected integer 0..{_PG_TIME_MAX_PRECISION}); {_PG_TYPE_REMEDIATION}'
        )
    elif full_base in _PG_FLOAT_MODIFIER_TYPES and (
        len(parts) != 1
        or not _is_ascii_digits(parts[0])
        or not (1 <= int(parts[0]) <= _PG_FLOAT_MAX_PRECISION)
    ):
        return (
            f'Invalid float precision modifier in PostgreSQL type {original!r} '
            f'(expected integer 1..{_PG_FLOAT_MAX_PRECISION}); '
            f'{_PG_TYPE_REMEDIATION}'
        )
    return None


def _lookup_scalar_pg_fdw_type(
    normalized: str, original: str
) -> tuple[str | None, str | None, str | None]:
    stripped = normalized.removeprefix('pg_catalog.')
    match = _MODIFIER_RE.match(stripped)
    if match is None:
        return (
            None,
            f'Unsupported or unknown PostgreSQL type {original!r} for '
            f'postgres_fdw; {_PG_TYPE_REMEDIATION}',
            None,
        )
    base = match.group('base').strip()
    raw_args = match.group('args')
    suffix = ' '.join((match.group('suffix') or '').split())
    full_base = f'{base} {suffix}'.strip()
    if (
        full_base in _PG_PSEUDO_OR_INTERNAL_TYPES
        or base in _PG_PSEUDO_OR_INTERNAL_TYPES
    ):
        return (
            None,
            f'Pseudo-type or internal PostgreSQL type {original!r} is not '
            f'supported by postgres_fdw; {_PG_TYPE_REMEDIATION}',
            None,
        )
    if full_base not in _PG_FDW_SUPPORTED_SCALAR_TYPES:
        return (
            None,
            f'Unsupported or unknown PostgreSQL type {original!r} for '
            f'postgres_fdw; {_PG_TYPE_REMEDIATION}',
            None,
        )
    if raw_args is not None:
        if full_base not in _PG_FDW_MODIFIER_TYPES:
            return (
                None,
                f'Unsupported modifier on PostgreSQL type {original!r}; '
                f'{_PG_TYPE_REMEDIATION}',
                None,
            )
        modifier_error = _validate_pg_fdw_modifier(full_base, raw_args, original)
        if modifier_error is not None:
            return None, modifier_error, None
    return stripped, None, None


def validate_postgres_fdw_type(
    pg_type: str,
) -> tuple[str | None, str | None, str | None]:
    """Validate PostgreSQL type compatibility for ``postgres_fdw``.

    Returns:
        A 3-tuple ``(alloydb_type, reason, warning)``.
    """
    if not isinstance(pg_type, str) or not pg_type.strip():
        return (
            None,
            f'Missing or empty PostgreSQL type; {_PG_TYPE_REMEDIATION}',
            None,
        )
    normalized = ' '.join(pg_type.strip().lower().split())
    element, array_error, is_array = _strip_pg_array(normalized, pg_type)
    if is_array:
        if array_error is not None or element is None:
            return None, array_error, None
        elem_pg, elem_reason, elem_warning = validate_postgres_fdw_type(element)
        if elem_pg is None:
            return (
                None,
                f'Unsupported array element type in {pg_type!r}: {elem_reason}',
                None,
            )
        return f'{elem_pg}[]', None, elem_warning
    return _lookup_scalar_pg_fdw_type(normalized, pg_type)


def _split_foreign_table_ref(metadata: ForeignTableMetadata) -> tuple[str | None, str]:
    raw_name = metadata.foreign_table_name
    if metadata.schema is not None:
        prefix = f'{metadata.schema}.'
        if raw_name.startswith(prefix):
            table_part = raw_name[len(prefix) :].strip()
            if not table_part or '.' in table_part:
                raise ValueError(
                    f'Invalid foreign_table_name {raw_name!r}; '
                    'expected table or schema.table'
                )
            return metadata.schema, table_part
        return metadata.schema, raw_name
    if '.' in raw_name:
        parts = raw_name.split('.')
        if len(parts) != _QUALIFIED_PARTS or not all(p.strip() for p in parts):
            raise ValueError(
                f'Invalid foreign_table_name {raw_name!r}; expected table or schema.table'
            )
        return parts[0].strip(), parts[1].strip()
    return None, raw_name


def _format_foreign_table_ref_sql(metadata: ForeignTableMetadata) -> str:
    schema_name, table_name = _split_foreign_table_ref(metadata)
    if schema_name is not None:
        return (
            f'{quote_postgres_identifier(schema_name)}.'
            f'{quote_postgres_identifier(table_name)}'
        )
    return quote_postgres_identifier(table_name)


def _escape_pg_string_literal(value: str) -> str:
    if '\x00' in value:
        raise ValueError('PostgreSQL string literal must not contain NUL bytes')
    return "'" + value.replace("'", "''") + "'"


def build_foreign_table_ddl_hint(metadata: ForeignTableMetadata) -> str:
    """Build an informational ``CREATE FOREIGN TABLE`` DDL hint.

    Raises:
        ValueError: If the extension is unsupported or identifiers are unsafe.
    """
    ext = _coerce_fdw_extension(metadata.extension)
    table_ref_sql = _format_foreign_table_ref_sql(metadata)
    server_sql = quote_postgres_identifier(metadata.server_name)
    option_items = [
        f'{quote_postgres_identifier(key)} '
        f'{_escape_pg_string_literal(_redact_option_value(key, metadata.options[key]))}'
        for key in sorted(metadata.options)
    ]
    options_clause = f' OPTIONS ({", ".join(option_items)})' if option_items else ''
    comment = (
        '-- AirSQL never auto-provisions extensions or IAM; '
        f'ensure CREATE EXTENSION IF NOT EXISTS {ext.value};'
    )
    return (
        f'{comment}\n'
        f'CREATE FOREIGN TABLE {table_ref_sql} (...) '
        f'SERVER {server_sql}{options_clause};'
    )


def _check_policy_and_mapping(
    *,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: FederationMapping | None,
    policy: PlannerPolicy | None,
    rejections: list[AlloyDBFDWRejection],
) -> None:
    if policy is not None:
        if not policy.allow_federation:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.POLICY_DENIED,
                    message='PlannerPolicy.allow_federation is False',
                    subject=source_caps.conn_id,
                    remediation='Enable allow_federation in PlannerPolicy or use staging.',
                )
            )
        if policy.movement is MovementMode.DENY:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.POLICY_DENIED,
                    message='MovementMode.DENY forbids FDW federation queries',
                    subject=source_caps.conn_id,
                    remediation='Use MovementMode.FEDERATED_ONLY or MovementMode.ALLOW.',
                )
            )
    if mapping is None:
        rejections.append(
            AlloyDBFDWRejection(
                code=AlloyDBFDWRejectionCode.MISSING_MAPPING,
                message=(
                    f'No explicit FederationMapping for {source_caps.conn_id!r} -> '
                    f'{target_caps.conn_id!r}'
                ),
                subject=source_caps.conn_id,
                remediation=(
                    'Provide an approved FederationMapping with mechanism '
                    'bigquery_fdw or postgres_fdw.'
                ),
            )
        )
        return
    if not mapping.approved:
        rejections.append(
            AlloyDBFDWRejection(
                code=AlloyDBFDWRejectionCode.UNAPPROVED_MAPPING,
                message=(
                    f'FederationMapping for {source_caps.conn_id!r} -> '
                    f'{target_caps.conn_id!r} is not approved'
                ),
                subject=mapping.federation_conn_id,
                remediation='Set approved=True only after verifying the FDW server.',
            )
        )
    if mapping.mechanism not in {
        FederationMechanism.BIGQUERY_FDW,
        FederationMechanism.POSTGRES_FDW,
    }:
        rejections.append(
            AlloyDBFDWRejection(
                code=AlloyDBFDWRejectionCode.UNSUPPORTED_EXTENSION,
                message=(
                    f'Unsupported FDW mapping mechanism '
                    f'{mapping.mechanism.value!r}; expected bigquery_fdw or postgres_fdw'
                ),
                subject=mapping.federation_conn_id,
                remediation=(
                    'Use FederationMechanism.BIGQUERY_FDW or '
                    'FederationMechanism.POSTGRES_FDW.'
                ),
            )
        )


def _resolve_extension(
    *,
    mapping: FederationMapping | None,
    foreign_table: ForeignTableMetadata | None,
    rejections: list[AlloyDBFDWRejection],
) -> tuple[AlloyDBFDWExtension | None, str | None]:
    mapping_ext: AlloyDBFDWExtension | None = None
    if mapping is not None:
        if mapping.mechanism is FederationMechanism.BIGQUERY_FDW:
            mapping_ext = AlloyDBFDWExtension.BIGQUERY_FDW
        elif mapping.mechanism is FederationMechanism.POSTGRES_FDW:
            mapping_ext = AlloyDBFDWExtension.POSTGRES_FDW
    ft_ext: AlloyDBFDWExtension | None = None
    ft_raw: str | None = None
    if foreign_table is not None:
        ft_raw = foreign_table.extension.strip().lower()
        try:
            ft_ext = AlloyDBFDWExtension(ft_raw)
        except ValueError:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.UNSUPPORTED_EXTENSION,
                    message=(
                        f'Unsupported AlloyDB FDW extension {ft_raw!r}; '
                        'expected bigquery_fdw or postgres_fdw'
                    ),
                    subject=foreign_table.foreign_table_name,
                    remediation='Use bigquery_fdw or postgres_fdw.',
                )
            )
            return None, ft_raw
    if mapping_ext is not None and ft_ext is not None and mapping_ext is not ft_ext:
        rejections.append(
            AlloyDBFDWRejection(
                code=AlloyDBFDWRejectionCode.UNSUPPORTED_EXTENSION,
                message=(
                    f'Foreign table extension {ft_ext.value!r} conflicts with '
                    f'mapping mechanism {mapping_ext.value!r}'
                ),
                subject=foreign_table.foreign_table_name if foreign_table else None,
                remediation='Align FederationMapping.mechanism with the FDW extension.',
            )
        )
        return None, ft_ext.value
    resolved = ft_ext or mapping_ext
    return resolved, resolved.value if resolved is not None else ft_raw


def _check_engine_pair(
    *,
    extension: AlloyDBFDWExtension,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: FederationMapping | None,
    rejections: list[AlloyDBFDWRejection],
    warnings: list[str],
) -> None:
    if extension is AlloyDBFDWExtension.BIGQUERY_FDW:
        if source_caps.engine_kind is not EngineKind.BIGQUERY:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.UNSUPPORTED_SOURCE_ENGINE,
                    message=(
                        f'bigquery_fdw requires a BigQuery source; got '
                        f'{source_caps.engine_kind.value!r}'
                    ),
                    subject=source_caps.conn_id,
                    remediation='Use a BigQuery or BigLake/Iceberg source connection.',
                )
            )
        if target_caps.engine_kind is not EngineKind.ALLOYDB:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.UNSUPPORTED_TARGET_ENGINE,
                    message=(
                        f'bigquery_fdw requires an AlloyDB target; got '
                        f'{target_caps.engine_kind.value!r}'
                    ),
                    subject=target_caps.conn_id,
                    remediation='Target connection must use EngineKind.ALLOYDB.',
                )
            )
        if (
            mapping is not None
            and mapping.source_type is not None
            and mapping.source_type
            not in {
                FederationSourceType.BIGQUERY_TABLE,
                *_BIGLAKE_SOURCE_TYPES,
            }
        ):
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.UNSUPPORTED_SOURCE_ENGINE,
                    message=(
                        f'bigquery_fdw does not support source_type '
                        f'{mapping.source_type.value!r}'
                    ),
                    subject=source_caps.conn_id,
                    remediation=(
                        'Use FederationSourceType.BIGQUERY_TABLE or '
                        'FederationSourceType.BIGLAKE_ICEBERG.'
                    ),
                )
            )
        if source_caps.connector.relation_kind not in _BIGQUERY_RELATION_KINDS:
            warnings.append(
                f'Source relation_kind {source_caps.connector.relation_kind.value!r} '
                'is not a standard BigQuery managed or BigLake/Iceberg relation'
            )
        return
    if source_caps.engine_kind not in {EngineKind.POSTGRES, EngineKind.ALLOYDB}:
        rejections.append(
            AlloyDBFDWRejection(
                code=AlloyDBFDWRejectionCode.UNSUPPORTED_SOURCE_ENGINE,
                message=(
                    f'postgres_fdw requires a PostgreSQL or AlloyDB source; '
                    f'got {source_caps.engine_kind.value!r}'
                ),
                subject=source_caps.conn_id,
                remediation='Use a PostgreSQL or AlloyDB source connection.',
            )
        )
    if target_caps.engine_kind not in {EngineKind.ALLOYDB, EngineKind.POSTGRES}:
        rejections.append(
            AlloyDBFDWRejection(
                code=AlloyDBFDWRejectionCode.UNSUPPORTED_TARGET_ENGINE,
                message=(
                    f'postgres_fdw requires an AlloyDB or PostgreSQL target; '
                    f'got {target_caps.engine_kind.value!r}'
                ),
                subject=target_caps.conn_id,
                remediation='Target connection must use AlloyDB or PostgreSQL.',
            )
        )


def _append_region_mismatches(
    regions: Mapping[str, str | None],
    rejections: list[AlloyDBFDWRejection],
) -> None:
    labels = tuple(regions)
    seen: set[tuple[str, str, str, str]] = set()
    for idx, left in enumerate(labels):
        left_val = regions[left]
        if left_val is None:
            continue
        for right in labels[idx + 1 :]:
            right_val = regions[right]
            if right_val is None or left_val == right_val:
                continue
            key = (left, left_val, right, right_val)
            if key in seen:
                continue
            seen.add(key)
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.REGION_MISMATCH,
                    message=(
                        f'Region mismatch between {left} ({left_val}) '
                        f'and {right} ({right_val})'
                    ),
                    subject=f'{left}:{right}',
                    remediation=(
                        'Co-locate source, target, mapping, and foreign table '
                        'in the same region or set allow_cross_region=True.'
                    ),
                )
            )


def _check_regions(
    *,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: FederationMapping | None,
    foreign_table: ForeignTableMetadata | None,
    policy: PlannerPolicy | None,
    rejections: list[AlloyDBFDWRejection],
) -> None:
    regions: dict[str, str | None] = {
        'source': source_caps.normalized_region,
        'target': target_caps.normalized_region,
    }
    if mapping is not None:
        regions['mapping'] = normalize_region(mapping.region)
    if foreign_table is not None and foreign_table.location is not None:
        regions['foreign_table'] = normalize_region(foreign_table.location)
    if policy is not None and policy.require_known_region:
        for label, value in regions.items():
            if value is None:
                rejections.append(
                    AlloyDBFDWRejection(
                        code=AlloyDBFDWRejectionCode.UNKNOWN_REGION,
                        message=(
                            f'Region for {label} is unknown and '
                            'PlannerPolicy.require_known_region is True'
                        ),
                        subject=label,
                        remediation=f'Declare an explicit region for {label}.',
                    )
                )
    if policy is None or not policy.allow_cross_region:
        _append_region_mismatches(regions, rejections)


def _extract_non_negative_int(
    stats: Mapping[str, Any] | None, keys: tuple[str, ...]
) -> int | None:
    if not stats:
        return None
    for key in keys:
        value = stats.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
    return None


def _check_cost_and_row_limits(
    *,
    boundary: FDWPushdownBoundary,
    policy: PlannerPolicy | None,
    source_stats: Mapping[str, Any] | None,
    optimization_plans: Sequence[SourceOptimizationPlan],
    subject: str,
    rejections: list[AlloyDBFDWRejection],
    warnings: list[str],
) -> None:
    est_rows = _extract_non_negative_int(source_stats, _SOURCE_STATS_ROW_KEYS)
    est_bytes = _extract_non_negative_int(source_stats, _SOURCE_STATS_BYTE_KEYS)
    if est_bytes is None:
        plan_bytes = [
            opt.estimated_bytes_after
            for opt in optimization_plans
            if opt.estimated_bytes_after is not None
        ]
        if plan_bytes:
            est_bytes = max(plan_bytes)
    if policy is not None:
        if (
            policy.max_staged_rows is not None
            and est_rows is not None
            and est_rows > policy.max_staged_rows
        ):
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.COST_OR_ROW_LIMIT_EXCEEDED,
                    message=(
                        f'Estimated rows ({est_rows}) exceeds '
                        f'max_staged_rows ({policy.max_staged_rows})'
                    ),
                    subject=subject,
                    remediation=(
                        'Add selective predicates to reduce scanned rows or '
                        'raise PlannerPolicy.max_staged_rows.'
                    ),
                )
            )
        if (
            policy.max_staged_bytes is not None
            and est_bytes is not None
            and est_bytes > policy.max_staged_bytes
        ):
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.COST_OR_ROW_LIMIT_EXCEEDED,
                    message=(
                        f'Estimated bytes ({est_bytes}) exceeds '
                        f'max_staged_bytes ({policy.max_staged_bytes})'
                    ),
                    subject=subject,
                    remediation=(
                        'Prune columns / filter rows or raise '
                        'PlannerPolicy.max_staged_bytes.'
                    ),
                )
            )
    if (
        boundary.recommended_max_rows is not None
        and est_rows is not None
        and est_rows > boundary.recommended_max_rows
    ):
        warnings.append(
            f'Estimated rows ({est_rows}) exceeds recommended FDW threshold '
            f'({boundary.recommended_max_rows}) for {boundary.extension.value}'
        )
    if (
        boundary.recommended_max_bytes is not None
        and est_bytes is not None
        and est_bytes > boundary.recommended_max_bytes
    ):
        warnings.append(
            f'Estimated bytes ({est_bytes}) exceeds recommended FDW threshold '
            f'({boundary.recommended_max_bytes}) for {boundary.extension.value}'
        )


def _table_normalized_keys(
    table: Table, dialect: AnalysisDialect
) -> set[tuple[str | None, str | None, str]]:
    keys: set[tuple[str | None, str | None, str]] = set()
    identifier = TableIdentifier.from_table(table, dialect=dialect)
    keys.add(identifier.normalized_key(dialect))
    if dialect == 'postgres' and identifier.schema is None:
        keys.add(
            identifier.with_defaults(default_schema='public').normalized_key(dialect)
        )
    return keys


def _predicate_has_parameters(predicate_sql: str, dialect: AnalysisDialect) -> bool:
    try:
        expr, rt = parse_predicate_expression(predicate_sql, dialect=dialect)
        return bool(extract_parameters(expr, dialect=dialect, rt=rt))
    except SQLAnalysisError:
        return True


def _resolve_fdw_pushdown_details(
    *,
    binding_name: str,
    source_table: Table,
    dialect: AnalysisDialect,
    boundary: FDWPushdownBoundary,
    optimization_plans: Sequence[SourceOptimizationPlan],
) -> tuple[bool, tuple[str, ...], tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    source_keys = _table_normalized_keys(source_table, dialect=dialect)
    matching: list[SourceOptimizationPlan] = []
    for opt in optimization_plans:
        opt_key = opt.source.normalized_key(dialect)
        opt_default_key = (
            opt.source.with_defaults(default_schema='public').normalized_key(dialect)
            if dialect == 'postgres' and opt.source.schema is None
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
    pred_cols = _dedupe_ordered([
        col for opt in matching for col in opt.predicate_columns
    ])
    pushed: list[str] = []
    retained: list[str] = []
    for opt in matching:
        for pred in opt.pushed_predicates:
            if not boundary.supports_predicate_pushdown or _predicate_has_parameters(
                pred, opt.dialect
            ):
                retained.append(pred)
            else:
                pushed.append(pred)
    all_prunable = boundary.supports_projection_pushdown and all(
        opt.projection_pruned for opt in matching
    )
    if not all_prunable:
        return (
            False,
            (),
            _dedupe_ordered(pushed),
            _dedupe_ordered(retained),
            pred_cols,
        )
    if retained:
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
    return (
        True,
        projected,
        _dedupe_ordered(pushed),
        _dedupe_ordered(retained),
        pred_cols,
    )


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


def _select_fdw_columns_to_check(
    entries: tuple[tuple[str, str], ...],
    *,
    can_prune: bool,
    projected_columns: tuple[str, ...],
    predicate_columns: tuple[str, ...],
    strict_type_validation: bool,
    rejections: list[AlloyDBFDWRejection],
    warnings: list[str],
) -> list[tuple[str, str]]:
    if not can_prune:
        return list(entries)
    schema_map = dict(entries)
    lower_map = {name.lower(): (name, t) for name, t in entries}
    to_check: list[tuple[str, str]] = []
    for col in _dedupe_ordered((*projected_columns, *predicate_columns)):
        resolved = schema_map.get(col)
        if resolved is not None:
            to_check.append((col, resolved))
        elif (lower := lower_map.get(col.lower())) is not None:
            to_check.append(lower)
        elif strict_type_validation:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.UNKNOWN_SCHEMA,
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


def _run_fdw_column_type_checks(
    to_check: Sequence[tuple[str, str]],
    *,
    extension: AlloyDBFDWExtension,
    rejections: list[AlloyDBFDWRejection],
    warnings: list[str],
) -> tuple[FDWColumnTypeCheck, ...]:
    is_bq = extension is AlloyDBFDWExtension.BIGQUERY_FDW
    validator = (
        validate_bigquery_to_alloydb_type if is_bq else validate_postgres_fdw_type
    )
    remediation = _BQ_TYPE_REMEDIATION if is_bq else _PG_TYPE_REMEDIATION
    checks: list[FDWColumnTypeCheck] = []
    for col_name, src_type in to_check:
        pg_type, reason, warning = validator(src_type)
        if pg_type is not None:
            checks.append(
                FDWColumnTypeCheck(
                    column_name=col_name,
                    source_type=src_type,
                    alloydb_type=pg_type,
                    supported=True,
                    reason=f'Maps to AlloyDB {pg_type}',
                    warning=warning,
                )
            )
            if warning:
                warnings.append(f'{col_name}: {warning}')
        else:
            err_reason = (
                reason or f'Unsupported type {src_type!r} for {extension.value}'
            )
            checks.append(
                FDWColumnTypeCheck(
                    column_name=col_name,
                    source_type=src_type,
                    alloydb_type=None,
                    supported=False,
                    reason=err_reason,
                )
            )
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.UNSUPPORTED_TYPE,
                    message=err_reason,
                    subject=col_name,
                    remediation=remediation,
                )
            )
    return tuple(checks)


def _validate_fdw_columns(
    *,
    extension: AlloyDBFDWExtension,
    source_schema: Mapping[str, str] | Sequence[str] | SchemaSpec | None,
    can_prune: bool,
    projected_columns: tuple[str, ...],
    predicate_columns: tuple[str, ...],
    strict_type_validation: bool,
    rejections: list[AlloyDBFDWRejection],
    warnings: list[str],
) -> tuple[FDWColumnTypeCheck, ...]:
    entries = _normalize_source_schema(source_schema)
    if not entries:
        if strict_type_validation:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.UNKNOWN_SCHEMA,
                    message=(
                        'Source schema is unknown and strict_type_validation is enabled'
                    ),
                    remediation=(
                        'Provide source_schema with column types or disable '
                        'strict_type_validation.'
                    ),
                )
            )
        else:
            warnings.append(
                f'Source schema unknown; {extension.value} type compatibility '
                'could not be verified offline'
            )
        return ()
    to_check = _select_fdw_columns_to_check(
        entries,
        can_prune=can_prune,
        projected_columns=projected_columns,
        predicate_columns=predicate_columns,
        strict_type_validation=strict_type_validation,
        rejections=rejections,
        warnings=warnings,
    )
    return _run_fdw_column_type_checks(
        to_check,
        extension=extension,
        rejections=rejections,
        warnings=warnings,
    )


def _rejected_platform_plan(
    *,
    binding_name: str,
    foreign_table: ForeignTableMetadata | None,
    mechanism_name: str,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    rejection: AlloyDBFDWRejection,
) -> AlloyDBFDWPlan:
    remote_relation_kind = (
        foreign_table.remote_relation_kind
        if foreign_table is not None
        else source_caps.connector.relation_kind
    )
    return AlloyDBFDWPlan(
        is_allowed=False,
        binding_name=binding_name,
        extension=mechanism_name,
        foreign_table=foreign_table,
        source_conn_id=source_caps.conn_id,
        target_conn_id=target_caps.conn_id,
        remote_relation_kind=remote_relation_kind,
        pushdown_boundary=None,
        provisions_extensions=False,
        provisions_iam=False,
        required_extensions=(),
        rejections=(rejection,),
    )


def _check_platform_mechanisms(
    *,
    binding_name: str,
    foreign_table: ForeignTableMetadata | None,
    mapping: FederationMapping | None,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
) -> AlloyDBFDWPlan | None:
    mechanism_candidates: list[str] = []
    if foreign_table is not None:
        mechanism_candidates.append(foreign_table.extension)
    if mapping is not None:
        mech_value = (
            mapping.mechanism.value
            if hasattr(mapping.mechanism, 'value')
            else str(mapping.mechanism)
        )
        mechanism_candidates.append(mech_value)
        mechanism_candidates.append(mapping.federation_conn_id)
    for mechanism_name in mechanism_candidates:
        platform_rejection = validate_alloydb_platform_mechanism(mechanism_name)
        if platform_rejection is not None:
            return _rejected_platform_plan(
                binding_name=binding_name,
                foreign_table=foreign_table,
                mechanism_name=mechanism_name,
                source_caps=source_caps,
                target_caps=target_caps,
                rejection=platform_rejection,
            )
    return None


def plan_alloydb_fdw_source(  # noqa: PLR0913
    *,
    binding_name: str,
    source_table: Table,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: FederationMapping | None = None,
    foreign_table: ForeignTableMetadata | None = None,
    policy: PlannerPolicy | None = None,
    source_schema: Mapping[str, str] | Sequence[str] | SchemaSpec | None = None,
    optimization_plans: Sequence[SourceOptimizationPlan] = (),
    source_stats: Mapping[str, Any] | None = None,
    strict_type_validation: bool = False,
) -> AlloyDBFDWPlan:
    """Plan AlloyDB FDW federation (``bigquery_fdw`` or ``postgres_fdw``).

    Evaluates platform boundaries, policy, mapping, engine pairing, region
    compatibility, pushdown/cost boundaries, and column type compatibility
    without performing network calls or provisioning extensions/IAM.
    """
    rejected_platform = _check_platform_mechanisms(
        binding_name=binding_name,
        foreign_table=foreign_table,
        mapping=mapping,
        source_caps=source_caps,
        target_caps=target_caps,
    )
    if rejected_platform is not None:
        return rejected_platform

    rejections: list[AlloyDBFDWRejection] = []
    warnings: list[str] = []
    _check_policy_and_mapping(
        source_caps=source_caps,
        target_caps=target_caps,
        mapping=mapping,
        policy=policy,
        rejections=rejections,
    )
    extension, ext_name = _resolve_extension(
        mapping=mapping,
        foreign_table=foreign_table,
        rejections=rejections,
    )
    boundary = get_fdw_pushdown_boundary(extension) if extension is not None else None
    if extension is not None:
        _check_engine_pair(
            extension=extension,
            source_caps=source_caps,
            target_caps=target_caps,
            mapping=mapping,
            rejections=rejections,
            warnings=warnings,
        )
    _check_regions(
        source_caps=source_caps,
        target_caps=target_caps,
        mapping=mapping,
        foreign_table=foreign_table,
        policy=policy,
        rejections=rejections,
    )
    if boundary is not None:
        _check_cost_and_row_limits(
            boundary=boundary,
            policy=policy,
            source_stats=source_stats,
            optimization_plans=optimization_plans,
            subject=binding_name,
            rejections=rejections,
            warnings=warnings,
        )
    projected_cols: tuple[str, ...] = ()
    pushed_preds: tuple[str, ...] = ()
    retained_preds: tuple[str, ...] = ()
    type_checks: tuple[FDWColumnTypeCheck, ...] = ()
    if extension is not None and boundary is not None:
        dialect: AnalysisDialect = (
            'bigquery' if extension is AlloyDBFDWExtension.BIGQUERY_FDW else 'postgres'
        )
        can_prune, projected_cols, pushed_preds, retained_preds, pred_cols = (
            _resolve_fdw_pushdown_details(
                binding_name=binding_name,
                source_table=source_table,
                dialect=dialect,
                boundary=boundary,
                optimization_plans=optimization_plans,
            )
        )
        type_checks = _validate_fdw_columns(
            extension=extension,
            source_schema=source_schema,
            can_prune=can_prune,
            projected_columns=projected_cols,
            predicate_columns=pred_cols,
            strict_type_validation=strict_type_validation,
            rejections=rejections,
            warnings=warnings,
        )
    if foreign_table is not None and not foreign_table.read_only:
        warnings.append(
            f'Foreign table {foreign_table.foreign_table_name!r} has '
            'read_only=False; AirSQL FDW planning treats foreign tables as read-only'
        )
    foreign_table_ref_sql: str | None = None
    setup_ddl_hint: str | None = None
    if not rejections and foreign_table is not None and extension is not None:
        try:
            foreign_table_ref_sql = _format_foreign_table_ref_sql(foreign_table)
            setup_ddl_hint = build_foreign_table_ddl_hint(foreign_table)
        except ValueError as exc:
            rejections.append(
                AlloyDBFDWRejection(
                    code=AlloyDBFDWRejectionCode.INVALID_SERVER_OR_TABLE,
                    message=str(exc),
                    subject=foreign_table.foreign_table_name,
                    remediation=(
                        'Ensure foreign table, schema, server, and option values '
                        'are valid PostgreSQL identifiers/literals without NUL bytes.'
                    ),
                )
            )
            foreign_table_ref_sql = None
            setup_ddl_hint = None
    remote_relation_kind = (
        foreign_table.remote_relation_kind
        if foreign_table is not None
        else source_caps.connector.relation_kind
    )
    return AlloyDBFDWPlan(
        is_allowed=not rejections,
        binding_name=binding_name,
        extension=ext_name,
        foreign_table=foreign_table,
        source_conn_id=source_caps.conn_id,
        target_conn_id=target_caps.conn_id,
        remote_relation_kind=remote_relation_kind,
        pushdown_boundary=boundary,
        projected_columns=projected_cols,
        pushed_predicates=pushed_preds,
        retained_predicates=retained_preds,
        column_type_checks=type_checks,
        foreign_table_ref_sql=foreign_table_ref_sql,
        setup_ddl_hint=setup_ddl_hint,
        provisions_extensions=False,
        provisions_iam=False,
        required_extensions=(extension.value,) if extension is not None else (),
        rejections=tuple(rejections),
        warnings=_dedupe_ordered(warnings),
    )


def rewrite_sql_with_fdw_tables(
    sql: str,
    fdw_plans: Mapping[str, AlloyDBFDWPlan] | Sequence[AlloyDBFDWPlan],
    *,
    sources: Mapping[str, Table],
    execution_dialect: AnalysisDialect = 'postgres',
) -> str:
    """Rewrite logical binding and source table references to FDW foreign tables."""
    items = (
        list(fdw_plans.items())
        if isinstance(fdw_plans, Mapping)
        else [(plan.binding_name, plan) for plan in fdw_plans]
    )
    replacements: list[tuple[str | Table, str]] = []
    seen_keys: set[str] = set()
    for key_name, plan in items:
        if not plan.is_allowed:
            raise AlloyDBFDWPlanError(plan)
        if plan.foreign_table_ref_sql is None:
            raise ValueError(
                f'Cannot rewrite FDW binding {plan.binding_name!r}: '
                'foreign_table_ref_sql is missing'
            )
        target_ref = plan.foreign_table_ref_sql
        for binding in (key_name, plan.binding_name):
            if binding and binding not in seen_keys:
                seen_keys.add(binding)
                replacements.append((binding, target_ref))
            source_table = sources.get(binding)
            if source_table is not None:
                tbl_key = f'table:{source_table.conn_id}:{source_table.table_name}'
                if tbl_key not in seen_keys:
                    seen_keys.add(tbl_key)
                    replacements.append((source_table, target_ref))
    if not replacements:
        return sql
    from airsql.analysis import rewrite_sql_tables  # noqa: PLC0415

    result = rewrite_sql_tables(
        sql,
        replacements,
        dialect=execution_dialect,
        default_schema='public',
    )
    return result.rewritten_sql


def _check_sync_regions(
    *,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    policy: PlannerPolicy | None,
    rejections: list[AlloyDBSyncRejection],
) -> None:
    left_region = source_caps.normalized_region
    right_region = target_caps.normalized_region
    if (
        policy is not None
        and policy.require_known_region
        and (left_region is None or right_region is None)
    ):
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.UNKNOWN_REGION,
                message=(
                    f'Unknown region while comparing {source_caps.conn_id!r} '
                    f'and {target_caps.conn_id!r}'
                ),
                subject=target_caps.conn_id,
                remediation='Declare explicit regions on both connections.',
            )
        )
    if (
        (policy is None or not policy.allow_cross_region)
        and left_region is not None
        and right_region is not None
        and left_region != right_region
    ):
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.REGION_MISMATCH,
                message=(
                    f'Region mismatch between {source_caps.conn_id!r} '
                    f'({left_region}) and {target_caps.conn_id!r} ({right_region})'
                ),
                subject=target_caps.conn_id,
                remediation=(
                    'Co-locate BigQuery and AlloyDB in the same region or set '
                    'allow_cross_region=True.'
                ),
            )
        )


def evaluate_alloydb_sync_strategy(
    *,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    write_mode: WriteMode | LoadStrategy | WriteModeKind | str | None,
    policy: PlannerPolicy | None = None,
    require_reader_safe_replace: bool = False,
) -> AlloyDBSyncEvaluation:
    """Evaluate eligibility and safety of ``alloydb_sync`` (fail-closed)."""
    mode_kind = write_mode_kind(write_mode) if write_mode is not None else None
    reader_safe_required = (
        require_reader_safe_replace or mode_kind is WriteModeKind.READER_SAFE_REPLACE
    )
    rejections: list[AlloyDBSyncRejection] = []
    warnings: list[str] = []
    recommended_alternative: str | None = None

    if reader_safe_required:
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.READER_SAFE_REPLACE_UNSUPPORTED,
                message=(
                    'alloydb_sync replace drops and recreates the target table '
                    'upfront, exposing an empty or partial table to concurrent '
                    'readers during import; rejected because reader-safe '
                    'replacement (#77) is required'
                ),
                subject=target_caps.conn_id,
                remediation=f'Use {_SYNC_ALTERNATIVE}',
            )
        )
        recommended_alternative = _SYNC_ALTERNATIVE

    if (
        source_caps.engine_kind is not EngineKind.BIGQUERY
        or target_caps.engine_kind is not EngineKind.ALLOYDB
    ):
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.UNSUPPORTED_ENGINE_PAIR,
                message=(
                    'alloydb_sync requires a BigQuery source and AlloyDB target; '
                    f'got {source_caps.engine_kind.value!r} -> '
                    f'{target_caps.engine_kind.value!r}'
                ),
                subject=target_caps.conn_id,
                remediation='Use EngineKind.BIGQUERY source and EngineKind.ALLOYDB target.',
            )
        )

    if target_caps.is_read_only:
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.READ_ONLY_TARGET,
                message=f'Target connection {target_caps.conn_id!r} is read-only',
                subject=target_caps.conn_id,
                remediation='Target a writable AlloyDB managed table.',
            )
        )

    if policy is None or not policy.allow_alloydb_sync:
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.SYNC_NOT_OPTED_IN,
                message=(
                    'alloydb_sync requires explicit opt-in via '
                    'PlannerPolicy(allow_alloydb_sync=True)'
                ),
                subject=target_caps.conn_id,
                remediation='Set PlannerPolicy(allow_alloydb_sync=True) to opt in.',
            )
        )

    if policy is not None and policy.movement in {
        MovementMode.DENY,
        MovementMode.FEDERATED_ONLY,
    }:
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.POLICY_DENIED,
                message=(
                    f'MovementMode.{policy.movement.name} forbids physical '
                    'alloydb_sync data movement'
                ),
                subject=target_caps.conn_id,
                remediation='Use MovementMode.ALLOW for physical sync transfers.',
            )
        )

    _check_sync_regions(
        source_caps=source_caps,
        target_caps=target_caps,
        policy=policy,
        rejections=rejections,
    )

    if mode_kind is not None and mode_kind not in _SYNC_ALLOWED_EVAL_MODES:
        rejections.append(
            AlloyDBSyncRejection(
                code=AlloyDBSyncRejectionCode.UNSUPPORTED_WRITE_MODE,
                message=(
                    f'Write mode {mode_kind.value!r} is not supported by alloydb_sync'
                ),
                subject=target_caps.conn_id,
                remediation='Use append, replace, or replace_truncate.',
            )
        )

    if not reader_safe_required and mode_kind in {
        WriteModeKind.REPLACE,
        WriteModeKind.REPLACE_TRUNCATE,
    }:
        warnings.append(
            f'{_SYNC_CONCURRENT_HAZARD} Consider {_SYNC_ALTERNATIVE} if '
            'concurrent readers must not observe an empty or partial table.'
        )

    return AlloyDBSyncEvaluation(
        eligible=not rejections,
        descriptor=ALLOYDB_SYNC_STRATEGY_DESCRIPTOR,
        source_conn_id=source_caps.conn_id,
        target_conn_id=target_caps.conn_id,
        write_mode=mode_kind,
        reader_safe_required=reader_safe_required,
        rejections=tuple(rejections),
        warnings=_dedupe_ordered(warnings),
        recommended_alternative=recommended_alternative,
    )
