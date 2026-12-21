"""BigQuery external, temporary external, and BigLake/Iceberg planning primitives.

All BigQuery connection identifier parsing and string-literal escaping go through
:mod:`airsql.planner.federation`. This module never imports ``sqlglot``,
``google.cloud.bigquery``, ``psycopg``, or ``pydantic`` at module load time.
AirSQL never provisions IAM roles.
"""

from __future__ import annotations

import hashlib
import logging
import re
import secrets
import threading
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from airsql.planner.capabilities import (
    CapabilityState,
    ConnectorCapabilities,
    EffectiveCapabilities,
    EngineKind,
    RelationCapabilityProfile,
    RelationKind,
    WriteModeKind,
    _contains_secret,
    get_relation_capabilities,
    normalize_region,
    redact_secrets,
    write_mode_kind,
)
from airsql.planner.federation import (
    BigQueryConnectionId,
    InvalidFederationConnectionError,
    escape_bigquery_string_literal,
    parse_bigquery_connection_id,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from airsql.modes import LoadStrategy, WriteMode
    from airsql.planner.policies import PlannerPolicy
    from airsql.planner.pushdown import SourceOptimizationPlan

_logger = logging.getLogger(__name__)

MAX_HIVE_PARTITION_KEYS = 10
DIRECT_GCS_REQUIRED_IAM_ROLES: tuple[str, ...] = ('roles/storage.objectViewer',)
BIGLAKE_REQUIRED_IAM_ROLES: tuple[str, ...] = ('roles/bigquery.connectionUser',)


class ExternalTableFormat(StrEnum):
    """Supported BigQuery external and BigLake table formats."""

    CSV = 'CSV'
    JSONL = 'NEWLINE_DELIMITED_JSON'
    AVRO = 'AVRO'
    ORC = 'ORC'
    PARQUET = 'PARQUET'
    ICEBERG = 'ICEBERG'


class ExternalTableKind(StrEnum):
    """Kind of BigQuery external or BigLake table definition."""

    STANDARD_EXTERNAL = 'standard_external'
    TEMP_EXTERNAL = 'temp_external'
    BIGLAKE_EXTERNAL = 'biglake_external'
    BIGLAKE_ICEBERG_EXTERNAL = 'biglake_iceberg_external'
    BIGLAKE_MANAGED_ICEBERG = 'biglake_managed_iceberg'


class HivePartitionMode(StrEnum):
    """Hive partitioning mode for GCS external tables."""

    AUTO = 'AUTO'
    STRINGS = 'STRINGS'
    CUSTOM = 'CUSTOM'


class AccessDelegationMode(StrEnum):
    """Storage access delegation mechanism for external tables."""

    DIRECT_GCS_PERMISSIONS = 'direct_gcs_permissions'
    BIGLAKE_CONNECTION = 'biglake_connection'


class ExternalTableRejectionCode(StrEnum):
    """Machine-readable rejection codes for external table planning."""

    INVALID_GCS_URI = 'invalid_gcs_uri'
    UNSUPPORTED_FORMAT = 'unsupported_format'
    TOO_MANY_HIVE_PARTITION_KEYS = 'too_many_hive_partition_keys'
    INVALID_HIVE_PARTITION_CONFIG = 'invalid_hive_partition_config'
    MISSING_CONNECTION_ID = 'missing_connection_id'
    INVALID_CONNECTION_ID = 'invalid_connection_id'
    UNSUPPORTED_RLS_CLS = 'unsupported_rls_cls'
    REGION_MISMATCH = 'region_mismatch'
    UNKNOWN_REGION = 'unknown_region'
    READ_ONLY_WRITE_TARGET = 'read_only_write_target'
    UNSUPPORTED_OPERATION = 'unsupported_operation'
    PARTITION_FILTER_REQUIRED = 'partition_filter_required'
    UNSAFE_IDENTIFIER_OR_SQL = 'unsafe_identifier_or_sql'
    POLICY_DENIED = 'policy_denied'


STANDARD_EXTERNAL_FORMATS: frozenset[ExternalTableFormat] = frozenset({
    ExternalTableFormat.CSV,
    ExternalTableFormat.JSONL,
    ExternalTableFormat.AVRO,
    ExternalTableFormat.ORC,
    ExternalTableFormat.PARQUET,
})
BIGLAKE_EXTERNAL_FORMATS: frozenset[ExternalTableFormat] = STANDARD_EXTERNAL_FORMATS
ICEBERG_FORMATS: frozenset[ExternalTableFormat] = frozenset({
    ExternalTableFormat.ICEBERG,
})

_FORMAT_ALIASES: dict[str, ExternalTableFormat] = {
    'csv': ExternalTableFormat.CSV,
    'jsonl': ExternalTableFormat.JSONL,
    'ndjson': ExternalTableFormat.JSONL,
    'json': ExternalTableFormat.JSONL,
    'newline_delimited_json': ExternalTableFormat.JSONL,
    'avro': ExternalTableFormat.AVRO,
    'orc': ExternalTableFormat.ORC,
    'parquet': ExternalTableFormat.PARQUET,
    'iceberg': ExternalTableFormat.ICEBERG,
}
_BIGLAKE_KINDS: frozenset[ExternalTableKind] = frozenset({
    ExternalTableKind.BIGLAKE_EXTERNAL,
    ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
    ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
})
_ICEBERG_KINDS: frozenset[ExternalTableKind] = frozenset({
    ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
    ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
})
_SPEC_TO_RELATION_KIND: dict[ExternalTableKind, RelationKind] = {
    ExternalTableKind.STANDARD_EXTERNAL: RelationKind.EXTERNAL_TABLE,
    ExternalTableKind.TEMP_EXTERNAL: RelationKind.TEMP_EXTERNAL_TABLE,
    ExternalTableKind.BIGLAKE_EXTERNAL: RelationKind.BIGLAKE_EXTERNAL_TABLE,
    ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL: RelationKind.BIGLAKE_ICEBERG_EXTERNAL,
    ExternalTableKind.BIGLAKE_MANAGED_ICEBERG: RelationKind.BIGLAKE_MANAGED_ICEBERG,
}
_BQ_MANAGED_ICEBERG_WRITE_MODES: frozenset[WriteModeKind] = frozenset({
    WriteModeKind.APPEND,
    WriteModeKind.REPLACE,
    WriteModeKind.REPLACE_TRUNCATE,
    WriteModeKind.FAIL_IF_EXISTS,
    WriteModeKind.MERGE,
    WriteModeKind.DELETE_INSERT,
    WriteModeKind.EXECUTE_DDL,
})

_BQ_COL_IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
_BQ_TABLE_IDENT_RE = re.compile(r'^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){0,2}$')
_SAFE_BINDING_RE = re.compile(r'[^a-z0-9_]+')
_SAFE_TYPE_RE = re.compile(r'^[A-Za-z][A-Za-z0-9_<>,\s()]*$')
_FORBIDDEN_URI_CHARS = ('\x00', "'", '"', '`', ';', '\\')
_MAX_BINDING_SLUG = 24
_HASH_PREFIX_LEN = 8
_NONCE_BYTES = 4


def _reject_secret(value: str, field_name: str) -> None:
    if _contains_secret(value):
        raise ValueError(f'{field_name} must not contain secret material')


def _require_non_empty_str(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{field_name} must be a non-empty string')
    _reject_secret(value, field_name)
    return value


def _redact_gcs_uri(uri: str) -> str:
    q_idx = uri.find('?')
    h_idx = uri.find('#')
    candidates = [idx for idx in (q_idx, h_idx) if idx != -1]
    if candidates:
        first_idx = min(candidates)
        marker = uri[first_idx]
        uri = f'{uri[:first_idx]}{marker}[REDACTED]'
    return redact_secrets(uri)


def _reject_uri_query_or_fragment(uri: str) -> None:
    if '?' in uri or '#' in uri:
        raise ValueError(
            'GCS URI must not contain query strings or fragments: '
            f'{_redact_gcs_uri(uri)}'
        )


def _validate_gcs_uri(uri: str, *, allow_wildcard: bool = True) -> str | None:
    error: str | None = None
    if not isinstance(uri, str) or not uri.strip():
        error = 'GCS URI must be a non-empty string'
    elif '\x00' in uri:
        error = 'GCS URI must not contain NUL bytes'
    elif '?' in uri or '#' in uri:
        error = (
            'GCS URI must not contain query strings or fragments: '
            f'{_redact_gcs_uri(uri)!r}'
        )
    elif _contains_secret(uri):
        error = 'GCS URI must not contain secret material'
    elif any(ch.isspace() for ch in uri):
        error = 'GCS URI must not contain whitespace'
    elif any(ch in uri for ch in _FORBIDDEN_URI_CHARS):
        error = 'GCS URI contains unsafe characters'
    elif not uri.startswith('gs://'):
        error = f'URI must use gs:// scheme, got {_redact_gcs_uri(uri)!r}'
    else:
        bucket = uri[5:].split('/', 1)[0]
        if not bucket or bucket in {'.', '..'}:
            error = (
                f'GCS URI must include a valid bucket name: {_redact_gcs_uri(uri)!r}'
            )
        elif not allow_wildcard and '*' in uri:
            error = (
                f'GCS URI prefix must not contain wildcards: {_redact_gcs_uri(uri)!r}'
            )
    return error


def _validate_bq_table_identifier(name: str, field_name: str = 'table_name') -> str:
    if not isinstance(name, str) or not name:
        raise ValueError(f'{field_name} must be a non-empty string')
    if '\x00' in name:
        raise ValueError(f'{field_name} must not contain NUL bytes')
    _reject_secret(name, field_name)
    if _BQ_TABLE_IDENT_RE.fullmatch(name) is None:
        raise ValueError(f'Unsafe BigQuery identifier for {field_name}: {name!r}')
    return name


def _validate_bq_col_identifier(name: str, field_name: str = 'column') -> str:
    if not isinstance(name, str) or not name:
        raise ValueError(f'{field_name} must be a non-empty string')
    if '\x00' in name:
        raise ValueError(f'{field_name} must not contain NUL bytes')
    _reject_secret(name, field_name)
    if _BQ_COL_IDENT_RE.fullmatch(name) is None:
        raise ValueError(
            f'Unsafe BigQuery column identifier for {field_name}: {name!r}'
        )
    return name


def _validate_bq_type(type_name: str, field_name: str = 'type') -> str:
    if not isinstance(type_name, str) or not type_name.strip():
        raise ValueError(f'{field_name} must be a non-empty BigQuery type string')
    stripped = type_name.strip()
    if '\x00' in stripped or '--' in stripped or '/*' in stripped:
        raise ValueError(f'Unsafe BigQuery type for {field_name}: {stripped!r}')
    _reject_secret(stripped, field_name)
    if _SAFE_TYPE_RE.fullmatch(stripped) is None:
        raise ValueError(f'Invalid BigQuery type for {field_name}: {stripped!r}')
    return stripped


def normalize_external_table_format(
    raw: ExternalTableFormat | str,
) -> ExternalTableFormat:
    """Normalize an external table format name or enum value.

    Accepts ``csv``, ``jsonl``, ``ndjson``, ``json``, ``newline_delimited_json``,
    ``avro``, ``orc``, ``parquet``, and ``iceberg`` (case-insensitive).
    """
    if isinstance(raw, ExternalTableFormat):
        return raw
    if not isinstance(raw, str):
        raise ValueError(f'Unsupported external table format: {raw!r}')  # noqa: TRY004
    fmt = _FORMAT_ALIASES.get(raw.strip().lower())
    if fmt is None:
        raise ValueError(f'Unsupported external table format: {redact_secrets(raw)!r}')
    return fmt


@dataclass(frozen=True, slots=True, kw_only=True)
class HivePartitioningConfig:
    """Hive partitioning configuration for GCS-backed external tables."""

    source_uri_prefix: str
    mode: HivePartitionMode = HivePartitionMode.AUTO
    partition_keys: tuple[str, ...] = ()
    partition_key_types: Mapping[str, str] = field(default_factory=dict)
    require_partition_filter: bool = False

    def __post_init__(self) -> None:
        if isinstance(self.source_uri_prefix, str):
            _reject_uri_query_or_fragment(self.source_uri_prefix)
        prefix = _require_non_empty_str(self.source_uri_prefix, 'source_uri_prefix')
        mode = HivePartitionMode(self.mode)
        keys = tuple(self.partition_keys)
        for key in keys:
            if isinstance(key, str):
                _reject_secret(key, 'partition_keys')
        key_types: dict[str, str] = {}
        for key, value in self.partition_key_types.items():
            key_str = str(key)
            val_str = str(value)
            _reject_secret(key_str, 'partition_key_types key')
            _reject_secret(val_str, 'partition_key_types value')
            key_types[key_str] = val_str
        object.__setattr__(self, 'source_uri_prefix', prefix)
        object.__setattr__(self, 'mode', mode)
        object.__setattr__(self, 'partition_keys', keys)
        object.__setattr__(self, 'partition_key_types', MappingProxyType(key_types))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'source_uri_prefix': _redact_gcs_uri(self.source_uri_prefix),
            'mode': self.mode.value,
            'partition_keys': [redact_secrets(k) for k in self.partition_keys],
            'partition_key_types': {
                redact_secrets(k): redact_secrets(v)
                for k, v in sorted(self.partition_key_types.items())
            },
            'require_partition_filter': self.require_partition_filter,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class BigLakeGovernanceMetadata:
    """Governance and metadata caching options for BigLake tables."""

    rls_policies: tuple[str, ...] = ()
    cls_policy_tags: Mapping[str, str] = field(default_factory=dict)
    metadata_cache_mode: str | None = None
    max_staleness: str | None = None

    def __post_init__(self) -> None:
        policies = tuple(self.rls_policies)
        for policy_name in policies:
            if isinstance(policy_name, str):
                _reject_secret(policy_name, 'rls_policies')
        tags: dict[str, str] = {}
        for col, tag in self.cls_policy_tags.items():
            col_str = str(col)
            tag_str = str(tag)
            _reject_secret(col_str, 'cls_policy_tags key')
            _reject_secret(tag_str, 'cls_policy_tags value')
            tags[col_str] = tag_str
        if self.metadata_cache_mode is not None:
            _reject_secret(self.metadata_cache_mode, 'metadata_cache_mode')
        if self.max_staleness is not None:
            _reject_secret(self.max_staleness, 'max_staleness')
        object.__setattr__(self, 'rls_policies', policies)
        object.__setattr__(self, 'cls_policy_tags', MappingProxyType(tags))

    @property
    def has_governance(self) -> bool:
        """Return True when row-level or column-level policies are declared."""
        return bool(self.rls_policies or self.cls_policy_tags)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'rls_policies': [redact_secrets(p) for p in self.rls_policies],
            'cls_policy_tags': {
                redact_secrets(k): redact_secrets(v)
                for k, v in sorted(self.cls_policy_tags.items())
            },
            'metadata_cache_mode': (
                redact_secrets(self.metadata_cache_mode)
                if self.metadata_cache_mode is not None
                else None
            ),
            'max_staleness': (
                redact_secrets(self.max_staleness)
                if self.max_staleness is not None
                else None
            ),
            'has_governance': self.has_governance,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class ExternalTableSpec:
    """Specification for a BigQuery external, temp external, or BigLake table."""

    name: str
    kind: ExternalTableKind
    uris: tuple[str, ...] = ()
    source_format: ExternalTableFormat | str = ExternalTableFormat.PARQUET
    connection_id: str | None = None
    location: str | None = None
    gcs_bucket_region: str | None = None
    hive_partitioning: HivePartitioningConfig | None = None
    governance: BigLakeGovernanceMetadata | None = None
    schema: Mapping[str, str] | None = None
    cluster_by: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        name = _require_non_empty_str(self.name, 'name')
        kind = ExternalTableKind(self.kind)
        source_format = normalize_external_table_format(self.source_format)
        uris = tuple(self.uris)
        for uri in uris:
            if isinstance(uri, str):
                _reject_uri_query_or_fragment(uri)
                _reject_secret(uri, 'uris')
        if self.connection_id is not None:
            _reject_secret(self.connection_id, 'connection_id')
        if self.location is not None:
            _reject_secret(self.location, 'location')
        if self.gcs_bucket_region is not None:
            _reject_secret(self.gcs_bucket_region, 'gcs_bucket_region')
        location = normalize_region(self.location)
        gcs_bucket_region = normalize_region(self.gcs_bucket_region)
        schema_proxy: Mapping[str, str] | None = None
        if self.schema is not None:
            schema_dict: dict[str, str] = {}
            for col, col_type in self.schema.items():
                col_str = str(col)
                type_str = str(col_type)
                _reject_secret(col_str, 'schema key')
                _reject_secret(type_str, 'schema value')
                schema_dict[col_str] = type_str
            schema_proxy = MappingProxyType(schema_dict)
        cluster_by = tuple(self.cluster_by)
        for col in cluster_by:
            if isinstance(col, str):
                _reject_secret(col, 'cluster_by')
        object.__setattr__(self, 'name', name)
        object.__setattr__(self, 'kind', kind)
        object.__setattr__(self, 'source_format', source_format)
        object.__setattr__(self, 'uris', uris)
        object.__setattr__(self, 'location', location)
        object.__setattr__(self, 'gcs_bucket_region', gcs_bucket_region)
        object.__setattr__(self, 'schema', schema_proxy)
        object.__setattr__(self, 'cluster_by', cluster_by)

    @property
    def temporary(self) -> bool:
        """Return True when this spec defines a temporary external table."""
        return self.kind is ExternalTableKind.TEMP_EXTERNAL

    @property
    def relation_kind(self) -> RelationKind:
        """Map this external table kind to its planner :class:`RelationKind`."""
        return _SPEC_TO_RELATION_KIND[self.kind]

    @property
    def access_delegation(self) -> AccessDelegationMode:
        """Return the storage access delegation mode for this spec."""
        if self.kind in _BIGLAKE_KINDS:
            return AccessDelegationMode.BIGLAKE_CONNECTION
        return AccessDelegationMode.DIRECT_GCS_PERMISSIONS

    @property
    def is_read_only(self) -> bool:
        """Return True unless this spec is a writable managed Iceberg table."""
        return self.kind is not ExternalTableKind.BIGLAKE_MANAGED_ICEBERG

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'name': redact_secrets(self.name),
            'kind': self.kind.value,
            'relation_kind': self.relation_kind.value,
            'uris': [_redact_gcs_uri(u) for u in self.uris],
            'source_format': str(self.source_format),
            'connection_id': (
                redact_secrets(self.connection_id)
                if self.connection_id is not None
                else None
            ),
            'location': self.location,
            'gcs_bucket_region': self.gcs_bucket_region,
            'temporary': self.temporary,
            'access_delegation': self.access_delegation.value,
            'is_read_only': self.is_read_only,
            'hive_partitioning': (
                self.hive_partitioning.to_dict()
                if self.hive_partitioning is not None
                else None
            ),
            'governance': (
                self.governance.to_dict() if self.governance is not None else None
            ),
            'schema': (
                {redact_secrets(k): redact_secrets(v) for k, v in self.schema.items()}
                if self.schema is not None
                else None
            ),
            'cluster_by': [redact_secrets(c) for c in self.cluster_by],
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class HivePartitionPruningMetadata:
    """Partition pruning and projection summary for a Hive-partitioned source."""

    partition_keys: tuple[str, ...]
    pruned_partition_keys: tuple[str, ...]
    projected_partition_keys: tuple[str, ...]
    projected_data_columns: tuple[str, ...]
    require_partition_filter: bool
    partition_filter_satisfied: bool | None
    key_count: int
    max_keys: int = MAX_HIVE_PARTITION_KEYS

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'partition_keys': [redact_secrets(k) for k in self.partition_keys],
            'pruned_partition_keys': [
                redact_secrets(k) for k in self.pruned_partition_keys
            ],
            'projected_partition_keys': [
                redact_secrets(k) for k in self.projected_partition_keys
            ],
            'projected_data_columns': [
                redact_secrets(c) for c in self.projected_data_columns
            ],
            'require_partition_filter': self.require_partition_filter,
            'partition_filter_satisfied': self.partition_filter_satisfied,
            'key_count': self.key_count,
            'max_keys': self.max_keys,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class ExternalTableRejection:
    """Structured rejection emitted while validating an external table plan."""

    code: ExternalTableRejectionCode
    message: str
    subject: str | None = None
    remediation: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', ExternalTableRejectionCode(self.code))
        object.__setattr__(self, 'message', redact_secrets(self.message))
        if self.subject is not None:
            object.__setattr__(self, 'subject', redact_secrets(self.subject))
        if self.remediation is not None:
            object.__setattr__(self, 'remediation', redact_secrets(self.remediation))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'code': self.code.value,
            'message': self.message,
            'subject': self.subject,
            'remediation': self.remediation,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class ExternalTablePlan:
    """Deterministic validation and execution plan for an external table."""

    is_allowed: bool
    binding_name: str
    spec: ExternalTableSpec
    relation_kind: RelationKind
    relation_capabilities: RelationCapabilityProfile
    access_delegation: AccessDelegationMode
    connection: BigQueryConnectionId | None
    required_iam_roles: tuple[str, ...]
    provisions_iam: bool = False
    avoids_load_job: bool
    is_temporary: bool
    temp_table_name: str | None = None
    create_sql: str | None = None
    drop_sql: str | None = None
    hive_pruning: HivePartitionPruningMetadata | None = None
    rejections: tuple[ExternalTableRejection, ...] = ()
    warnings: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.provisions_iam:
            raise ValueError(
                'AirSQL never provisions IAM roles; provisions_iam must be False'
            )
        object.__setattr__(self, 'binding_name', redact_secrets(self.binding_name))
        object.__setattr__(self, 'required_iam_roles', tuple(self.required_iam_roles))
        object.__setattr__(self, 'rejections', tuple(self.rejections))
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(w) for w in self.warnings),
        )

    def explain(self) -> str:
        """Return a human-readable, secret-redacted plan explanation."""
        status = 'ALLOWED' if self.is_allowed else 'REJECTED'
        lines = [
            (
                f'external table plan [{status}]: binding={self.binding_name} '
                f'kind={self.spec.kind.value} '
                f'relation_kind={self.relation_kind.value} '
                f'access={self.access_delegation.value}'
            ),
            (
                f'required IAM roles (not provisioned by AirSQL): '
                f'{", ".join(self.required_iam_roles)}'
            ),
        ]
        if self.connection is not None:
            lines.append(f'connection: {self.connection.resource_name}')
        if self.temp_table_name is not None:
            lines.append(f'temp table: {self.temp_table_name}')
        for rejection in self.rejections:
            detail = f'  - {rejection.code.value}: {rejection.message}'
            if rejection.remediation:
                detail = f'{detail} ({rejection.remediation})'
            lines.append(detail)
        lines.extend(f'  ! warning: {warning}' for warning in self.warnings)
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'is_allowed': self.is_allowed,
            'binding_name': self.binding_name,
            'spec': self.spec.to_dict(),
            'relation_kind': self.relation_kind.value,
            'relation_capabilities': self.relation_capabilities.to_dict(),
            'access_delegation': self.access_delegation.value,
            'connection': (
                self.connection.to_dict() if self.connection is not None else None
            ),
            'required_iam_roles': list(self.required_iam_roles),
            'provisions_iam': self.provisions_iam,
            'avoids_load_job': self.avoids_load_job,
            'is_temporary': self.is_temporary,
            'temp_table_name': self.temp_table_name,
            'create_sql': (
                redact_secrets(self.create_sql) if self.create_sql is not None else None
            ),
            'drop_sql': (
                redact_secrets(self.drop_sql) if self.drop_sql is not None else None
            ),
            'hive_pruning': (
                self.hive_pruning.to_dict() if self.hive_pruning is not None else None
            ),
            'rejections': [r.to_dict() for r in self.rejections],
            'warnings': list(self.warnings),
        }

    def require_allowed(self) -> ExternalTablePlan:
        """Return ``self`` when allowed or raise :class:`ExternalTablePlanError`."""
        if not self.is_allowed:
            raise ExternalTablePlanError(self)
        return self


class ExternalTablePlanError(ValueError):
    """Raised when an :class:`ExternalTablePlan` is rejected."""

    def __init__(self, plan: ExternalTablePlan) -> None:
        self.plan = plan
        super().__init__(plan.explain())


def _validate_hive_key_names(
    keys: tuple[str, ...],
) -> tuple[list[ExternalTableRejection], set[str]]:
    rejections: list[ExternalTableRejection] = []
    seen_lower: set[str] = set()
    for key in keys:
        try:
            _validate_bq_col_identifier(key, 'partition_key')
        except ValueError as exc:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
                    message=str(exc),
                    subject=redact_secrets(str(key)),
                )
            )
            continue
        lowered = key.lower()
        if lowered in seen_lower:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
                    message=f'Duplicate Hive partition key {key!r}',
                    subject=key,
                )
            )
        seen_lower.add(lowered)
    return rejections, seen_lower


def _validate_hive_custom_types(
    config: HivePartitioningConfig, seen_lower: set[str]
) -> list[ExternalTableRejection]:
    rejections: list[ExternalTableRejection] = []
    types_by_lower = {k.lower(): v for k, v in config.partition_key_types.items()}
    if config.mode is HivePartitionMode.CUSTOM and not config.partition_keys:
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
                message=(
                    'CUSTOM Hive partitioning requires non-empty partition_keys '
                    'and partition_key_types'
                ),
                remediation='Provide partition_keys and matching BigQuery types',
            )
        )
    for key, type_val in config.partition_key_types.items():
        if key.lower() not in seen_lower:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
                    message=(
                        f'partition_key_types contains unknown key {key!r} '
                        'not declared in partition_keys'
                    ),
                    subject=key,
                )
            )
        try:
            _validate_bq_type(type_val, f'partition_key_types[{key!r}]')
        except ValueError as exc:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
                    message=str(exc),
                    subject=key,
                )
            )
    if config.mode is HivePartitionMode.CUSTOM:
        rejections.extend(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
                message=(
                    f'Missing BigQuery type for CUSTOM Hive partition key {key!r}'
                ),
                subject=key,
            )
            for key in config.partition_keys
            if key.lower() not in types_by_lower
        )
    return rejections


def validate_hive_partitioning(
    config: HivePartitioningConfig,
) -> tuple[ExternalTableRejection, ...]:
    """Validate a :class:`HivePartitioningConfig` against BigQuery limits."""
    rejections: list[ExternalTableRejection] = []
    uri_error = _validate_gcs_uri(config.source_uri_prefix, allow_wildcard=False)
    if uri_error is not None:
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.INVALID_GCS_URI,
                message=f'Invalid Hive source_uri_prefix: {uri_error}',
                subject=_redact_gcs_uri(config.source_uri_prefix),
                remediation='Use a gs://<bucket>/<prefix> URI without wildcards',
            )
        )
    if len(config.partition_keys) > MAX_HIVE_PARTITION_KEYS:
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.TOO_MANY_HIVE_PARTITION_KEYS,
                message=(
                    f'Hive partitioning declares {len(config.partition_keys)} keys, '
                    f'exceeding BigQuery limit of {MAX_HIVE_PARTITION_KEYS}'
                ),
                remediation=(
                    f'Reduce Hive partition keys to at most {MAX_HIVE_PARTITION_KEYS}'
                ),
            )
        )
    name_rejections, seen_lower = _validate_hive_key_names(config.partition_keys)
    rejections.extend(name_rejections)
    rejections.extend(_validate_hive_custom_types(config, seen_lower))
    return tuple(rejections)


def build_attempt_temp_external_table_name(
    binding_name: str,
    *,
    attempt_key: str | None = None,
    plan_digest: str | None = None,
) -> str:
    """Build a deterministic or nonce-suffixed temp external table identifier."""
    safe_binding = _SAFE_BINDING_RE.sub('_', binding_name.strip().lower()).strip('_')
    safe_binding = safe_binding[:_MAX_BINDING_SLUG] or 'ext'
    hash8 = hashlib.sha256(f'{binding_name}|{plan_digest or ""}'.encode()).hexdigest()[
        :_HASH_PREFIX_LEN
    ]
    if attempt_key is not None or plan_digest is not None:
        nonce = hashlib.sha256(
            f'{attempt_key or ""}|{plan_digest or ""}|{binding_name}'.encode()
        ).hexdigest()[:_HASH_PREFIX_LEN]
    else:
        nonce = secrets.token_hex(_NONCE_BYTES)
    return f'_airsql_ext_{safe_binding}_{hash8}_{nonce}'


def _validate_external_uris(spec: ExternalTableSpec) -> list[ExternalTableRejection]:
    rejections: list[ExternalTableRejection] = []
    if not spec.uris and spec.kind is not ExternalTableKind.BIGLAKE_MANAGED_ICEBERG:
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.INVALID_GCS_URI,
                message=f'External table {spec.name!r} requires at least one gs:// URI',
                subject=spec.name,
                remediation='Provide one or more gs://<bucket>/<path> URIs',
            )
        )
        return rejections
    for uri in spec.uris:
        error = _validate_gcs_uri(uri)
        if error is not None:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.INVALID_GCS_URI,
                    message=error,
                    subject=_redact_gcs_uri(uri),
                    remediation='Use valid gs://<bucket>/<path> URIs',
                )
            )
    return rejections


def _validate_external_format(spec: ExternalTableSpec) -> list[ExternalTableRejection]:
    if spec.kind in _ICEBERG_KINDS:
        if spec.source_format not in ICEBERG_FORMATS:
            return [
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.UNSUPPORTED_FORMAT,
                    message=(
                        f'Table kind {spec.kind.value!r} requires ICEBERG format, '
                        f'got {str(spec.source_format)!r}'
                    ),
                    subject=str(spec.source_format),
                    remediation='Set source_format=ExternalTableFormat.ICEBERG',
                )
            ]
        return []
    if spec.source_format not in STANDARD_EXTERNAL_FORMATS:
        return [
            ExternalTableRejection(
                code=ExternalTableRejectionCode.UNSUPPORTED_FORMAT,
                message=(
                    f'Format {str(spec.source_format)!r} is not supported for '
                    f'table kind {spec.kind.value!r}'
                ),
                subject=str(spec.source_format),
                remediation='Use CSV, NEWLINE_DELIMITED_JSON, AVRO, ORC, or PARQUET',
            )
        ]
    return []


def _validate_external_connection(
    spec: ExternalTableSpec,
) -> tuple[BigQueryConnectionId | None, list[ExternalTableRejection], list[str]]:
    rejections: list[ExternalTableRejection] = []
    warnings: list[str] = []
    if spec.kind in _BIGLAKE_KINDS:
        if not spec.connection_id:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.MISSING_CONNECTION_ID,
                    message=(
                        f'Table kind {spec.kind.value!r} requires a BigQuery '
                        'connection_id for BigLake storage access delegation'
                    ),
                    subject=spec.name,
                    remediation=(
                        'Provide projects/<project>/locations/<location>'
                        '/connections/<id> or <project>.<location>.<id>'
                    ),
                )
            )
            return None, rejections, warnings
        try:
            conn = parse_bigquery_connection_id(spec.connection_id)
        except InvalidFederationConnectionError as exc:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.INVALID_CONNECTION_ID,
                    message=str(exc),
                    subject=spec.connection_id,
                    remediation=(
                        'Provide projects/<project>/locations/<location>'
                        '/connections/<id> or <project>.<location>.<id>'
                    ),
                )
            )
            return None, rejections, warnings
        return conn, rejections, warnings
    if spec.connection_id:
        warnings.append(
            f'connection_id {redact_secrets(spec.connection_id)!r} is ignored for '
            f'{spec.kind.value!r}; direct GCS permissions apply'
        )
    return None, rejections, warnings


def _validate_external_hive(spec: ExternalTableSpec) -> list[ExternalTableRejection]:
    if spec.hive_partitioning is None:
        return []
    if spec.kind in _ICEBERG_KINDS:
        return [
            ExternalTableRejection(
                code=ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
                message=(
                    f'Hive partitioning is not supported for Iceberg table kind '
                    f'{spec.kind.value!r}'
                ),
                subject=spec.name,
                remediation='Remove hive_partitioning for Iceberg tables',
            )
        ]
    return list(validate_hive_partitioning(spec.hive_partitioning))


def _validate_external_governance(
    spec: ExternalTableSpec,
    rel_caps: RelationCapabilityProfile,
) -> list[ExternalTableRejection]:
    rejections: list[ExternalTableRejection] = []
    if (
        spec.governance is not None
        and spec.governance.has_governance
        and rel_caps.supports_rls_cls is not CapabilityState.SUPPORTED
    ):
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.UNSUPPORTED_RLS_CLS,
                message=(
                    f'RLS/CLS governance policies are not supported on '
                    f'{spec.relation_kind.value!r} tables'
                ),
                subject=spec.name,
                remediation='Use a BigLake table with a BigQuery connection',
            )
        )
    if (
        spec.cluster_by
        and rel_caps.supports_clustering is not CapabilityState.SUPPORTED
    ):
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.UNSUPPORTED_OPERATION,
                message=(
                    f'Clustering is not supported on '
                    f'{spec.relation_kind.value!r} tables'
                ),
                subject=spec.name,
            )
        )
    return rejections


def _validate_external_regions(
    spec: ExternalTableSpec,
    connection: BigQueryConnectionId | None,
    target_caps: EffectiveCapabilities | None,
    policy: PlannerPolicy | None,
) -> list[ExternalTableRejection]:
    rejections: list[ExternalTableRejection] = []
    target_region = (
        target_caps.normalized_region if target_caps is not None else spec.location
    )
    if (
        connection is not None
        and target_caps is not None
        and target_caps.normalized_region is not None
        and connection.location != target_caps.normalized_region
    ):
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.REGION_MISMATCH,
                message=(
                    f'BigQuery connection location ({connection.location}) does not '
                    f'match target region ({target_caps.normalized_region})'
                ),
                subject=connection.resource_name,
                remediation=(
                    'Use a BigQuery connection in the same location as the dataset'
                ),
            )
        )
    allow_cross_region = policy.allow_cross_region if policy is not None else False
    if (
        spec.gcs_bucket_region is not None
        and target_region is not None
        and spec.gcs_bucket_region != target_region
        and not allow_cross_region
    ):
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.REGION_MISMATCH,
                message=(
                    f'GCS bucket region ({spec.gcs_bucket_region}) does not match '
                    f'BigQuery region ({target_region})'
                ),
                subject=spec.name,
                remediation=(
                    'Co-locate the GCS bucket and BigQuery dataset or set '
                    'allow_cross_region=True'
                ),
            )
        )
    if (
        policy is not None
        and policy.require_known_region
        and (target_region is None or spec.location is None)
    ):
        rejections.append(
            ExternalTableRejection(
                code=ExternalTableRejectionCode.UNKNOWN_REGION,
                message=(
                    f'Region is required by policy but unknown for external table '
                    f'{spec.name!r}'
                ),
                subject=spec.name,
                remediation='Specify location on ExternalTableSpec and target caps',
            )
        )
    return rejections


def _build_ddl_options(spec: ExternalTableSpec) -> list[str]:
    options = [f'format = {escape_bigquery_string_literal(str(spec.source_format))}']
    if spec.uris:
        uris_sql = ', '.join(escape_bigquery_string_literal(u) for u in spec.uris)
        options.append(f'uris = [{uris_sql}]')
    if spec.hive_partitioning is not None:
        hive = spec.hive_partitioning
        options.append(
            f'hive_partition_uri_prefix = '
            f'{escape_bigquery_string_literal(hive.source_uri_prefix)}'
        )
        if hive.require_partition_filter:
            options.append('require_hive_partition_filter = true')
    if spec.governance is not None:
        if spec.governance.metadata_cache_mode is not None:
            options.append(
                f'metadata_cache_mode = '
                f'{escape_bigquery_string_literal(spec.governance.metadata_cache_mode)}'
            )
        if spec.governance.max_staleness is not None:
            options.append(
                f'max_staleness = '
                f'{escape_bigquery_string_literal(spec.governance.max_staleness)}'
            )
    return options


def _validate_ddl_spec(
    spec: ExternalTableSpec,
) -> BigQueryConnectionId | None:
    format_rejections = _validate_external_format(spec)
    uri_rejections = _validate_external_uris(spec)
    conn, conn_rejections, _ = _validate_external_connection(spec)
    hive_rejections = _validate_external_hive(spec)
    gov_rejections = _validate_external_governance(
        spec, get_relation_capabilities(spec.relation_kind)
    )
    all_rejections = (
        *format_rejections,
        *uri_rejections,
        *conn_rejections,
        *hive_rejections,
        *gov_rejections,
    )
    if all_rejections:
        detail = '; '.join(r.message for r in all_rejections)
        raise ValueError(redact_secrets(f'Invalid external table DDL spec: {detail}'))
    return conn


def _format_cluster_by(cluster_by: Sequence[str]) -> str:
    seen: set[str] = set()
    quoted: list[str] = []
    for col in cluster_by:
        safe_col = _validate_bq_col_identifier(col, 'cluster_by')
        lowered = safe_col.lower()
        if lowered in seen:
            raise ValueError(f'Duplicate cluster_by column: {safe_col!r}')
        seen.add(lowered)
        quoted.append(f'`{safe_col}`')
    return ', '.join(quoted)


def _build_managed_iceberg_options(spec: ExternalTableSpec) -> list[str]:
    if len(spec.uris) > 1:
        raise ValueError('BIGLAKE_MANAGED_ICEBERG supports at most one storage_uri')
    options = [
        f'file_format = {escape_bigquery_string_literal("PARQUET")}',
        f'table_format = {escape_bigquery_string_literal("ICEBERG")}',
    ]
    if spec.uris:
        options.append(f'storage_uri = {escape_bigquery_string_literal(spec.uris[0])}')
    if spec.governance is not None:
        if spec.governance.metadata_cache_mode is not None:
            options.append(
                'metadata_cache_mode = '
                f'{escape_bigquery_string_literal(spec.governance.metadata_cache_mode)}'
            )
        if spec.governance.max_staleness is not None:
            options.append(
                'max_staleness = '
                f'{escape_bigquery_string_literal(spec.governance.max_staleness)}'
            )
    return options


def build_create_external_table_sql(
    spec: ExternalTableSpec,
    *,
    table_name: str | None = None,
    temporary: bool | None = None,
) -> str:
    """Build safe BigQuery ``CREATE [TEMP] EXTERNAL TABLE`` or managed Iceberg DDL."""
    is_temp = spec.temporary if temporary is None else temporary
    if spec.kind is ExternalTableKind.BIGLAKE_MANAGED_ICEBERG and is_temp:
        raise ValueError(
            'BIGLAKE_MANAGED_ICEBERG cannot be created as a temporary external table'
        )
    target_name = _validate_bq_table_identifier(
        table_name if table_name is not None else spec.name,
        'table_name',
    )
    conn = _validate_ddl_spec(spec)
    if spec.kind is ExternalTableKind.BIGLAKE_MANAGED_ICEBERG:
        if conn is None:
            raise ValueError(
                'BIGLAKE_MANAGED_ICEBERG requires a valid BigQuery connection_id'
            )
        parts = [f'CREATE TABLE `{target_name}`']
        if spec.schema:
            col_defs = [
                f'  `{_validate_bq_col_identifier(col, "schema column")}` '
                f'{_validate_bq_type(col_type, f"schema[{col!r}]")}'
                for col, col_type in spec.schema.items()
            ]
            parts.append('(\n' + ',\n'.join(col_defs) + '\n)')
        if spec.cluster_by:
            parts.append(f'CLUSTER BY {_format_cluster_by(spec.cluster_by)}')
        parts.append(f'WITH CONNECTION `{conn.resource_name}`')
        options_sql = ',\n'.join(
            f'  {opt}' for opt in _build_managed_iceberg_options(spec)
        )
        parts.append(f'OPTIONS (\n{options_sql}\n)')
        return '\n'.join(parts)
    temp_kw = 'TEMP ' if is_temp else ''
    parts = [f'CREATE {temp_kw}EXTERNAL TABLE `{target_name}`']
    if spec.schema:
        col_defs = [
            f'  `{_validate_bq_col_identifier(col, "schema column")}` '
            f'{_validate_bq_type(col_type, f"schema[{col!r}]")}'
            for col, col_type in spec.schema.items()
        ]
        parts.append('(\n' + ',\n'.join(col_defs) + '\n)')
    if (
        spec.hive_partitioning is not None
        and spec.hive_partitioning.mode is HivePartitionMode.CUSTOM
        and spec.hive_partitioning.partition_keys
    ):
        types_by_lower = {
            k.lower(): v for k, v in spec.hive_partitioning.partition_key_types.items()
        }
        part_defs = [
            f'  `{_validate_bq_col_identifier(key, "partition_key")}` '
            f'{_validate_bq_type(types_by_lower[key.lower()], "partition_key_type")}'
            for key in spec.hive_partitioning.partition_keys
        ]
        parts.append('WITH PARTITION COLUMNS (\n' + ',\n'.join(part_defs) + '\n)')
    if conn is not None:
        parts.append(f'WITH CONNECTION `{conn.resource_name}`')
    if spec.cluster_by:
        cluster_cols = ', '.join(
            f'`{_validate_bq_col_identifier(col, "cluster_by")}`'
            for col in spec.cluster_by
        )
        parts.append(f'CLUSTER BY {cluster_cols}')
    options_sql = ',\n'.join(f'  {opt}' for opt in _build_ddl_options(spec))
    parts.append(f'OPTIONS (\n{options_sql}\n)')
    return '\n'.join(parts)


def build_drop_temp_external_table_sql(table_name: str) -> str:
    """Build an idempotent BigQuery ``DROP TABLE IF EXISTS`` statement."""
    safe_name = _validate_bq_table_identifier(table_name, 'table_name')
    return f'DROP TABLE IF EXISTS `{safe_name}`'


def build_bigquery_external_config(spec: ExternalTableSpec) -> dict[str, Any]:
    """Return a pure-Python BigQuery ``external_data_configuration`` dict."""
    config: dict[str, Any] = {
        'sourceFormat': str(spec.source_format),
        'sourceUris': list(spec.uris),
    }
    if spec.connection_id:
        conn = parse_bigquery_connection_id(spec.connection_id)
        config['connectionId'] = conn.resource_name
    if spec.hive_partitioning is not None:
        hive = spec.hive_partitioning
        hive_cfg: dict[str, Any] = {
            'mode': hive.mode.value,
            'sourceUriPrefix': hive.source_uri_prefix,
            'requirePartitionFilter': hive.require_partition_filter,
        }
        if hive.mode is HivePartitionMode.CUSTOM and hive.partition_keys:
            types_by_lower = {k.lower(): v for k, v in hive.partition_key_types.items()}
            hive_cfg['fields'] = [
                {
                    'name': key,
                    'type': types_by_lower[key.lower()],
                }
                for key in hive.partition_keys
                if key.lower() in types_by_lower
            ]
        config['hivePartitioningOptions'] = hive_cfg
    if spec.governance is not None:
        if spec.governance.metadata_cache_mode is not None:
            config['metadataCacheMode'] = spec.governance.metadata_cache_mode
        if spec.governance.max_staleness is not None:
            config['maxStaleness'] = spec.governance.max_staleness
    if spec.schema:
        config['schema'] = {
            'fields': [
                {'name': col, 'type': col_type} for col, col_type in spec.schema.items()
            ]
        }
    return config


def connector_capabilities_from_external_spec(
    conn_id: str,
    spec: ExternalTableSpec,
) -> ConnectorCapabilities:
    """Build :class:`ConnectorCapabilities` from an :class:`ExternalTableSpec`."""
    return ConnectorCapabilities(
        conn_id=conn_id,
        engine=EngineKind.BIGQUERY,
        relation_kind=spec.relation_kind,
        region=spec.location,
        read_only=spec.is_read_only,
        connection_id=spec.connection_id,
    )


def _match_optimization_plans(
    binding_name: str,
    spec: ExternalTableSpec,
    optimization_plans: Sequence[SourceOptimizationPlan],
) -> list[SourceOptimizationPlan]:
    spec_names = {binding_name, spec.name}
    return [
        plan
        for plan in optimization_plans
        if plan.binding_name == binding_name
        or plan.source.name in spec_names
        or plan.source.qualified_name in spec_names
    ]


def _collect_pruned_and_projected_keys(
    partition_keys: tuple[str, ...],
    matched: Sequence[SourceOptimizationPlan],
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    part_lower = {k.lower() for k in partition_keys}
    pred_cols: set[str] = set()
    predicates: list[str] = []
    projected_cols: list[str] = []
    seen_proj: set[str] = set()
    for plan in matched:
        pred_cols.update(c.lower() for c in plan.predicate_columns)
        predicates.extend(plan.pushed_predicates)
        for col in (*plan.projected_columns, *plan.required_columns):
            lowered = col.lower()
            if lowered not in seen_proj:
                seen_proj.add(lowered)
                projected_cols.append(col)
    pruned = [
        key
        for key in partition_keys
        if key.lower() in pred_cols
        or any(
            re.search(rf'\b{re.escape(key)}\b', pred, re.IGNORECASE)
            for pred in predicates
        )
    ]
    proj_parts = [c for c in projected_cols if c.lower() in part_lower]
    proj_data = [c for c in projected_cols if c.lower() not in part_lower]
    return tuple(pruned), tuple(proj_parts), tuple(proj_data)


def _compute_hive_pruning(
    binding_name: str,
    spec: ExternalTableSpec,
    optimization_plans: Sequence[SourceOptimizationPlan],
) -> tuple[
    HivePartitionPruningMetadata | None,
    list[ExternalTableRejection],
    list[str],
]:
    hive = spec.hive_partitioning
    if hive is None:
        return None, [], []
    matched = _match_optimization_plans(binding_name, spec, optimization_plans)
    pruned, proj_parts, proj_data = _collect_pruned_and_projected_keys(
        hive.partition_keys, matched
    )
    rejections: list[ExternalTableRejection] = []
    warnings: list[str] = []
    satisfied: bool | None
    if hive.require_partition_filter:
        if matched:
            satisfied = bool(pruned)
            if not satisfied:
                rejections.append(
                    ExternalTableRejection(
                        code=ExternalTableRejectionCode.PARTITION_FILTER_REQUIRED,
                        message=(
                            f'Hive-partitioned external table {spec.name!r} requires '
                            'a partition filter, but no partition key predicate was '
                            'pushed'
                        ),
                        subject=spec.name,
                        remediation=(
                            'Add a WHERE predicate on at least one partition key'
                        ),
                    )
                )
        else:
            satisfied = None
            warnings.append(
                f'require_partition_filter is enabled for {redact_secrets(spec.name)!r}, '
                'but no matching optimization plan was supplied to verify it offline'
            )
    else:
        satisfied = bool(pruned) if matched else None
    metadata = HivePartitionPruningMetadata(
        partition_keys=hive.partition_keys,
        pruned_partition_keys=pruned,
        projected_partition_keys=proj_parts,
        projected_data_columns=proj_data,
        require_partition_filter=hive.require_partition_filter,
        partition_filter_satisfied=satisfied,
        key_count=len(hive.partition_keys),
        max_keys=MAX_HIVE_PARTITION_KEYS,
    )
    return metadata, rejections, warnings


def _iam_roles_for_delegation(delegation: AccessDelegationMode) -> tuple[str, ...]:
    if delegation is AccessDelegationMode.BIGLAKE_CONNECTION:
        return BIGLAKE_REQUIRED_IAM_ROLES
    return DIRECT_GCS_REQUIRED_IAM_ROLES


def plan_bigquery_external_source(
    *,
    binding_name: str,
    spec: ExternalTableSpec,
    target_caps: EffectiveCapabilities | None = None,
    policy: PlannerPolicy | None = None,
    optimization_plans: Sequence[SourceOptimizationPlan] = (),
    attempt_key: str | None = None,
    plan_digest: str | None = None,
) -> ExternalTablePlan:
    """Validate and plan reading from a BigQuery external or BigLake source."""
    rel_kind = spec.relation_kind
    rel_caps = get_relation_capabilities(rel_kind)
    delegation = spec.access_delegation
    iam_roles = _iam_roles_for_delegation(delegation)
    rejections: list[ExternalTableRejection] = []
    warnings: list[str] = []

    rejections.extend(_validate_external_uris(spec))
    rejections.extend(_validate_external_format(spec))
    rejections.extend(_validate_external_hive(spec))
    connection, conn_rejections, conn_warnings = _validate_external_connection(spec)
    rejections.extend(conn_rejections)
    warnings.extend(conn_warnings)
    rejections.extend(_validate_external_governance(spec, rel_caps))
    rejections.extend(_validate_external_regions(spec, connection, target_caps, policy))
    hive_pruning, hive_rejections, hive_warnings = _compute_hive_pruning(
        binding_name, spec, optimization_plans
    )
    rejections.extend(hive_rejections)
    warnings.extend(hive_warnings)

    is_allowed = not rejections
    temp_table_name: str | None = None
    create_sql: str | None = None
    drop_sql: str | None = None
    if spec.temporary and is_allowed:
        candidate_name = build_attempt_temp_external_table_name(
            binding_name,
            attempt_key=attempt_key,
            plan_digest=plan_digest,
        )
        try:
            create_sql = build_create_external_table_sql(
                spec,
                table_name=candidate_name,
                temporary=True,
            )
            drop_sql = build_drop_temp_external_table_sql(candidate_name)
            temp_table_name = candidate_name
        except ValueError as exc:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.UNSAFE_IDENTIFIER_OR_SQL,
                    message=str(exc),
                    subject=spec.name,
                )
            )
            is_allowed = False

    return ExternalTablePlan(
        is_allowed=is_allowed,
        binding_name=binding_name,
        spec=spec,
        relation_kind=rel_kind,
        relation_capabilities=rel_caps,
        access_delegation=delegation,
        connection=connection,
        required_iam_roles=iam_roles,
        provisions_iam=False,
        avoids_load_job=is_allowed,
        is_temporary=spec.temporary,
        temp_table_name=temp_table_name,
        create_sql=create_sql,
        drop_sql=drop_sql,
        hive_pruning=hive_pruning,
        rejections=tuple(rejections),
        warnings=tuple(warnings),
    )


def _check_target_write_mode(
    spec: ExternalTableSpec,
    write_mode: WriteMode | LoadStrategy | WriteModeKind | str | None,
) -> list[ExternalTableRejection]:
    if spec.is_read_only:
        mode_desc = (
            f' with mode {write_mode_kind(write_mode).value!r}'
            if write_mode is not None
            else ''
        )
        return [
            ExternalTableRejection(
                code=ExternalTableRejectionCode.READ_ONLY_WRITE_TARGET,
                message=(
                    f'Cannot write{mode_desc} to read-only '
                    f'external table {spec.name!r} ({spec.relation_kind.value})'
                ),
                subject=spec.name,
                remediation=(
                    'Write to a managed BigQuery table or a BIGLAKE_MANAGED_ICEBERG '
                    'table instead'
                ),
            )
        ]
    if write_mode is None:
        return []
    mode_kind = write_mode_kind(write_mode)
    if (
        spec.kind is ExternalTableKind.BIGLAKE_MANAGED_ICEBERG
        and mode_kind not in _BQ_MANAGED_ICEBERG_WRITE_MODES
    ):
        return [
            ExternalTableRejection(
                code=ExternalTableRejectionCode.UNSUPPORTED_OPERATION,
                message=(
                    f'Write mode {mode_kind.value!r} is not supported for '
                    f'BIGLAKE_MANAGED_ICEBERG table {spec.name!r}'
                ),
                subject=spec.name,
            )
        ]
    return []


def validate_bigquery_external_target(
    spec: ExternalTableSpec,
    write_mode: WriteMode | LoadStrategy | WriteModeKind | str | None,
    *,
    require_dml: bool = False,
    require_export_job: bool = False,
    require_copy_job: bool = False,
    require_clustering: bool = False,
) -> ExternalTablePlan:
    """Validate whether a BigQuery external or BigLake table can be a target."""
    rel_kind = spec.relation_kind
    rel_caps = get_relation_capabilities(rel_kind)
    delegation = spec.access_delegation
    iam_roles = _iam_roles_for_delegation(delegation)
    connection, _, warnings = _validate_external_connection(spec)
    rejections = _check_target_write_mode(spec, write_mode)

    requested_ops = (
        ('dml', require_dml),
        ('export_job', require_export_job),
        ('copy_job', require_copy_job),
        ('clustering', require_clustering),
    )
    for op_name, required in requested_ops:
        if not required:
            continue
        state = rel_caps.operation_state(op_name)
        if state is not CapabilityState.SUPPORTED:
            rejections.append(
                ExternalTableRejection(
                    code=ExternalTableRejectionCode.UNSUPPORTED_OPERATION,
                    message=(
                        f'Operation {op_name!r} is {state.value} for '
                        f'{rel_kind.value!r} table {spec.name!r}'
                    ),
                    subject=spec.name,
                )
            )

    is_allowed = not rejections
    return ExternalTablePlan(
        is_allowed=is_allowed,
        binding_name=spec.name,
        spec=spec,
        relation_kind=rel_kind,
        relation_capabilities=rel_caps,
        access_delegation=delegation,
        connection=connection,
        required_iam_roles=iam_roles,
        provisions_iam=False,
        avoids_load_job=is_allowed,
        is_temporary=spec.temporary,
        rejections=tuple(rejections),
        warnings=tuple(warnings),
    )


class TempExternalTableRegistry:
    """Thread-safe, idempotent registry for cleaning up temp external tables."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: list[tuple[Any, str, str | None, str | None, str | None]] = []
        self._dropped: set[tuple[int, str, str | None, str | None]] = set()

    def register(
        self,
        backend: Any,  # noqa: ANN401
        table_name: str,
        *,
        drop_sql: str | None = None,
        location: str | None = None,
        project: str | None = None,
    ) -> None:
        """Register a temporary external table for guaranteed cleanup."""
        safe_name = _validate_bq_table_identifier(table_name, 'table_name')
        key = (id(backend), safe_name, location, project)
        with self._lock:
            if key in self._dropped:
                return
            if any(
                (id(b), n, loc, proj) == key for b, n, _sql, loc, proj in self._entries
            ):
                return
            self._entries.append((backend, safe_name, drop_sql, location, project))

    def cleanup_all(self, log: object = None) -> tuple[str, ...]:
        """Drop every registered table once, logging and continuing on errors."""
        with self._lock:
            pending = list(self._entries)
            self._entries.clear()
        warn_fn = getattr(log, 'warning', None) if log is not None else None
        if not callable(warn_fn):
            warn_fn = _logger.warning
        dropped: list[str] = []
        for backend, table_name, drop_sql, location, project in pending:
            key = (id(backend), table_name, location, project)
            with self._lock:
                if key in self._dropped:
                    continue
                self._dropped.add(key)
            try:
                drop_method = getattr(backend, 'drop_external_table', None)
                if callable(drop_method):
                    drop_method(table_name, location=location, project=project)
                else:
                    stmt = drop_sql or build_drop_temp_external_table_sql(table_name)
                    backend.execute_ddl(stmt, location=location, project=project)
                dropped.append(table_name)
            except Exception as exc:  # noqa: BLE001
                warn_fn(
                    'Failed to drop temporary external table %s: %s',
                    redact_secrets(table_name),
                    redact_secrets(str(exc)),
                )
        return tuple(dropped)


__all__ = [
    'BIGLAKE_EXTERNAL_FORMATS',
    'BIGLAKE_REQUIRED_IAM_ROLES',
    'DIRECT_GCS_REQUIRED_IAM_ROLES',
    'ICEBERG_FORMATS',
    'MAX_HIVE_PARTITION_KEYS',
    'STANDARD_EXTERNAL_FORMATS',
    'AccessDelegationMode',
    'BigLakeGovernanceMetadata',
    'ExternalTableFormat',
    'ExternalTableKind',
    'ExternalTablePlan',
    'ExternalTablePlanError',
    'ExternalTableRejection',
    'ExternalTableRejectionCode',
    'ExternalTableSpec',
    'HivePartitionMode',
    'HivePartitionPruningMetadata',
    'HivePartitioningConfig',
    'TempExternalTableRegistry',
    'build_attempt_temp_external_table_name',
    'build_bigquery_external_config',
    'build_create_external_table_sql',
    'build_drop_temp_external_table_sql',
    'connector_capabilities_from_external_spec',
    'normalize_external_table_format',
    'plan_bigquery_external_source',
    'validate_bigquery_external_target',
    'validate_hive_partitioning',
]
