"""Explicit engine and connector capability modeling for AirSQL planning.

This module never performs network or provider work at import time. Remote
connection facts are opt-in through :class:`RemoteFactResolver` implementations.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
from dataclasses import dataclass, field, replace
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

from airsql.modes import (
    Append,
    DeleteInsert,
    ExecuteDDL,
    FailIfExists,
    LoadAppend,
    LoadDeleteInsert,
    LoadPartitionSwap,
    LoadReaderSafeReplace,
    LoadReplace,
    LoadUpsert,
    Merge,
    Replace,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from airsql.modes import LoadStrategy, WriteMode
    from airsql.table import Table

_READ_ONLY_RELATIONS = frozenset({
    'external_table',
    'temp_external_table',
    'biglake_external_table',
    'biglake_iceberg_external',
    'foreign_table',
    'local_file',
})

_GENERIC_KV_RE = re.compile(
    r'(?P<keyq>["\']?)'
    r'(?<![A-Za-z0-9_-])'
    r'(?P<key>[A-Za-z0-9_-]++)'
    r'(?P=keyq)'
    r'\s*(?P<sep>[:=])\s*'
    r'(?:(?:Bearer|Basic)\s+)?'
    r'(?P<value>"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|[^\s,;]+)',
    re.IGNORECASE,
)
_SECRET_KEY_SUBSTR_RE = re.compile(
    r'(?:password|passwd|pwd|passphrase|secret|access[_-]?key|'
    r'api[_-]?key|apikey|token|private[_-]?key|credential|'
    r'dsn|conn[_-]?uri|keyfile|service[_-]?account)',
    re.IGNORECASE,
)
_AUTH_HEADER_RE = re.compile(
    r'(?P<keyq>["\']?)'
    r'(?<![A-Za-z0-9_-])'
    r'(?P<key>[A-Za-z0-9_-]{0,64}authorization)'
    r'(?![A-Za-z0-9_-])'
    r'(?P=keyq)'
    r'\s*(?P<sep>[:=])\s*'
    r'(?P<value>"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|[^\r\n;]+)',
    re.IGNORECASE,
)
_PEM_BEGIN_RE = re.compile(r'-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----')
_PEM_END_RE = re.compile(r'-----END [A-Z0-9 ]*PRIVATE KEY-----')
_BEARER_RE = re.compile(r'(?i)\bBearer\s+\S+')
_URI_CREDENTIALS_RE = re.compile(
    r'(?<![A-Za-z0-9+.\-])([A-Za-z][A-Za-z0-9+.\-]*+://)[^/\s?#]+@'
)
_SCHEMELESS_CREDENTIALS_RE = re.compile(
    r'(?:^|(?<=[\s,;(\[{"\']))'
    r'[^\s:@/,;(\[{"\']++:'
    r'[^\s/?#,;(\[{"\']+@'
    r'(?=[A-Za-z0-9.-])'
)


class CapabilityState(StrEnum):
    """Tri-state capability value."""

    SUPPORTED = 'supported'
    UNSUPPORTED = 'unsupported'
    UNKNOWN = 'unknown'

    @property
    def is_supported(self) -> bool:
        """Return True when the capability is explicitly supported."""
        return self is CapabilityState.SUPPORTED

    @property
    def is_unsupported(self) -> bool:
        """Return True when the capability is explicitly unsupported."""
        return self is CapabilityState.UNSUPPORTED

    @property
    def is_unknown(self) -> bool:
        """Return True when the capability has not been determined."""
        return self is CapabilityState.UNKNOWN


class EngineKind(StrEnum):
    """Supported SQL engine families."""

    POSTGRES = 'postgres'
    BIGQUERY = 'bigquery'
    ALLOYDB = 'alloydb'
    TRINO = 'trino'
    DUCKDB = 'duckdb'
    UNKNOWN = 'unknown'


class WriteModeKind(StrEnum):
    """Engine-independent write mode categories."""

    APPEND = 'append'
    REPLACE = 'replace'
    REPLACE_TRUNCATE = 'replace_truncate'
    READER_SAFE_REPLACE = 'reader_safe_replace'
    FAIL_IF_EXISTS = 'fail_if_exists'
    MERGE = 'merge'
    DELETE_INSERT = 'delete_insert'
    PARTITION_SWAP = 'partition_swap'
    EXECUTE_DDL = 'execute_ddl'


class TransferRouteKind(StrEnum):
    """Engine-independent transfer route categories."""

    SAME_ENGINE_SQL = 'same_engine_sql'
    FEDERATED_QUERY = 'federated_query'
    DIRECT_ARROW_STREAM = 'direct_arrow_stream'
    STAGED_OBJECT_STORAGE = 'staged_object_storage'
    BOUNDED_LOCAL_FALLBACK = 'bounded_local_fallback'
    ALLOYDB_SYNC = 'alloydb_sync'


class RelationKind(StrEnum):
    """Kind of table relation exposed by a connection.

    ``BIGLAKE_TABLE`` and ``BIGLAKE_MANAGED_ICEBERG`` are treated as writable
    unless ``read_only=True`` is set, distinguishing read-only BigLake external
    and Iceberg tables from writable managed tables.
    """

    MANAGED_TABLE = 'managed_table'
    TEMP_TABLE = 'temp_table'
    EXTERNAL_TABLE = 'external_table'
    TEMP_EXTERNAL_TABLE = 'temp_external_table'
    BIGLAKE_EXTERNAL_TABLE = 'biglake_external_table'
    BIGLAKE_ICEBERG_EXTERNAL = 'biglake_iceberg_external'
    BIGLAKE_MANAGED_ICEBERG = 'biglake_managed_iceberg'
    BIGLAKE_TABLE = 'biglake_table'
    FOREIGN_TABLE = 'foreign_table'
    LOCAL_FILE = 'local_file'
    UNKNOWN = 'unknown'


class FederationMechanism(StrEnum):
    """Declared federation mechanisms between connections."""

    BIGQUERY_EXTERNAL_QUERY = 'bigquery_external_query'
    BIGLAKE_CONNECTION = 'biglake_connection'
    POSTGRES_FDW = 'postgres_fdw'
    BIGQUERY_FDW = 'bigquery_fdw'
    TRINO_CATALOG = 'trino_catalog'


class FederationSourceType(StrEnum):
    """Declared source database family for a federation mapping."""

    CLOUD_SQL_POSTGRES = 'cloud_sql_postgres'
    ALLOYDB_POSTGRES = 'alloydb_postgres'
    BIGQUERY_TABLE = 'bigquery_table'
    BIGLAKE_ICEBERG = 'biglake_iceberg'
    POSTGRES = 'postgres'
    TRINO_CATALOG_SOURCE = 'trino_catalog_source'


_CONN_TYPE_ENGINES: dict[str, EngineKind] = {
    'postgres': EngineKind.POSTGRES,
    'postgresql': EngineKind.POSTGRES,
    'google_cloud_platform': EngineKind.BIGQUERY,
    'gcpbigquery': EngineKind.BIGQUERY,
    'bigquery': EngineKind.BIGQUERY,
    'alloydb': EngineKind.ALLOYDB,
    'trino': EngineKind.TRINO,
    'duckdb': EngineKind.DUCKDB,
}

VALID_FEATURES: frozenset[str] = frozenset({
    'temp_tables',
    'session_temp_tables',
    'deferrable',
    'dry_run',
    'federation',
    'direct_arrow_read',
    'direct_arrow_write',
    'staging_export',
    'staging_import',
})

_FEATURE_FIELDS: dict[str, str] = {
    'temp_tables': 'supports_temp_tables',
    'session_temp_tables': 'supports_session_temp_tables',
    'deferrable': 'supports_deferrable',
    'dry_run': 'supports_dry_run',
    'federation': 'supports_federation',
    'direct_arrow_read': 'supports_direct_arrow_read',
    'direct_arrow_write': 'supports_direct_arrow_write',
    'staging_export': 'supports_staging_export',
    'staging_import': 'supports_staging_import',
}

_MODE_TYPE_KINDS: dict[type, WriteModeKind] = {
    Append: WriteModeKind.APPEND,
    LoadAppend: WriteModeKind.APPEND,
    LoadReplace: WriteModeKind.REPLACE,
    LoadReaderSafeReplace: WriteModeKind.READER_SAFE_REPLACE,
    FailIfExists: WriteModeKind.FAIL_IF_EXISTS,
    Merge: WriteModeKind.MERGE,
    LoadUpsert: WriteModeKind.MERGE,
    DeleteInsert: WriteModeKind.DELETE_INSERT,
    LoadDeleteInsert: WriteModeKind.DELETE_INSERT,
    LoadPartitionSwap: WriteModeKind.PARTITION_SWAP,
    ExecuteDDL: WriteModeKind.EXECUTE_DDL,
}


def _require_non_empty(value: str, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{name} must be a non-empty string')
    return value.strip()


def _reject_secret(value: str, name: str) -> None:
    if _contains_secret(value):
        raise ValueError(f'{name} must not contain secret material')


def _redact_key_value(match: re.Match[str]) -> str:
    keyquote = match.group('keyq') or ''
    key = match.group('key') or ''
    separator = '=' if match.group('sep') == '=' else ': '
    return f'{keyquote}{key}{keyquote}{separator}[REDACTED]'


def _redact_kv_if_secret(match: re.Match[str]) -> str:
    if _SECRET_KEY_SUBSTR_RE.search(match.group('key')) is None:
        return match.group(0)
    return _redact_key_value(match)


def _has_secret_kv(text: str) -> bool:
    return any(
        _SECRET_KEY_SUBSTR_RE.search(match.group('key')) is not None
        for match in _GENERIC_KV_RE.finditer(text)
    )


def _redact_pem_blocks(text: str) -> str:
    out: list[str] = []
    pos = 0
    while (start := _PEM_BEGIN_RE.search(text, pos)) is not None:
        out.extend((text[pos : start.start()], '[REDACTED]'))
        end = _PEM_END_RE.search(text, start.end())
        if end is None:
            return ''.join(out)
        pos = end.end()
    if not out:
        return text
    out.append(text[pos:])
    return ''.join(out)


def _contains_secret(text: str) -> bool:
    return bool(
        _URI_CREDENTIALS_RE.search(text)
        or _SCHEMELESS_CREDENTIALS_RE.search(text)
        or _PEM_BEGIN_RE.search(text)
        or _BEARER_RE.search(text)
        or _AUTH_HEADER_RE.search(text)
        or _has_secret_kv(text)
    )


def redact_secrets(text: str) -> str:
    """Redact URI credentials, auth headers, bearer tokens, keys and secrets.

    URI credential redaction intentionally stops before ``?`` and ``#`` so
    query strings and fragments are not redacted.
    """
    redacted = _redact_pem_blocks(text)
    redacted = _AUTH_HEADER_RE.sub(_redact_key_value, redacted)
    redacted = _GENERIC_KV_RE.sub(_redact_kv_if_secret, redacted)
    redacted = _BEARER_RE.sub('Bearer [REDACTED]', redacted)
    redacted = _URI_CREDENTIALS_RE.sub(r'\1[REDACTED]@', redacted)
    return _SCHEMELESS_CREDENTIALS_RE.sub('[REDACTED]@', redacted)


def normalize_region(region: str | None) -> str | None:
    """Normalize a region name to lowercase, or None when absent."""
    if region is None:
        return None
    stripped = region.strip()
    return stripped.lower() or None


def write_mode_kind(
    mode: WriteMode | LoadStrategy | WriteModeKind | str,
) -> WriteModeKind:
    """Map algebraic mode objects or strings to a WriteModeKind."""
    if isinstance(mode, WriteModeKind):
        return mode
    if isinstance(mode, str):
        try:
            return WriteModeKind(mode)
        except ValueError as exc:
            raise ValueError(f'Unknown write mode {mode!r}') from exc
    if isinstance(mode, Replace):
        if mode.reader_safe:
            return WriteModeKind.READER_SAFE_REPLACE
        return (
            WriteModeKind.REPLACE_TRUNCATE if mode.truncate else WriteModeKind.REPLACE
        )
    kind = _MODE_TYPE_KINDS.get(type(mode))
    if kind is None:
        raise ValueError(f'Unknown write mode {mode!r}')
    return kind


@dataclass(frozen=True, slots=True, kw_only=True)
class StagingRoute:
    """Configured object-storage staging location for transfers."""

    bucket: str
    scheme: str = 'gs'
    region: str | None = None
    formats: tuple[str, ...] = ('parquet', 'csv', 'jsonl')
    conn_id: str | None = None

    def __post_init__(self) -> None:
        bucket = _require_non_empty(self.bucket, 'bucket')
        scheme = _require_non_empty(self.scheme, 'scheme')
        _reject_secret(bucket, 'bucket')
        _reject_secret(scheme, 'scheme')
        if self.conn_id is not None:
            _reject_secret(self.conn_id, 'conn_id')
        region = normalize_region(self.region)
        if region is not None:
            _reject_secret(region, 'region')
        normalized_formats: list[str] = []
        for fmt in self.formats:
            normalized = fmt.strip().lower()
            if normalized and normalized not in normalized_formats:
                normalized_formats.append(normalized)
        if not normalized_formats:
            raise ValueError('formats must contain at least one format')
        object.__setattr__(self, 'bucket', bucket)
        object.__setattr__(self, 'scheme', scheme)
        object.__setattr__(self, 'region', region)
        object.__setattr__(self, 'formats', tuple(normalized_formats))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'bucket': self.bucket,
            'scheme': self.scheme,
            'region': self.region,
            'formats': list(self.formats),
            'conn_id': self.conn_id,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class FederationMapping:
    """Approved mapping describing how one connection federates another.

    ``read_only`` marks read-only external federation connections (for example
    BigQuery ``EXTERNAL_QUERY`` or Postgres foreign tables).
    """

    source_conn_id: str
    target_conn_id: str
    federation_conn_id: str
    mechanism: FederationMechanism
    region: str | None = None
    approved: bool = True
    read_only: bool = True
    source_type: FederationSourceType | None = None

    def __post_init__(self) -> None:
        source = _require_non_empty(self.source_conn_id, 'source_conn_id')
        target = _require_non_empty(self.target_conn_id, 'target_conn_id')
        federation = _require_non_empty(self.federation_conn_id, 'federation_conn_id')
        _reject_secret(source, 'source_conn_id')
        _reject_secret(target, 'target_conn_id')
        _reject_secret(federation, 'federation_conn_id')
        region = normalize_region(self.region)
        if region is not None:
            _reject_secret(region, 'region')
        source_type = (
            FederationSourceType(self.source_type)
            if self.source_type is not None
            else None
        )
        object.__setattr__(self, 'source_conn_id', source)
        object.__setattr__(self, 'target_conn_id', target)
        object.__setattr__(self, 'federation_conn_id', federation)
        object.__setattr__(self, 'mechanism', FederationMechanism(self.mechanism))
        object.__setattr__(self, 'region', region)
        object.__setattr__(self, 'source_type', source_type)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'source_conn_id': self.source_conn_id,
            'target_conn_id': self.target_conn_id,
            'federation_conn_id': self.federation_conn_id,
            'mechanism': self.mechanism.value,
            'region': self.region,
            'approved': self.approved,
            'read_only': self.read_only,
            'source_type': (
                self.source_type.value if self.source_type is not None else None
            ),
        }


_RELATION_OPERATION_FIELDS: dict[str, str] = {
    'dml': 'supports_dml',
    'export_job': 'supports_export_job',
    'copy_job': 'supports_copy_job',
    'clustering': 'supports_clustering',
    'rls_cls': 'supports_rls_cls',
}


@dataclass(frozen=True, slots=True, kw_only=True)
class RelationCapabilityProfile:
    """Static capability profile for a relation kind."""

    relation_kind: RelationKind
    read_only: bool
    supports_dml: CapabilityState
    supports_export_job: CapabilityState
    supports_copy_job: CapabilityState
    supports_clustering: CapabilityState
    supports_rls_cls: CapabilityState
    delegates_storage_access: bool
    requires_connection_id: bool
    notes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'relation_kind', RelationKind(self.relation_kind))
        for field_name in _RELATION_OPERATION_FIELDS.values():
            object.__setattr__(
                self, field_name, CapabilityState(getattr(self, field_name))
            )
        object.__setattr__(self, 'notes', tuple(self.notes))

    def operation_state(
        self,
        operation: Literal['dml', 'export_job', 'copy_job', 'clustering', 'rls_cls'],
    ) -> CapabilityState:
        """Return the capability state for a named relation operation."""
        if operation not in _RELATION_OPERATION_FIELDS:
            raise ValueError(f'Unknown relation operation {operation!r}')
        return cast(
            'CapabilityState', getattr(self, _RELATION_OPERATION_FIELDS[operation])
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'relation_kind': self.relation_kind.value,
            'read_only': self.read_only,
            'supports_dml': self.supports_dml.value,
            'supports_export_job': self.supports_export_job.value,
            'supports_copy_job': self.supports_copy_job.value,
            'supports_clustering': self.supports_clustering.value,
            'supports_rls_cls': self.supports_rls_cls.value,
            'delegates_storage_access': self.delegates_storage_access,
            'requires_connection_id': self.requires_connection_id,
            'notes': list(self.notes),
        }


DEFAULT_RELATION_CAPABILITIES: Mapping[RelationKind, RelationCapabilityProfile] = (
    MappingProxyType({
        RelationKind.MANAGED_TABLE: RelationCapabilityProfile(
            relation_kind=RelationKind.MANAGED_TABLE,
            read_only=False,
            supports_dml=CapabilityState.SUPPORTED,
            supports_export_job=CapabilityState.SUPPORTED,
            supports_copy_job=CapabilityState.SUPPORTED,
            supports_clustering=CapabilityState.SUPPORTED,
            supports_rls_cls=CapabilityState.SUPPORTED,
            delegates_storage_access=False,
            requires_connection_id=False,
        ),
        RelationKind.TEMP_TABLE: RelationCapabilityProfile(
            relation_kind=RelationKind.TEMP_TABLE,
            read_only=False,
            supports_dml=CapabilityState.SUPPORTED,
            supports_export_job=CapabilityState.SUPPORTED,
            supports_copy_job=CapabilityState.SUPPORTED,
            supports_clustering=CapabilityState.SUPPORTED,
            supports_rls_cls=CapabilityState.UNSUPPORTED,
            delegates_storage_access=False,
            requires_connection_id=False,
        ),
        RelationKind.EXTERNAL_TABLE: RelationCapabilityProfile(
            relation_kind=RelationKind.EXTERNAL_TABLE,
            read_only=True,
            supports_dml=CapabilityState.UNSUPPORTED,
            supports_export_job=CapabilityState.UNSUPPORTED,
            supports_copy_job=CapabilityState.UNSUPPORTED,
            supports_clustering=CapabilityState.UNSUPPORTED,
            supports_rls_cls=CapabilityState.UNSUPPORTED,
            delegates_storage_access=False,
            requires_connection_id=False,
            notes=('Requires direct GCS permissions for the caller principal.',),
        ),
        RelationKind.TEMP_EXTERNAL_TABLE: RelationCapabilityProfile(
            relation_kind=RelationKind.TEMP_EXTERNAL_TABLE,
            read_only=True,
            supports_dml=CapabilityState.UNSUPPORTED,
            supports_export_job=CapabilityState.UNSUPPORTED,
            supports_copy_job=CapabilityState.UNSUPPORTED,
            supports_clustering=CapabilityState.UNSUPPORTED,
            supports_rls_cls=CapabilityState.UNSUPPORTED,
            delegates_storage_access=False,
            requires_connection_id=False,
            notes=(
                'Temporary external table definition requires direct GCS '
                'permissions for the caller principal.',
            ),
        ),
        RelationKind.BIGLAKE_EXTERNAL_TABLE: RelationCapabilityProfile(
            relation_kind=RelationKind.BIGLAKE_EXTERNAL_TABLE,
            read_only=True,
            supports_dml=CapabilityState.UNSUPPORTED,
            supports_export_job=CapabilityState.UNSUPPORTED,
            supports_copy_job=CapabilityState.UNSUPPORTED,
            supports_clustering=CapabilityState.UNSUPPORTED,
            supports_rls_cls=CapabilityState.SUPPORTED,
            delegates_storage_access=True,
            requires_connection_id=True,
        ),
        RelationKind.BIGLAKE_ICEBERG_EXTERNAL: RelationCapabilityProfile(
            relation_kind=RelationKind.BIGLAKE_ICEBERG_EXTERNAL,
            read_only=True,
            supports_dml=CapabilityState.UNSUPPORTED,
            supports_export_job=CapabilityState.UNSUPPORTED,
            supports_copy_job=CapabilityState.UNSUPPORTED,
            supports_clustering=CapabilityState.UNSUPPORTED,
            supports_rls_cls=CapabilityState.SUPPORTED,
            delegates_storage_access=True,
            requires_connection_id=True,
        ),
        RelationKind.BIGLAKE_MANAGED_ICEBERG: RelationCapabilityProfile(
            relation_kind=RelationKind.BIGLAKE_MANAGED_ICEBERG,
            read_only=False,
            supports_dml=CapabilityState.SUPPORTED,
            supports_export_job=CapabilityState.SUPPORTED,
            supports_copy_job=CapabilityState.SUPPORTED,
            supports_clustering=CapabilityState.SUPPORTED,
            supports_rls_cls=CapabilityState.SUPPORTED,
            delegates_storage_access=True,
            requires_connection_id=True,
        ),
        RelationKind.BIGLAKE_TABLE: RelationCapabilityProfile(
            relation_kind=RelationKind.BIGLAKE_TABLE,
            read_only=False,
            supports_dml=CapabilityState.SUPPORTED,
            supports_export_job=CapabilityState.SUPPORTED,
            supports_copy_job=CapabilityState.SUPPORTED,
            supports_clustering=CapabilityState.SUPPORTED,
            supports_rls_cls=CapabilityState.SUPPORTED,
            delegates_storage_access=True,
            requires_connection_id=True,
        ),
        RelationKind.FOREIGN_TABLE: RelationCapabilityProfile(
            relation_kind=RelationKind.FOREIGN_TABLE,
            read_only=True,
            supports_dml=CapabilityState.UNSUPPORTED,
            supports_export_job=CapabilityState.UNSUPPORTED,
            supports_copy_job=CapabilityState.UNSUPPORTED,
            supports_clustering=CapabilityState.UNSUPPORTED,
            supports_rls_cls=CapabilityState.UNSUPPORTED,
            delegates_storage_access=False,
            requires_connection_id=False,
        ),
        RelationKind.LOCAL_FILE: RelationCapabilityProfile(
            relation_kind=RelationKind.LOCAL_FILE,
            read_only=True,
            supports_dml=CapabilityState.UNSUPPORTED,
            supports_export_job=CapabilityState.UNSUPPORTED,
            supports_copy_job=CapabilityState.UNSUPPORTED,
            supports_clustering=CapabilityState.UNSUPPORTED,
            supports_rls_cls=CapabilityState.UNSUPPORTED,
            delegates_storage_access=False,
            requires_connection_id=False,
            notes=(
                'Explicitly approved local files for bounded DuckDB execution only; '
                'implicit remote downloads are forbidden.',
            ),
        ),
        RelationKind.UNKNOWN: RelationCapabilityProfile(
            relation_kind=RelationKind.UNKNOWN,
            read_only=False,
            supports_dml=CapabilityState.UNKNOWN,
            supports_export_job=CapabilityState.UNKNOWN,
            supports_copy_job=CapabilityState.UNKNOWN,
            supports_clustering=CapabilityState.UNKNOWN,
            supports_rls_cls=CapabilityState.UNKNOWN,
            delegates_storage_access=False,
            requires_connection_id=False,
        ),
    })
)


def get_relation_capabilities(
    relation_kind: RelationKind | str, *, read_only: bool = False
) -> RelationCapabilityProfile:
    """Return the built-in capability profile for a relation kind."""
    kind = (
        relation_kind
        if isinstance(relation_kind, RelationKind)
        else RelationKind(str(relation_kind).strip().lower())
    )
    profile = DEFAULT_RELATION_CAPABILITIES[kind]
    if not read_only or profile.read_only:
        return profile
    if kind in {RelationKind.BIGLAKE_TABLE, RelationKind.BIGLAKE_MANAGED_ICEBERG}:
        return replace(
            profile,
            read_only=True,
            supports_dml=CapabilityState.UNSUPPORTED,
            supports_export_job=CapabilityState.UNSUPPORTED,
            supports_copy_job=CapabilityState.UNSUPPORTED,
            supports_clustering=CapabilityState.UNSUPPORTED,
        )
    return replace(
        profile,
        read_only=True,
        supports_dml=CapabilityState.UNSUPPORTED,
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class CapabilityResolution:
    """Resolved capability state plus its provenance."""

    state: CapabilityState
    source: Literal['engine', 'connector', 'relation_kind', 'provider']
    reason: str

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'state': self.state.value,
            'source': self.source,
            'reason': self.reason,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class EngineCapabilities:
    """Static capability profile for an engine family."""

    engine: EngineKind
    required_extra: str | None = None
    required_modules: tuple[str, ...] = ()
    write_modes: Mapping[WriteModeKind, CapabilityState] = field(default_factory=dict)
    supported_routes: Mapping[TransferRouteKind, CapabilityState] = field(
        default_factory=dict
    )
    supports_temp_tables: CapabilityState = CapabilityState.UNKNOWN
    supports_session_temp_tables: CapabilityState = CapabilityState.UNKNOWN
    supports_deferrable: CapabilityState = CapabilityState.UNKNOWN
    supports_dry_run: CapabilityState = CapabilityState.UNKNOWN
    supports_federation: CapabilityState = CapabilityState.UNKNOWN
    supports_direct_arrow_read: CapabilityState = CapabilityState.UNKNOWN
    supports_direct_arrow_write: CapabilityState = CapabilityState.UNKNOWN
    supports_staging_export: CapabilityState = CapabilityState.UNKNOWN
    supports_staging_import: CapabilityState = CapabilityState.UNKNOWN
    notes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'engine', EngineKind(self.engine))
        modes = {
            WriteModeKind(kind): CapabilityState(state)
            for kind, state in self.write_modes.items()
        }
        routes = {
            TransferRouteKind(route): CapabilityState(state)
            for route, state in self.supported_routes.items()
        }
        object.__setattr__(self, 'write_modes', MappingProxyType(modes))
        object.__setattr__(self, 'supported_routes', MappingProxyType(routes))
        for field_name in _FEATURE_FIELDS.values():
            object.__setattr__(
                self, field_name, CapabilityState(getattr(self, field_name))
            )

    def write_mode_state(
        self, mode: WriteMode | LoadStrategy | WriteModeKind | str
    ) -> CapabilityState:
        """Return the engine capability state for a write mode."""
        return self.write_modes.get(write_mode_kind(mode), CapabilityState.UNKNOWN)

    def route_state(self, route: TransferRouteKind) -> CapabilityState:
        """Return the engine capability state for a transfer route."""
        kind = (
            route if isinstance(route, TransferRouteKind) else TransferRouteKind(route)
        )
        return self.supported_routes.get(kind, CapabilityState.UNKNOWN)

    def feature_state(self, feature: str) -> CapabilityState:
        """Return the engine capability state for a named feature."""
        if feature not in VALID_FEATURES:
            raise ValueError(f'Unknown capability feature {feature!r}')
        return cast('CapabilityState', getattr(self, _FEATURE_FIELDS[feature]))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'engine': self.engine.value,
            'required_extra': self.required_extra,
            'required_modules': list(self.required_modules),
            'write_modes': {
                kind.value: self.write_modes[kind].value
                for kind in sorted(self.write_modes, key=lambda item: item.value)
            },
            'supported_routes': {
                route.value: self.supported_routes[route].value
                for route in sorted(self.supported_routes, key=lambda item: item.value)
            },
            'features': {
                feature: self.feature_state(feature).value
                for feature in sorted(VALID_FEATURES)
            },
            'supports_temp_tables': self.supports_temp_tables.value,
            'supports_session_temp_tables': self.supports_session_temp_tables.value,
            'supports_deferrable': self.supports_deferrable.value,
            'supports_dry_run': self.supports_dry_run.value,
            'supports_federation': self.supports_federation.value,
            'supports_direct_arrow_read': self.supports_direct_arrow_read.value,
            'supports_direct_arrow_write': self.supports_direct_arrow_write.value,
            'supports_staging_export': self.supports_staging_export.value,
            'supports_staging_import': self.supports_staging_import.value,
            'notes': list(self.notes),
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class ConnectorCapabilities:
    """Capabilities and declared overrides for one Airflow connection."""

    conn_id: str
    engine: EngineKind = EngineKind.UNKNOWN
    connector_type: str | None = None
    relation_kind: RelationKind = RelationKind.MANAGED_TABLE
    connection_id: str | None = None
    instance_key: str | None = None
    region: str | None = None
    provider_available: CapabilityState = CapabilityState.UNKNOWN
    read_only: bool = False
    write_mode_overrides: Mapping[WriteModeKind, CapabilityState] = field(
        default_factory=dict
    )
    route_overrides: Mapping[TransferRouteKind, CapabilityState] = field(
        default_factory=dict
    )
    feature_overrides: Mapping[str, CapabilityState] = field(default_factory=dict)
    staging_routes: tuple[StagingRoute, ...] = ()
    federation_mappings: tuple[FederationMapping, ...] = ()
    remote_facts_resolved: bool = False
    remote_fact_source: str = 'static'

    def __post_init__(self) -> None:
        conn_id = _require_non_empty(self.conn_id, 'conn_id')
        _reject_secret(conn_id, 'conn_id')
        connection_id: str | None = None
        if self.connection_id is not None:
            connection_id = _require_non_empty(self.connection_id, 'connection_id')
            _reject_secret(connection_id, 'connection_id')
        if self.instance_key is not None:
            _reject_secret(self.instance_key, 'instance_key')
        if self.connector_type is not None:
            _reject_secret(self.connector_type, 'connector_type')
        if self.region is not None:
            _reject_secret(self.region, 'region')
        _reject_secret(self.remote_fact_source, 'remote_fact_source')
        invalid_features = sorted(set(self.feature_overrides) - VALID_FEATURES)
        if invalid_features:
            raise ValueError(
                f'Unknown capability feature(s): {", ".join(invalid_features)}'
            )
        object.__setattr__(self, 'conn_id', conn_id)
        object.__setattr__(self, 'connection_id', connection_id)
        object.__setattr__(self, 'engine', EngineKind(self.engine))
        object.__setattr__(self, 'relation_kind', RelationKind(self.relation_kind))
        object.__setattr__(
            self, 'provider_available', CapabilityState(self.provider_available)
        )
        object.__setattr__(
            self,
            'write_mode_overrides',
            MappingProxyType({
                WriteModeKind(kind): CapabilityState(state)
                for kind, state in self.write_mode_overrides.items()
            }),
        )
        object.__setattr__(
            self,
            'route_overrides',
            MappingProxyType({
                TransferRouteKind(route): CapabilityState(state)
                for route, state in self.route_overrides.items()
            }),
        )
        object.__setattr__(
            self,
            'feature_overrides',
            MappingProxyType({
                feature: CapabilityState(state)
                for feature, state in self.feature_overrides.items()
            }),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'conn_id': self.conn_id,
            'engine': self.engine.value,
            'connector_type': self.connector_type,
            'relation_kind': self.relation_kind.value,
            'connection_id': self.connection_id,
            'instance_key': self.instance_key,
            'region': self.region,
            'provider_available': self.provider_available.value,
            'read_only': self.read_only,
            'write_mode_overrides': {
                kind.value: state.value
                for kind, state in sorted(
                    self.write_mode_overrides.items(),
                    key=lambda item: item[0].value,
                )
            },
            'route_overrides': {
                route.value: state.value
                for route, state in sorted(
                    self.route_overrides.items(),
                    key=lambda item: item[0].value,
                )
            },
            'feature_overrides': {
                feature: self.feature_overrides[feature].value
                for feature in sorted(self.feature_overrides)
            },
            'staging_routes': [route.to_dict() for route in self.staging_routes],
            'federation_mappings': [
                mapping.to_dict() for mapping in self.federation_mappings
            ],
            'remote_facts_resolved': self.remote_facts_resolved,
            'remote_fact_source': self.remote_fact_source,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class EffectiveCapabilities:
    """Combined engine and connector capabilities for one endpoint."""

    engine: EngineCapabilities
    connector: ConnectorCapabilities

    @property
    def conn_id(self) -> str:
        """Return the connection ID."""
        return self.connector.conn_id

    @property
    def engine_kind(self) -> EngineKind:
        """Return the endpoint engine kind."""
        return self.engine.engine

    @property
    def region(self) -> str | None:
        """Return the configured region."""
        return self.connector.region

    @property
    def normalized_region(self) -> str | None:
        """Return the normalized region."""
        return normalize_region(self.connector.region)

    @property
    def instance_key(self) -> str | None:
        """Return the opaque instance identity key."""
        return self.connector.instance_key

    @property
    def provider_available(self) -> CapabilityState:
        """Return provider availability."""
        return self.connector.provider_available

    @property
    def is_read_only(self) -> bool:
        """Return True when writes to this endpoint are prohibited."""
        return (
            self.connector.read_only
            or self.connector.relation_kind.value in _READ_ONLY_RELATIONS
        )

    @property
    def relation_capabilities(self) -> RelationCapabilityProfile:
        """Return the effective relation capability profile for this endpoint."""
        return get_relation_capabilities(
            self.connector.relation_kind, read_only=self.is_read_only
        )

    @property
    def remote_facts_resolved(self) -> bool:
        """Return True when remote connection facts were resolved."""
        return self.connector.remote_facts_resolved

    def resolve_relation_operation(
        self,
        operation: Literal['dml', 'export_job', 'copy_job', 'clustering', 'rls_cls'],
    ) -> CapabilityResolution:
        """Resolve support for a relation-level operation with provenance."""
        base = get_relation_capabilities(self.connector.relation_kind)
        effective = self.relation_capabilities
        state = effective.operation_state(operation)
        if (
            self.connector.read_only
            and state is CapabilityState.UNSUPPORTED
            and base.operation_state(operation) is not CapabilityState.UNSUPPORTED
        ):
            return CapabilityResolution(
                state=state,
                source='connector',
                reason=(
                    f'Connection is read-only; relation operation '
                    f'{operation!r} is unsupported'
                ),
            )
        return CapabilityResolution(
            state=state,
            source='relation_kind',
            reason=(
                f'Relation kind {self.connector.relation_kind.value!r} '
                f'operation {operation!r} is {state.value!r}'
            ),
        )

    def resolve_write_mode(
        self, mode: WriteMode | LoadStrategy | WriteModeKind | str
    ) -> CapabilityResolution:
        """Resolve support for a write mode with provenance."""
        kind = write_mode_kind(mode)
        if self.is_read_only:
            relation_read_only = (
                self.connector.relation_kind.value in _READ_ONLY_RELATIONS
            )
            source: Literal['engine', 'connector', 'relation_kind', 'provider'] = (
                'relation_kind' if relation_read_only else 'connector'
            )
            reason = (
                f'Relation kind {self.connector.relation_kind.value!r} is read-only'
                if relation_read_only
                else 'Connection is read-only'
            )
            return CapabilityResolution(
                state=CapabilityState.UNSUPPORTED, source=source, reason=reason
            )
        engine_state = self.engine.write_mode_state(kind)
        if engine_state is CapabilityState.UNSUPPORTED:
            return CapabilityResolution(
                state=CapabilityState.UNSUPPORTED,
                source='engine',
                reason=(
                    f'Engine {self.engine_kind.value!r} does not support '
                    f'write mode {kind.value!r}'
                ),
            )
        override = self.connector.write_mode_overrides.get(kind)
        if override is not None:
            return CapabilityResolution(
                state=override,
                source='connector',
                reason=(
                    f'Connector override for write mode {kind.value!r} is '
                    f'{override.value!r}'
                ),
            )
        return CapabilityResolution(
            state=engine_state,
            source='engine',
            reason=(
                f'Engine {self.engine_kind.value!r} write mode '
                f'{kind.value!r} is {engine_state.value!r}'
            ),
        )

    def resolve_route(self, route: TransferRouteKind) -> CapabilityResolution:
        """Resolve support for a transfer route with provenance."""
        kind = (
            route if isinstance(route, TransferRouteKind) else TransferRouteKind(route)
        )
        engine_state = self.engine.route_state(kind)
        if engine_state is CapabilityState.UNSUPPORTED:
            return CapabilityResolution(
                state=CapabilityState.UNSUPPORTED,
                source='engine',
                reason=(
                    f'Engine {self.engine_kind.value!r} does not support '
                    f'route {kind.value!r}'
                ),
            )
        override = self.connector.route_overrides.get(kind)
        if override is not None:
            return CapabilityResolution(
                state=override,
                source='connector',
                reason=(
                    f'Connector override for route {kind.value!r} is {override.value!r}'
                ),
            )
        return CapabilityResolution(
            state=engine_state,
            source='engine',
            reason=(
                f'Engine {self.engine_kind.value!r} route {kind.value!r} is '
                f'{engine_state.value!r}'
            ),
        )

    def resolve_feature(self, feature: str) -> CapabilityResolution:
        """Resolve support for a named feature with provenance."""
        engine_state = self.engine.feature_state(feature)
        if engine_state is CapabilityState.UNSUPPORTED:
            return CapabilityResolution(
                state=CapabilityState.UNSUPPORTED,
                source='engine',
                reason=(
                    f'Engine {self.engine_kind.value!r} does not support '
                    f'feature {feature!r}'
                ),
            )
        override = self.connector.feature_overrides.get(feature)
        if override is not None:
            return CapabilityResolution(
                state=override,
                source='connector',
                reason=(
                    f'Connector override for feature {feature!r} is {override.value!r}'
                ),
            )
        return CapabilityResolution(
            state=engine_state,
            source='engine',
            reason=(
                f'Engine {self.engine_kind.value!r} feature {feature!r} is '
                f'{engine_state.value!r}'
            ),
        )

    def is_colocated_with(self, other: EffectiveCapabilities) -> bool:
        """Return True when both endpoints share an engine instance."""
        if self.engine_kind is EngineKind.UNKNOWN:
            return False
        if self.engine_kind is not other.engine_kind:
            return False
        if self.conn_id == other.conn_id:
            return True
        return self.instance_key is not None and self.instance_key == other.instance_key

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'conn_id': self.conn_id,
            'engine_kind': self.engine_kind.value,
            'region': self.region,
            'normalized_region': self.normalized_region,
            'instance_key': self.instance_key,
            'provider_available': self.provider_available.value,
            'is_read_only': self.is_read_only,
            'remote_facts_resolved': self.remote_facts_resolved,
            'engine': self.engine.to_dict(),
            'connector': self.connector.to_dict(),
        }


_ALL_ROUTES: tuple[TransferRouteKind, ...] = tuple(TransferRouteKind)
_BQ_SUPPORTED_WRITE_MODES: tuple[WriteModeKind, ...] = (
    WriteModeKind.APPEND,
    WriteModeKind.REPLACE,
    WriteModeKind.REPLACE_TRUNCATE,
    WriteModeKind.FAIL_IF_EXISTS,
    WriteModeKind.MERGE,
    WriteModeKind.DELETE_INSERT,
    WriteModeKind.EXECUTE_DDL,
)
_BQ_UNSUPPORTED_WRITE_MODES: tuple[WriteModeKind, ...] = (
    WriteModeKind.READER_SAFE_REPLACE,
    WriteModeKind.PARTITION_SWAP,
)

_POSTGRES_CAPABILITIES = EngineCapabilities(
    engine=EngineKind.POSTGRES,
    required_extra='postgres',
    required_modules=(
        'airflow.providers.postgres.hooks.postgres',
        'psycopg',
    ),
    write_modes={kind: CapabilityState.SUPPORTED for kind in WriteModeKind},
    supported_routes={
        TransferRouteKind.SAME_ENGINE_SQL: CapabilityState.SUPPORTED,
        TransferRouteKind.FEDERATED_QUERY: CapabilityState.UNKNOWN,
        TransferRouteKind.DIRECT_ARROW_STREAM: CapabilityState.SUPPORTED,
        TransferRouteKind.STAGED_OBJECT_STORAGE: CapabilityState.SUPPORTED,
        TransferRouteKind.BOUNDED_LOCAL_FALLBACK: CapabilityState.SUPPORTED,
        TransferRouteKind.ALLOYDB_SYNC: CapabilityState.UNSUPPORTED,
    },
    supports_temp_tables=CapabilityState.SUPPORTED,
    supports_session_temp_tables=CapabilityState.SUPPORTED,
    supports_deferrable=CapabilityState.UNSUPPORTED,
    supports_dry_run=CapabilityState.SUPPORTED,
    supports_federation=CapabilityState.UNKNOWN,
    supports_direct_arrow_read=CapabilityState.UNKNOWN,
    supports_direct_arrow_write=CapabilityState.SUPPORTED,
    supports_staging_export=CapabilityState.SUPPORTED,
    supports_staging_import=CapabilityState.SUPPORTED,
)

_BIGQUERY_CAPABILITIES = EngineCapabilities(
    engine=EngineKind.BIGQUERY,
    required_extra='bigquery',
    required_modules=(
        'airflow.providers.google.cloud.hooks.bigquery',
        'google.cloud.bigquery',
    ),
    write_modes={
        **{kind: CapabilityState.SUPPORTED for kind in _BQ_SUPPORTED_WRITE_MODES},
        **{kind: CapabilityState.UNSUPPORTED for kind in _BQ_UNSUPPORTED_WRITE_MODES},
    },
    supported_routes={route: CapabilityState.SUPPORTED for route in _ALL_ROUTES},
    supports_temp_tables=CapabilityState.SUPPORTED,
    supports_session_temp_tables=CapabilityState.UNSUPPORTED,
    supports_deferrable=CapabilityState.SUPPORTED,
    supports_dry_run=CapabilityState.SUPPORTED,
    supports_federation=CapabilityState.SUPPORTED,
    supports_direct_arrow_read=CapabilityState.SUPPORTED,
    supports_direct_arrow_write=CapabilityState.UNKNOWN,
    supports_staging_export=CapabilityState.SUPPORTED,
    supports_staging_import=CapabilityState.SUPPORTED,
)

_ALLOYDB_CAPABILITIES = EngineCapabilities(
    engine=EngineKind.ALLOYDB,
    required_extra='postgres',
    required_modules=(
        'airflow.providers.postgres.hooks.postgres',
        'psycopg',
    ),
    write_modes={kind: CapabilityState.SUPPORTED for kind in WriteModeKind},
    supported_routes={route: CapabilityState.SUPPORTED for route in _ALL_ROUTES},
    supports_temp_tables=CapabilityState.SUPPORTED,
    supports_session_temp_tables=CapabilityState.SUPPORTED,
    supports_deferrable=CapabilityState.UNSUPPORTED,
    supports_dry_run=CapabilityState.SUPPORTED,
    supports_federation=CapabilityState.SUPPORTED,
    supports_direct_arrow_read=CapabilityState.UNKNOWN,
    supports_direct_arrow_write=CapabilityState.SUPPORTED,
    supports_staging_export=CapabilityState.SUPPORTED,
    supports_staging_import=CapabilityState.SUPPORTED,
    notes=(
        'No file_fdw or native GCS external tables; GCS access is batch '
        'import/export only — use bigquery_fdw or postgres_fdw for foreign '
        'tables.',
        'google_columnar_engine is an in-memory HTAP columnar cache for local '
        'tables, not an external table or federation mechanism.',
        'alloydb_sync replace drops and recreates the target table upfront, '
        'exposing an empty or partial table to concurrent readers; unsafe for '
        'reader_safe_replace (#77).',
    ),
)

_TRINO_SUPPORTED_WRITE_MODES: tuple[WriteModeKind, ...] = (
    WriteModeKind.APPEND,
    WriteModeKind.REPLACE,
    WriteModeKind.REPLACE_TRUNCATE,
    WriteModeKind.FAIL_IF_EXISTS,
    WriteModeKind.DELETE_INSERT,
    WriteModeKind.EXECUTE_DDL,
)
_TRINO_UNSUPPORTED_WRITE_MODES: tuple[WriteModeKind, ...] = (
    WriteModeKind.READER_SAFE_REPLACE,
    WriteModeKind.MERGE,
    WriteModeKind.PARTITION_SWAP,
)

_TRINO_CAPABILITIES = EngineCapabilities(
    engine=EngineKind.TRINO,
    required_extra='trino',
    required_modules=(
        'airflow.providers.trino.hooks.trino',
        'trino',
    ),
    write_modes={
        **{kind: CapabilityState.SUPPORTED for kind in _TRINO_SUPPORTED_WRITE_MODES},
        **{
            kind: CapabilityState.UNSUPPORTED for kind in _TRINO_UNSUPPORTED_WRITE_MODES
        },
    },
    supported_routes={
        TransferRouteKind.SAME_ENGINE_SQL: CapabilityState.SUPPORTED,
        TransferRouteKind.FEDERATED_QUERY: CapabilityState.SUPPORTED,
        TransferRouteKind.DIRECT_ARROW_STREAM: CapabilityState.UNSUPPORTED,
        TransferRouteKind.STAGED_OBJECT_STORAGE: CapabilityState.UNSUPPORTED,
        TransferRouteKind.BOUNDED_LOCAL_FALLBACK: CapabilityState.UNSUPPORTED,
        TransferRouteKind.ALLOYDB_SYNC: CapabilityState.UNSUPPORTED,
    },
    supports_temp_tables=CapabilityState.UNSUPPORTED,
    supports_session_temp_tables=CapabilityState.UNSUPPORTED,
    supports_deferrable=CapabilityState.UNSUPPORTED,
    supports_dry_run=CapabilityState.SUPPORTED,
    supports_federation=CapabilityState.SUPPORTED,
    supports_direct_arrow_read=CapabilityState.UNSUPPORTED,
    supports_direct_arrow_write=CapabilityState.UNSUPPORTED,
    supports_staging_export=CapabilityState.UNSUPPORTED,
    supports_staging_import=CapabilityState.UNSUPPORTED,
    notes=(
        'Catalog-qualified federation requires approved TrinoCatalogMapping entries.',
        'reader_safe_replace, merge, and partition_swap are unsupported on TrinoBackend.',
    ),
)

_DUCKDB_CAPABILITIES = EngineCapabilities(
    engine=EngineKind.DUCKDB,
    required_extra='duckdb',
    required_modules=('duckdb',),
    write_modes={kind: CapabilityState.UNSUPPORTED for kind in WriteModeKind},
    supported_routes={
        TransferRouteKind.SAME_ENGINE_SQL: CapabilityState.SUPPORTED,
        TransferRouteKind.FEDERATED_QUERY: CapabilityState.UNSUPPORTED,
        TransferRouteKind.DIRECT_ARROW_STREAM: CapabilityState.UNSUPPORTED,
        TransferRouteKind.STAGED_OBJECT_STORAGE: CapabilityState.UNSUPPORTED,
        TransferRouteKind.BOUNDED_LOCAL_FALLBACK: CapabilityState.SUPPORTED,
        TransferRouteKind.ALLOYDB_SYNC: CapabilityState.UNSUPPORTED,
    },
    supports_temp_tables=CapabilityState.UNSUPPORTED,
    supports_session_temp_tables=CapabilityState.UNSUPPORTED,
    supports_deferrable=CapabilityState.UNSUPPORTED,
    supports_dry_run=CapabilityState.SUPPORTED,
    supports_federation=CapabilityState.UNSUPPORTED,
    supports_direct_arrow_read=CapabilityState.SUPPORTED,
    supports_direct_arrow_write=CapabilityState.UNSUPPORTED,
    supports_staging_export=CapabilityState.UNSUPPORTED,
    supports_staging_import=CapabilityState.UNSUPPORTED,
    notes=(
        'Read-only bounded local execution over explicitly approved local files only.',
        'Implicit downloads from remote warehouses or object stores are forbidden.',
        'Reserve +160-270 MiB OS memory headroom above memory_limit_mb (#87).',
        'Enforces allowed_directories -> enable_external_access=false -> '
        'lock_configuration=true and per-attempt SpillDirectoryGuard cleanup (#87).',
    ),
)

_UNKNOWN_CAPABILITIES = EngineCapabilities(engine=EngineKind.UNKNOWN)

DEFAULT_ENGINE_CAPABILITIES: Mapping[EngineKind, EngineCapabilities] = (
    MappingProxyType({
        EngineKind.POSTGRES: _POSTGRES_CAPABILITIES,
        EngineKind.BIGQUERY: _BIGQUERY_CAPABILITIES,
        EngineKind.ALLOYDB: _ALLOYDB_CAPABILITIES,
        EngineKind.TRINO: _TRINO_CAPABILITIES,
        EngineKind.DUCKDB: _DUCKDB_CAPABILITIES,
        EngineKind.UNKNOWN: _UNKNOWN_CAPABILITIES,
    })
)


def get_engine_capabilities(engine: EngineKind | str) -> EngineCapabilities:
    """Return the built-in capability profile for an engine."""
    kind = (
        engine
        if isinstance(engine, EngineKind)
        else EngineKind(str(engine).strip().lower())
    )
    return DEFAULT_ENGINE_CAPABILITIES[kind]


class RemoteFactResolver(Protocol):
    """Opt-in resolver for remote connection facts."""

    def resolve(self, connector: ConnectorCapabilities) -> ConnectorCapabilities:
        """Return connector capabilities enriched with remote facts."""
        ...


class _ConnectionLike(Protocol):
    conn_type: str | None
    host: str | None
    port: int | None
    schema: str | None

    @property
    def extra_dejson(self) -> Mapping[str, object]: ...


def _extra_str(extra: Mapping[str, object], *keys: str) -> str | None:
    for key in keys:
        value = extra.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _opaque_instance_key(
    engine: EngineKind,
    host: str | None,
    port: int | None,
    schema: str | None,
    project: str | None,
) -> str | None:
    present = any(
        item is not None and item != '' for item in (host, port, schema, project)
    )
    if not present:
        return None
    payload = json.dumps(
        [engine.value, host, port, schema, project], separators=(',', ':')
    )
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:16]


def _apply_connection_facts(
    connector: ConnectorCapabilities, conn: _ConnectionLike
) -> ConnectorCapabilities:
    conn_type = (conn.conn_type or '').strip().lower()
    engine = connector.engine
    if engine is EngineKind.UNKNOWN:
        engine = _CONN_TYPE_ENGINES.get(conn_type, engine)
    extra = conn.extra_dejson or {}
    region = connector.region
    if region is None:
        region = normalize_region(
            _extra_str(
                extra,
                'location',
                'region',
                'extra__google_cloud_platform__location',
                'extra__google_cloud_platform__region',
            )
        )
    instance_key = connector.instance_key
    if instance_key is None:
        project = _extra_str(
            extra,
            'project',
            'project_id',
            'extra__google_cloud_platform__project',
        )
        instance_key = _opaque_instance_key(
            engine, conn.host, conn.port, conn.schema, project
        )
    connector_type = connector.connector_type
    if connector_type is None and conn_type:
        connector_type = conn_type
    return replace(
        connector,
        engine=engine,
        connector_type=connector_type,
        region=region,
        instance_key=instance_key,
        remote_facts_resolved=True,
        remote_fact_source='airflow_connection',
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class AirflowConnectionFactResolver:
    """Resolve non-secret connection facts through Airflow's BaseHook."""

    strict: bool = False

    def _handle_failure(
        self,
        connector: ConnectorCapabilities,
        message: str,
        _cause: BaseException,
    ) -> ConnectorCapabilities:
        if self.strict:
            raise RuntimeError(
                f'Failed to resolve connection {connector.conn_id!r}: '
                f'{redact_secrets(message)}'
            ) from None
        return replace(
            connector,
            remote_facts_resolved=False,
            remote_fact_source='airflow_connection_error',
        )

    def resolve(self, connector: ConnectorCapabilities) -> ConnectorCapabilities:
        """Resolve connection facts lazily, without exposing secret fields."""
        try:
            from airflow.sdk.bases.hook import BaseHook  # noqa: PLC0415
            from airflow.sdk.exceptions import AirflowException  # noqa: PLC0415
        except ImportError as exc:
            return self._handle_failure(connector, 'Airflow SDK is unavailable', exc)
        try:
            conn = BaseHook.get_connection(connector.conn_id)
            return _apply_connection_facts(connector, conn)
        except (
            AirflowException,
            RuntimeError,
            OSError,
            LookupError,
            ValueError,
        ) as exc:
            return self._handle_failure(connector, str(exc), exc)


def _module_available(module_name: str) -> bool:
    try:
        return importlib.util.find_spec(module_name) is not None
    except (ImportError, ValueError):
        return False


def check_provider_availability(
    engine: EngineCapabilities,
    *,
    module_checker: Callable[[str], bool] | None = None,
) -> CapabilityState:
    """Check whether all provider modules required by an engine are importable."""
    if engine.engine is EngineKind.UNKNOWN or not engine.required_modules:
        return CapabilityState.UNKNOWN
    checker = module_checker or _module_available
    for module_name in engine.required_modules:
        if not checker(module_name):
            return CapabilityState.UNSUPPORTED
    return CapabilityState.SUPPORTED


def describe_connection(
    connector: ConnectorCapabilities,
    *,
    check_provider: bool = True,
    resolve_remote: bool = False,
    resolver: RemoteFactResolver | None = None,
    module_checker: Callable[[str], bool] | None = None,
) -> EffectiveCapabilities:
    """Build effective capabilities without remote lookups unless requested."""
    resolved = connector
    if resolve_remote:
        active_resolver = resolver or AirflowConnectionFactResolver()
        resolved = active_resolver.resolve(connector)
    engine_capabilities = get_engine_capabilities(resolved.engine)
    if check_provider and resolved.provider_available is CapabilityState.UNKNOWN:
        provider_state = check_provider_availability(
            engine_capabilities, module_checker=module_checker
        )
        resolved = replace(resolved, provider_available=provider_state)
    return EffectiveCapabilities(engine=engine_capabilities, connector=resolved)


def _engine_from_db_type(db_type: str | None) -> EngineKind:
    if db_type == 'postgres':
        return EngineKind.POSTGRES
    if db_type == 'bigquery':
        return EngineKind.BIGQUERY
    if db_type == 'trino':
        return EngineKind.TRINO
    if db_type == 'duckdb':
        return EngineKind.DUCKDB
    return EngineKind.UNKNOWN


def describe_table_capabilities(
    table: Table,
    *,
    connector: ConnectorCapabilities | None = None,
    check_provider: bool = True,
    resolve_remote: bool = False,
    resolver: RemoteFactResolver | None = None,
    module_checker: Callable[[str], bool] | None = None,
) -> EffectiveCapabilities:
    """Describe capabilities from Table metadata without touching dialects."""
    table_engine = _engine_from_db_type(table.db_type)
    table_region = normalize_region(table.location)
    if connector is None:
        merged = ConnectorCapabilities(
            conn_id=table.conn_id,
            engine=table_engine,
            relation_kind=(
                RelationKind.TEMP_TABLE
                if table.temporary
                else RelationKind.MANAGED_TABLE
            ),
            region=table_region,
        )
    else:
        if connector.conn_id != table.conn_id:
            raise ValueError(
                f'Connector {connector.conn_id!r} does not match table connection '
                f'{table.conn_id!r}'
            )
        engine = (
            table_engine if connector.engine is EngineKind.UNKNOWN else connector.engine
        )
        region = table_region if connector.region is None else connector.region
        relation_kind = connector.relation_kind
        if table.temporary and relation_kind is RelationKind.MANAGED_TABLE:
            relation_kind = RelationKind.TEMP_TABLE
        merged = replace(
            connector,
            conn_id=table.conn_id,
            engine=engine,
            region=region,
            relation_kind=relation_kind,
        )
    return describe_connection(
        merged,
        check_provider=check_provider,
        resolve_remote=resolve_remote,
        resolver=resolver,
        module_checker=module_checker,
    )


def resolve_remote_facts(
    profile: EffectiveCapabilities,
    *,
    resolver: RemoteFactResolver | None = None,
    check_provider: bool = True,
    module_checker: Callable[[str], bool] | None = None,
) -> EffectiveCapabilities:
    """Opt-in wrapper that resolves remote facts for an existing profile."""
    return describe_connection(
        profile.connector,
        check_provider=check_provider,
        resolve_remote=True,
        resolver=resolver,
        module_checker=module_checker,
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class RouteCostProfile:
    """Static cost, capability, and sizing profile for one transfer route."""

    route: TransferRouteKind
    source_engine: EngineKind
    target_engine: EngineKind
    requires_staging_bucket: bool = False
    supports_parallel_read: bool = False
    supports_parallel_write: bool = False
    supports_predicate_pushdown: bool = False
    supports_column_pruning: bool = False
    supports_snapshot_time: bool = False
    recommended_min_bytes: int = 0
    recommended_max_bytes: int | None = None
    recommended_max_rows: int | None = None
    relative_setup_cost: float = 1.0
    relative_per_gb_cost: float = 1.0
    required_modules: tuple[str, ...] = ()
    optional_accelerators: tuple[str, ...] = ()
    required_permissions: tuple[str, ...] = ()
    supported_copy_formats: tuple[str, ...] = ()
    notes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'route', TransferRouteKind(self.route))
        object.__setattr__(self, 'source_engine', EngineKind(self.source_engine))
        object.__setattr__(self, 'target_engine', EngineKind(self.target_engine))

    def fits_size(
        self,
        *,
        estimated_bytes: int | None = None,
        estimated_rows: int | None = None,
    ) -> bool:
        """Return True when estimates fit the route's recommended bounds."""
        if estimated_bytes is not None and (
            estimated_bytes < self.recommended_min_bytes
            or (
                self.recommended_max_bytes is not None
                and estimated_bytes > self.recommended_max_bytes
            )
        ):
            return False
        exceeds_rows = (
            estimated_rows is not None
            and self.recommended_max_rows is not None
            and estimated_rows > self.recommended_max_rows
        )
        return not exceeds_rows

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'route': self.route.value,
            'source_engine': self.source_engine.value,
            'target_engine': self.target_engine.value,
            'requires_staging_bucket': self.requires_staging_bucket,
            'supports_parallel_read': self.supports_parallel_read,
            'supports_parallel_write': self.supports_parallel_write,
            'supports_predicate_pushdown': self.supports_predicate_pushdown,
            'supports_column_pruning': self.supports_column_pruning,
            'supports_snapshot_time': self.supports_snapshot_time,
            'recommended_min_bytes': self.recommended_min_bytes,
            'recommended_max_bytes': self.recommended_max_bytes,
            'recommended_max_rows': self.recommended_max_rows,
            'relative_setup_cost': self.relative_setup_cost,
            'relative_per_gb_cost': self.relative_per_gb_cost,
            'required_modules': list(self.required_modules),
            'optional_accelerators': list(self.optional_accelerators),
            'required_permissions': list(self.required_permissions),
            'supported_copy_formats': list(self.supported_copy_formats),
            'notes': list(self.notes),
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class DirectArrowReadiness:
    """Assessment of direct Arrow stream readiness for a transfer pair."""

    eligible: bool
    profile: RouteCostProfile | None
    storage_read_available: CapabilityState
    adbc_available: CapabilityState
    within_recommended_size: bool
    recommended_route: TransferRouteKind
    reasons: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'storage_read_available',
            CapabilityState(self.storage_read_available),
        )
        object.__setattr__(self, 'adbc_available', CapabilityState(self.adbc_available))
        object.__setattr__(
            self, 'recommended_route', TransferRouteKind(self.recommended_route)
        )
        object.__setattr__(self, 'reasons', tuple(self.reasons))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'eligible': self.eligible,
            'recommended_route': self.recommended_route.value,
            'profile': None if self.profile is None else self.profile.to_dict(),
            'storage_read_available': self.storage_read_available.value,
            'adbc_available': self.adbc_available.value,
            'within_recommended_size': self.within_recommended_size,
            'reasons': list(self.reasons),
        }


def _direct_arrow_profile(target_engine: EngineKind) -> RouteCostProfile:
    return RouteCostProfile(
        route=TransferRouteKind.DIRECT_ARROW_STREAM,
        source_engine=EngineKind.BIGQUERY,
        target_engine=target_engine,
        requires_staging_bucket=False,
        supports_parallel_read=True,
        supports_parallel_write=True,
        supports_predicate_pushdown=True,
        supports_column_pruning=True,
        supports_snapshot_time=True,
        recommended_min_bytes=0,
        recommended_max_bytes=2 * 1024**3,
        required_modules=(
            'google.cloud.bigquery_storage',
            'pyarrow',
            'psycopg',
        ),
        optional_accelerators=('adbc_driver_postgresql',),
        required_permissions=('bigquery.readSessionUser',),
        supported_copy_formats=('csv', 'binary', 'adbc'),
    )


def _staged_object_profile(target_engine: EngineKind) -> RouteCostProfile:
    return RouteCostProfile(
        route=TransferRouteKind.STAGED_OBJECT_STORAGE,
        source_engine=EngineKind.BIGQUERY,
        target_engine=target_engine,
        requires_staging_bucket=True,
        supports_parallel_read=True,
        supports_parallel_write=False,
        recommended_min_bytes=256 * 1024**2,
        required_modules=(
            'google.cloud.bigquery',
            'google.cloud.storage',
            'pyarrow',
            'psycopg',
        ),
    )


def _alloydb_sync_profile() -> RouteCostProfile:
    return RouteCostProfile(
        route=TransferRouteKind.ALLOYDB_SYNC,
        source_engine=EngineKind.BIGQUERY,
        target_engine=EngineKind.ALLOYDB,
        requires_staging_bucket=False,
        notes=(
            'Opt-in only; replace drops and recreates target table upfront '
            'and is rejected when reader_safe_replace (#77) is required.',
        ),
    )


TRANSFER_ROUTE_PROFILES: tuple[RouteCostProfile, ...] = (
    _direct_arrow_profile(EngineKind.POSTGRES),
    _staged_object_profile(EngineKind.POSTGRES),
    _direct_arrow_profile(EngineKind.ALLOYDB),
    _staged_object_profile(EngineKind.ALLOYDB),
)
ALLOYDB_SYNC_ROUTE_PROFILE: RouteCostProfile = _alloydb_sync_profile()


def _coerce_engine_kind(engine: EngineKind | str) -> EngineKind:
    if isinstance(engine, EngineKind):
        return engine
    return EngineKind(str(engine).strip().lower())


def _coerce_route_kind(
    route: TransferRouteKind | str | None,
) -> TransferRouteKind | None:
    if route is None or isinstance(route, TransferRouteKind):
        return route
    return TransferRouteKind(str(route).strip().lower())


def get_transfer_route_profiles(
    source_engine: EngineKind | str,
    target_engine: EngineKind | str,
    *,
    route: TransferRouteKind | str | None = None,
    include_opt_in: bool = False,
) -> tuple[RouteCostProfile, ...]:
    """Return route cost profiles matching an engine pair and optional route."""
    source = _coerce_engine_kind(source_engine)
    target = _coerce_engine_kind(target_engine)
    route_kind = _coerce_route_kind(route)
    candidates = (
        (*TRANSFER_ROUTE_PROFILES, ALLOYDB_SYNC_ROUTE_PROFILE)
        if include_opt_in or route_kind is TransferRouteKind.ALLOYDB_SYNC
        else TRANSFER_ROUTE_PROFILES
    )
    return tuple(
        profile
        for profile in candidates
        if profile.source_engine is source
        and profile.target_engine is target
        and (route_kind is None or profile.route is route_kind)
    )


def _first_direct_profile(
    source: EngineKind,
    target: EngineKind,
) -> RouteCostProfile | None:
    profiles = get_transfer_route_profiles(
        source, target, route=TransferRouteKind.DIRECT_ARROW_STREAM
    )
    return profiles[0] if profiles else None


def _missing_required_modules(
    profile: RouteCostProfile | None,
    checker: Callable[[str], bool],
) -> tuple[str, ...]:
    if profile is None:
        return ()
    return tuple(module for module in profile.required_modules if not checker(module))


def _storage_read_state(
    feature_state: CapabilityState,
    checker: Callable[[str], bool],
) -> CapabilityState:
    missing_storage = tuple(
        module
        for module in ('google.cloud.bigquery_storage', 'pyarrow')
        if not checker(module)
    )
    if feature_state.is_unsupported or missing_storage:
        return CapabilityState.UNSUPPORTED
    if feature_state.is_supported:
        return CapabilityState.SUPPORTED
    return CapabilityState.UNKNOWN


def _direct_arrow_eligible(
    profile: RouteCostProfile | None,
    source_state: CapabilityState,
    target_state: CapabilityState,
    missing_modules: tuple[str, ...],
    *,
    within_recommended_size: bool,
    target_read_only: bool,
) -> bool:
    return all((
        profile is not None,
        source_state.is_supported,
        target_state.is_supported,
        not missing_modules,
        not target_read_only,
        within_recommended_size,
    ))


def _size_outside_reason(
    profile: RouteCostProfile,
    *,
    estimated_bytes: int | None,
    estimated_rows: int | None,
) -> str:
    parts: list[str] = []
    bytes_out_of_bounds = estimated_bytes is not None and (
        estimated_bytes < profile.recommended_min_bytes
        or (
            profile.recommended_max_bytes is not None
            and estimated_bytes > profile.recommended_max_bytes
        )
    )
    if bytes_out_of_bounds:
        parts.append(
            f'estimated_bytes={estimated_bytes} outside '
            f'[{profile.recommended_min_bytes}, {profile.recommended_max_bytes}]'
        )
    rows_out_of_bounds = (
        estimated_rows is not None
        and profile.recommended_max_rows is not None
        and estimated_rows > profile.recommended_max_rows
    )
    if rows_out_of_bounds:
        parts.append(
            f'estimated_rows={estimated_rows} exceeds {profile.recommended_max_rows}'
        )
    return 'Estimated transfer size is outside direct Arrow bounds: ' + '; '.join(parts)


def describe_direct_arrow_readiness(
    source: EffectiveCapabilities,
    target: EffectiveCapabilities,
    *,
    estimated_bytes: int | None = None,
    estimated_rows: int | None = None,
    module_checker: Callable[[str], bool] | None = None,
) -> DirectArrowReadiness:
    """Describe whether direct Arrow streaming is ready for a pair."""
    checker = module_checker if module_checker is not None else _module_available
    source_read = source.resolve_feature('direct_arrow_read')
    target_write = target.resolve_feature('direct_arrow_write')
    profile = _first_direct_profile(source.engine_kind, target.engine_kind)
    missing_modules = _missing_required_modules(profile, checker)
    storage_read = _storage_read_state(source_read.state, checker)
    adbc_available = (
        CapabilityState.SUPPORTED
        if checker('adbc_driver_postgresql')
        else CapabilityState.UNSUPPORTED
    )
    within_size = (
        profile.fits_size(
            estimated_bytes=estimated_bytes, estimated_rows=estimated_rows
        )
        if profile is not None
        else False
    )
    reasons = [
        *_pair_reasons(
            source.engine_kind,
            target.engine_kind,
            profile,
            within_recommended_size=within_size,
            estimated_bytes=estimated_bytes,
            estimated_rows=estimated_rows,
        ),
        *_capability_reasons(
            source_read,
            target_write,
            missing_modules,
            target_read_only=target.is_read_only,
        ),
    ]
    eligible = _direct_arrow_eligible(
        profile,
        source_read.state,
        target_write.state,
        missing_modules,
        within_recommended_size=within_size,
        target_read_only=target.is_read_only,
    )
    route = (
        TransferRouteKind.DIRECT_ARROW_STREAM
        if eligible
        else TransferRouteKind.STAGED_OBJECT_STORAGE
    )
    return DirectArrowReadiness(
        eligible=eligible,
        profile=profile,
        storage_read_available=storage_read,
        adbc_available=adbc_available,
        within_recommended_size=within_size,
        recommended_route=route,
        reasons=tuple(reasons),
    )


def _pair_reasons(
    source_engine: EngineKind,
    target_engine: EngineKind,
    profile: RouteCostProfile | None,
    *,
    within_recommended_size: bool,
    estimated_bytes: int | None,
    estimated_rows: int | None,
) -> list[str]:
    reasons: list[str] = []
    if profile is None:
        reasons.append(
            'No direct Arrow stream profile for '
            f'{source_engine.value} -> {target_engine.value}'
        )
    if profile is not None and not within_recommended_size:
        reasons.append(
            _size_outside_reason(
                profile,
                estimated_bytes=estimated_bytes,
                estimated_rows=estimated_rows,
            )
        )
    return reasons


def _capability_reasons(
    source_read: CapabilityResolution,
    target_write: CapabilityResolution,
    missing_modules: tuple[str, ...],
    *,
    target_read_only: bool,
) -> list[str]:
    reasons: list[str] = []
    if not source_read.state.is_supported:
        reasons.append(
            f'Source direct_arrow_read is {source_read.state.value}: '
            f'{source_read.reason}'
        )
    if not target_write.state.is_supported:
        reasons.append(
            f'Target direct_arrow_write is {target_write.state.value}: '
            f'{target_write.reason}'
        )
    if missing_modules:
        reasons.append('Missing required module(s): ' + ', '.join(missing_modules))
    if target_read_only:
        reasons.append('Target connection is read-only')
    return reasons
