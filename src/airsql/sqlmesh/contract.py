"""Versioned, dependency-free SQLMesh interoperability contract for AirSQL."""

from __future__ import annotations

import hashlib
import heapq
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal

from airsql.bundles import BundleVersionMismatchError

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

type SupportedDialect = Literal['postgres', 'bigquery', 'trino', 'duckdb']

CONTRACT_VERSION: Final[str] = 'airsql_sqlmesh_contract_v1'
SUPPORTED_CONTRACT_VERSIONS: Final[frozenset[str]] = frozenset({CONTRACT_VERSION})
SUPPORTED_MODEL_KINDS: Final[frozenset[str]] = frozenset({'FULL'})
UNSUPPORTED_MODEL_KINDS: Final[frozenset[str]] = frozenset({
    'INCREMENTAL_BY_TIME_RANGE',
    'INCREMENTAL_BY_UNIQUE_KEY',
    'INCREMENTAL_BY_PARTITION',
    'INCREMENTAL_UNMANAGED',
    'SCD_TYPE_2',
    'SCD_TYPE_2_BY_TIME',
    'SCD_TYPE_2_BY_COLUMN',
    'VIEW',
    'SEED',
    'EMBEDDED',
    'EXTERNAL',
    'PYTHON',
    'CUSTOM',
    'MANAGED',
})
SUPPORTED_LANGUAGES: Final[frozenset[str]] = frozenset({'sql'})
SUPPORTED_DIALECTS: Final[frozenset[str]] = frozenset({
    'postgres',
    'bigquery',
    'trino',
    'duckdb',
})
SUPPORTED_INTERVAL_UNITS: Final[frozenset[str]] = frozenset({'hour', 'day', 'month'})
SUPPORTED_SQL_INTERVAL_PARAMS: Final[frozenset[str]] = frozenset({
    'start_ds',
    'end_ds',
    'end_ds_inclusive',
    'start_ts',
    'end_ts',
    'execution_ds',
    'execution_ts',
})
DEFAULT_MAX_FUTURE_SKEW_SECONDS: Final[int] = 300

_SQLMESH_INTERNAL_SUFFIXES: Final[tuple[str, ...]] = (
    'sqlmesh._snapshots',
    'sqlmesh._environments',
    'sqlmesh._intervals',
    'sqlmesh._versions',
    'sqlmesh._auto_restatements',
)
_SHA256_RE = re.compile(r'^[0-9a-fA-F]{64}$')
_DATE_ONLY_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')
_SQL_COMMENT_OR_STRING_RE = re.compile(r"'(?:''|[^'])*'|/\*[\s\S]*?\*/|--[^\r\n]*")
_SINGLE_QUOTED_RE = re.compile(r"'(?:''|[^'])*'")
_LEADING_READ_RE = re.compile(r'^(SELECT|WITH)\b', re.IGNORECASE)
_FORBIDDEN_DDL_DML_RE = re.compile(
    r'\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|TRUNCATE|CREATE|GRANT|REVOKE|COPY|CALL)\b',
    re.IGNORECASE,
)
_SQLMESH_REF_RE = re.compile(r'(?:\bsqlmesh\s*\.|\bsqlmesh__)', re.IGNORECASE)
_SQLMESH_MACRO_RE = re.compile(
    r'@(def|each|if|with|resolve_template|generate_surrogate_key|star'
    r'|this_model|gateway|runtime_stage|start_ds|end_ds|start_dt|end_dt'
    r'|start_ts|end_ts|start_date|end_date|start_epoch|end_epoch'
    r'|execution_ds|execution_dt|execution_ts|execution_epoch|var)\b',
    re.IGNORECASE,
)
_JINJA_EXPR_RE = re.compile(r'\{\{(.*?)\}\}', re.DOTALL)
_DBT_MACRO_RE = re.compile(r'^(ref|source|config|var|this)\s*\(', re.IGNORECASE)
_SIMPLE_IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')


class SQLMeshInteropError(RuntimeError):
    """Base error for SQLMesh interoperability contract and loader failures."""


class SQLMeshContractError(SQLMeshInteropError, ValueError):
    """Raised when a SQLMesh contract artifact is malformed or inconsistent."""


class SQLMeshUnsupportedFeatureError(SQLMeshInteropError, ValueError):
    """Raised when a SQLMesh feature falls outside the supported AirSQL contract."""

    def __init__(
        self,
        message: str,
        *,
        feature_code: str,
        model_name: str | None = None,
        remediation: str | None = None,
    ) -> None:
        self.feature_code = feature_code
        self.model_name = model_name
        self.remediation = remediation
        parts = [f'[{feature_code}]']
        if model_name is not None:
            parts.append(f"model '{model_name}':")
        parts.append(message)
        if remediation is not None:
            parts.append(f'Remediation: {remediation}')
        super().__init__(' '.join(parts))


class SQLMeshStaleArtifactError(SQLMeshInteropError, ValueError):
    """Raised when a SQLMesh contract artifact is expired, stale, or future-dated."""


class SQLMeshOwnershipViolationError(SQLMeshInteropError, ValueError):
    """Raised when a contract attempts to mutate or claim SQLMesh-managed state."""


class SQLMeshIntervalBoundaryError(SQLMeshInteropError, ValueError):
    """Raised when interval timestamps or bounds violate contract semantics."""


class SQLMeshBundleMismatchError(BundleVersionMismatchError, SQLMeshInteropError):
    """Raised when SQLMesh contract and Airflow DAG bundle versions disagree."""


def sha256_text(text: str) -> str:
    """Return the lowercase hexadecimal SHA-256 digest of UTF-8 text."""
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def normalize_dialect(
    dialect: str,
    *,
    model_name: str | None = None,
) -> SupportedDialect:
    """Normalize and validate a SQL dialect against supported AirSQL targets."""
    if not isinstance(dialect, str):
        raise SQLMeshUnsupportedFeatureError(
            f'Dialect must be a string, got {type(dialect).__name__}.',
            feature_code='unsupported_dialect',
            model_name=model_name,
        )
    normalized = dialect.strip().lower()
    if normalized == 'postgresql':
        normalized = 'postgres'
    if normalized == 'postgres':
        return 'postgres'
    if normalized == 'bigquery':
        return 'bigquery'
    if normalized == 'trino':
        return 'trino'
    if normalized == 'duckdb':
        return 'duckdb'
    supported = ', '.join(sorted(SUPPORTED_DIALECTS))
    raise SQLMeshUnsupportedFeatureError(
        f'Unsupported SQL dialect {dialect!r}.',
        feature_code='unsupported_dialect',
        model_name=model_name,
        remediation=f'Use one of: {supported}.',
    )


def normalize_physical_table_name(name: str) -> str:
    """Strip quotes, backticks, brackets, and whitespace; lowercase dot segments."""
    segments = [
        segment.strip().strip('"`[]').strip().lower()
        for segment in name.strip().strip('"`').split('.')
    ]
    return '.'.join(segment for segment in segments if segment)


def is_sqlmesh_internal_table(physical_name: str) -> bool:
    """Return True if ``physical_name`` refers to a SQLMesh internal/state table."""
    normalized = normalize_physical_table_name(physical_name)
    if not normalized:
        return False
    segments = normalized.split('.')
    if any(seg == 'sqlmesh' for seg in segments[:-1]):
        return True
    if any(seg.startswith('sqlmesh__') for seg in segments):
        return True
    return any(
        normalized == suffix or normalized.endswith(f'.{suffix}')
        for suffix in _SQLMESH_INTERNAL_SUFFIXES
    )


def validate_not_managed_or_internal_target(
    physical_name: str,
    managed_physical_tables: Collection[str],
    *,
    model_name: str | None = None,
) -> None:
    """Reject targets colliding with SQLMesh internal or managed tables."""
    normalized = normalize_physical_table_name(physical_name)
    target_label = f"model '{model_name}'" if model_name else 'target'
    if is_sqlmesh_internal_table(normalized):
        raise SQLMeshOwnershipViolationError(
            f"{target_label} physical target '{physical_name}' targets a "
            'SQLMesh internal state table.'
        )
    managed_normalized = {
        normalize_physical_table_name(table) for table in managed_physical_tables
    }
    if normalized in managed_normalized:
        raise SQLMeshOwnershipViolationError(
            f"{target_label} physical target '{physical_name}' collides with a "
            'SQLMesh-managed read-only relation.'
        )


def parse_utc_timestamp(value: str | datetime, field_name: str) -> datetime:
    """Parse an ISO-8601 string or timezone-aware datetime into UTC."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise SQLMeshIntervalBoundaryError(
                f"Timestamp field '{field_name}' must be timezone-aware."
            )
        return value.astimezone(UTC)
    if not isinstance(value, str):
        raise SQLMeshIntervalBoundaryError(
            f"Timestamp field '{field_name}' must be an ISO-8601 string or datetime."
        )
    text = value.strip()
    if not text:
        raise SQLMeshIntervalBoundaryError(
            f"Timestamp field '{field_name}' cannot be empty."
        )
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise SQLMeshIntervalBoundaryError(
            f"Invalid ISO-8601 timestamp for '{field_name}': {value!r}."
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise SQLMeshIntervalBoundaryError(
            f"Timestamp field '{field_name}' must include an explicit timezone or 'Z'."
        )
    return parsed.astimezone(UTC)


def _format_utc_iso(value: datetime) -> str:
    """Format a timezone-aware datetime as an ISO-8601 UTC string ending in 'Z'."""
    utc_value = value.astimezone(UTC)
    return utc_value.isoformat().replace('+00:00', 'Z')


def _require_tz_aware(
    value: datetime,
    field_name: str,
    error_cls: type[SQLMeshInteropError],
) -> datetime:
    if not isinstance(value, datetime):
        raise error_cls(f"Field '{field_name}' must be a datetime.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise error_cls(f"Field '{field_name}' must be timezone-aware UTC.")
    return value.astimezone(UTC)


def _parse_interval_bound(
    value: str,
    field_name: str,
    *,
    exclusive_end: bool,
) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise SQLMeshIntervalBoundaryError(
            f"Interval bound '{field_name}' must be a non-empty ISO-8601 string."
        )
    text = value.strip()
    if _DATE_ONLY_RE.fullmatch(text):
        try:
            parsed_date = date.fromisoformat(text)
        except ValueError as exc:
            raise SQLMeshIntervalBoundaryError(
                f"Invalid ISO date for '{field_name}': {value!r}."
            ) from exc
        midnight = datetime(
            parsed_date.year, parsed_date.month, parsed_date.day, tzinfo=UTC
        )
        return midnight + timedelta(days=1) if exclusive_end else midnight
    return parse_utc_timestamp(text, field_name)


def _strip_sql_comments(sql: str) -> str:
    def _replace(match: re.Match[str]) -> str:
        token = match.group(0)
        return token if token.startswith("'") else ' '

    return _SQL_COMMENT_OR_STRING_RE.sub(_replace, sql)


def _strip_single_quoted_literals(no_comments: str) -> str:
    return _SINGLE_QUOTED_RE.sub(' ', no_comments)


def _validate_jinja_expressions(
    no_comments: str,
    *,
    model_name: str,
    allowed_params: Collection[str],
) -> None:
    if '{%' in no_comments or '%}' in no_comments:
        raise SQLMeshUnsupportedFeatureError(
            'Jinja statement blocks ({% ... %}) are not permitted in rendered SQL.',
            feature_code='unsupported_macro',
            model_name=model_name,
            remediation='Render control-flow macros prior to exporting the contract.',
        )
    effective_allowed = (
        set(allowed_params) & SUPPORTED_SQL_INTERVAL_PARAMS
        if allowed_params
        else set(SUPPORTED_SQL_INTERVAL_PARAMS)
    )
    remaining = _JINJA_EXPR_RE.sub('', no_comments)
    if '{{' in remaining or '}}' in remaining:
        raise SQLMeshUnsupportedFeatureError(
            'Unmatched Jinja delimiter in rendered SQL.',
            feature_code='unsupported_macro',
            model_name=model_name,
        )
    for match in _JINJA_EXPR_RE.finditer(no_comments):
        expr = match.group(1).strip()
        if _DBT_MACRO_RE.match(expr):
            raise SQLMeshUnsupportedFeatureError(
                f'Unrendered dbt macro {{{{ {expr} }}}} is not permitted.',
                feature_code='unsupported_macro',
                model_name=model_name,
                remediation='Resolve dbt macros before contract export.',
            )
        if not _SIMPLE_IDENT_RE.fullmatch(expr) or expr not in effective_allowed:
            allowed_list = ', '.join(sorted(effective_allowed))
            raise SQLMeshUnsupportedFeatureError(
                f'Unsupported Jinja expression {{{{ {expr} }}}} in rendered SQL.',
                feature_code='unsupported_macro',
                model_name=model_name,
                remediation=f'Allowed interval parameters: {allowed_list}.',
            )


def validate_rendered_sql_safety(
    sql: str,
    *,
    model_name: str,
    allowed_params: Collection[str] = (),
) -> None:
    """Validate that exported rendered SQL is a single safe read-only query."""
    no_comments = _strip_sql_comments(sql)
    code_only = _strip_single_quoted_literals(no_comments)
    if '/*' in code_only or '*/' in code_only:
        raise SQLMeshContractError(
            f"Model '{model_name}' rendered SQL contains an unclosed block comment."
        )
    stripped_code = code_only.strip()
    if not stripped_code:
        raise SQLMeshContractError(f"Model '{model_name}' rendered SQL is empty.")
    without_trailing = stripped_code.removesuffix(';')
    if ';' in without_trailing:
        raise SQLMeshContractError(
            f"Model '{model_name}' rendered SQL contains multiple statements."
        )
    unquoted_code = code_only.replace('"', '').replace('`', '')
    if (
        _LEADING_READ_RE.match(stripped_code) is None
        or _FORBIDDEN_DDL_DML_RE.search(code_only) is not None
    ):
        if _SQLMESH_REF_RE.search(unquoted_code) is not None:
            raise SQLMeshOwnershipViolationError(
                f"Model '{model_name}' attempts a disallowed statement referencing "
                'SQLMesh internal or managed tables.'
            )
        raise SQLMeshUnsupportedFeatureError(
            'Rendered SQL must be a single SELECT/WITH query without DDL or DML.',
            feature_code='unsupported_statement',
            model_name=model_name,
            remediation='Export a pure SELECT or WITH query for AirSQL execution.',
        )
    macro_match = _SQLMESH_MACRO_RE.search(code_only)
    if macro_match is not None:
        raise SQLMeshUnsupportedFeatureError(
            f'Unrendered SQLMesh macro token {macro_match.group(0)!r} found.',
            feature_code='unsupported_macro',
            model_name=model_name,
            remediation='Render all SQLMesh macros before exporting the contract.',
        )
    _validate_jinja_expressions(
        no_comments,
        model_name=model_name,
        allowed_params=allowed_params,
    )


def _validate_ownership_policy(policy: SQLMeshOwnershipPolicy) -> None:
    if (
        not isinstance(policy.allow_sqlmesh_state_mutation, bool)
        or policy.allow_sqlmesh_state_mutation
    ):
        raise SQLMeshOwnershipViolationError(
            'SQLMesh state mutation is forbidden; allow_sqlmesh_state_mutation must be False.'
        )
    if policy.publication != 'airsql_owned':
        raise SQLMeshOwnershipViolationError(
            f"Unsupported publication owner {policy.publication!r}; must be 'airsql_owned'."
        )
    if policy.physical_naming == 'sqlmesh_versioned':
        raise SQLMeshOwnershipViolationError(
            "SQLMesh versioned physical naming ('sqlmesh_versioned') is not permitted."
        )
    if policy.physical_naming not in {'airsql_logical', 'explicit_physical'}:
        raise SQLMeshUnsupportedFeatureError(
            f'Unsupported physical naming mode {policy.physical_naming!r}.',
            feature_code='unsupported_ownership',
        )
    if policy.scheduling != 'airsql':
        raise SQLMeshUnsupportedFeatureError(
            f"Unsupported scheduling owner {policy.scheduling!r}; must be 'airsql'.",
            feature_code='unsupported_ownership',
        )
    if policy.backfills != 'airsql':
        raise SQLMeshUnsupportedFeatureError(
            f"Unsupported backfill owner {policy.backfills!r}; must be 'airsql'.",
            feature_code='unsupported_ownership',
        )
    if policy.snapshots not in {'airsql', 'none'}:
        raise SQLMeshUnsupportedFeatureError(
            f'Unsupported snapshot owner {policy.snapshots!r}; SQLMesh snapshots are not supported.',
            feature_code='unsupported_ownership',
        )


def _validate_interval_spec(spec: SQLMeshIntervalSpec) -> None:
    if spec.unit is not None and spec.unit not in SUPPORTED_INTERVAL_UNITS:
        raise SQLMeshUnsupportedFeatureError(
            f'Unsupported interval unit {spec.unit!r}.',
            feature_code='unsupported_interval_semantics',
            remediation=f'Use one of: {", ".join(sorted(SUPPORTED_INTERVAL_UNITS))}.',
        )
    if spec.boundary_mode != 'half_open':
        raise SQLMeshUnsupportedFeatureError(
            f"Unsupported boundary mode {spec.boundary_mode!r}; must be 'half_open'.",
            feature_code='unsupported_interval_semantics',
        )
    for param in spec.sql_interval_params:
        if param not in SUPPORTED_SQL_INTERVAL_PARAMS:
            raise SQLMeshUnsupportedFeatureError(
                f'Unsupported SQL interval parameter {param!r}.',
                feature_code='unsupported_interval_semantics',
                remediation=(
                    f'Use only: {", ".join(sorted(SUPPORTED_SQL_INTERVAL_PARAMS))}.'
                ),
            )
    start_bound = (
        _parse_interval_bound(spec.start_date, 'start_date', exclusive_end=False)
        if spec.start_date is not None
        else None
    )
    end_bound = (
        _parse_interval_bound(spec.end_date, 'end_date', exclusive_end=False)
        if spec.end_date is not None
        else None
    )
    if start_bound is not None and end_bound is not None and end_bound <= start_bound:
        raise SQLMeshIntervalBoundaryError(
            f"Interval end_date '{spec.end_date}' must be strictly after "
            f"start_date '{spec.start_date}'."
        )


@dataclass(frozen=True, slots=True)
class SQLMeshSourceMetadata:
    """Provenance metadata for an exported SQLMesh project contract."""

    project_name: str
    sqlmesh_version: str | None = None
    sqlglot_version: str | None = None
    git_sha: str | None = None
    migrated_from_dbt: bool = False
    dbt_project_name: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize source metadata into a plain JSON-safe dictionary."""
        return {
            'project_name': self.project_name,
            'sqlmesh_version': self.sqlmesh_version,
            'sqlglot_version': self.sqlglot_version,
            'git_sha': self.git_sha,
            'migrated_from_dbt': self.migrated_from_dbt,
            'dbt_project_name': self.dbt_project_name,
        }


@dataclass(frozen=True, slots=True)
class SQLMeshEnvironment:
    """Target execution environment mapping for an exported SQLMesh contract."""

    name: str
    gateway: str
    dialect: SupportedDialect
    default_catalog: str | None = None
    default_schema: str | None = None
    airflow_conn_id: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'dialect', normalize_dialect(self.dialect))

    def to_dict(self) -> dict[str, Any]:
        """Serialize environment metadata into a plain JSON-safe dictionary."""
        return {
            'name': self.name,
            'gateway': self.gateway,
            'dialect': self.dialect,
            'default_catalog': self.default_catalog,
            'default_schema': self.default_schema,
            'airflow_conn_id': self.airflow_conn_id,
        }


@dataclass(frozen=True, slots=True)
class SQLMeshOwnershipPolicy:
    """Fail-closed ownership boundaries separating AirSQL from SQLMesh state."""

    scheduling: Literal['airsql', 'sqlmesh'] = 'airsql'
    snapshots: Literal['airsql', 'sqlmesh', 'none'] = 'none'
    backfills: Literal['airsql', 'sqlmesh'] = 'airsql'
    physical_naming: Literal[
        'airsql_logical',
        'explicit_physical',
        'sqlmesh_versioned',
    ] = 'explicit_physical'
    publication: Literal['airsql_owned', 'sqlmesh_managed'] = 'airsql_owned'
    allow_sqlmesh_state_mutation: bool = False

    def __post_init__(self) -> None:
        _validate_ownership_policy(self)

    def to_dict(self) -> dict[str, Any]:
        """Serialize ownership policy into a plain JSON-safe dictionary."""
        return {
            'scheduling': self.scheduling,
            'snapshots': self.snapshots,
            'backfills': self.backfills,
            'physical_naming': self.physical_naming,
            'publication': self.publication,
            'allow_sqlmesh_state_mutation': self.allow_sqlmesh_state_mutation,
        }


@dataclass(frozen=True, slots=True)
class SQLMeshIntervalSpec:
    """Interval semantics and parameter contract for a SQLMesh model."""

    unit: Literal['hour', 'day', 'month'] | None = None
    cron: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    boundary_mode: Literal['half_open'] = 'half_open'
    sql_interval_params: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _validate_interval_spec(self)

    def to_dict(self) -> dict[str, Any]:
        """Serialize interval spec into a plain JSON-safe dictionary."""
        return {
            'unit': self.unit,
            'cron': self.cron,
            'start_date': self.start_date,
            'end_date': self.end_date,
            'boundary_mode': self.boundary_mode,
            'sql_interval_params': list(self.sql_interval_params),
        }


@dataclass(frozen=True, slots=True)
class SQLMeshRelationRef:
    """Read-only reference to an external source or SQLMesh-managed relation."""

    name: str
    physical_name: str
    ownership: Literal['external_source', 'sqlmesh_managed']
    access: Literal['read_only'] = 'read_only'
    gateway: str | None = None
    dialect: SupportedDialect | None = None
    project: str | None = None
    location: str | None = None
    snapshot_version: str | None = None
    managed_by_environment: str | None = None

    def __post_init__(self) -> None:
        if self.access != 'read_only':
            raise SQLMeshOwnershipViolationError(
                f"Relation '{self.name}' access must be 'read_only', got {self.access!r}."
            )
        if self.dialect is not None:
            object.__setattr__(self, 'dialect', normalize_dialect(self.dialect))

    def to_dict(self) -> dict[str, Any]:
        """Serialize relation reference into a plain JSON-safe dictionary."""
        return {
            'name': self.name,
            'physical_name': self.physical_name,
            'ownership': self.ownership,
            'access': self.access,
            'gateway': self.gateway,
            'dialect': self.dialect,
            'project': self.project,
            'location': self.location,
            'snapshot_version': self.snapshot_version,
            'managed_by_environment': self.managed_by_environment,
        }


@dataclass(frozen=True, slots=True)
class SQLMeshModelSpec:
    """Immutable specification for an exported AirSQL-owned SQLMesh model."""

    name: str
    physical_name: str
    kind: str = 'FULL'
    language: str = 'sql'
    ownership: Literal['airsql_owned', 'sqlmesh_managed'] = 'airsql_owned'
    task_id: str | None = None
    gateway: str | None = None
    dialect: SupportedDialect | None = None
    project: str | None = None
    location: str | None = None
    rendered_sql: str | None = None
    rendered_sql_path: str | None = None
    rendered_sql_sha256: str = ''
    depends_on: tuple[str, ...] = ()
    sources: tuple[str, ...] = ()
    interval: SQLMeshIntervalSpec | None = None
    audits: tuple[str, ...] = ()
    macros: tuple[str, ...] = ()
    pre_statements: tuple[str, ...] = ()
    post_statements: tuple[str, ...] = ()
    python_env_keys: tuple[str, ...] = ()
    description: str | None = None
    columns: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def __post_init__(self) -> None:
        if self.dialect is not None:
            object.__setattr__(
                self,
                'dialect',
                normalize_dialect(self.dialect, model_name=self.name),
            )
        if not isinstance(self.columns, MappingProxyType):
            object.__setattr__(self, 'columns', MappingProxyType(dict(self.columns)))

    def to_dict(self) -> dict[str, Any]:
        """Serialize model specification into a plain JSON-safe dictionary."""
        return {
            'name': self.name,
            'physical_name': self.physical_name,
            'kind': self.kind,
            'language': self.language,
            'ownership': self.ownership,
            'task_id': self.task_id,
            'gateway': self.gateway,
            'dialect': self.dialect,
            'project': self.project,
            'location': self.location,
            'rendered_sql': self.rendered_sql,
            'rendered_sql_path': self.rendered_sql_path,
            'rendered_sql_sha256': self.rendered_sql_sha256,
            'depends_on': list(self.depends_on),
            'sources': list(self.sources),
            'interval': self.interval.to_dict() if self.interval is not None else None,
            'audits': list(self.audits),
            'macros': list(self.macros),
            'pre_statements': list(self.pre_statements),
            'post_statements': list(self.post_statements),
            'python_env_keys': list(self.python_env_keys),
            'description': self.description,
            'columns': dict(self.columns),
        }


def validate_model_semantics(model: SQLMeshModelSpec) -> None:
    """Validate that a single model spec stays within supported SQL semantics."""
    if model.language.strip().lower() not in SUPPORTED_LANGUAGES:
        raise SQLMeshUnsupportedFeatureError(
            f'Unsupported model language {model.language!r}.',
            feature_code='unsupported_language',
            model_name=model.name,
            remediation='Only SQL models are supported.',
        )
    if model.kind.strip().upper() not in SUPPORTED_MODEL_KINDS:
        raise SQLMeshUnsupportedFeatureError(
            f'Unsupported model kind {model.kind!r}.',
            feature_code='unsupported_model_kind',
            model_name=model.name,
            remediation="Export models with kind 'FULL'.",
        )
    if model.ownership != 'airsql_owned':
        raise SQLMeshOwnershipViolationError(
            f"Model '{model.name}' ownership must be 'airsql_owned', "
            f'got {model.ownership!r}.'
        )
    _validate_model_unsupported_lists(model)
    if model.rendered_sql is None and model.rendered_sql_path is None:
        raise SQLMeshContractError(
            f"Model '{model.name}' must provide 'rendered_sql' or 'rendered_sql_path'."
        )
    if _SHA256_RE.fullmatch(model.rendered_sql_sha256) is None:
        raise SQLMeshContractError(
            f"Model '{model.name}' field 'rendered_sql_sha256' must be a "
            '64-character hex SHA-256 digest.'
        )


def _validate_model_unsupported_lists(model: SQLMeshModelSpec) -> None:
    if model.audits:
        raise SQLMeshUnsupportedFeatureError(
            f'Model audits are not supported: {list(model.audits)}.',
            feature_code='unsupported_audit',
            model_name=model.name,
        )
    if model.macros:
        raise SQLMeshUnsupportedFeatureError(
            f'Unrendered model macros are not supported: {list(model.macros)}.',
            feature_code='unsupported_macro',
            model_name=model.name,
        )
    if model.pre_statements or model.post_statements:
        raise SQLMeshUnsupportedFeatureError(
            'Model pre_statements and post_statements hooks are not supported.',
            feature_code='unsupported_hook_statements',
            model_name=model.name,
        )
    if model.python_env_keys:
        raise SQLMeshUnsupportedFeatureError(
            f'Model python_env_keys are not supported: {list(model.python_env_keys)}.',
            feature_code='unsupported_python_env',
            model_name=model.name,
        )


def _validate_ttl_int(value: int | None, field_name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise SQLMeshContractError(
            f"Field '{field_name}' must be a non-negative integer."
        )


def validate_artifact_freshness(
    *,
    generated_at: datetime,
    expires_at: datetime | None,
    artifact_max_age_seconds: int | None,
    override_max_age_seconds: int | None = None,
    now: datetime | None = None,
    max_future_skew_seconds: int = DEFAULT_MAX_FUTURE_SKEW_SECONDS,
) -> None:
    """Validate artifact timestamps against expiration, TTL, and clock skew."""
    _validate_ttl_int(artifact_max_age_seconds, 'max_age_seconds')
    _validate_ttl_int(override_max_age_seconds, 'max_age_seconds')
    _validate_ttl_int(max_future_skew_seconds, 'max_future_skew_seconds')
    gen_utc = _require_tz_aware(generated_at, 'generated_at', SQLMeshContractError)
    exp_utc = (
        _require_tz_aware(expires_at, 'expires_at', SQLMeshContractError)
        if expires_at is not None
        else None
    )
    now_utc = (
        datetime.now(UTC)
        if now is None
        else _require_tz_aware(now, 'now', SQLMeshContractError)
    )
    if gen_utc > now_utc + timedelta(seconds=max_future_skew_seconds):
        raise SQLMeshStaleArtifactError(
            f'Artifact generated_at ({_format_utc_iso(gen_utc)}) is ahead of '
            f'now ({_format_utc_iso(now_utc)}) beyond {max_future_skew_seconds}s skew.'
        )
    if exp_utc is not None and now_utc >= exp_utc:
        raise SQLMeshStaleArtifactError(
            f'Artifact expired at {_format_utc_iso(exp_utc)} '
            f'(now: {_format_utc_iso(now_utc)}).'
        )
    ttls = [
        ttl
        for ttl in (artifact_max_age_seconds, override_max_age_seconds)
        if ttl is not None
    ]
    if ttls:
        effective_ttl = min(ttls)
        age_seconds = (now_utc - gen_utc).total_seconds()
        if age_seconds > effective_ttl:
            raise SQLMeshStaleArtifactError(
                f'Artifact age ({age_seconds:.1f}s) exceeds max_age_seconds '
                f'({effective_ttl}s).'
            )


def _check_interval_alignment(
    unit: Literal['hour', 'day', 'month'] | None,
    start_utc: datetime,
    end_utc: datetime,
    model_name: str | None,
) -> None:
    label = f"model '{model_name}'" if model_name else 'interval'
    if unit == 'hour' and any(
        (dt.minute, dt.second, dt.microsecond) != (0, 0, 0)
        for dt in (start_utc, end_utc)
    ):
        raise SQLMeshIntervalBoundaryError(
            f'{label}: hour-unit interval boundaries must align to whole hours.'
        )
    if unit == 'day' and any(
        (dt.hour, dt.minute, dt.second, dt.microsecond) != (0, 0, 0, 0)
        for dt in (start_utc, end_utc)
    ):
        raise SQLMeshIntervalBoundaryError(
            f'{label}: day-unit interval boundaries must align to UTC midnight.'
        )
    if unit == 'month' and any(
        (dt.day, dt.hour, dt.minute, dt.second, dt.microsecond) != (1, 0, 0, 0, 0)
        for dt in (start_utc, end_utc)
    ):
        raise SQLMeshIntervalBoundaryError(
            f'{label}: month-unit interval boundaries must align to the 1st at UTC midnight.'
        )


def compute_interval_variables(
    interval: SQLMeshIntervalSpec,
    *,
    data_interval_start: datetime | str | None,
    data_interval_end: datetime | str | None,
    model_name: str | None = None,
) -> dict[str, str]:
    """Validate an Airflow data interval and compute SQLMesh interval variables."""
    if data_interval_start is None or data_interval_end is None:
        raise SQLMeshIntervalBoundaryError(
            'Both data_interval_start and data_interval_end are required.'
        )
    start_utc = parse_utc_timestamp(data_interval_start, 'data_interval_start')
    end_utc = parse_utc_timestamp(data_interval_end, 'data_interval_end')
    if start_utc >= end_utc:
        raise SQLMeshIntervalBoundaryError(
            f'data_interval_start ({_format_utc_iso(start_utc)}) must be strictly '
            f'before data_interval_end ({_format_utc_iso(end_utc)}).'
        )
    if interval.start_date is not None:
        start_bound = _parse_interval_bound(
            interval.start_date, 'start_date', exclusive_end=False
        )
        if start_utc < start_bound:
            raise SQLMeshIntervalBoundaryError(
                f'data_interval_start ({_format_utc_iso(start_utc)}) precedes '
                f'model start_date ({_format_utc_iso(start_bound)}).'
            )
    if interval.end_date is not None:
        end_bound = _parse_interval_bound(
            interval.end_date, 'end_date', exclusive_end=True
        )
        if end_utc > end_bound:
            raise SQLMeshIntervalBoundaryError(
                f'data_interval_end ({_format_utc_iso(end_utc)}) exceeds '
                f'model end_date bound ({_format_utc_iso(end_bound)}).'
            )
    _check_interval_alignment(interval.unit, start_utc, end_utc, model_name)
    start_ts = start_utc.strftime('%Y-%m-%dT%H:%M:%SZ')
    end_ts = end_utc.strftime('%Y-%m-%dT%H:%M:%SZ')
    start_ds = start_utc.strftime('%Y-%m-%d')
    end_ds = end_utc.strftime('%Y-%m-%d')
    end_ds_inclusive = (end_utc - timedelta(microseconds=1)).strftime('%Y-%m-%d')
    return {
        'start_ts': start_ts,
        'end_ts': end_ts,
        'start_ds': start_ds,
        'end_ds': end_ds,
        'end_ds_inclusive': end_ds_inclusive,
        'execution_ds': start_ds,
        'execution_ts': start_ts,
    }


@dataclass(frozen=True, slots=True)
class SQLMeshContractArtifact:
    """Versioned SQLMesh interoperability contract consumable by AirSQL."""

    contract_version: str
    artifact_id: str
    generated_at: datetime
    source_metadata: SQLMeshSourceMetadata
    environment: SQLMeshEnvironment
    ownership: SQLMeshOwnershipPolicy
    relations: tuple[SQLMeshRelationRef, ...] = ()
    models: tuple[SQLMeshModelSpec, ...] = ()
    expires_at: datetime | None = None
    max_age_seconds: int | None = None
    bundle_name: str | None = None
    bundle_version: str | None = None

    def model_map(self) -> Mapping[str, SQLMeshModelSpec]:
        """Return an immutable mapping of model name to spec."""
        return MappingProxyType({model.name: model for model in self.models})

    def relation_map(self) -> Mapping[str, SQLMeshRelationRef]:
        """Return an immutable mapping of relation name to reference."""
        return MappingProxyType({rel.name: rel for rel in self.relations})

    def sqlmesh_managed_relations(self) -> tuple[SQLMeshRelationRef, ...]:
        """Return all relations owned by SQLMesh (always read-only)."""
        return tuple(
            rel for rel in self.relations if rel.ownership == 'sqlmesh_managed'
        )

    def topological_order(self) -> tuple[SQLMeshModelSpec, ...]:
        """Return models ordered topologically with deterministic sorted tie-breaking."""
        models_by_name: dict[str, SQLMeshModelSpec] = {}
        for model in self.models:
            if model.name in models_by_name:
                raise SQLMeshContractError(f"Duplicate model name '{model.name}'.")
            models_by_name[model.name] = model
        in_degree: dict[str, int] = dict.fromkeys(models_by_name, 0)
        dependents: dict[str, list[str]] = {name: [] for name in models_by_name}
        for model in self.models:
            for dep in dict.fromkeys(model.depends_on):
                if dep not in models_by_name:
                    raise SQLMeshContractError(
                        f"Model '{model.name}' depends on unknown model '{dep}'."
                    )
                dependents[dep].append(model.name)
                in_degree[model.name] += 1
        ready: list[str] = [name for name, deg in in_degree.items() if deg == 0]
        heapq.heapify(ready)
        ordered: list[SQLMeshModelSpec] = []
        while ready:
            current = heapq.heappop(ready)
            ordered.append(models_by_name[current])
            for child in dependents[current]:
                in_degree[child] -= 1
                if in_degree[child] == 0:
                    heapq.heappush(ready, child)
        if len(ordered) != len(models_by_name):
            remaining = sorted(name for name, deg in in_degree.items() if deg > 0)
            raise SQLMeshContractError(
                f'Cyclic model dependencies detected involving: {remaining}.'
            )
        return tuple(ordered)

    def validate_freshness(
        self,
        *,
        now: datetime | None = None,
        max_age_seconds: int | None = None,
        max_future_skew_seconds: int = DEFAULT_MAX_FUTURE_SKEW_SECONDS,
    ) -> None:
        """Raise ``SQLMeshStaleArtifactError`` if this artifact is expired or stale."""
        validate_artifact_freshness(
            generated_at=self.generated_at,
            expires_at=self.expires_at,
            artifact_max_age_seconds=self.max_age_seconds,
            override_max_age_seconds=max_age_seconds,
            now=now,
            max_future_skew_seconds=max_future_skew_seconds,
        )

    def is_stale(
        self,
        *,
        now: datetime | None = None,
        max_age_seconds: int | None = None,
        max_future_skew_seconds: int = DEFAULT_MAX_FUTURE_SKEW_SECONDS,
    ) -> bool:
        """Return True if this artifact fails freshness validation."""
        try:
            self.validate_freshness(
                now=now,
                max_age_seconds=max_age_seconds,
                max_future_skew_seconds=max_future_skew_seconds,
            )
        except SQLMeshStaleArtifactError:
            return True
        return False

    def validate_interval_window(
        self,
        model_name: str,
        *,
        data_interval_start: datetime | str | None,
        data_interval_end: datetime | str | None,
    ) -> dict[str, str]:
        """Validate an Airflow interval window for a named model in this contract."""
        model = self.model_map().get(model_name)
        if model is None:
            raise SQLMeshContractError(
                f"Unknown model '{model_name}' in contract '{self.artifact_id}'."
            )
        interval = (
            model.interval if model.interval is not None else SQLMeshIntervalSpec()
        )
        return compute_interval_variables(
            interval,
            data_interval_start=data_interval_start,
            data_interval_end=data_interval_end,
            model_name=model.name,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize this contract artifact, including bundle-compatible ``artifacts``."""
        artifacts: dict[str, dict[str, str]] = {
            model.rendered_sql_path: {'sha256': model.rendered_sql_sha256.lower()}
            for model in self.models
            if model.rendered_sql_path is not None
        }
        return {
            'contract_version': self.contract_version,
            'artifact_id': self.artifact_id,
            'generated_at': _format_utc_iso(self.generated_at),
            'expires_at': (
                _format_utc_iso(self.expires_at)
                if self.expires_at is not None
                else None
            ),
            'max_age_seconds': self.max_age_seconds,
            'bundle_name': self.bundle_name,
            'bundle_version': self.bundle_version,
            'source_metadata': self.source_metadata.to_dict(),
            'environment': self.environment.to_dict(),
            'ownership': self.ownership.to_dict(),
            'relations': [rel.to_dict() for rel in self.relations],
            'models': [model.to_dict() for model in self.models],
            'artifacts': artifacts,
        }

    def to_json(self, indent: int = 2) -> str:
        """Serialize this contract artifact to formatted JSON."""
        return json.dumps(self.to_dict(), indent=indent, sort_keys=False)


def _validate_contract_relations(
    relations: tuple[SQLMeshRelationRef, ...],
) -> tuple[set[str], list[str]]:
    relation_names: set[str] = set()
    managed_tables: list[str] = []
    for rel in relations:
        if not rel.name.strip() or not rel.physical_name.strip():
            raise SQLMeshContractError(
                'Relation name and physical_name must be non-empty strings.'
            )
        if rel.name in relation_names:
            raise SQLMeshContractError(f"Duplicate relation name '{rel.name}'.")
        if rel.access != 'read_only':
            raise SQLMeshOwnershipViolationError(
                f"Relation '{rel.name}' access must be 'read_only'."
            )
        if rel.dialect is not None:
            normalize_dialect(rel.dialect)
        relation_names.add(rel.name)
        if rel.ownership == 'sqlmesh_managed':
            managed_tables.append(rel.physical_name)
    return relation_names, managed_tables


def _validate_contract_models(
    models: tuple[SQLMeshModelSpec, ...],
    *,
    relation_names: set[str],
    managed_tables: list[str],
) -> None:
    model_names: set[str] = set()
    physical_names: dict[str, str] = {}
    for model in models:
        if not model.name.strip() or not model.physical_name.strip():
            raise SQLMeshContractError(
                'Model name and physical_name must be non-empty strings.'
            )
        if model.name in model_names:
            raise SQLMeshContractError(f"Duplicate model name '{model.name}'.")
        model_names.add(model.name)
        normalized_physical = normalize_physical_table_name(model.physical_name)
        existing_model = physical_names.get(normalized_physical)
        if existing_model is not None:
            raise SQLMeshContractError(
                f"Model '{model.name}' physical_name '{model.physical_name}' "
                f"collides with model '{existing_model}'."
            )
        physical_names[normalized_physical] = model.name
    for model in models:
        validate_model_semantics(model)
        if model.dialect is not None:
            normalize_dialect(model.dialect, model_name=model.name)
        if model.interval is not None:
            _validate_interval_spec(model.interval)
        validate_not_managed_or_internal_target(
            model.physical_name,
            managed_tables,
            model_name=model.name,
        )
        for source in model.sources:
            if source not in relation_names:
                raise SQLMeshContractError(
                    f"Model '{model.name}' references unknown source relation '{source}'."
                )


def validate_contract_artifact(artifact: SQLMeshContractArtifact) -> None:
    """Validate structural, ownership, semantic, and DAG invariants of a contract."""
    if artifact.contract_version not in SUPPORTED_CONTRACT_VERSIONS:
        raise SQLMeshContractError(
            f'Unsupported contract_version {artifact.contract_version!r}.'
        )
    if not artifact.artifact_id.strip():
        raise SQLMeshContractError('Contract artifact_id must be a non-empty string.')
    gen_utc = _require_tz_aware(
        artifact.generated_at, 'generated_at', SQLMeshContractError
    )
    if artifact.expires_at is not None:
        exp_utc = _require_tz_aware(
            artifact.expires_at, 'expires_at', SQLMeshContractError
        )
        if exp_utc <= gen_utc:
            raise SQLMeshContractError(
                'Contract expires_at must be strictly after generated_at.'
            )
    _validate_ttl_int(artifact.max_age_seconds, 'max_age_seconds')
    _validate_ownership_policy(artifact.ownership)
    normalize_dialect(artifact.environment.dialect)
    relation_names, managed_tables = _validate_contract_relations(artifact.relations)
    _validate_contract_models(
        artifact.models,
        relation_names=relation_names,
        managed_tables=managed_tables,
    )
    artifact.topological_order()
