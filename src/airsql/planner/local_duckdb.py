"""Bounded local-only DuckDB planning and execution helpers.

This module enforces explicit local file approval, bounded execution limits,
and ADR #87 OS memory headroom without importing ``duckdb``, ``pyarrow``,
``pandas``, or ``sqlglot`` at module load time.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Literal, cast

from airsql.backends.duckdb import (
    DEFAULT_DUCKDB_MAX_SPILL_MB,
    DEFAULT_DUCKDB_MEMORY_LIMIT_MB,
    DEFAULT_DUCKDB_THREADS,
    DUCKDB_OS_HEADROOM_MAX_MIB,
    DUCKDB_OS_HEADROOM_MIN_MIB,
    DuckDBBackend,
    DuckDBExecutionPolicy,
    LocalFileSource,
    validate_approved_local_path,
    validate_duckdb_os_headroom,
)
from airsql.planner.capabilities import (
    CapabilityState,
    ConnectorCapabilities,
    EffectiveCapabilities,
    EngineKind,
    RelationKind,
    describe_connection,
    redact_secrets,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from airsql.modes import LoadStrategy, WriteMode
    from airsql.planner.capabilities import WriteModeKind
    from airsql.planner.policies import BoundedLocalPolicy, PlannerPolicy

__all__ = [
    'LocalDuckDBExecutionResult',
    'LocalDuckDBPlanError',
    'LocalDuckDBRejection',
    'LocalDuckDBRejectionCode',
    'LocalDuckDBSourcePlan',
    'execute_local_duckdb_query',
    'plan_local_duckdb_source',
    'validate_duckdb_write_target',
]

_INSTALL_DUCKDB_HINT = 'Install the optional extra: pip install "airsql[duckdb]"'
_GLOB_CHARS = frozenset({'*', '?', '[', ']'})
_HEADROOM_RANGE: tuple[int, int] = (
    DUCKDB_OS_HEADROOM_MIN_MIB,
    DUCKDB_OS_HEADROOM_MAX_MIB,
)


class LocalDuckDBRejectionCode(StrEnum):
    """Machine-readable reasons local DuckDB planning rejected a request."""

    MISSING_DUCKDB_EXTRA = 'missing_duckdb_extra'
    LOCAL_EXECUTION_DISABLED = 'local_execution_disabled'
    LOCAL_EXECUTION_UNBOUNDED = 'local_execution_unbounded'
    LOCAL_EXECUTION_LIMIT_EXCEEDED = 'local_execution_limit_exceeded'
    NO_APPROVED_DIRECTORIES = 'no_approved_directories'
    UNAPPROVED_LOCAL_PATH = 'unapproved_local_path'
    IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN = 'implicit_local_download_forbidden'
    INSUFFICIENT_OS_MEMORY_HEADROOM = 'insufficient_os_memory_headroom'
    UNSUPPORTED_WRITE_MODE = 'unsupported_write_mode'
    INVALID_SPILL_DIRECTORY = 'invalid_spill_directory'


@dataclass(frozen=True, slots=True, kw_only=True)
class LocalDuckDBRejection:
    """Sanitized explanation for one local DuckDB rejection."""

    code: LocalDuckDBRejectionCode
    message: str
    remediation: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', LocalDuckDBRejectionCode(self.code))
        object.__setattr__(self, 'message', redact_secrets(self.message))
        if self.remediation is not None:
            object.__setattr__(self, 'remediation', redact_secrets(self.remediation))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'code': self.code.value,
            'message': self.message,
            'remediation': self.remediation,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class LocalDuckDBSourcePlan:
    """Outcome of validating a bounded local DuckDB source or write target."""

    binding_name: str
    is_allowed: bool
    file_format: Literal['parquet', 'csv', 'json'] | None = None
    approved_paths: tuple[str, ...] = ()
    memory_limit_mb: int = DEFAULT_DUCKDB_MEMORY_LIMIT_MB
    max_spill_mb: int = DEFAULT_DUCKDB_MAX_SPILL_MB
    threads: int = DEFAULT_DUCKDB_THREADS
    recommended_os_headroom_mib: tuple[int, int] = _HEADROOM_RANGE
    implicit_downloads_allowed: bool = False
    rejections: tuple[LocalDuckDBRejection, ...] = ()
    warnings: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(warning) for warning in self.warnings),
        )

    def require_allowed(self) -> LocalDuckDBSourcePlan:
        """Return self when allowed or raise LocalDuckDBPlanError."""
        if not self.is_allowed:
            raise LocalDuckDBPlanError(self)
        return self

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'binding_name': self.binding_name,
            'is_allowed': self.is_allowed,
            'file_format': self.file_format,
            'approved_paths': list(self.approved_paths),
            'memory_limit_mb': self.memory_limit_mb,
            'max_spill_mb': self.max_spill_mb,
            'threads': self.threads,
            'recommended_os_headroom_mib': list(self.recommended_os_headroom_mib),
            'implicit_downloads_allowed': self.implicit_downloads_allowed,
            'rejections': [rejection.to_dict() for rejection in self.rejections],
            'warnings': list(self.warnings),
        }

    def explain(self) -> str:
        """Return a deterministic, redacted human-readable summary."""
        status = 'allowed' if self.is_allowed else 'rejected'
        lines = [f'Local DuckDB plan for {self.binding_name!r}: {status}']
        if self.file_format is not None:
            lines.append(f'  file_format: {self.file_format}')
        for rejection in self.rejections:
            line = f'  - {rejection.code.value}: {rejection.message}'
            if rejection.remediation is not None:
                line += f' (remediation: {rejection.remediation})'
            lines.append(line)
        lines.extend(f'  warning: {warning}' for warning in self.warnings)
        return redact_secrets('\n'.join(lines))


class LocalDuckDBPlanError(ValueError):
    """Raised when a LocalDuckDBSourcePlan is rejected."""

    def __init__(self, plan: LocalDuckDBSourcePlan) -> None:
        self.plan = plan
        super().__init__(plan.explain())


@dataclass(frozen=True, slots=True, kw_only=True)
class LocalDuckDBExecutionResult:
    """Result returned by execute_local_duckdb_query with spill diagnostics."""

    sql: str
    rows: tuple[dict[str, Any], ...]
    row_count: int
    peak_spill_bytes: int
    residual_spill_files: int
    residual_spill_bytes: int
    source_plans: tuple[LocalDuckDBSourcePlan, ...]

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'sql': self.sql,
            'rows': [dict(row) for row in self.rows],
            'row_count': self.row_count,
            'peak_spill_bytes': self.peak_spill_bytes,
            'residual_spill_files': self.residual_spill_files,
            'residual_spill_bytes': self.residual_spill_bytes,
            'source_plans': [plan.to_dict() for plan in self.source_plans],
        }


def _check_bounded_policy(
    bounded: BoundedLocalPolicy,
    estimated_rows: int | None,
    estimated_bytes: int | None,
) -> list[LocalDuckDBRejection]:
    if not bounded.enabled:
        return [
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.LOCAL_EXECUTION_DISABLED,
                message='Bounded local DuckDB execution is disabled by policy',
            )
        ]
    rejections: list[LocalDuckDBRejection] = []
    if not bounded.is_bounded:
        rejections.append(
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.LOCAL_EXECUTION_UNBOUNDED,
                message='Bounded local execution requires max_rows or max_bytes',
            )
        )
    if bounded.require_known_estimate:
        if bounded.max_rows is not None and estimated_rows is None:
            rejections.append(
                LocalDuckDBRejection(
                    code=LocalDuckDBRejectionCode.LOCAL_EXECUTION_UNBOUNDED,
                    message='Row estimate is required for bounded local execution',
                )
            )
        if bounded.max_bytes is not None and estimated_bytes is None:
            rejections.append(
                LocalDuckDBRejection(
                    code=LocalDuckDBRejectionCode.LOCAL_EXECUTION_UNBOUNDED,
                    message='Byte estimate is required for bounded local execution',
                )
            )
    if (
        bounded.max_rows is not None
        and estimated_rows is not None
        and estimated_rows > bounded.max_rows
    ):
        rejections.append(
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED,
                message=(
                    f'Estimated rows {estimated_rows} exceeds limit {bounded.max_rows}'
                ),
            )
        )
    if (
        bounded.max_bytes is not None
        and estimated_bytes is not None
        and estimated_bytes > bounded.max_bytes
    ):
        rejections.append(
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED,
                message=(
                    f'Estimated bytes {estimated_bytes} exceeds '
                    f'limit {bounded.max_bytes}'
                ),
            )
        )
    return rejections


def _validate_spill_parent_dir(
    duckdb_policy: DuckDBExecutionPolicy,
) -> list[LocalDuckDBRejection]:
    if duckdb_policy.spill_parent_dir is None:
        return []
    raw_spill = os.fspath(duckdb_policy.spill_parent_dir)
    if (
        not raw_spill
        or not raw_spill.strip()
        or '://' in raw_spill
        or '\x00' in raw_spill
        or any(ch in raw_spill for ch in _GLOB_CHARS)
    ):
        return [
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.INVALID_SPILL_DIRECTORY,
                message=f'Invalid spill_parent_dir: {raw_spill!r}',
            )
        ]
    return []


def _validate_file_paths(
    file_source: LocalFileSource,
    duckdb_policy: DuckDBExecutionPolicy,
) -> tuple[list[str], list[LocalDuckDBRejection]]:
    approved: list[str] = []
    rejections: list[LocalDuckDBRejection] = []
    for raw_path in file_source.paths:
        try:
            resolved = validate_approved_local_path(
                raw_path, duckdb_policy.allowed_directories
            )
        except PermissionError as exc:
            code = (
                LocalDuckDBRejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN
                if '://' in raw_path
                else LocalDuckDBRejectionCode.UNAPPROVED_LOCAL_PATH
            )
            rejections.append(LocalDuckDBRejection(code=code, message=str(exc)))
        else:
            approved.append(str(resolved))
    return approved, rejections


def _check_duckdb_policy_and_paths(
    file_source: LocalFileSource | None,
    duckdb_policy: DuckDBExecutionPolicy | None,
) -> tuple[list[str], list[LocalDuckDBRejection]]:
    if duckdb_policy is None or not duckdb_policy.allowed_directories:
        return [], [
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.NO_APPROVED_DIRECTORIES,
                message=(
                    'DuckDB local execution requires non-empty allowed_directories'
                ),
            )
        ]
    rejections: list[LocalDuckDBRejection] = []
    try:
        validate_duckdb_os_headroom(duckdb_policy)
    except ValueError as exc:
        rejections.append(
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.INSUFFICIENT_OS_MEMORY_HEADROOM,
                message=str(exc),
            )
        )
    rejections.extend(_validate_spill_parent_dir(duckdb_policy))
    approved: list[str] = []
    if file_source is not None:
        approved, path_rejections = _validate_file_paths(file_source, duckdb_policy)
        rejections.extend(path_rejections)
    return approved, rejections


def plan_local_duckdb_source(
    *,
    binding_name: str,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    file_source: LocalFileSource | None,
    duckdb_policy: DuckDBExecutionPolicy | None,
    planner_policy: PlannerPolicy,
    estimated_rows: int | None = None,
    estimated_bytes: int | None = None,
) -> LocalDuckDBSourcePlan:
    """Validate bounded local DuckDB execution over explicitly approved local files."""
    rejections = _check_bounded_policy(
        planner_policy.bounded_local, estimated_rows, estimated_bytes
    )
    if target_caps.provider_available is CapabilityState.UNSUPPORTED:
        rejections.append(
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.MISSING_DUCKDB_EXTRA,
                message=(
                    f'DuckDB runtime module is unavailable for {target_caps.conn_id!r}'
                ),
                remediation=_INSTALL_DUCKDB_HINT,
            )
        )
    if source_caps.engine_kind is not EngineKind.DUCKDB or file_source is None:
        rejections.append(
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN,
                message=(
                    'Implicit local download from remote source '
                    f'{source_caps.conn_id!r} to DuckDB is forbidden; '
                    'declare explicitly approved local files only'
                ),
            )
        )
    approved, policy_rejections = _check_duckdb_policy_and_paths(
        file_source, duckdb_policy
    )
    rejections.extend(policy_rejections)
    warnings: list[str] = []
    if duckdb_policy is not None and duckdb_policy.available_os_memory_mb is None:
        warnings.append(
            'available_os_memory_mb was not set offline; runtime execution will '
            'measure OS memory and enforce ADR #87 +160-270 MiB headroom fail-closed.'
        )
    is_allowed = not rejections
    return LocalDuckDBSourcePlan(
        binding_name=binding_name,
        is_allowed=is_allowed,
        file_format=file_source.file_format if file_source is not None else None,
        approved_paths=tuple(approved) if is_allowed else (),
        memory_limit_mb=(
            duckdb_policy.memory_limit_mb
            if duckdb_policy is not None
            else DEFAULT_DUCKDB_MEMORY_LIMIT_MB
        ),
        max_spill_mb=(
            duckdb_policy.max_spill_mb
            if duckdb_policy is not None
            else DEFAULT_DUCKDB_MAX_SPILL_MB
        ),
        threads=(
            duckdb_policy.threads
            if duckdb_policy is not None
            else DEFAULT_DUCKDB_THREADS
        ),
        recommended_os_headroom_mib=_HEADROOM_RANGE,
        implicit_downloads_allowed=False,
        rejections=tuple(rejections),
        warnings=tuple(warnings),
    )


def validate_duckdb_write_target(
    target_caps: EffectiveCapabilities,
    write_mode: WriteMode | LoadStrategy | WriteModeKind | str | None = None,
) -> LocalDuckDBSourcePlan:
    """Fail closed: DuckDB is read-only for bounded local queries."""
    mode_detail = f' (requested mode: {write_mode!r})' if write_mode is not None else ''
    return LocalDuckDBSourcePlan(
        binding_name=target_caps.conn_id,
        is_allowed=False,
        rejections=(
            LocalDuckDBRejection(
                code=LocalDuckDBRejectionCode.UNSUPPORTED_WRITE_MODE,
                message=(
                    f'DuckDB target {target_caps.conn_id!r} is read-only for bounded '
                    f'local queries; writes are not supported{mode_detail}'
                ),
            ),
        ),
    )


def execute_local_duckdb_query(  # noqa: PLR0913
    *,
    sql: str,
    file_sources: Mapping[str, LocalFileSource],
    duckdb_policy: DuckDBExecutionPolicy,
    planner_policy: PlannerPolicy,
    params: Mapping[str, Any] | None = None,
    estimated_rows: int | None = None,
    estimated_bytes: int | None = None,
    conn_id: str = 'duckdb_local',
    module_checker: Callable[[str], bool] | None = None,
) -> LocalDuckDBExecutionResult:
    """Validate and execute a bounded read-only DuckDB query over local files."""
    if not file_sources:
        raise ValueError('file_sources must not be empty')
    target_caps = describe_connection(
        ConnectorCapabilities(conn_id=conn_id, engine=EngineKind.DUCKDB),
        check_provider=module_checker is not None,
        module_checker=module_checker,
    )
    source_plans: list[LocalDuckDBSourcePlan] = []
    for binding_name, file_source in file_sources.items():
        source_caps = describe_connection(
            ConnectorCapabilities(
                conn_id=f'local:{binding_name}',
                engine=EngineKind.DUCKDB,
                relation_kind=RelationKind.LOCAL_FILE,
            ),
            check_provider=False,
        )
        plan = plan_local_duckdb_source(
            binding_name=binding_name,
            source_caps=source_caps,
            target_caps=target_caps,
            file_source=file_source,
            duckdb_policy=duckdb_policy,
            planner_policy=planner_policy,
            estimated_rows=estimated_rows,
            estimated_bytes=estimated_bytes,
        ).require_allowed()
        source_plans.append(plan)

    backend = DuckDBBackend(
        conn_id,
        policy=duckdb_policy,
        file_sources=tuple(file_sources.values()),
    )
    raw_rows = backend.read_records(sql, params=params, as_dict=True)
    rows = tuple(cast('dict[str, Any]', row) for row in raw_rows)
    stats = backend.last_spill_stats or {}
    return LocalDuckDBExecutionResult(
        sql=sql,
        rows=rows,
        row_count=len(rows),
        peak_spill_bytes=int(stats.get('peak_spill_bytes', 0)),
        residual_spill_files=int(stats.get('residual_spill_files', 0)),
        residual_spill_bytes=int(stats.get('residual_spill_bytes', 0)),
        source_plans=tuple(source_plans),
    )
