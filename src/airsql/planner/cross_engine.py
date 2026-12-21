"""Offline cross-engine SQL binding, explain planning, and cost estimation.

This module composes static SQL analysis (:mod:`airsql.analysis`), dialect
translation safety guards (:mod:`airsql.planner.dialect`), sound pushdown
planning (:mod:`airsql.planner.pushdown`), capability/policy evaluation, and
execution-plan fingerprinting (:mod:`airsql.planner.fingerprint`) without
performing any network I/O, Airflow connection lookups, or eager optional
imports.

Remote cost estimation is strictly separated from offline planning through
:class:`RemoteCostEstimator` and :func:`estimate_plan_cost`.
"""

from __future__ import annotations

import math
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, Protocol

from airsql.analysis.types import AnalysisDialect, SQLAnalysisError, TableIdentifier
from airsql.planner.capabilities import (
    TRANSFER_ROUTE_PROFILES,
    ConnectorCapabilities,
    EffectiveCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    StagingRoute,
    TransferRouteKind,
    WriteModeKind,
    describe_connection,
    describe_table_capabilities,
    redact_secrets,
    write_mode_kind,
)
from airsql.planner.fingerprint import (
    ExecutionPlanFingerprint,
    ExecutionPlanSpec,
    compute_definition_identity,
    fingerprint_execution_plan,
)
from airsql.planner.policies import (
    BoundedLocalPolicy,
    CandidateEvaluation,
    ExecutionPlanDecision,
    ExecutionRequest,
    MovementMode,
    PlannerPolicy,
    evaluate_execution_plan,
)
from airsql.planner.routing import (
    ExecutionStrategyKind,
    TransferRoutingRequest,
    plan_transfer_execution,
)

if TYPE_CHECKING:
    from airsql.analysis.types import (
        AnalysisDiagnostic,
        BoundSource,
        SchemaCatalogInput,
        SQLAnalysisResult,
        TableColumnsInput,
    )
    from airsql.backends.duckdb import DuckDBExecutionPolicy, LocalFileSource
    from airsql.modes import WriteMode
    from airsql.planner.alloydb_fdw import AlloyDBFDWPlan, ForeignTableMetadata
    from airsql.planner.dialect import DialectGuardResult, DialectTranslationPolicy
    from airsql.planner.external_tables import ExternalTablePlan, ExternalTableSpec
    from airsql.planner.federation import FederatedSourcePlan
    from airsql.planner.local_duckdb import LocalDuckDBSourcePlan
    from airsql.planner.pushdown import (
        PushdownOptions,
        QueryOptimizationPlan,
        TableStatistics,
    )
    from airsql.planner.trino_catalog import TrinoCatalogMapping, TrinoCatalogPlan
    from airsql.table import Table

type SQLStatus = Literal['static', 'callable', 'file', 'unresolved']

_ENGINE_ALIASES: dict[str, EngineKind] = {
    'postgres': EngineKind.POSTGRES,
    'postgresql': EngineKind.POSTGRES,
    'alloydb': EngineKind.ALLOYDB,
    'bigquery': EngineKind.BIGQUERY,
    'trino': EngineKind.TRINO,
    'duckdb': EngineKind.DUCKDB,
}
_DB_TYPE_ENGINE_MAP: dict[str, EngineKind] = {
    'postgres': EngineKind.POSTGRES,
    'bigquery': EngineKind.BIGQUERY,
    'trino': EngineKind.TRINO,
    'duckdb': EngineKind.DUCKDB,
}
_DIALECT_QUOTE_CHARS: dict[AnalysisDialect, str] = {
    'postgres': '"',
    'bigquery': '`',
}
_SINGLE_MATCH = 1


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class AmbiguousSourceBindingError(SQLAnalysisError):
    """Raised when source binding names collide or match multiple bindings."""

    def __init__(
        self,
        message: str,
        *,
        source_name: str = '',
        candidates: tuple[str, ...] = (),
        code: str = 'ambiguous_source_binding',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.source_name = redact_secrets(source_name)
        self.candidates = tuple(redact_secrets(item) for item in candidates)
        super().__init__(
            redact_secrets(message),
            code=code,
            diagnostics=diagnostics,
        )


class UnboundSourceError(SQLAnalysisError):
    """Raised when a physical table in SQL matches no declared source."""

    def __init__(
        self,
        message: str,
        *,
        source_name: str = '',
        available_sources: tuple[str, ...] = (),
        code: str = 'unbound_source',
        diagnostics: tuple[AnalysisDiagnostic, ...] = (),
    ) -> None:
        self.source_name = redact_secrets(source_name)
        self.available_sources = tuple(
            redact_secrets(item) for item in available_sources
        )
        super().__init__(
            redact_secrets(message),
            code=code,
            diagnostics=diagnostics,
        )


class CrossEnginePlanError(ValueError):
    """Raised when an execution plan cannot be produced or is denied."""

    def __init__(
        self,
        plan_or_message: SQLExecutionPlan | str,
        *,
        plan: SQLExecutionPlan | None = None,
    ) -> None:
        if isinstance(plan_or_message, SQLExecutionPlan):
            self.plan: SQLExecutionPlan | None = plan_or_message
            message = plan_or_message.explain()
        else:
            self.plan = plan
            message = redact_secrets(plan_or_message)
        super().__init__(message)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _redact_json(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, str):
        return redact_secrets(value)
    if isinstance(value, Mapping):
        return {redact_secrets(str(k)): _redact_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_json(item) for item in value]
    return value


def _validate_non_negative_int(value: int | None, name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f'{name} must be a non-negative integer, got {value!r}')


def _validate_non_negative_float(value: float | None, name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f'{name} must be a non-negative finite number, got {value!r}')
    as_float = float(value)
    if not math.isfinite(as_float) or as_float < 0.0:
        raise ValueError(f'{name} must be a non-negative finite number, got {value!r}')


def _dedupe_strings(items: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            ordered.append(item)
    return tuple(ordered)


def default_cross_engine_policy() -> PlannerPolicy:
    """Return the fail-closed default policy for cross-engine SQL planning."""
    return PlannerPolicy(
        movement=MovementMode.DENY,
        allow_cross_region=False,
        allow_federation=True,
        allow_direct_streaming=True,
        allow_staging=True,
        bounded_local=BoundedLocalPolicy(enabled=False),
    )


# ---------------------------------------------------------------------------
# Public immutable models
# ---------------------------------------------------------------------------


class PlacementKind(StrEnum):
    """Execution placement outcome for one source or destination."""

    IN_PLACE = 'in_place'
    FEDERATED_READ = 'federated_read'
    STAGED_MOVE = 'staged_move'
    REJECTED = 'rejected'


@dataclass(frozen=True, slots=True, kw_only=True)
class SourceBindingPlan:
    """Resolved binding and placement decision for one declared source."""

    binding_name: str
    table_name: str
    conn_id: str
    engine: EngineKind
    dialect: AnalysisDialect | None
    sql_references: tuple[str, ...] = ()
    aliases: tuple[str, ...] = ()
    occurrence_count: int = 0
    placement: PlacementKind
    selected_route: TransferRouteKind | None = None
    selected_strategy: ExecutionStrategyKind | None = None
    movement_required: bool = False
    staging_route: StagingRoute | None = None
    federation_mappings: tuple[FederationMapping, ...] = ()
    federation_plan: FederatedSourcePlan | None = None
    fdw_plan: AlloyDBFDWPlan | None = None
    external_table_plan: ExternalTablePlan | None = None
    trino_catalog_plan: TrinoCatalogPlan | None = None
    local_duckdb_plan: LocalDuckDBSourcePlan | None = None
    reasons: tuple[str, ...] = ()
    used: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, 'engine', EngineKind(self.engine))
        object.__setattr__(self, 'placement', PlacementKind(self.placement))
        object.__setattr__(self, 'sql_references', tuple(self.sql_references))
        object.__setattr__(self, 'aliases', tuple(self.aliases))
        object.__setattr__(self, 'federation_mappings', tuple(self.federation_mappings))
        object.__setattr__(
            self,
            'reasons',
            tuple(redact_secrets(str(reason)) for reason in self.reasons),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'binding_name': self.binding_name,
            'table_name': self.table_name,
            'conn_id': self.conn_id,
            'engine': self.engine.value,
            'dialect': self.dialect,
            'sql_references': list(self.sql_references),
            'aliases': list(self.aliases),
            'occurrence_count': self.occurrence_count,
            'placement': self.placement.value,
            'selected_route': (
                self.selected_route.value if self.selected_route is not None else None
            ),
            'selected_strategy': (
                self.selected_strategy.value
                if self.selected_strategy is not None
                else None
            ),
            'movement_required': self.movement_required,
            'staging_route': (
                self.staging_route.to_dict() if self.staging_route is not None else None
            ),
            'federation_mappings': [
                mapping.to_dict() for mapping in self.federation_mappings
            ],
            'federation_plan': (
                self.federation_plan.to_dict()
                if self.federation_plan is not None
                else None
            ),
            'fdw_plan': (
                self.fdw_plan.to_dict() if self.fdw_plan is not None else None
            ),
            'external_table_plan': (
                self.external_table_plan.to_dict()
                if self.external_table_plan is not None
                else None
            ),
            'trino_catalog_plan': (
                self.trino_catalog_plan.to_dict()
                if self.trino_catalog_plan is not None
                else None
            ),
            'local_duckdb_plan': (
                self.local_duckdb_plan.to_dict()
                if self.local_duckdb_plan is not None
                else None
            ),
            'reasons': list(self.reasons),
            'used': self.used,
        })


@dataclass(frozen=True, slots=True, kw_only=True)
class DestinationWritePlan:
    """Placement and write-mode evaluation for an optional destination."""

    table_name: str
    conn_id: str
    engine: EngineKind
    write_mode: WriteModeKind | None = None
    placement: PlacementKind
    selected_route: TransferRouteKind | None = None
    selected_strategy: ExecutionStrategyKind | None = None
    movement_required: bool = False
    staging_route: StagingRoute | None = None
    external_table_plan: ExternalTablePlan | None = None
    reasons: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'engine', EngineKind(self.engine))
        object.__setattr__(self, 'placement', PlacementKind(self.placement))
        object.__setattr__(
            self,
            'reasons',
            tuple(redact_secrets(str(reason)) for reason in self.reasons),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'table_name': self.table_name,
            'conn_id': self.conn_id,
            'engine': self.engine.value,
            'write_mode': (
                self.write_mode.value if self.write_mode is not None else None
            ),
            'placement': self.placement.value,
            'selected_route': (
                self.selected_route.value if self.selected_route is not None else None
            ),
            'selected_strategy': (
                self.selected_strategy.value
                if self.selected_strategy is not None
                else None
            ),
            'movement_required': self.movement_required,
            'staging_route': (
                self.staging_route.to_dict() if self.staging_route is not None else None
            ),
            'external_table_plan': (
                self.external_table_plan.to_dict()
                if self.external_table_plan is not None
                else None
            ),
            'reasons': list(self.reasons),
        })


@dataclass(frozen=True, slots=True, kw_only=True)
class PlanDependencies:
    """Dependency summary extracted from the analyzed query and placements."""

    logical_sources: tuple[str, ...]
    physical_tables: tuple[str, ...]
    ctes: tuple[str, ...]
    unused_sources: tuple[str, ...]
    column_lineage_count: int = 0
    required_staging_buckets: tuple[str, ...] = ()
    required_federation_conn_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'logical_sources': list(self.logical_sources),
            'physical_tables': list(self.physical_tables),
            'ctes': list(self.ctes),
            'unused_sources': list(self.unused_sources),
            'column_lineage_count': self.column_lineage_count,
            'required_staging_buckets': list(self.required_staging_buckets),
            'required_federation_conn_ids': list(self.required_federation_conn_ids),
        })


@dataclass(frozen=True, slots=True, kw_only=True)
class StaticCostSummary:
    """Static route-profile and pushdown metrics without remote cost queries."""

    remote_cost_estimated: bool = False
    estimated_bytes_before: int | None = None
    estimated_bytes_after: int | None = None
    estimated_bytes_avoided: int | None = None
    columns_pruned: int = 0
    predicates_pushed: int = 0
    predicates_retained: int = 0
    route_profiles: tuple[dict[str, Any], ...] = ()
    notes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'route_profiles', tuple(self.route_profiles))
        object.__setattr__(
            self,
            'notes',
            tuple(redact_secrets(str(note)) for note in self.notes),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'remote_cost_estimated': self.remote_cost_estimated,
            'estimated_bytes_before': self.estimated_bytes_before,
            'estimated_bytes_after': self.estimated_bytes_after,
            'estimated_bytes_avoided': self.estimated_bytes_avoided,
            'columns_pruned': self.columns_pruned,
            'predicates_pushed': self.predicates_pushed,
            'predicates_retained': self.predicates_retained,
            'route_profiles': [dict(profile) for profile in self.route_profiles],
            'notes': list(self.notes),
        })


def _format_external_table_plan_summary(ext: ExternalTablePlan) -> str:
    ext_status = 'allowed' if ext.is_allowed else 'rejected'
    ext_parts = [
        f'status={ext_status}',
        f'relation_kind={ext.relation_kind.value}',
        f'access={ext.access_delegation.value}',
        f'avoids_load_job={ext.avoids_load_job}',
        f'is_temporary={ext.is_temporary}',
    ]
    if ext.temp_table_name is not None:
        ext_parts.append(f'temp_table={ext.temp_table_name}')
    if ext.connection is not None:
        ext_parts.append(f'connection={ext.connection.resource_name}')
    if ext.hive_pruning is not None and ext.hive_pruning.partition_keys:
        ext_parts.append(f'hive_keys={",".join(ext.hive_pruning.partition_keys)}')
    if ext.hive_pruning is not None and ext.hive_pruning.pruned_partition_keys:
        ext_parts.append(
            f'hive_pruned={",".join(ext.hive_pruning.pruned_partition_keys)}'
        )
    return ' '.join(ext_parts)


def _append_source_plan_lines(parts: list[str], source: SourceBindingPlan) -> None:
    if source.federation_plan is not None:
        fed = source.federation_plan
        fed_status = 'allowed' if fed.is_allowed else 'rejected'
        fed_type = fed.source_type.value if fed.source_type is not None else 'unknown'
        fed_conn = (
            fed.connection.resource_name if fed.connection is not None else 'none'
        )
        parts.append(
            f'    federation_plan: status={fed_status} source_type={fed_type} '
            f'connection={fed_conn} pushed={len(fed.pushed_predicates)} '
            f'retained={len(fed.retained_predicates)} '
            f'provisions_iam={fed.provisions_iam}'
        )
    if source.fdw_plan is not None:
        fdw = source.fdw_plan
        fdw_status = 'allowed' if fdw.is_allowed else 'rejected'
        fdw_ext = fdw.extension or 'none'
        fdw_ref = fdw.foreign_table_ref_sql or 'none'
        parts.append(
            f'    fdw_plan: status={fdw_status} extension={fdw_ext} '
            f'foreign_table_ref={fdw_ref} '
            f'pushed={len(fdw.pushed_predicates)} '
            f'retained={len(fdw.retained_predicates)} '
            f'provisions_extensions={fdw.provisions_extensions} '
            f'provisions_iam={fdw.provisions_iam}'
        )
    if source.external_table_plan is not None:
        summary = _format_external_table_plan_summary(source.external_table_plan)
        parts.append(f'    external_table_plan: {summary}')
    if source.trino_catalog_plan is not None:
        trino = source.trino_catalog_plan
        trino_status = 'allowed' if trino.is_allowed else 'rejected'
        parts.append(
            f'    trino_catalog_plan: status={trino_status} '
            f'trino_conn_id={trino.trino_conn_id} '
            f'catalog={trino.catalog or "none"} '
            f'qualified_table={trino.qualified_table_sql or "none"}'
        )
    if source.local_duckdb_plan is not None:
        duck = source.local_duckdb_plan
        duck_status = 'allowed' if duck.is_allowed else 'rejected'
        parts.append(
            f'    local_duckdb_plan: status={duck_status} '
            f'file_format={duck.file_format or "none"} '
            f'approved_paths={len(duck.approved_paths)} '
            f'implicit_downloads_allowed={duck.implicit_downloads_allowed}'
        )


def _format_source_line(source: SourceBindingPlan) -> str:
    route = source.selected_route.value if source.selected_route is not None else 'none'
    strategy = (
        f' strategy={source.selected_strategy.value}'
        if source.selected_strategy is not None
        else ''
    )
    status = 'used' if source.used else 'unused'
    parts = [
        f'  - {source.binding_name} ({source.table_name}, '
        f'conn={source.conn_id}, engine={source.engine.value}, '
        f'{status}): placement={source.placement.value} '
        f'route={route}{strategy} movement={source.movement_required}'
    ]
    if source.staging_route is not None:
        parts.append(
            f'    staging: {source.staging_route.scheme}://{source.staging_route.bucket}'
        )
    if source.federation_mappings:
        ids = ', '.join(m.federation_conn_id for m in source.federation_mappings)
        parts.append(f'    federation: {ids}')
    _append_source_plan_lines(parts, source)
    parts.extend(f'    reason: {reason}' for reason in source.reasons)
    return '\n'.join(parts)


@dataclass(frozen=True, slots=True, kw_only=True)
class SQLExecutionPlan:
    """Offline execution, placement, and optimization plan for a SQL query."""

    is_allowed: bool
    authored_dialect: AnalysisDialect
    execution_dialect: AnalysisDialect
    execution_engine: EngineKind
    execution_conn_id: str | None
    sql_status: SQLStatus = 'static'
    original_sql: str
    executable_sql: str | None
    source_bindings: tuple[SourceBindingPlan, ...]
    destination: DestinationWritePlan | None = None
    dependencies: PlanDependencies
    dialect_guard: DialectGuardResult
    optimization: QueryOptimizationPlan | None = None
    static_cost: StaticCostSummary
    fingerprint: ExecutionPlanFingerprint
    reasons: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    remote_facts_used: bool = False
    remote_cost_estimated: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, 'execution_engine', EngineKind(self.execution_engine))
        object.__setattr__(self, 'source_bindings', tuple(self.source_bindings))
        object.__setattr__(
            self,
            'reasons',
            tuple(redact_secrets(str(reason)) for reason in self.reasons),
        )
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(str(warning)) for warning in self.warnings),
        )

    @property
    def requires_movement(self) -> bool:
        """Return True if any used source or destination requires physical movement."""
        source_moves = any(
            src.used and src.movement_required for src in self.source_bindings
        )
        dst_moves = self.destination is not None and self.destination.movement_required
        return source_moves or dst_moves

    @property
    def moved_sources(self) -> tuple[str, ...]:
        """Return logical binding names of used sources requiring physical movement."""
        return tuple(
            src.binding_name
            for src in self.source_bindings
            if src.used and src.movement_required
        )

    def require_allowed(self) -> SQLExecutionPlan:
        """Return ``self`` when allowed or raise :class:`CrossEnginePlanError`."""
        if not self.is_allowed:
            raise CrossEnginePlanError(self)
        return self

    def explain(self) -> str:
        """Return a deterministic, human-readable, secret-redacted explanation."""
        status = 'ALLOWED' if self.is_allowed else 'DENIED'
        conn_label = self.execution_conn_id or 'unspecified'
        lines = [
            f'Execution plan: {status}',
            (
                f'Engine: {self.execution_engine.value} (conn={conn_label}, '
                f'authored={self.authored_dialect}, execution={self.execution_dialect})'
            ),
            f'SQL status: {self.sql_status}',
            f'Fingerprint: {self.fingerprint.versioned_digest}',
            (
                f'Movement required: {self.requires_movement} '
                f'(remote_facts_used={self.remote_facts_used}, '
                f'remote_cost_estimated={self.remote_cost_estimated})'
            ),
            'Sources:',
            *(_format_source_line(src) for src in self.source_bindings),
        ]
        if self.destination is not None:
            dst = self.destination
            route = (
                dst.selected_route.value if dst.selected_route is not None else 'none'
            )
            mode = dst.write_mode.value if dst.write_mode is not None else 'none'
            lines.append(
                f'Destination: {dst.table_name} (conn={dst.conn_id}, '
                f'engine={dst.engine.value}, mode={mode}): '
                f'placement={dst.placement.value} route={route} '
                f'movement={dst.movement_required}'
            )
            if dst.external_table_plan is not None:
                summary = _format_external_table_plan_summary(dst.external_table_plan)
                lines.append(f'  external_table_plan: {summary}')
            lines.extend(f'  reason: {reason}' for reason in dst.reasons)
        lines.append(
            f'Dialect guard: {self.dialect_guard.status.value} '
            f'(safe={self.dialect_guard.is_safe})'
        )
        if self.optimization is not None:
            metrics = self.optimization.metrics
            lines.append(
                f'Optimization: modified={self.optimization.modified} '
                f'pruned={metrics.total_pruned_columns} '
                f'pushed={metrics.predicates_pushed} '
                f'retained={metrics.predicates_retained}'
            )
        lines.append(
            f'Static cost: remote_cost_estimated={self.static_cost.remote_cost_estimated} '
            f'bytes_avoided={self.static_cost.estimated_bytes_avoided}'
        )
        lines.extend(f'Reason: {reason}' for reason in self.reasons)
        lines.extend(f'Warning: {warning}' for warning in self.warnings)
        if self.executable_sql is not None:
            lines.append(f'Executable SQL: {redact_secrets(self.executable_sql)}')
        return redact_secrets('\n'.join(lines))

    def __str__(self) -> str:
        return self.explain()

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'is_allowed': self.is_allowed,
            'authored_dialect': self.authored_dialect,
            'execution_dialect': self.execution_dialect,
            'execution_engine': self.execution_engine.value,
            'execution_conn_id': self.execution_conn_id,
            'sql_status': self.sql_status,
            'original_sql': redact_secrets(self.original_sql),
            'executable_sql': (
                redact_secrets(self.executable_sql)
                if self.executable_sql is not None
                else None
            ),
            'requires_movement': self.requires_movement,
            'moved_sources': list(self.moved_sources),
            'source_bindings': [src.to_dict() for src in self.source_bindings],
            'destination': (
                self.destination.to_dict() if self.destination is not None else None
            ),
            'dependencies': self.dependencies.to_dict(),
            'dialect_guard': self.dialect_guard.to_dict(),
            'optimization': (
                self.optimization.to_dict() if self.optimization is not None else None
            ),
            'static_cost': self.static_cost.to_dict(),
            'fingerprint': self.fingerprint.to_dict(),
            'reasons': list(self.reasons),
            'warnings': list(self.warnings),
            'remote_facts_used': self.remote_facts_used,
            'remote_cost_estimated': self.remote_cost_estimated,
        })


@dataclass(frozen=True, slots=True, kw_only=True)
class CrossEnginePlanRequest:
    """Inputs for offline cross-engine SQL binding and execution planning."""

    sql: str
    sources: Mapping[str, Table]
    execution_engine: str | ConnectorCapabilities | Table
    destination: Table | None = None
    authored_dialect: str | None = None
    execution_dialect: str | None = None
    write_mode: WriteMode | WriteModeKind | str | None = None
    planner_policy: PlannerPolicy | None = None
    dialect_policy: DialectTranslationPolicy | None = None
    pushdown_options: PushdownOptions | None = None
    schemas: SchemaCatalogInput | None = None
    source_stats: Mapping[str, TableStatistics] | None = None
    endpoint_capabilities: Mapping[str, ConnectorCapabilities] = field(
        default_factory=dict
    )
    staging_routes: tuple[StagingRoute, ...] = ()
    federation_mappings: tuple[FederationMapping, ...] = ()
    external_tables: Mapping[str, ExternalTableSpec] = field(default_factory=dict)
    alloydb_foreign_tables: Mapping[str, ForeignTableMetadata] = field(
        default_factory=dict
    )
    destination_external_table: ExternalTableSpec | None = None
    trino_catalogs: Mapping[str, TrinoCatalogMapping] = field(default_factory=dict)
    local_file_sources: Mapping[str, LocalFileSource] = field(default_factory=dict)
    duckdb_policy: DuckDBExecutionPolicy | None = None
    dry_run: bool = False
    strict_dialect: bool = False
    definition_digest: str | None = None
    module_checker: Callable[[str], bool] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'endpoint_capabilities',
            MappingProxyType(dict(self.endpoint_capabilities)),
        )
        object.__setattr__(self, 'staging_routes', tuple(self.staging_routes))
        object.__setattr__(self, 'federation_mappings', tuple(self.federation_mappings))
        object.__setattr__(
            self,
            'external_tables',
            MappingProxyType(dict(self.external_tables)),
        )
        object.__setattr__(
            self,
            'alloydb_foreign_tables',
            MappingProxyType(dict(self.alloydb_foreign_tables)),
        )
        object.__setattr__(
            self,
            'trino_catalogs',
            MappingProxyType(dict(self.trino_catalogs)),
        )
        object.__setattr__(
            self,
            'local_file_sources',
            MappingProxyType(dict(self.local_file_sources)),
        )


# ---------------------------------------------------------------------------
# Separate optional remote cost estimation
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class SourceCostEstimate:
    """Remote cost estimate for one logical source binding."""

    binding_name: str
    conn_id: str
    estimated_bytes_scanned: int | None = None
    estimated_rows: int | None = None
    estimated_cost_usd: float | None = None
    raw_metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _validate_non_negative_int(
            self.estimated_bytes_scanned, 'estimated_bytes_scanned'
        )
        _validate_non_negative_int(self.estimated_rows, 'estimated_rows')
        _validate_non_negative_float(self.estimated_cost_usd, 'estimated_cost_usd')
        object.__setattr__(
            self, 'raw_metadata', MappingProxyType(dict(self.raw_metadata))
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'binding_name': self.binding_name,
            'conn_id': self.conn_id,
            'estimated_bytes_scanned': self.estimated_bytes_scanned,
            'estimated_rows': self.estimated_rows,
            'estimated_cost_usd': self.estimated_cost_usd,
            'raw_metadata': dict(self.raw_metadata),
        })


@dataclass(frozen=True, slots=True, kw_only=True)
class RemoteCostEstimate:
    """Provider-supplied remote cost estimate bound to a specific plan digest."""

    plan_digest: str
    provider: str
    total_estimated_bytes: int | None = None
    total_estimated_rows: int | None = None
    total_estimated_cost_usd: float | None = None
    sources: tuple[SourceCostEstimate, ...] = ()
    notes: tuple[str, ...] = ()
    raw_explain: str | None = None

    def __post_init__(self) -> None:
        _validate_non_negative_int(self.total_estimated_bytes, 'total_estimated_bytes')
        _validate_non_negative_int(self.total_estimated_rows, 'total_estimated_rows')
        _validate_non_negative_float(
            self.total_estimated_cost_usd, 'total_estimated_cost_usd'
        )
        object.__setattr__(self, 'sources', tuple(self.sources))
        object.__setattr__(
            self,
            'notes',
            tuple(redact_secrets(str(note)) for note in self.notes),
        )

    def explain(self) -> str:
        """Return a human-readable, secret-redacted summary of the estimate."""
        lines = [
            f'Remote cost estimate: provider={redact_secrets(self.provider)} '
            f'plan_digest={redact_secrets(self.plan_digest)}',
            (
                f'Totals: bytes={self.total_estimated_bytes} '
                f'rows={self.total_estimated_rows} '
                f'cost_usd={self.total_estimated_cost_usd}'
            ),
        ]
        lines.extend(
            f'  - {source.binding_name} (conn={source.conn_id}): '
            f'bytes={source.estimated_bytes_scanned} '
            f'rows={source.estimated_rows} '
            f'cost_usd={source.estimated_cost_usd}'
            for source in self.sources
        )
        lines.extend(f'Note: {note}' for note in self.notes)
        if self.raw_explain is not None:
            lines.append(f'Raw explain: {redact_secrets(self.raw_explain)}')
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'plan_digest': self.plan_digest,
            'provider': self.provider,
            'total_estimated_bytes': self.total_estimated_bytes,
            'total_estimated_rows': self.total_estimated_rows,
            'total_estimated_cost_usd': self.total_estimated_cost_usd,
            'sources': [source.to_dict() for source in self.sources],
            'notes': list(self.notes),
            'raw_explain': self.raw_explain,
        })


class RemoteCostEstimator(Protocol):
    """Protocol for opt-in remote query cost estimators."""

    def estimate(self, plan: SQLExecutionPlan) -> RemoteCostEstimate:
        """Return a remote cost estimate bound to ``plan.fingerprint.digest``."""
        ...


def estimate_plan_cost(
    plan: SQLExecutionPlan,
    *,
    estimator: RemoteCostEstimator,
) -> RemoteCostEstimate:
    """Invoke an opt-in remote cost estimator and verify its plan digest."""
    estimate = estimator.estimate(plan)
    expected = plan.fingerprint.digest
    if estimate.plan_digest != expected:
        raise ValueError(
            f'Remote cost estimate plan_digest {redact_secrets(estimate.plan_digest)!r} '
            f'does not match plan fingerprint digest {expected!r}'
        )
    return estimate


# ---------------------------------------------------------------------------
# Offline engine, dialect, and schema helpers
# ---------------------------------------------------------------------------


def _engine_to_dialect(engine: EngineKind) -> AnalysisDialect | None:
    if engine in {
        EngineKind.POSTGRES,
        EngineKind.ALLOYDB,
        EngineKind.TRINO,
        EngineKind.DUCKDB,
    }:
        return 'postgres'
    if engine is EngineKind.BIGQUERY:
        return 'bigquery'
    return None


def _infer_table_engine(
    table: Table,
    endpoint_caps: ConnectorCapabilities | None,
) -> EngineKind:
    if table.db_type is not None and table.db_type in _DB_TYPE_ENGINE_MAP:
        return _DB_TYPE_ENGINE_MAP[table.db_type]
    if endpoint_caps is not None and endpoint_caps.engine is not EngineKind.UNKNOWN:
        return endpoint_caps.engine
    if table.project:
        return EngineKind.BIGQUERY
    return EngineKind.UNKNOWN


def _describe_table_offline(
    table: Table,
    *,
    endpoint_capabilities: Mapping[str, ConnectorCapabilities],
    module_checker: Callable[[str], bool] | None,
) -> EffectiveCapabilities:
    connector = endpoint_capabilities.get(table.conn_id)
    inferred = _infer_table_engine(table, connector)
    if (
        connector is None
        and table.db_type is None
        and inferred is not EngineKind.UNKNOWN
    ):
        connector = ConnectorCapabilities(conn_id=table.conn_id, engine=inferred)
    return describe_table_capabilities(
        table,
        connector=connector,
        check_provider=True,
        resolve_remote=False,
        module_checker=module_checker,
    )


def _resolve_string_execution_engine(
    raw: str,
    request: CrossEnginePlanRequest,
) -> tuple[EffectiveCapabilities, str | None]:
    from airsql.analysis.types import UnsupportedDialectError  # noqa: PLC0415

    stripped = raw.strip()
    if stripped in request.endpoint_capabilities:
        caps = describe_connection(
            request.endpoint_capabilities[stripped],
            check_provider=True,
            resolve_remote=False,
            module_checker=request.module_checker,
        )
        if caps.engine_kind is EngineKind.UNKNOWN:
            raise UnsupportedDialectError(
                f'Execution connection {stripped!r} has unknown engine',
                dialect=stripped,
            )
        return caps, caps.conn_id

    engine = _ENGINE_ALIASES.get(stripped.lower())
    if engine is None:
        raise UnsupportedDialectError(
            f'Unsupported execution engine or dialect: {raw!r}',
            dialect=raw,
        )
    adopted = _adopt_matching_conn_caps(engine, request)
    if adopted is not None:
        return adopted, adopted.conn_id
    synthetic = describe_connection(
        ConnectorCapabilities(
            conn_id=f'__execution_{engine.value}__',
            engine=engine,
        ),
        check_provider=True,
        resolve_remote=False,
        module_checker=request.module_checker,
    )
    return synthetic, None


def _adopt_matching_conn_caps(
    engine: EngineKind,
    request: CrossEnginePlanRequest,
) -> EffectiveCapabilities | None:
    if request.destination is not None:
        dst_caps = _describe_table_offline(
            request.destination,
            endpoint_capabilities=request.endpoint_capabilities,
            module_checker=request.module_checker,
        )
        if dst_caps.engine_kind is engine:
            return dst_caps
    matching: dict[str, EffectiveCapabilities] = {}
    for table in request.sources.values():
        src_caps = _describe_table_offline(
            table,
            endpoint_capabilities=request.endpoint_capabilities,
            module_checker=request.module_checker,
        )
        if src_caps.engine_kind is engine:
            matching.setdefault(src_caps.conn_id, src_caps)
    if len(matching) == _SINGLE_MATCH:
        return next(iter(matching.values()))
    return None


def _resolve_execution_engine(
    request: CrossEnginePlanRequest,
) -> tuple[EffectiveCapabilities, str | None]:
    from airsql.analysis.types import UnsupportedDialectError  # noqa: PLC0415
    from airsql.table import Table  # noqa: PLC0415

    target = request.execution_engine
    if isinstance(target, str):
        return _resolve_string_execution_engine(target, request)
    if isinstance(target, ConnectorCapabilities):
        caps = describe_connection(
            target,
            check_provider=True,
            resolve_remote=False,
            module_checker=request.module_checker,
        )
        if caps.engine_kind is EngineKind.UNKNOWN:
            raise UnsupportedDialectError(
                f'Execution connector {target.conn_id!r} has unknown engine',
                dialect=target.conn_id,
            )
        return caps, caps.conn_id
    if isinstance(target, Table):
        caps = _describe_table_offline(
            target,
            endpoint_capabilities=request.endpoint_capabilities,
            module_checker=request.module_checker,
        )
        if caps.engine_kind is EngineKind.UNKNOWN:
            raise UnsupportedDialectError(
                f'Execution table {target.table_name!r} has unknown engine',
                dialect=target.conn_id,
            )
        return caps, caps.conn_id
    raise UnsupportedDialectError(
        f'Unsupported execution_engine specification: {type(target).__name__}',
        dialect=str(target),
    )


def _resolve_dialects(
    request: CrossEnginePlanRequest,
    execution_caps: EffectiveCapabilities,
) -> tuple[AnalysisDialect, AnalysisDialect]:
    from airsql.analysis._adapter import normalize_dialect  # noqa: PLC0415
    from airsql.analysis.types import UnsupportedDialectError  # noqa: PLC0415

    inferred_exec = _engine_to_dialect(execution_caps.engine_kind)
    raw_exec = request.execution_dialect or inferred_exec
    if raw_exec is None:
        raise UnsupportedDialectError(
            f'Cannot infer execution dialect for engine '
            f'{execution_caps.engine_kind.value!r}',
            dialect=execution_caps.engine_kind.value,
        )
    execution_dialect = normalize_dialect(raw_exec)
    raw_authored = request.authored_dialect or execution_dialect
    authored_dialect = normalize_dialect(raw_authored)
    return authored_dialect, execution_dialect


def _validate_and_index_sources(
    sources: Mapping[str, Table],
    *,
    authored_dialect: AnalysisDialect,
    execution_dialect: AnalysisDialect,
) -> dict[str, TableIdentifier]:
    from airsql.table import Table  # noqa: PLC0415

    if not isinstance(sources, Mapping) or not sources:
        raise ValueError(
            'sources must be a non-empty mapping of binding names to Table'
        )
    parsed_authored: dict[str, TableIdentifier] = {}
    for name, table in sources.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError('source binding names must be non-empty strings')
        if not isinstance(table, Table):
            raise TypeError(
                f'source {name!r} must be a Table instance, got {type(table).__name__}'
            )
        parsed_authored[name] = TableIdentifier.parse(name, dialect=authored_dialect)
    _check_binding_collisions(parsed_authored, dialect=authored_dialect)
    if execution_dialect != authored_dialect:
        parsed_exec = {
            name: TableIdentifier.parse(name, dialect=execution_dialect)
            for name in sources
        }
        _check_binding_collisions(parsed_exec, dialect=execution_dialect)
    return parsed_authored


def _check_binding_collisions(
    parsed: Mapping[str, TableIdentifier],
    *,
    dialect: AnalysisDialect,
) -> None:
    seen: dict[tuple[str | None, str | None, str], list[str]] = {}
    for name, identifier in parsed.items():
        key = identifier.normalized_key(dialect)
        seen.setdefault(key, []).append(name)
    for names in seen.values():
        if len(names) > _SINGLE_MATCH:
            raise AmbiguousSourceBindingError(
                f'Source binding names collide in {dialect!r} dialect: '
                f'{", ".join(names)}',
                source_name=names[0],
                candidates=tuple(names),
            )


def _check_logical_physical_collisions(
    sources: Mapping[str, Table],
    parsed_bindings: Mapping[str, TableIdentifier],
    source_dialects: Mapping[str, AnalysisDialect | None],
    *,
    dialect: AnalysisDialect,
) -> None:
    physical_keys: dict[str, tuple[str | None, str | None, str]] = {}
    for other, other_table in sources.items():
        phys_id = _safe_table_identifier(
            other_table,
            table_dialect=source_dialects.get(other),
            query_dialect=dialect,
        )
        if phys_id is not None:
            physical_keys[other] = phys_id.normalized_key(dialect)
    for name, ident in parsed_bindings.items():
        logical_key = ident.normalized_key(dialect)
        is_unqualified = logical_key[0] is None and logical_key[1] is None
        for other, phys_key in physical_keys.items():
            if other == name:
                continue
            if logical_key == phys_key or (
                is_unqualified and logical_key[2] == phys_key[2]
            ):
                raise AmbiguousSourceBindingError(
                    f'Source binding {name!r} collides with physical table of '
                    f'source {other!r} in {dialect!r} dialect',
                    source_name=name,
                    candidates=(name, other),
                )


def _safe_table_identifier(
    table: Table,
    *,
    table_dialect: AnalysisDialect | None,
    query_dialect: AnalysisDialect,
) -> TableIdentifier | None:
    try:
        return TableIdentifier.from_table(table, dialect=table_dialect or query_dialect)
    except ValueError:
        try:
            return TableIdentifier.from_table(table, dialect=query_dialect)
        except ValueError:
            return None


def _quote_column_name(
    name: str,
    *,
    quoted: bool,
    dialect: AnalysisDialect,
) -> str:
    if not quoted:
        return name
    quote = _DIALECT_QUOTE_CHARS[dialect]
    escaped = name.replace(quote, quote + quote) if quote == '"' else name
    return f'{quote}{escaped}{quote}'


def _select_analysis_schema(
    expanded: Mapping[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]]
    | None,
    raw_sources: tuple[BoundSource, ...],
    *,
    dialect: AnalysisDialect,
) -> tuple[
    dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] | None,
    list[str],
]:
    if not expanded:
        return None, []
    by_key = {
        (
            ident.normalized_key(dialect)
            if isinstance(ident, TableIdentifier)
            else TableIdentifier.parse(ident, dialect=dialect).normalized_key(dialect)
        ): cols
        for ident, cols in expanded.items()
    }
    referenced: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {}
    depths: set[int] = set()
    for bound in raw_sources:
        key = bound.raw_identifier.normalized_key(dialect)
        cols = by_key.get(key)
        if cols is not None:
            referenced[bound.raw_identifier] = cols
            depths.add(len(bound.raw_identifier.parts))
    if not referenced:
        return None, []
    if len(depths) > _SINGLE_MATCH:
        return None, [
            'Referenced tables use mixed identifier nesting depths; '
            'SQLGlot schema qualification skipped for analyze_sql'
        ]
    return referenced, []


def _expand_schemas(
    schemas: SchemaCatalogInput | None,
    sources: Mapping[str, Table],
    parsed_bindings: Mapping[str, TableIdentifier],
    source_dialects: Mapping[str, AnalysisDialect | None],
    *,
    dialect: AnalysisDialect,
) -> dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] | None:
    if not schemas:
        return None
    from airsql.analysis._schema import NormalizedSchemaCatalog  # noqa: PLC0415

    catalog = NormalizedSchemaCatalog.from_input(schemas, dialect=dialect)
    if not catalog:
        return None
    logical_by_key = {
        ident.normalized_key(dialect): name for name, ident in parsed_bindings.items()
    }
    physical_by_key, binding_physical = _build_physical_key_index(
        sources, source_dialects, dialect=dialect
    )
    expanded: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {}
    for entry in catalog.tables:
        cols = {
            _quote_column_name(
                col_name,
                quoted=col_name in entry.quoted_columns,
                dialect=dialect,
            ): col_type
            for col_name, col_type in entry.columns
        }
        expanded[entry.identifier] = cols
        entry_key = entry.identifier.normalized_key(dialect)
        logical_name = logical_by_key.get(entry_key)
        if logical_name is not None:
            phys_id = binding_physical.get(logical_name)
            if phys_id is not None:
                expanded.setdefault(phys_id, cols)
        phys_matches = physical_by_key.get(entry_key, ())
        if len(phys_matches) == _SINGLE_MATCH:
            expanded.setdefault(parsed_bindings[phys_matches[0]], cols)
    return expanded


def _build_physical_key_index(
    sources: Mapping[str, Table],
    source_dialects: Mapping[str, AnalysisDialect | None],
    *,
    dialect: AnalysisDialect,
) -> tuple[
    dict[tuple[str | None, str | None, str], list[str]],
    dict[str, TableIdentifier],
]:
    by_key: dict[tuple[str | None, str | None, str], list[str]] = {}
    binding_physical: dict[str, TableIdentifier] = {}
    for name, table in sources.items():
        phys = _safe_table_identifier(
            table,
            table_dialect=source_dialects.get(name),
            query_dialect=dialect,
        )
        if phys is None:
            continue
        binding_physical[name] = phys
        by_key.setdefault(phys.normalized_key(dialect), []).append(name)
    return by_key, binding_physical


# ---------------------------------------------------------------------------
# Source matching & placement
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class _BindingAccumulator:
    sql_references: list[str]
    aliases: list[str]
    occurrence_count: int = 0


def _match_bound_source(
    bound: BoundSource,
    *,
    parsed_bindings: Mapping[str, TableIdentifier],
    physical_ids: Mapping[str, TableIdentifier | None],
    authored_dialect: AnalysisDialect,
) -> str:
    raw_key = bound.raw_identifier.normalized_key(authored_dialect)
    is_unqualified = raw_key[0] is None and raw_key[1] is None
    logical_matches = [
        name
        for name, ident in parsed_bindings.items()
        if ident.normalized_key(authored_dialect) == raw_key
    ]
    physical_matches: list[str] = []
    for name, phys in physical_ids.items():
        if phys is None:
            continue
        phys_key = phys.normalized_key(authored_dialect)
        if phys_key == raw_key or (is_unqualified and phys_key[2] == raw_key[2]):
            physical_matches.append(name)
    combined = list(dict.fromkeys([*logical_matches, *physical_matches]))
    if len(combined) > _SINGLE_MATCH:
        raise AmbiguousSourceBindingError(
            f'SQL table {bound.raw_identifier.qualified_name!r} matches multiple '
            f'sources: {", ".join(combined)}',
            source_name=bound.raw_identifier.qualified_name,
            candidates=tuple(combined),
        )
    if len(combined) == _SINGLE_MATCH:
        return combined[0]
    raise UnboundSourceError(
        f'SQL table {bound.raw_identifier.qualified_name!r} is not bound to any '
        f'declared source; available: {", ".join(parsed_bindings)}',
        source_name=bound.raw_identifier.qualified_name,
        available_sources=tuple(parsed_bindings),
    )


def _bind_analysis_sources(
    analysis: SQLAnalysisResult,
    *,
    sources: Mapping[str, Table],
    parsed_bindings: Mapping[str, TableIdentifier],
    source_dialects: Mapping[str, AnalysisDialect | None],
    authored_dialect: AnalysisDialect,
) -> dict[str, _BindingAccumulator]:
    physical_ids = {
        name: _safe_table_identifier(
            table,
            table_dialect=source_dialects.get(name),
            query_dialect=authored_dialect,
        )
        for name, table in sources.items()
    }
    accumulators = {
        name: _BindingAccumulator(sql_references=[], aliases=[]) for name in sources
    }
    for bound in analysis.sources:
        matched_name = _match_bound_source(
            bound,
            parsed_bindings=parsed_bindings,
            physical_ids=physical_ids,
            authored_dialect=authored_dialect,
        )
        acc = accumulators[matched_name]
        acc.occurrence_count += 1
        acc.sql_references.append(bound.raw_identifier.qualified_name)
        acc.aliases.append(bound.alias)
    return accumulators


def _rejection_messages(decision: ExecutionPlanDecision) -> tuple[str, ...]:
    messages = [
        redact_secrets(
            f'{candidate.route.value}: {reason.code.value}: {reason.message}'
        )
        for candidate in decision.rejected_candidates
        for reason in candidate.reasons
    ]
    return _dedupe_strings(messages) or ('No eligible route under active policy',)


def _try_transfer_strategy(
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    *,
    write_mode: WriteModeKind | None,
    request: CrossEnginePlanRequest,
    policy: PlannerPolicy,
) -> tuple[ExecutionStrategyKind | None, StagingRoute | None, tuple[str, ...]]:
    if (
        policy.movement is not MovementMode.ALLOW
        or write_mode is None
        or source_caps.engine_kind is EngineKind.UNKNOWN
        or target_caps.engine_kind is EngineKind.UNKNOWN
    ):
        return None, None, ()
    transfer_req = TransferRoutingRequest(
        source=source_caps,
        destination=target_caps,
        write_mode=write_mode,
        staging_routes=request.staging_routes,
        dry_run=request.dry_run,
    )
    routing = plan_transfer_execution(
        transfer_req,
        policy,
        module_checker=request.module_checker,
    )
    if (
        routing.selected_strategy is ExecutionStrategyKind.BOUNDED_GENERIC
        and not policy.bounded_local.enabled
    ):
        return None, None, ('Bounded local fallback is disabled by policy',)
    if routing.selected_strategy is None:
        return None, None, (routing.selection_reason,)
    return routing.selected_strategy, routing.selected_staging_route, ()


def _bounded_local_allowed(policy: PlannerPolicy) -> bool:
    return policy.bounded_local.enabled and policy.bounded_local.is_bounded


def _safe_parse_identifier(
    raw: str,
    dialect: AnalysisDialect,
) -> TableIdentifier | None:
    try:
        return TableIdentifier.parse(raw, dialect=dialect)
    except ValueError:
        return None


def _lookup_stats_by_normalized_key(
    source_stats: Mapping[str, TableStatistics],
    target_keys: set[tuple[str | None, str | None, str]],
    dialect: AnalysisDialect,
) -> TableStatistics | None:
    if not target_keys:
        return None
    for key, value in source_stats.items():
        parsed = _safe_parse_identifier(key, dialect)
        if parsed is not None and parsed.normalized_key(dialect) in target_keys:
            return value
    return None


def _lookup_source_stats(
    name: str,
    table: Table,
    source_stats: Mapping[str, TableStatistics] | None,
    *,
    src_dialect: AnalysisDialect | None,
) -> TableStatistics | None:
    if not source_stats:
        return None
    effective_dialect: AnalysisDialect = src_dialect or (
        'bigquery' if table.project is not None else 'postgres'
    )
    phys_id = _safe_table_identifier(
        table,
        table_dialect=src_dialect,
        query_dialect=effective_dialect,
    )
    candidates: list[str] = [name, table.table_name]
    if phys_id is not None:
        candidates.extend((phys_id.qualified_name, phys_id.name))
    lowered = (
        {key.lower(): value for key, value in source_stats.items()}
        if effective_dialect == 'postgres'
        else {}
    )
    for candidate in candidates:
        if candidate in source_stats:
            return source_stats[candidate]
        if lowered and candidate.lower() in lowered:
            return lowered[candidate.lower()]
    binding_id = _safe_parse_identifier(name, effective_dialect)
    target_keys = {
        ident.normalized_key(effective_dialect)
        for ident in (binding_id, phys_id)
        if ident is not None
    }
    return _lookup_stats_by_normalized_key(source_stats, target_keys, effective_dialect)


def _estimate_source_bytes(
    name: str,
    table: Table,
    stats: TableStatistics | None,
    optimization: QueryOptimizationPlan | None,
    *,
    src_dialect: AnalysisDialect | None,
) -> int | None:
    if optimization is not None and optimization.sources:
        matching = [opt for opt in optimization.sources if opt.binding_name == name]
        if not matching:
            effective_dialect: AnalysisDialect = src_dialect or (
                'bigquery' if table.project is not None else 'postgres'
            )
            phys_id = _safe_table_identifier(
                table,
                table_dialect=src_dialect,
                query_dialect=effective_dialect,
            )
            if phys_id is not None:
                target_key = phys_id.normalized_key(effective_dialect)
                matching = [
                    opt
                    for opt in optimization.sources
                    if opt.source.normalized_key(effective_dialect) == target_key
                ]
        if matching and all(opt.estimated_bytes_after is not None for opt in matching):
            return max(
                opt.estimated_bytes_after
                for opt in matching
                if opt.estimated_bytes_after is not None
            )
    return stats.total_bytes if stats is not None else None


def _evaluate_external_source_placement(
    common: Mapping[str, Any],
    *,
    name: str,
    spec: ExternalTableSpec,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
) -> tuple[SourceBindingPlan, bool]:
    if execution_caps.engine_kind is not EngineKind.BIGQUERY:
        return (
            SourceBindingPlan(
                **common,
                placement=PlacementKind.REJECTED,
                selected_route=None,
                movement_required=False,
                reasons=(
                    'BigQuery external/BigLake tables can only be read in place '
                    'on BigQuery',
                ),
            ),
            execution_caps.remote_facts_resolved,
        )
    from airsql.planner.external_tables import (  # noqa: PLC0415
        plan_bigquery_external_source,
    )

    ext_plan = plan_bigquery_external_source(
        binding_name=name,
        spec=spec,
        target_caps=execution_caps,
        policy=policy,
        optimization_plans=optimization.sources if optimization is not None else (),
        plan_digest=request.definition_digest,
    )
    if not ext_plan.is_allowed:
        ext_reasons = tuple(
            f'{r.code.value}: {r.message}'
            + (f' (remediation: {r.remediation})' if r.remediation else '')
            for r in ext_plan.rejections
        ) or ('BigQuery external/BigLake source plan rejected',)
        return (
            SourceBindingPlan(
                **common,
                placement=PlacementKind.REJECTED,
                selected_route=None,
                movement_required=False,
                external_table_plan=ext_plan,
                reasons=ext_reasons,
            ),
            execution_caps.remote_facts_resolved,
        )
    return (
        SourceBindingPlan(
            **common,
            placement=PlacementKind.IN_PLACE,
            selected_route=TransferRouteKind.SAME_ENGINE_SQL,
            selected_strategy=ExecutionStrategyKind.SAME_CONNECTION_SQL,
            movement_required=False,
            external_table_plan=ext_plan,
            reasons=(
                'BigQuery external/BigLake source read directly without load job',
            ),
        ),
        execution_caps.remote_facts_resolved,
    )


def _evaluate_trino_catalog_source_placement(
    common: Mapping[str, Any],
    *,
    name: str,
    source_table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
) -> tuple[SourceBindingPlan, bool]:
    from airsql.planner.trino_catalog import (  # noqa: PLC0415
        plan_trino_catalog_source,
    )

    mapping = request.trino_catalogs.get(name)
    trino_plan = plan_trino_catalog_source(
        binding_name=name,
        source_table=source_table,
        source_caps=src_caps,
        target_caps=execution_caps,
        mapping=mapping,
        policy=policy,
    )
    remote_facts = (
        src_caps.remote_facts_resolved or execution_caps.remote_facts_resolved
    )
    if not trino_plan.is_allowed:
        trino_reasons = tuple(
            f'{r.code.value}: {r.message}'
            + (f' (remediation: {r.remediation})' if r.remediation else '')
            for r in trino_plan.rejections
        ) or ('Trino catalog source plan rejected',)
        return (
            SourceBindingPlan(
                **common,
                placement=PlacementKind.REJECTED,
                selected_route=None,
                movement_required=False,
                trino_catalog_plan=trino_plan,
                reasons=trino_reasons,
            ),
            remote_facts,
        )
    return (
        SourceBindingPlan(
            **common,
            placement=PlacementKind.FEDERATED_READ,
            selected_route=TransferRouteKind.FEDERATED_QUERY,
            movement_required=False,
            federation_mappings=(
                (mapping.to_federation_mapping(),) if mapping is not None else ()
            ),
            trino_catalog_plan=trino_plan,
            reasons=(
                'Cross-engine read routed via approved Trino catalog mapping '
                '(no physical staging)',
            ),
        ),
        remote_facts,
    )


def _evaluate_local_duckdb_source_placement(
    common: Mapping[str, Any],
    *,
    name: str,
    source_table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
) -> tuple[SourceBindingPlan, bool]:
    from airsql.planner.local_duckdb import (  # noqa: PLC0415
        plan_local_duckdb_source,
    )

    src_dialect = _engine_to_dialect(src_caps.engine_kind)
    stats = _lookup_source_stats(
        name, source_table, request.source_stats, src_dialect=src_dialect
    )
    estimated_rows = stats.row_count if stats is not None else None
    estimated_bytes = _estimate_source_bytes(
        name,
        source_table,
        stats,
        optimization,
        src_dialect=src_dialect,
    )
    duckdb_plan = plan_local_duckdb_source(
        binding_name=name,
        source_caps=src_caps,
        target_caps=execution_caps,
        file_source=request.local_file_sources.get(name),
        duckdb_policy=request.duckdb_policy,
        planner_policy=policy,
        estimated_rows=estimated_rows,
        estimated_bytes=estimated_bytes,
    )
    remote_facts = (
        src_caps.remote_facts_resolved or execution_caps.remote_facts_resolved
    )
    if not duckdb_plan.is_allowed:
        duckdb_reasons = tuple(
            f'{r.code.value}: {r.message}'
            + (f' (remediation: {r.remediation})' if r.remediation else '')
            for r in duckdb_plan.rejections
        ) or ('Local DuckDB source plan rejected',)
        return (
            SourceBindingPlan(
                **common,
                placement=PlacementKind.REJECTED,
                selected_route=None,
                movement_required=False,
                local_duckdb_plan=duckdb_plan,
                reasons=duckdb_reasons,
            ),
            remote_facts,
        )
    return (
        SourceBindingPlan(
            **common,
            placement=PlacementKind.IN_PLACE,
            selected_route=TransferRouteKind.BOUNDED_LOCAL_FALLBACK,
            movement_required=False,
            local_duckdb_plan=duckdb_plan,
            reasons=(
                'Bounded local read over explicitly approved local file(s) '
                'in DuckDB (no implicit downloads)',
            ),
        ),
        remote_facts,
    )


def _evaluate_specialized_source_placement(
    common: Mapping[str, Any],
    *,
    name: str,
    table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
) -> tuple[SourceBindingPlan, bool] | None:
    if name in request.external_tables:
        return _evaluate_external_source_placement(
            common,
            name=name,
            spec=request.external_tables[name],
            execution_caps=execution_caps,
            policy=policy,
            request=request,
            optimization=optimization,
        )
    foreign_table = request.alloydb_foreign_tables.get(name)
    if foreign_table is not None:
        return _evaluate_fdw_source_placement(
            common,
            source_table=table,
            src_caps=src_caps,
            execution_caps=execution_caps,
            foreign_table=foreign_table,
            policy=policy,
            request=request,
            optimization=optimization,
        )
    if execution_caps.engine_kind is EngineKind.TRINO and (
        name in request.trino_catalogs or not src_caps.is_colocated_with(execution_caps)
    ):
        return _evaluate_trino_catalog_source_placement(
            common,
            name=name,
            source_table=table,
            src_caps=src_caps,
            execution_caps=execution_caps,
            policy=policy,
            request=request,
        )
    if execution_caps.engine_kind is EngineKind.DUCKDB:
        return _evaluate_local_duckdb_source_placement(
            common,
            name=name,
            source_table=table,
            src_caps=src_caps,
            execution_caps=execution_caps,
            policy=policy,
            request=request,
            optimization=optimization,
        )
    return None


def _evaluate_source_placement(
    name: str,
    table: Table,
    acc: _BindingAccumulator,
    *,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None = None,
) -> tuple[SourceBindingPlan, bool]:
    src_dialect = _engine_to_dialect(src_caps.engine_kind)
    used = acc.occurrence_count > 0
    common: dict[str, Any] = {
        'binding_name': name,
        'table_name': table.table_name,
        'conn_id': table.conn_id,
        'engine': src_caps.engine_kind,
        'dialect': src_dialect,
        'sql_references': _dedupe_strings(acc.sql_references),
        'aliases': _dedupe_strings(acc.aliases),
        'occurrence_count': acc.occurrence_count,
        'used': used,
    }
    if not used:
        return (
            SourceBindingPlan(
                **common,
                placement=PlacementKind.IN_PLACE,
                movement_required=False,
                reasons=('Source declared but not referenced in query',),
            ),
            False,
        )
    specialized = _evaluate_specialized_source_placement(
        common,
        name=name,
        table=table,
        src_caps=src_caps,
        execution_caps=execution_caps,
        policy=policy,
        request=request,
        optimization=optimization,
    )
    if specialized is not None:
        return specialized
    if src_caps.is_colocated_with(execution_caps):
        return (
            SourceBindingPlan(
                **common,
                placement=PlacementKind.IN_PLACE,
                selected_route=TransferRouteKind.SAME_ENGINE_SQL,
                selected_strategy=ExecutionStrategyKind.SAME_CONNECTION_SQL,
                movement_required=False,
                reasons=(
                    f'Colocated with execution engine ({execution_caps.conn_id})',
                ),
            ),
            src_caps.remote_facts_resolved,
        )
    stats = _lookup_source_stats(
        name, table, request.source_stats, src_dialect=src_dialect
    )
    estimated_rows = stats.row_count if stats is not None else None
    estimated_bytes = _estimate_source_bytes(
        name,
        table,
        stats,
        optimization,
        src_dialect=src_dialect,
    )
    decision = evaluate_execution_plan(
        ExecutionRequest(
            sources=(src_caps,),
            execution_engine=execution_caps,
            dry_run=request.dry_run,
            estimated_rows=estimated_rows,
            estimated_bytes=estimated_bytes,
            staging_routes=request.staging_routes,
            federation_mappings=request.federation_mappings,
        ),
        policy,
    )
    plan = _source_plan_from_decision(
        common,
        decision,
        source_table=table,
        src_caps=src_caps,
        execution_caps=execution_caps,
        policy=policy,
        request=request,
        optimization=optimization,
    )
    return plan, decision.remote_facts_used


_FEDERATION_STAGING_GUIDANCE = (
    'To use staging instead of federation, explicitly change policy to '
    'allow_federation=False with MovementMode.ALLOW and provide a staging route.'
)


def _matching_bq_external_mappings(
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    request: CrossEnginePlanRequest,
) -> tuple[FederationMapping, ...]:
    all_mappings = (
        *request.federation_mappings,
        *execution_caps.connector.federation_mappings,
        *src_caps.connector.federation_mappings,
    )
    return tuple(
        mapping
        for mapping in all_mappings
        if mapping.source_conn_id == src_caps.conn_id
        and mapping.target_conn_id == execution_caps.conn_id
        and mapping.mechanism is FederationMechanism.BIGQUERY_EXTERNAL_QUERY
    )


def _lookup_source_schema(
    binding_name: str,
    table: Table,
    schemas: SchemaCatalogInput | None,
    *,
    src_dialect: AnalysisDialect | None,
) -> Mapping[str, str] | None:
    if not schemas:
        return None
    from airsql.analysis._schema import NormalizedSchemaCatalog  # noqa: PLC0415

    effective_dialect: AnalysisDialect = src_dialect or 'postgres'
    catalog = NormalizedSchemaCatalog.from_input(schemas, dialect=effective_dialect)
    if not catalog:
        return None
    target_keys: set[tuple[str | None, str | None, str]] = set()
    binding_id = _safe_parse_identifier(binding_name, effective_dialect)
    phys_id = _safe_table_identifier(
        table,
        table_dialect=src_dialect,
        query_dialect=effective_dialect,
    )
    for ident in (binding_id, phys_id):
        if ident is None:
            continue
        target_keys.add(ident.normalized_key(effective_dialect))
        if ident.schema is None:
            target_keys.add(
                ident.with_defaults(default_schema='public').normalized_key(
                    effective_dialect
                )
            )
    for entry in catalog.tables:
        if entry.identifier.normalized_key(effective_dialect) in target_keys:
            return dict(entry.columns)
        if entry.identifier.schema is None:
            default_key = entry.identifier.with_defaults(
                default_schema='public'
            ).normalized_key(effective_dialect)
            if default_key in target_keys:
                return dict(entry.columns)
    return None


def _select_bq_federation_mapping(
    candidate: CandidateEvaluation | None,
    route: TransferRouteKind | None,
    *,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
) -> FederationMapping | None:
    if route is TransferRouteKind.FEDERATED_QUERY and candidate is not None:
        bq_candidates = tuple(
            mapping
            for mapping in candidate.federation_mappings
            if mapping.mechanism is FederationMechanism.BIGQUERY_EXTERNAL_QUERY
        )
        if bq_candidates:
            return bq_candidates[0]
    if not policy.allow_federation:
        return None
    explicit_bq = _matching_bq_external_mappings(src_caps, execution_caps, request)
    if not explicit_bq:
        return None
    approved = tuple(mapping for mapping in explicit_bq if mapping.approved)
    return approved[0] if approved else explicit_bq[0]


def _evaluate_bq_federation_plan(
    *,
    binding_name: str,
    source_table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    mapping: FederationMapping,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
) -> FederatedSourcePlan:
    from airsql.planner.federation import (  # noqa: PLC0415
        plan_bigquery_federated_source,
    )

    src_dialect = _engine_to_dialect(src_caps.engine_kind)
    source_schema = _lookup_source_schema(
        binding_name,
        source_table,
        request.schemas,
        src_dialect=src_dialect,
    )
    opt_plans = optimization.sources if optimization is not None else ()
    return plan_bigquery_federated_source(
        binding_name=binding_name,
        source_table=source_table,
        source_caps=src_caps,
        target_caps=execution_caps,
        mapping=mapping,
        policy=policy,
        source_schema=source_schema,
        optimization_plans=opt_plans,
    )


def _apply_bq_federation_plan(
    common: Mapping[str, Any],
    candidate: CandidateEvaluation | None,
    route: TransferRouteKind | None,
    *,
    mapping: FederationMapping,
    fed_plan: FederatedSourcePlan,
) -> SourceBindingPlan | None:
    if not fed_plan.is_allowed:
        fed_reasons: list[str] = []
        for rejection in fed_plan.rejections:
            suffix = (
                f' (remediation: {rejection.remediation})'
                if rejection.remediation
                else ''
            )
            fed_reasons.append(f'{rejection.code.value}: {rejection.message}{suffix}')
        if not fed_reasons:
            fed_reasons.append('BigQuery EXTERNAL_QUERY federation plan rejected')
        fed_reasons.append(_FEDERATION_STAGING_GUIDANCE)
        return SourceBindingPlan(
            **common,
            placement=PlacementKind.REJECTED,
            selected_route=None,
            movement_required=False,
            federation_mappings=(mapping,),
            federation_plan=fed_plan,
            reasons=tuple(fed_reasons),
        )
    if route is TransferRouteKind.FEDERATED_QUERY and candidate is not None:
        return SourceBindingPlan(
            **common,
            placement=PlacementKind.FEDERATED_READ,
            selected_route=route,
            movement_required=False,
            federation_mappings=candidate.federation_mappings,
            federation_plan=fed_plan,
            reasons=(
                'Cross-engine read satisfied via approved BigQuery EXTERNAL_QUERY '
                'federation plan (no physical staging/copy)',
            ),
        )
    return None


_FDW_MECHANISMS: frozenset[FederationMechanism] = frozenset({
    FederationMechanism.BIGQUERY_FDW,
    FederationMechanism.POSTGRES_FDW,
})


def _matching_fdw_mappings(
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    request: CrossEnginePlanRequest,
) -> tuple[FederationMapping, ...]:
    all_mappings = (
        *request.federation_mappings,
        *execution_caps.connector.federation_mappings,
        *src_caps.connector.federation_mappings,
    )
    return tuple(
        mapping
        for mapping in all_mappings
        if mapping.source_conn_id == src_caps.conn_id
        and mapping.target_conn_id == execution_caps.conn_id
        and mapping.mechanism in _FDW_MECHANISMS
    )


def _pick_fdw_mapping_for_foreign_table(
    foreign_table: ForeignTableMetadata,
    *,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    request: CrossEnginePlanRequest,
) -> FederationMapping | None:
    candidates = _matching_fdw_mappings(src_caps, execution_caps, request)
    if not candidates:
        return None
    ext = foreign_table.extension.strip().lower()
    matching_ext = tuple(m for m in candidates if m.mechanism.value == ext)
    pool = matching_ext or candidates
    approved = tuple(m for m in pool if m.approved)
    return approved[0] if approved else pool[0]


def _fdw_source_stats_dict(
    binding_name: str,
    source_table: Table,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
    *,
    src_dialect: AnalysisDialect | None,
) -> dict[str, int] | None:
    stats = _lookup_source_stats(
        binding_name, source_table, request.source_stats, src_dialect=src_dialect
    )
    est_bytes = _estimate_source_bytes(
        binding_name,
        source_table,
        stats,
        optimization,
        src_dialect=src_dialect,
    )
    payload: dict[str, int] = {}
    if stats is not None and stats.row_count is not None:
        payload['estimated_rows'] = stats.row_count
    if est_bytes is not None:
        payload['estimated_bytes'] = est_bytes
    return payload or None


def _evaluate_fdw_plan(
    *,
    binding_name: str,
    source_table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    mapping: FederationMapping | None,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
) -> AlloyDBFDWPlan:
    from airsql.planner.alloydb_fdw import (  # noqa: PLC0415
        plan_alloydb_fdw_source,
    )

    src_dialect = _engine_to_dialect(src_caps.engine_kind)
    source_schema = _lookup_source_schema(
        binding_name,
        source_table,
        request.schemas,
        src_dialect=src_dialect,
    )
    fdw_stats = _fdw_source_stats_dict(
        binding_name,
        source_table,
        request,
        optimization,
        src_dialect=src_dialect,
    )
    opt_plans = optimization.sources if optimization is not None else ()
    return plan_alloydb_fdw_source(
        binding_name=binding_name,
        source_table=source_table,
        source_caps=src_caps,
        target_caps=execution_caps,
        mapping=mapping,
        foreign_table=request.alloydb_foreign_tables.get(binding_name),
        policy=policy,
        source_schema=source_schema,
        optimization_plans=opt_plans,
        source_stats=fdw_stats,
    )


def _apply_fdw_plan(
    common: Mapping[str, Any],
    candidate: CandidateEvaluation | None,
    route: TransferRouteKind | None,
    *,
    mapping: FederationMapping | None,
    fdw_plan: AlloyDBFDWPlan,
    require_federated_route: bool = True,
) -> SourceBindingPlan | None:
    if not fdw_plan.is_allowed:
        fdw_reasons: list[str] = []
        for rejection in fdw_plan.rejections:
            suffix = (
                f' (remediation: {rejection.remediation})'
                if rejection.remediation
                else ''
            )
            fdw_reasons.append(f'{rejection.code.value}: {rejection.message}{suffix}')
        if not fdw_reasons:
            fdw_reasons.append('AlloyDB FDW federation plan rejected')
        fdw_reasons.append(_FEDERATION_STAGING_GUIDANCE)
        return SourceBindingPlan(
            **common,
            placement=PlacementKind.REJECTED,
            selected_route=None,
            movement_required=False,
            federation_mappings=(mapping,) if mapping is not None else (),
            fdw_plan=fdw_plan,
            reasons=tuple(fdw_reasons),
        )
    if not require_federated_route or (
        route is TransferRouteKind.FEDERATED_QUERY and candidate is not None
    ):
        mappings = (
            candidate.federation_mappings
            if candidate is not None and candidate.federation_mappings
            else ((mapping,) if mapping is not None else ())
        )
        return SourceBindingPlan(
            **common,
            placement=PlacementKind.FEDERATED_READ,
            selected_route=TransferRouteKind.FEDERATED_QUERY,
            movement_required=False,
            federation_mappings=mappings,
            fdw_plan=fdw_plan,
            reasons=(
                'Cross-engine read satisfied via approved AlloyDB FDW plan '
                '(no physical staging/copy)',
            ),
        )
    return None


def _evaluate_fdw_source_placement(
    common: Mapping[str, Any],
    *,
    source_table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    foreign_table: ForeignTableMetadata,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
) -> tuple[SourceBindingPlan, bool]:
    fdw_mapping = _pick_fdw_mapping_for_foreign_table(
        foreign_table,
        src_caps=src_caps,
        execution_caps=execution_caps,
        request=request,
    )
    fdw_plan = _evaluate_fdw_plan(
        binding_name=str(common['binding_name']),
        source_table=source_table,
        src_caps=src_caps,
        execution_caps=execution_caps,
        mapping=fdw_mapping,
        policy=policy,
        request=request,
        optimization=optimization,
    )
    resolved = _apply_fdw_plan(
        common,
        None,
        None,
        mapping=fdw_mapping,
        fdw_plan=fdw_plan,
        require_federated_route=False,
    )
    assert resolved is not None  # noqa: S101
    remote_facts = (
        src_caps.remote_facts_resolved or execution_caps.remote_facts_resolved
    )
    return resolved, remote_facts


def _select_fdw_mapping(
    candidate: CandidateEvaluation | None,
    route: TransferRouteKind | None,
    *,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
) -> FederationMapping | None:
    if route is TransferRouteKind.FEDERATED_QUERY and candidate is not None:
        fdw_candidates = tuple(
            mapping
            for mapping in candidate.federation_mappings
            if mapping.mechanism in _FDW_MECHANISMS
        )
        if fdw_candidates:
            return fdw_candidates[0]
    if not policy.allow_federation:
        return None
    explicit_fdw = _matching_fdw_mappings(src_caps, execution_caps, request)
    if not explicit_fdw:
        return None
    approved = tuple(mapping for mapping in explicit_fdw if mapping.approved)
    return approved[0] if approved else explicit_fdw[0]


def _try_federation_source_plan(
    common: Mapping[str, Any],
    decision: ExecutionPlanDecision,
    *,
    source_table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None,
) -> SourceBindingPlan | None:
    candidate = decision.selected_candidate
    route = decision.selected_route
    selected_bq_mapping = _select_bq_federation_mapping(
        candidate,
        route,
        src_caps=src_caps,
        execution_caps=execution_caps,
        policy=policy,
        request=request,
    )
    if selected_bq_mapping is not None:
        fed_plan = _evaluate_bq_federation_plan(
            binding_name=str(common['binding_name']),
            source_table=source_table,
            src_caps=src_caps,
            execution_caps=execution_caps,
            mapping=selected_bq_mapping,
            policy=policy,
            request=request,
            optimization=optimization,
        )
        return _apply_bq_federation_plan(
            common,
            candidate,
            route,
            mapping=selected_bq_mapping,
            fed_plan=fed_plan,
        )
    selected_fdw_mapping = _select_fdw_mapping(
        candidate,
        route,
        src_caps=src_caps,
        execution_caps=execution_caps,
        policy=policy,
        request=request,
    )
    if selected_fdw_mapping is not None:
        fdw_plan = _evaluate_fdw_plan(
            binding_name=str(common['binding_name']),
            source_table=source_table,
            src_caps=src_caps,
            execution_caps=execution_caps,
            mapping=selected_fdw_mapping,
            policy=policy,
            request=request,
            optimization=optimization,
        )
        return _apply_fdw_plan(
            common,
            candidate,
            route,
            mapping=selected_fdw_mapping,
            fdw_plan=fdw_plan,
        )
    return None


def _source_plan_from_decision(
    common: Mapping[str, Any],
    decision: ExecutionPlanDecision,
    *,
    source_table: Table,
    src_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    optimization: QueryOptimizationPlan | None = None,
) -> SourceBindingPlan:
    candidate: CandidateEvaluation | None = decision.selected_candidate
    route = decision.selected_route
    federated = _try_federation_source_plan(
        common,
        decision,
        source_table=source_table,
        src_caps=src_caps,
        execution_caps=execution_caps,
        policy=policy,
        request=request,
        optimization=optimization,
    )
    if federated is not None:
        return federated
    if candidate is None or route is None:
        return SourceBindingPlan(
            **common,
            placement=PlacementKind.REJECTED,
            movement_required=False,
            reasons=_rejection_messages(decision),
        )
    if route is TransferRouteKind.FEDERATED_QUERY:
        return SourceBindingPlan(
            **common,
            placement=PlacementKind.FEDERATED_READ,
            selected_route=route,
            movement_required=False,
            federation_mappings=candidate.federation_mappings,
            reasons=(
                'Cross-engine read satisfied via approved federation mapping '
                '(no physical staging/copy)',
            ),
        )
    if route is TransferRouteKind.BOUNDED_LOCAL_FALLBACK:
        if not _bounded_local_allowed(policy):
            return SourceBindingPlan(
                **common,
                placement=PlacementKind.REJECTED,
                movement_required=False,
                reasons=('Bounded local fallback is disabled or unbounded by policy',),
            )
        return SourceBindingPlan(
            **common,
            placement=PlacementKind.STAGED_MOVE,
            selected_route=route,
            selected_strategy=ExecutionStrategyKind.BOUNDED_GENERIC,
            movement_required=True,
            reasons=('Source moved via explicitly enabled bounded local fallback',),
        )
    strategy, staging_route, strat_notes = _try_transfer_strategy(
        src_caps,
        execution_caps,
        write_mode=WriteModeKind.APPEND,
        request=request,
        policy=policy,
    )
    chosen_staging = staging_route or candidate.staging_route
    reasons = (
        f'Source moved to execution engine via {route.value}',
        *strat_notes,
    )
    return SourceBindingPlan(
        **common,
        placement=PlacementKind.STAGED_MOVE,
        selected_route=route,
        selected_strategy=strategy,
        movement_required=True,
        staging_route=chosen_staging,
        reasons=reasons,
    )


def _validate_engine_destination_target(
    destination: Table,
    *,
    dst_caps: EffectiveCapabilities,
    mode_kind: WriteModeKind | None,
) -> DestinationWritePlan | None:
    if dst_caps.engine_kind is EngineKind.DUCKDB:
        from airsql.planner.local_duckdb import (  # noqa: PLC0415
            validate_duckdb_write_target,
        )

        duckdb_target_plan = validate_duckdb_write_target(dst_caps, mode_kind)
        reasons = tuple(
            f'{r.code.value}: {r.message}'
            + (f' (remediation: {r.remediation})' if r.remediation else '')
            for r in duckdb_target_plan.rejections
        ) or ('DuckDB destination is read-only',)
        return DestinationWritePlan(
            table_name=destination.table_name,
            conn_id=destination.conn_id,
            engine=dst_caps.engine_kind,
            write_mode=mode_kind,
            placement=PlacementKind.REJECTED,
            movement_required=False,
            reasons=reasons,
        )
    if dst_caps.engine_kind is EngineKind.TRINO and mode_kind is not None:
        from airsql.planner.trino_catalog import (  # noqa: PLC0415
            validate_trino_write_target,
        )

        trino_target_plan = validate_trino_write_target(dst_caps, mode_kind)
        if not trino_target_plan.is_allowed:
            reasons = tuple(
                f'{r.code.value}: {r.message}'
                + (f' (remediation: {r.remediation})' if r.remediation else '')
                for r in trino_target_plan.rejections
            ) or ('Trino destination target rejected',)
            return DestinationWritePlan(
                table_name=destination.table_name,
                conn_id=destination.conn_id,
                engine=dst_caps.engine_kind,
                write_mode=mode_kind,
                placement=PlacementKind.REJECTED,
                movement_required=False,
                reasons=reasons,
            )
    return None


def _evaluate_destination_placement(
    destination: Table | None,
    *,
    execution_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
) -> tuple[DestinationWritePlan | None, bool]:
    if destination is None:
        return None, False
    dst_caps = _describe_table_offline(
        destination,
        endpoint_capabilities=request.endpoint_capabilities,
        module_checker=request.module_checker,
    )
    mode_kind = (
        write_mode_kind(request.write_mode) if request.write_mode is not None else None
    )
    target_rejection = _validate_engine_destination_target(
        destination,
        dst_caps=dst_caps,
        mode_kind=mode_kind,
    )
    if target_rejection is not None:
        return target_rejection, dst_caps.remote_facts_resolved
    ext_target_plan: ExternalTablePlan | None = None
    if request.destination_external_table is not None:
        from airsql.planner.external_tables import (  # noqa: PLC0415
            validate_bigquery_external_target,
        )

        ext_target_plan = validate_bigquery_external_target(
            request.destination_external_table, mode_kind
        )
        if not ext_target_plan.is_allowed:
            ext_reasons = tuple(
                f'{r.code.value}: {r.message}'
                + (f' (remediation: {r.remediation})' if r.remediation else '')
                for r in ext_target_plan.rejections
            ) or ('BigQuery external/BigLake destination target rejected',)
            return (
                DestinationWritePlan(
                    table_name=destination.table_name,
                    conn_id=destination.conn_id,
                    engine=dst_caps.engine_kind,
                    write_mode=mode_kind,
                    placement=PlacementKind.REJECTED,
                    movement_required=False,
                    external_table_plan=ext_target_plan,
                    reasons=ext_reasons,
                ),
                dst_caps.remote_facts_resolved,
            )
    decision = evaluate_execution_plan(
        ExecutionRequest(
            sources=(execution_caps,),
            destination=dst_caps,
            execution_engine=execution_caps,
            write_mode=mode_kind,
            dry_run=request.dry_run,
            staging_routes=request.staging_routes,
            federation_mappings=request.federation_mappings,
        ),
        policy,
    )
    plan = _destination_plan_from_decision(
        destination,
        dst_caps=dst_caps,
        execution_caps=execution_caps,
        mode_kind=mode_kind,
        decision=decision,
        policy=policy,
        request=request,
        external_table_plan=ext_target_plan,
    )
    return plan, decision.remote_facts_used


def _destination_plan_from_decision(
    destination: Table,
    *,
    dst_caps: EffectiveCapabilities,
    execution_caps: EffectiveCapabilities,
    mode_kind: WriteModeKind | None,
    decision: ExecutionPlanDecision,
    policy: PlannerPolicy,
    request: CrossEnginePlanRequest,
    external_table_plan: ExternalTablePlan | None = None,
) -> DestinationWritePlan:
    candidate = decision.selected_candidate
    route = decision.selected_route
    if candidate is None or route is None:
        return DestinationWritePlan(
            table_name=destination.table_name,
            conn_id=destination.conn_id,
            engine=dst_caps.engine_kind,
            write_mode=mode_kind,
            placement=PlacementKind.REJECTED,
            movement_required=False,
            external_table_plan=external_table_plan,
            reasons=_rejection_messages(decision),
        )
    if route is TransferRouteKind.SAME_ENGINE_SQL:
        return DestinationWritePlan(
            table_name=destination.table_name,
            conn_id=destination.conn_id,
            engine=dst_caps.engine_kind,
            write_mode=mode_kind,
            placement=PlacementKind.IN_PLACE,
            selected_route=route,
            selected_strategy=ExecutionStrategyKind.SAME_CONNECTION_SQL,
            movement_required=False,
            external_table_plan=external_table_plan,
            reasons=(f'Colocated with execution engine ({execution_caps.conn_id})',),
        )
    if route is TransferRouteKind.BOUNDED_LOCAL_FALLBACK and not _bounded_local_allowed(
        policy
    ):
        return DestinationWritePlan(
            table_name=destination.table_name,
            conn_id=destination.conn_id,
            engine=dst_caps.engine_kind,
            write_mode=mode_kind,
            placement=PlacementKind.REJECTED,
            movement_required=False,
            external_table_plan=external_table_plan,
            reasons=('Bounded local fallback is disabled or unbounded by policy',),
        )
    strategy, staging_route, strat_notes = _try_transfer_strategy(
        execution_caps,
        dst_caps,
        write_mode=mode_kind,
        request=request,
        policy=policy,
    )
    return DestinationWritePlan(
        table_name=destination.table_name,
        conn_id=destination.conn_id,
        engine=dst_caps.engine_kind,
        write_mode=mode_kind,
        placement=PlacementKind.STAGED_MOVE,
        selected_route=route,
        selected_strategy=strategy,
        movement_required=True,
        staging_route=staging_route or candidate.staging_route,
        external_table_plan=external_table_plan,
        reasons=(f'Destination written via {route.value}', *strat_notes),
    )


# ---------------------------------------------------------------------------
# Optimization, static cost, dependencies, and fingerprinting
# ---------------------------------------------------------------------------


def _run_pushdown_if_safe(
    dialect_guard: DialectGuardResult,
    request: CrossEnginePlanRequest,
    *,
    execution_dialect: AnalysisDialect,
    exec_schema: SchemaCatalogInput | None,
    source_dialects: Mapping[str, AnalysisDialect | None],
) -> tuple[QueryOptimizationPlan | None, list[str]]:
    if not dialect_guard.is_safe or dialect_guard.sql is None:
        return None, ['Pushdown skipped because dialect guard refused translation']
    from airsql.analysis.types import UnsupportedDialectError  # noqa: PLC0415
    from airsql.planner.pushdown import optimize_query_pushdown  # noqa: PLC0415

    known_dialects = {
        name: dialect
        for name, dialect in source_dialects.items()
        if dialect is not None
    }
    try:
        plan = optimize_query_pushdown(
            dialect_guard.sql,
            dialect=execution_dialect,
            schema=exec_schema,
            table_bindings=request.sources,
            source_dialects=known_dialects or None,
            source_stats=request.source_stats,
            options=request.pushdown_options,
        )
    except UnsupportedDialectError:
        raise
    except Exception as exc:  # noqa: BLE001
        return None, [
            redact_secrets(
                f'Pushdown optimization skipped: {type(exc).__name__}: {exc}'
            )
        ]
    return plan, list(plan.warnings)


def _collect_federated_dep_ids(src: SourceBindingPlan) -> list[str]:
    if src.federation_plan is not None and src.federation_plan.connection is not None:
        return [src.federation_plan.connection.resource_name]
    if src.fdw_plan is not None:
        ids: list[str] = []
        if src.fdw_plan.foreign_table is not None:
            ids.append(src.fdw_plan.foreign_table.server_name)
        elif src.fdw_plan.extension:
            ids.append(src.fdw_plan.extension)
        ids.extend(m.federation_conn_id for m in src.federation_mappings)
        return ids
    if src.trino_catalog_plan is not None:
        trino_dep = (
            src.trino_catalog_plan.trino_conn_id or src.trino_catalog_plan.catalog
        )
        ids = [trino_dep] if trino_dep else []
        ids.extend(m.federation_conn_id for m in src.federation_mappings)
        return ids
    return [m.federation_conn_id for m in src.federation_mappings]


def _build_dependencies(
    analysis: SQLAnalysisResult,
    source_bindings: tuple[SourceBindingPlan, ...],
    destination: DestinationWritePlan | None,
) -> PlanDependencies:
    logical = tuple(src.binding_name for src in source_bindings)
    physical = _dedupe_strings([src.table_name for src in source_bindings])
    ctes = _dedupe_strings([cte.name for cte in analysis.ctes])
    unused = tuple(src.binding_name for src in source_bindings if not src.used)
    buckets: list[str] = []
    fed_ids: list[str] = []
    for src in source_bindings:
        if src.staging_route is not None:
            buckets.append(f'{src.staging_route.scheme}://{src.staging_route.bucket}')
        if src.placement is PlacementKind.FEDERATED_READ:
            fed_ids.extend(_collect_federated_dep_ids(src))
        if (
            src.used
            and src.external_table_plan is not None
            and src.external_table_plan.connection is not None
        ):
            fed_ids.append(src.external_table_plan.connection.resource_name)
    if destination is not None and destination.staging_route is not None:
        buckets.append(
            f'{destination.staging_route.scheme}://{destination.staging_route.bucket}'
        )
    return PlanDependencies(
        logical_sources=logical,
        physical_tables=physical,
        ctes=ctes,
        unused_sources=unused,
        column_lineage_count=len(analysis.lineage_edges),
        required_staging_buckets=_dedupe_strings(buckets),
        required_federation_conn_ids=_dedupe_strings(fed_ids),
    )


def _build_static_cost_summary(
    source_bindings: tuple[SourceBindingPlan, ...],
    destination: DestinationWritePlan | None,
    execution_engine: EngineKind,
    optimization: QueryOptimizationPlan | None,
) -> StaticCostSummary:
    selected_pairs: set[tuple[TransferRouteKind, EngineKind, EngineKind]] = set()
    for src in source_bindings:
        if src.used and src.selected_route is not None:
            selected_pairs.add((src.selected_route, src.engine, execution_engine))
    if destination is not None and destination.selected_route is not None:
        selected_pairs.add((
            destination.selected_route,
            execution_engine,
            destination.engine,
        ))
    profiles = tuple(
        profile.to_dict()
        for profile in TRANSFER_ROUTE_PROFILES
        if (profile.route, profile.source_engine, profile.target_engine)
        in selected_pairs
    )
    if optimization is None:
        return StaticCostSummary(
            remote_cost_estimated=False,
            route_profiles=profiles,
            notes=(
                'Remote cost not estimated; use estimate_plan_cost() for opt-in estimates',
            ),
        )
    metrics = optimization.metrics
    return StaticCostSummary(
        remote_cost_estimated=False,
        estimated_bytes_before=metrics.estimated_bytes_before,
        estimated_bytes_after=metrics.estimated_bytes_after,
        estimated_bytes_avoided=metrics.estimated_bytes_avoided,
        columns_pruned=metrics.total_pruned_columns,
        predicates_pushed=metrics.predicates_pushed,
        predicates_retained=metrics.predicates_retained,
        route_profiles=profiles,
        notes=(
            'Remote cost not estimated; use estimate_plan_cost() for opt-in estimates',
        ),
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class _FingerprintContext:
    sql: str
    source_bindings: tuple[SourceBindingPlan, ...]
    destination: DestinationWritePlan | None
    execution_conn_id: str | None
    execution_engine: EngineKind
    authored_dialect: AnalysisDialect
    execution_dialect: AnalysisDialect
    expanded_schema: (
        Mapping[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] | None
    )
    policy: PlannerPolicy
    dialect_guard: DialectGuardResult
    request: CrossEnginePlanRequest


def _external_plan_fingerprint_entry(
    binding_name: str,
    ext: ExternalTablePlan,
) -> dict[str, Any]:
    return {
        'binding_name': binding_name,
        'is_allowed': ext.is_allowed,
        'kind': ext.spec.kind.value,
        'relation_kind': ext.relation_kind.value,
        'uris': list(ext.spec.uris),
        'source_format': str(ext.spec.source_format),
        'connection': (
            ext.connection.resource_name if ext.connection is not None else None
        ),
        'is_temporary': ext.is_temporary,
        'temp_table_name': ext.temp_table_name,
        'create_sql': ext.create_sql,
        'hive_pruning': (
            ext.hive_pruning.to_dict() if ext.hive_pruning is not None else None
        ),
    }


def _build_fingerprint_artifacts(ctx: _FingerprintContext) -> dict[str, Any]:
    federation_plans_payload = [
        {
            'binding_name': src.binding_name,
            'is_allowed': src.federation_plan.is_allowed,
            'connection': (
                src.federation_plan.connection.resource_name
                if src.federation_plan.connection is not None
                else None
            ),
            'source_type': (
                src.federation_plan.source_type.value
                if src.federation_plan.source_type is not None
                else None
            ),
            'external_query_sql': src.federation_plan.external_query_sql,
        }
        for src in ctx.source_bindings
        if src.federation_plan is not None
    ]
    artifacts_payload: dict[str, Any] = {
        'staging_routes': [route.to_dict() for route in ctx.request.staging_routes],
        'federation_mappings': [
            mapping.to_dict() for mapping in ctx.request.federation_mappings
        ],
    }
    if federation_plans_payload:
        artifacts_payload['federation_plans'] = federation_plans_payload
    fdw_plans_payload = [
        {
            'binding_name': src.binding_name,
            'is_allowed': src.fdw_plan.is_allowed,
            'extension': src.fdw_plan.extension,
            'server_name': (
                src.fdw_plan.foreign_table.server_name
                if src.fdw_plan.foreign_table is not None
                else None
            ),
            'foreign_table_ref_sql': src.fdw_plan.foreign_table_ref_sql,
        }
        for src in ctx.source_bindings
        if src.fdw_plan is not None
    ]
    if fdw_plans_payload:
        artifacts_payload['fdw_plans'] = fdw_plans_payload
    external_table_plans_payload = [
        _external_plan_fingerprint_entry(src.binding_name, src.external_table_plan)
        for src in ctx.source_bindings
        if src.external_table_plan is not None
    ]
    if ctx.destination is not None and ctx.destination.external_table_plan is not None:
        external_table_plans_payload.append(
            _external_plan_fingerprint_entry(
                f'destination:{ctx.destination.table_name}',
                ctx.destination.external_table_plan,
            )
        )
    if external_table_plans_payload:
        artifacts_payload['external_table_plans'] = external_table_plans_payload
    trino_catalog_plans_payload = [
        {'binding_name': src.binding_name, **src.trino_catalog_plan.to_dict()}
        for src in ctx.source_bindings
        if src.trino_catalog_plan is not None
    ]
    if trino_catalog_plans_payload:
        artifacts_payload['trino_catalog_plans'] = trino_catalog_plans_payload
    local_duckdb_plans_payload = [
        {'binding_name': src.binding_name, **src.local_duckdb_plan.to_dict()}
        for src in ctx.source_bindings
        if src.local_duckdb_plan is not None
    ]
    if local_duckdb_plans_payload:
        artifacts_payload['local_duckdb_plans'] = local_duckdb_plans_payload
    return artifacts_payload


def _compute_fingerprint(ctx: _FingerprintContext) -> ExecutionPlanFingerprint:
    schema_payload = (
        {
            (
                ident.qualified_name if isinstance(ident, TableIdentifier) else ident
            ): dict(cols) if isinstance(cols, Mapping) else cols
            for ident, cols in sorted(
                ctx.expanded_schema.items(),
                key=lambda pair: (
                    pair[0].qualified_name
                    if isinstance(pair[0], TableIdentifier)
                    else pair[0]
                ),
            )
        }
        if ctx.expanded_schema is not None
        else None
    )
    bindings_payload = {
        'execution_conn_id': ctx.execution_conn_id,
        'sources': [
            (
                src.binding_name,
                src.table_name,
                src.conn_id,
                src.engine.value,
                src.placement.value,
                src.selected_route.value if src.selected_route is not None else None,
                src.used,
            )
            for src in ctx.source_bindings
        ],
        'destination': (
            (
                ctx.destination.table_name,
                ctx.destination.conn_id,
                ctx.destination.engine.value,
                ctx.destination.placement.value,
                (
                    ctx.destination.selected_route.value
                    if ctx.destination.selected_route is not None
                    else None
                ),
            )
            if ctx.destination is not None
            else None
        ),
    }
    policy_payload = {
        'planner_policy': ctx.policy,
        'dialect_policy': (
            ctx.request.dialect_policy.to_dict()
            if ctx.request.dialect_policy is not None
            else None
        ),
        'dialect_guard_status': ctx.dialect_guard.status.value,
        'dialect_guard_divergences': [
            item.code for item in ctx.dialect_guard.divergences
        ],
        'dry_run': ctx.request.dry_run,
    }
    engine_payload = {
        'execution_engine': ctx.execution_engine.value,
        'authored_dialect': ctx.authored_dialect,
        'execution_dialect': ctx.execution_dialect,
        'source_engines': {
            src.binding_name: src.engine.value for src in ctx.source_bindings
        },
    }
    artifacts_payload = _build_fingerprint_artifacts(ctx)
    mode_value = (
        write_mode_kind(ctx.request.write_mode)
        if ctx.request.write_mode is not None
        else None
    )
    spec = ExecutionPlanSpec(
        sql=ctx.sql,
        bindings=bindings_payload,
        schema=schema_payload,
        policy=policy_payload,
        engine=engine_payload,
        write_mode=mode_value,
        artifacts=artifacts_payload,
        definition_digest=ctx.request.definition_digest,
    )
    return fingerprint_execution_plan(spec)


def _check_ambiguous_columns(analysis: SQLAnalysisResult) -> None:
    if not analysis.has_ambiguous_columns:
        return
    from airsql.analysis.types import AmbiguousColumnError, DiagnosticCode  # noqa: PLC0415

    ambiguous = tuple(
        diag
        for diag in analysis.diagnostics
        if diag.code is DiagnosticCode.AMBIGUOUS_COLUMN
    )
    first = ambiguous[0] if ambiguous else None
    column = first.column or '' if first is not None else ''
    message = (
        first.message if first is not None else f'Ambiguous column reference {column!r}'
    )
    raise AmbiguousColumnError(
        message,
        column=column,
        diagnostics=ambiguous,
    )


def _collect_plan_reasons(
    dialect_guard: DialectGuardResult,
    source_bindings: tuple[SourceBindingPlan, ...],
    destination: DestinationWritePlan | None,
) -> tuple[str, ...]:
    reasons: list[str] = []
    if not dialect_guard.is_safe:
        reasons.append(f'Dialect guard refused translation: {dialect_guard.reason}')
        reasons.extend(
            f'{div.category.value}/{div.code}: {div.message}'
            for div in dialect_guard.divergences
        )
    for src in source_bindings:
        if src.placement is PlacementKind.REJECTED:
            reasons.extend(f'source {src.binding_name}: {r}' for r in src.reasons)
    if destination is not None and destination.placement is PlacementKind.REJECTED:
        reasons.extend(
            f'destination {destination.table_name}: {r}' for r in destination.reasons
        )
    return _dedupe_strings(reasons)


# ---------------------------------------------------------------------------
# Public entry points
# ---------------------------------------------------------------------------


def _apply_external_query_rewrites(
    executable_sql: str | None,
    source_bindings: tuple[SourceBindingPlan, ...],
    *,
    sources: Mapping[str, Table],
    execution_dialect: AnalysisDialect,
    is_allowed: bool,
    reasons: tuple[str, ...],
) -> tuple[str | None, bool, tuple[str, ...]]:
    if not is_allowed or executable_sql is None:
        return executable_sql, is_allowed, reasons
    fed_plans = {
        src.binding_name: src.federation_plan
        for src in source_bindings
        if src.used
        and src.placement is PlacementKind.FEDERATED_READ
        and src.federation_plan is not None
    }
    if not fed_plans:
        return executable_sql, is_allowed, reasons
    from airsql.planner.federation import (  # noqa: PLC0415
        rewrite_sql_with_external_queries,
    )

    try:
        rewritten = rewrite_sql_with_external_queries(
            executable_sql,
            fed_plans,
            sources=sources,
            execution_dialect=execution_dialect,
        )
    except SQLAnalysisError as exc:
        return (
            executable_sql,
            False,
            _dedupe_strings([
                *reasons,
                redact_secrets(f'BigQuery EXTERNAL_QUERY rewrite failed: {exc}'),
            ]),
        )
    return rewritten, is_allowed, reasons


def _apply_temp_external_rewrites(
    executable_sql: str | None,
    source_bindings: tuple[SourceBindingPlan, ...],
    *,
    sources: Mapping[str, Table],
    execution_dialect: AnalysisDialect,
    is_allowed: bool,
    reasons: tuple[str, ...],
) -> tuple[str | None, bool, tuple[str, ...]]:
    if not is_allowed or executable_sql is None:
        return executable_sql, is_allowed, reasons
    replacements: list[tuple[str | TableIdentifier | Table, TableIdentifier]] = []
    for src in source_bindings:
        ext = src.external_table_plan
        if (
            not src.used
            or src.placement is not PlacementKind.IN_PLACE
            or ext is None
            or not ext.is_temporary
            or not ext.temp_table_name
        ):
            continue
        target_id = TableIdentifier.parse(
            ext.temp_table_name, dialect=execution_dialect
        )
        replacements.append((src.binding_name, target_id))
        src_table = sources.get(src.binding_name)
        if src_table is not None:
            phys_id = _safe_table_identifier(
                src_table,
                table_dialect=src.dialect,
                query_dialect=execution_dialect,
            )
            if phys_id is not None and phys_id.normalized_key(
                execution_dialect
            ) != target_id.normalized_key(execution_dialect):
                replacements.append((phys_id, target_id))
    if not replacements:
        return executable_sql, is_allowed, reasons
    from airsql.analysis import rewrite_sql_tables  # noqa: PLC0415

    try:
        result = rewrite_sql_tables(
            executable_sql,
            replacements,
            dialect=execution_dialect,
            preserve_implicit_alias=True,
        )
    except SQLAnalysisError as exc:
        return (
            executable_sql,
            False,
            _dedupe_strings([
                *reasons,
                redact_secrets(f'BigQuery TEMP EXTERNAL TABLE rewrite failed: {exc}'),
            ]),
        )
    return result.rewritten_sql, is_allowed, reasons


def _apply_fdw_table_rewrites(
    executable_sql: str | None,
    source_bindings: tuple[SourceBindingPlan, ...],
    *,
    sources: Mapping[str, Table],
    execution_dialect: AnalysisDialect,
    is_allowed: bool,
    reasons: tuple[str, ...],
) -> tuple[str | None, bool, tuple[str, ...]]:
    if not is_allowed or executable_sql is None:
        return executable_sql, is_allowed, reasons
    used_fdw_bindings = [
        src
        for src in source_bindings
        if src.used
        and src.placement is PlacementKind.FEDERATED_READ
        and src.fdw_plan is not None
    ]
    fdw_plans: dict[str, AlloyDBFDWPlan] = {}
    for src in used_fdw_bindings:
        fdw_plan = src.fdw_plan
        if fdw_plan is None:
            continue
        if fdw_plan.foreign_table_ref_sql is None:
            return (
                None,
                False,
                _dedupe_strings([
                    *reasons,
                    redact_secrets(
                        f'AlloyDB FDW rewrite failed for {src.binding_name!r}: '
                        'foreign_table_ref_sql is missing '
                        '(declare ForeignTableMetadata in alloydb_foreign_tables)'
                    ),
                ]),
            )
        fdw_plans[src.binding_name] = fdw_plan
    if not fdw_plans:
        return executable_sql, is_allowed, reasons
    from airsql.planner.alloydb_fdw import (  # noqa: PLC0415
        AlloyDBFDWPlanError,
        rewrite_sql_with_fdw_tables,
    )

    try:
        rewritten = rewrite_sql_with_fdw_tables(
            executable_sql,
            fdw_plans,
            sources=sources,
            execution_dialect=execution_dialect,
        )
    except (SQLAnalysisError, AlloyDBFDWPlanError, ValueError) as exc:
        return (
            None,
            False,
            _dedupe_strings([
                *reasons,
                redact_secrets(f'AlloyDB FDW rewrite failed: {exc}'),
            ]),
        )
    return rewritten, is_allowed, reasons


def _apply_trino_catalog_rewrites(
    executable_sql: str | None,
    source_bindings: tuple[SourceBindingPlan, ...],
    *,
    sources: Mapping[str, Table],
    execution_dialect: AnalysisDialect,
    is_allowed: bool,
    reasons: tuple[str, ...],
) -> tuple[str | None, bool, tuple[str, ...]]:
    if not is_allowed or executable_sql is None:
        return executable_sql, is_allowed, reasons
    catalog_plans = {
        src.binding_name: src.trino_catalog_plan
        for src in source_bindings
        if src.used
        and src.placement is PlacementKind.FEDERATED_READ
        and src.trino_catalog_plan is not None
    }
    if not catalog_plans:
        return executable_sql, is_allowed, reasons
    from airsql.planner.trino_catalog import (  # noqa: PLC0415
        TrinoCatalogPlanError,
        rewrite_sql_with_trino_catalogs,
    )

    try:
        rewritten = rewrite_sql_with_trino_catalogs(
            executable_sql,
            catalog_plans,
            sources=sources,
            execution_dialect=execution_dialect,
        )
    except (SQLAnalysisError, TrinoCatalogPlanError, ValueError) as exc:
        return (
            executable_sql,
            False,
            _dedupe_strings([
                *reasons,
                redact_secrets(f'Trino catalog rewrite failed: {exc}'),
            ]),
        )
    return rewritten, is_allowed, reasons


def _collect_source_plan_warnings(
    plan_item: SourceBindingPlan,
    target: list[str],
) -> None:
    if plan_item.federation_plan is not None and plan_item.federation_plan.warnings:
        target.extend(plan_item.federation_plan.warnings)
    if plan_item.fdw_plan is not None and plan_item.fdw_plan.warnings:
        target.extend(plan_item.fdw_plan.warnings)
    if (
        plan_item.external_table_plan is not None
        and plan_item.external_table_plan.warnings
    ):
        target.extend(plan_item.external_table_plan.warnings)
    if (
        plan_item.trino_catalog_plan is not None
        and plan_item.trino_catalog_plan.warnings
    ):
        target.extend(plan_item.trino_catalog_plan.warnings)
    if plan_item.local_duckdb_plan is not None and plan_item.local_duckdb_plan.warnings:
        target.extend(plan_item.local_duckdb_plan.warnings)


def _apply_all_query_rewrites(
    executable_sql: str | None,
    source_bindings: tuple[SourceBindingPlan, ...],
    *,
    sources: Mapping[str, Table],
    execution_dialect: AnalysisDialect,
    is_allowed: bool,
    reasons: tuple[str, ...],
) -> tuple[str | None, bool, tuple[str, ...]]:
    for rewriter in (
        _apply_external_query_rewrites,
        _apply_temp_external_rewrites,
        _apply_fdw_table_rewrites,
        _apply_trino_catalog_rewrites,
    ):
        executable_sql, is_allowed, reasons = rewriter(
            executable_sql,
            source_bindings,
            sources=sources,
            execution_dialect=execution_dialect,
            is_allowed=is_allowed,
            reasons=reasons,
        )
    return executable_sql, is_allowed, reasons


def plan_cross_engine_sql(request: CrossEnginePlanRequest) -> SQLExecutionPlan:
    """Build an offline cross-engine SQL binding, placement, and explain plan."""
    from airsql.analysis import analyze_sql, bind_sql_sources  # noqa: PLC0415
    from airsql.planner.dialect import guard_dialect_translation  # noqa: PLC0415

    execution_caps, execution_conn_id = _resolve_execution_engine(request)
    authored_dialect, execution_dialect = _resolve_dialects(request, execution_caps)
    parsed_bindings = _validate_and_index_sources(
        request.sources,
        authored_dialect=authored_dialect,
        execution_dialect=execution_dialect,
    )
    source_caps_map = {
        name: _describe_table_offline(
            table,
            endpoint_capabilities=request.endpoint_capabilities,
            module_checker=request.module_checker,
        )
        for name, table in request.sources.items()
    }
    source_dialects = {
        name: _engine_to_dialect(caps.engine_kind)
        for name, caps in source_caps_map.items()
    }
    _check_logical_physical_collisions(
        request.sources,
        parsed_bindings,
        source_dialects,
        dialect=authored_dialect,
    )
    parsed_exec = (
        parsed_bindings
        if execution_dialect == authored_dialect
        else {
            name: TableIdentifier.parse(name, dialect=execution_dialect)
            for name in request.sources
        }
    )
    if execution_dialect != authored_dialect:
        _check_logical_physical_collisions(
            request.sources,
            parsed_exec,
            source_dialects,
            dialect=execution_dialect,
        )
    authored_schema = _expand_schemas(
        request.schemas,
        request.sources,
        parsed_bindings,
        source_dialects,
        dialect=authored_dialect,
    )
    dialect_guard = guard_dialect_translation(
        request.sql,
        authored_dialect=authored_dialect,
        execution_dialect=execution_dialect,
        policy=request.dialect_policy,
        schema=authored_schema,
        strict=request.strict_dialect,
    )
    raw_sources = bind_sql_sources(request.sql, dialect=authored_dialect)
    analysis_schema, schema_warnings = _select_analysis_schema(
        authored_schema, raw_sources, dialect=authored_dialect
    )
    analysis = analyze_sql(
        request.sql,
        dialect=authored_dialect,
        schema=analysis_schema,
        table_bindings=request.sources,
        strict_columns=False,
    )
    _check_ambiguous_columns(analysis)
    accumulators = _bind_analysis_sources(
        analysis,
        sources=request.sources,
        parsed_bindings=parsed_bindings,
        source_dialects=source_dialects,
        authored_dialect=authored_dialect,
    )
    exec_schema = (
        authored_schema
        if execution_dialect == authored_dialect
        else _expand_schemas(
            request.schemas,
            request.sources,
            parsed_exec,
            source_dialects,
            dialect=execution_dialect,
        )
    )
    optimization, opt_warnings = _run_pushdown_if_safe(
        dialect_guard,
        request,
        execution_dialect=execution_dialect,
        exec_schema=exec_schema,
        source_dialects=source_dialects,
    )
    opt_warnings = [*schema_warnings, *opt_warnings]
    policy = request.planner_policy or default_cross_engine_policy()
    source_plans: list[SourceBindingPlan] = []
    remote_facts_used = execution_caps.remote_facts_resolved
    for name, table in request.sources.items():
        plan_item, item_remote = _evaluate_source_placement(
            name,
            table,
            accumulators[name],
            src_caps=source_caps_map[name],
            execution_caps=execution_caps,
            policy=policy,
            request=request,
            optimization=optimization,
        )
        source_plans.append(plan_item)
        _collect_source_plan_warnings(plan_item, opt_warnings)
        remote_facts_used = remote_facts_used or item_remote
    destination_plan, dst_remote = _evaluate_destination_placement(
        request.destination,
        execution_caps=execution_caps,
        policy=policy,
        request=request,
    )
    if (
        destination_plan is not None
        and destination_plan.external_table_plan is not None
        and destination_plan.external_table_plan.warnings
    ):
        opt_warnings.extend(destination_plan.external_table_plan.warnings)
    remote_facts_used = remote_facts_used or dst_remote
    source_bindings = tuple(source_plans)
    executable_sql = (
        optimization.optimized_sql if optimization is not None else dialect_guard.sql
    )
    reasons = _collect_plan_reasons(dialect_guard, source_bindings, destination_plan)
    is_allowed = (
        dialect_guard.is_safe
        and all(src.placement is not PlacementKind.REJECTED for src in source_bindings)
        and (
            destination_plan is None
            or destination_plan.placement is not PlacementKind.REJECTED
        )
    )
    executable_sql, is_allowed, reasons = _apply_all_query_rewrites(
        executable_sql,
        source_bindings,
        sources=request.sources,
        execution_dialect=execution_dialect,
        is_allowed=is_allowed,
        reasons=reasons,
    )
    dependencies = _build_dependencies(analysis, source_bindings, destination_plan)
    static_cost = _build_static_cost_summary(
        source_bindings,
        destination_plan,
        execution_caps.engine_kind,
        optimization,
    )
    fingerprint = _compute_fingerprint(
        _FingerprintContext(
            sql=executable_sql if executable_sql is not None else request.sql,
            source_bindings=source_bindings,
            destination=destination_plan,
            execution_conn_id=execution_conn_id,
            execution_engine=execution_caps.engine_kind,
            authored_dialect=authored_dialect,
            execution_dialect=execution_dialect,
            expanded_schema=authored_schema,
            policy=policy,
            dialect_guard=dialect_guard,
            request=request,
        )
    )
    return SQLExecutionPlan(
        is_allowed=is_allowed,
        authored_dialect=authored_dialect,
        execution_dialect=execution_dialect,
        execution_engine=execution_caps.engine_kind,
        execution_conn_id=execution_conn_id,
        sql_status='static',
        original_sql=request.sql,
        executable_sql=executable_sql,
        source_bindings=source_bindings,
        destination=destination_plan,
        dependencies=dependencies,
        dialect_guard=dialect_guard,
        optimization=optimization,
        static_cost=static_cost,
        fingerprint=fingerprint,
        reasons=reasons,
        warnings=_dedupe_strings(opt_warnings),
        remote_facts_used=remote_facts_used,
        remote_cost_estimated=False,
    )


def _is_set_during_execution(value: object) -> bool:
    if isinstance(value, str):
        return False
    types_mod = sys.modules.get('airflow.sdk.definitions._internal.types')
    if types_mod is not None:
        sentinel = getattr(types_mod, 'SET_DURING_EXECUTION', None)
        if sentinel is not None and value is sentinel:
            return True
    return type(value).__name__ == 'ArgNotSet' or repr(value) == 'SET_DURING_EXECUTION'


def _unwrap_target(target: object) -> object:
    if (
        hasattr(target, 'operator')
        and not hasattr(target, 'sources')
        and not hasattr(target, 'source_table')
        and not hasattr(target, 'inputs')
    ):
        return target.operator
    return target


_SOURCE_PAIR_LEN: int = 2


def _named_source_pairs(raw: object) -> dict[str, Table]:
    """Normalize declared named sources given as a mapping or ``(name, table)`` pairs."""
    from airsql.table import Table  # noqa: PLC0415

    if isinstance(raw, Mapping):
        return {
            str(key): value for key, value in raw.items() if isinstance(value, Table)
        }
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        return {
            str(item[0]): item[1]
            for item in raw
            if isinstance(item, (tuple, list))
            and len(item) == _SOURCE_PAIR_LEN
            and isinstance(item[1], Table)
        }
    return {}


def _extract_sources_from_target(
    target: object, definition: object
) -> Mapping[str, Table]:
    from airsql.table import Table  # noqa: PLC0415

    raw_sources = getattr(target, 'sources', None)
    if isinstance(raw_sources, Mapping) and raw_sources:
        return dict(raw_sources)
    named = _named_source_pairs(getattr(definition, 'named_sources', None))
    if named:
        return named
    inputs = getattr(definition, 'inputs', None)
    if inputs:
        extracted = {
            (getattr(item, 'name', None) or item.table.table_name): item.table
            for item in inputs
        }
        if extracted:
            return extracted
    source_table = getattr(target, 'source_table', None)
    if isinstance(source_table, Table):
        return {source_table.table_name: source_table}
    if isinstance(source_table, Sequence) and not isinstance(
        source_table, (str, bytes)
    ):
        seq_sources = {
            tbl.table_name: tbl for tbl in source_table if isinstance(tbl, Table)
        }
        if seq_sources:
            return seq_sources
    raise CrossEnginePlanError(
        'No named sources found on target; pass a CrossEnginePlanRequest or '
        'provide sources explicitly.'
    )


def _resolve_sql_from_provider(provider: object) -> tuple[str, SQLStatus] | None:
    if provider is None:
        return None
    static_sql = getattr(provider, 'sql', None)
    if isinstance(static_sql, str):
        return static_sql, 'static'
    file_path = getattr(provider, 'file_path', None)
    if isinstance(file_path, str):
        raise CrossEnginePlanError(
            f'SQL file {file_path!r} is not read during offline planning; '
            'pass sql= explicitly.'
        )
    return None


def _resolve_sql_from_target(
    target: object,
    definition: object,
    *,
    explicit_sql: str | None,
    allow_callable: bool,
) -> tuple[str, SQLStatus]:
    if explicit_sql is not None:
        return explicit_sql, 'static'
    raw_sql = getattr(target, 'sql', None)
    if isinstance(raw_sql, str) and not _is_set_during_execution(raw_sql):
        return raw_sql, 'static'
    if raw_sql is not None and not isinstance(raw_sql, str):
        file_path = getattr(raw_sql, 'file_path', None)
        if file_path is not None:
            raise CrossEnginePlanError(
                f'SQL file {str(file_path)!r} is not read during offline planning; '
                'pass sql= explicitly.'
            )
    from_provider = _resolve_sql_from_provider(getattr(definition, 'provider', None))
    if from_provider is not None:
        return from_provider
    fn = getattr(target, 'python_callable', None)
    if callable(fn):
        if not allow_callable:
            raise CrossEnginePlanError(
                'Offline planning does not execute SQL callables by default '
                '(allow_callable=False); pass sql= explicitly or opt in via '
                'allow_callable=True.'
            )
        try:
            args = tuple(getattr(target, 'op_args', ()) or ())
            kwargs = dict(getattr(target, 'op_kwargs', None) or {})
            produced = fn(*args, **kwargs)
        except TypeError as exc:
            raise CrossEnginePlanError(
                'Runtime-parameterized SQL callable cannot be invoked offline; '
                f'pass sql= explicitly ({exc}).'
            ) from exc
        if not isinstance(produced, str):
            raise CrossEnginePlanError(
                f'SQL callable returned {type(produced).__name__}, expected str.'
            )
        return produced, 'callable'
    raise CrossEnginePlanError(
        'Could not resolve SQL text offline; pass sql= explicitly.'
    )


def _infer_target_execution_engine(
    target: object,
    definition: object,
    *,
    sources: Mapping[str, Table],
    destination: Table | None,
    endpoint_capabilities: Mapping[str, ConnectorCapabilities],
) -> str | ConnectorCapabilities | Table:
    explicit = getattr(target, 'execution_engine', None) or getattr(
        definition, 'execution_engine', None
    )
    if explicit is not None:
        return explicit
    if destination is not None and (
        destination.db_type is not None or destination.project is not None
    ):
        return destination
    source_conn = getattr(target, 'source_conn', None) or getattr(
        definition, 'source_conn', None
    )
    if isinstance(source_conn, str) and source_conn.strip():
        if source_conn in endpoint_capabilities:
            return endpoint_capabilities[source_conn]
        for table in sources.values():
            if table.conn_id == source_conn:
                return table
    raise CrossEnginePlanError(
        'execution_engine is required for offline planning and could not be '
        'inferred from target.'
    )


def _extract_destination_table(target: object, definition: object) -> Table | None:
    from airsql.table import Table  # noqa: PLC0415

    for candidate in (
        getattr(target, 'output_table', None),
        getattr(target, 'output', None),
        getattr(definition, 'output', None),
    ):
        if isinstance(candidate, Table):
            return candidate
    return None


def _extract_request_from_object(
    target: object,
    *,
    sql: str | None,
    planner_policy: PlannerPolicy | None,
    schemas: SchemaCatalogInput | None,
    source_stats: Mapping[str, TableStatistics] | None,
    allow_callable: bool,
) -> tuple[CrossEnginePlanRequest, SQLStatus]:
    raw_def = getattr(target, 'definition', None)
    definition = (
        raw_def
        if raw_def is not None
        else (target if hasattr(target, 'named_sources') else None)
    )
    sources = _extract_sources_from_target(target, definition)
    resolved_sql, sql_status = _resolve_sql_from_target(
        target,
        definition,
        explicit_sql=sql,
        allow_callable=allow_callable,
    )
    destination = _extract_destination_table(target, definition)
    endpoint_capabilities = dict(
        getattr(target, 'endpoint_capabilities', None)
        or getattr(definition, 'endpoint_capabilities', None)
        or {}
    )
    for attr in ('source_capabilities', 'target_capabilities'):
        caps = getattr(target, attr, None)
        conn_id = getattr(caps, 'conn_id', None)
        if isinstance(conn_id, str) and conn_id:
            endpoint_capabilities.setdefault(conn_id, caps)
    execution_engine = _infer_target_execution_engine(
        target,
        definition,
        sources=sources,
        destination=destination,
        endpoint_capabilities=endpoint_capabilities,
    )
    def_policy = getattr(definition, 'policy', None)
    dry_run = bool(
        getattr(target, 'is_dry_run', False) or getattr(def_policy, 'dry_run', False)
    )
    def_digest = (
        compute_definition_identity(definition).digest
        if definition is not None
        else None
    )
    request = CrossEnginePlanRequest(
        sql=resolved_sql,
        sources=sources,
        execution_engine=execution_engine,
        destination=destination,
        authored_dialect=getattr(target, 'authored_dialect', None)
        or getattr(definition, 'authored_dialect', None),
        execution_dialect=getattr(target, 'execution_dialect', None)
        or getattr(definition, 'execution_dialect', None),
        write_mode=getattr(target, 'mode', None)
        or getattr(target, 'write_mode', None)
        or getattr(definition, 'write_mode', None),
        planner_policy=planner_policy
        or getattr(target, 'planner_policy', None)
        or getattr(definition, 'planner_policy', None),
        schemas=schemas
        if schemas is not None
        else getattr(target, 'source_schemas', None),
        source_stats=source_stats
        if source_stats is not None
        else getattr(target, 'source_stats', None),
        endpoint_capabilities=endpoint_capabilities,
        staging_routes=tuple(
            getattr(target, 'staging_routes', ())
            or getattr(definition, 'staging_routes', ())
            or ()
        ),
        federation_mappings=tuple(
            getattr(target, 'federation_mappings', ())
            or getattr(definition, 'federation_mappings', ())
            or ()
        ),
        dry_run=dry_run,
        definition_digest=def_digest,
    )
    return request, sql_status


def plan_execution(
    target: CrossEnginePlanRequest | object,
    *,
    sql: str | None = None,
    planner_policy: PlannerPolicy | None = None,
    schemas: SchemaCatalogInput | None = None,
    source_stats: Mapping[str, TableStatistics] | None = None,
    allow_callable: bool = False,
) -> SQLExecutionPlan:
    """Plan a request, Airflow XComArg, operator, or transformation definition.

    Offline planning never executes user callables by default; pass ``sql=...``
    for pure offline planning, or opt in explicitly with ``allow_callable=True``
    (note that opting in executes the callable and may perform side effects / I/O).
    """
    if isinstance(target, CrossEnginePlanRequest):
        overrides: dict[str, Any] = {}
        if sql is not None:
            overrides['sql'] = sql
        if planner_policy is not None:
            overrides['planner_policy'] = planner_policy
        if schemas is not None:
            overrides['schemas'] = schemas
        if source_stats is not None:
            overrides['source_stats'] = source_stats
        effective = replace(target, **overrides) if overrides else target
        return plan_cross_engine_sql(effective)
    unwrapped = _unwrap_target(target)
    request, sql_status = _extract_request_from_object(
        unwrapped,
        sql=sql,
        planner_policy=planner_policy,
        schemas=schemas,
        source_stats=source_stats,
        allow_callable=allow_callable,
    )
    plan = plan_cross_engine_sql(request)
    if sql_status != plan.sql_status:
        return replace(plan, sql_status=sql_status)
    return plan


def explain(
    target: CrossEnginePlanRequest | SQLExecutionPlan | object,
    *,
    sql: str | None = None,
    planner_policy: PlannerPolicy | None = None,
    schemas: SchemaCatalogInput | None = None,
    source_stats: Mapping[str, TableStatistics] | None = None,
    allow_callable: bool = False,
) -> SQLExecutionPlan:
    """Return an :class:`SQLExecutionPlan` for offline inspection.

    Offline planning never executes user callables by default; pass ``sql=...``
    for pure offline planning, or opt in explicitly with ``allow_callable=True``
    (note that opting in executes the callable and may perform side effects / I/O).
    """
    if isinstance(target, SQLExecutionPlan):
        if any(
            item is not None for item in (sql, planner_policy, schemas, source_stats)
        ):
            raise ValueError(
                'Cannot apply overrides when target is already an SQLExecutionPlan'
            )
        return target
    return plan_execution(
        target,
        sql=sql,
        planner_policy=planner_policy,
        schemas=schemas,
        source_stats=source_stats,
        allow_callable=allow_callable,
    )


__all__ = [
    'AmbiguousSourceBindingError',
    'CrossEnginePlanError',
    'CrossEnginePlanRequest',
    'DestinationWritePlan',
    'PlacementKind',
    'PlanDependencies',
    'RemoteCostEstimate',
    'RemoteCostEstimator',
    'SQLExecutionPlan',
    'SourceBindingPlan',
    'SourceCostEstimate',
    'StaticCostSummary',
    'UnboundSourceError',
    'default_cross_engine_policy',
    'estimate_plan_cost',
    'explain',
    'plan_cross_engine_sql',
    'plan_execution',
]
