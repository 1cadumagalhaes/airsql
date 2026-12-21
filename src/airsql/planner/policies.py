"""Deterministic transfer route selection and rejection policies."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Literal

from airsql.planner.capabilities import (
    CapabilityState,
    EffectiveCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    StagingRoute,
    TransferRouteKind,
    WriteModeKind,
    normalize_region,
    redact_secrets,
    write_mode_kind,
)

if TYPE_CHECKING:
    from airsql.modes import LoadStrategy, WriteMode


class MovementMode(StrEnum):
    """Policy switch for physical data movement."""

    DENY = 'deny'
    FEDERATED_ONLY = 'federated_only'
    ALLOW = 'allow'


class RejectionCode(StrEnum):
    """Machine-readable reason a route candidate was rejected."""

    ENGINE_MISMATCH = 'engine_mismatch'
    ISOLATED_CONNECTIONS = 'isolated_connections'
    MOVEMENT_DENIED = 'movement_denied'
    NO_MOVEMENT_REQUIRED = 'no_movement_required'
    DRY_RUN_MOVEMENT_FORBIDDEN = 'dry_run_movement_forbidden'
    PROVIDER_UNAVAILABLE = 'provider_unavailable'
    UNKNOWN_PROVIDER = 'unknown_provider'
    UNKNOWN_ENGINE = 'unknown_engine'
    UNSUPPORTED_WRITE_MODE = 'unsupported_write_mode'
    UNKNOWN_WRITE_MODE = 'unknown_write_mode'
    UNSUPPORTED_ROUTE = 'unsupported_route'
    UNKNOWN_ROUTE = 'unknown_route'
    UNSUPPORTED_FEATURE = 'unsupported_feature'
    UNKNOWN_FEATURE = 'unknown_feature'
    REGION_MISMATCH = 'region_mismatch'
    UNKNOWN_REGION = 'unknown_region'
    MISSING_FEDERATION_MAPPING = 'missing_federation_mapping'
    UNAPPROVED_FEDERATION_MAPPING = 'unapproved_federation_mapping'
    MISSING_STAGING_ROUTE = 'missing_staging_route'
    ROUTE_DISABLED_BY_POLICY = 'route_disabled_by_policy'
    LOCAL_EXECUTION_DISABLED = 'local_execution_disabled'
    LOCAL_EXECUTION_UNBOUNDED = 'local_execution_unbounded'
    LOCAL_EXECUTION_LIMIT_EXCEEDED = 'local_execution_limit_exceeded'
    STAGING_ROW_LIMIT_EXCEEDED = 'staging_row_limit_exceeded'
    STAGING_BYTE_LIMIT_EXCEEDED = 'staging_byte_limit_exceeded'
    COST_LIMIT_EXCEEDED = 'cost_limit_exceeded'
    READ_ONLY_TARGET = 'read_only_target'
    UNSUPPORTED_RELATION_OPERATION = 'unsupported_relation_operation'
    UNSAFE_REPLACE_STRATEGY = 'unsafe_replace_strategy'
    UNSUPPORTED_PLATFORM_CAPABILITY = 'unsupported_platform_capability'
    IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN = 'implicit_local_download_forbidden'


DEFAULT_ROUTE_ORDER: tuple[TransferRouteKind, ...] = (
    TransferRouteKind.SAME_ENGINE_SQL,
    TransferRouteKind.FEDERATED_QUERY,
    TransferRouteKind.DIRECT_ARROW_STREAM,
    TransferRouteKind.STAGED_OBJECT_STORAGE,
    TransferRouteKind.BOUNDED_LOCAL_FALLBACK,
)

_VALID_FEDERATION_MECHANISMS: dict[
    FederationMechanism, tuple[frozenset[EngineKind], frozenset[EngineKind]]
] = {
    FederationMechanism.BIGQUERY_EXTERNAL_QUERY: (
        frozenset({EngineKind.POSTGRES, EngineKind.ALLOYDB}),
        frozenset({EngineKind.BIGQUERY}),
    ),
    FederationMechanism.BIGLAKE_CONNECTION: (
        frozenset({EngineKind.BIGQUERY}),
        frozenset({EngineKind.BIGQUERY}),
    ),
    FederationMechanism.POSTGRES_FDW: (
        frozenset({EngineKind.POSTGRES, EngineKind.ALLOYDB}),
        frozenset({EngineKind.POSTGRES, EngineKind.ALLOYDB}),
    ),
    FederationMechanism.BIGQUERY_FDW: (
        frozenset({EngineKind.BIGQUERY}),
        frozenset({EngineKind.ALLOYDB, EngineKind.POSTGRES}),
    ),
    FederationMechanism.TRINO_CATALOG: (
        frozenset({
            EngineKind.POSTGRES,
            EngineKind.ALLOYDB,
            EngineKind.BIGQUERY,
            EngineKind.TRINO,
        }),
        frozenset({EngineKind.TRINO}),
    ),
}


def _validate_positive_int(value: int | None, name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f'{name} must be a positive integer')


def _validate_positive_float(value: float | None, name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f'{name} must be a positive finite number')
    as_float = float(value)
    if not math.isfinite(as_float) or as_float <= 0.0:
        raise ValueError(f'{name} must be a positive finite number')


def _validate_non_negative_int(value: int | None, name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f'{name} must be a non-negative integer')


@dataclass(frozen=True, slots=True, kw_only=True)
class BoundedLocalPolicy:
    """Limits for the bounded local fallback route."""

    enabled: bool = False
    max_rows: int | None = None
    max_bytes: int | None = None
    require_known_estimate: bool = False

    def __post_init__(self) -> None:
        _validate_positive_int(self.max_rows, 'max_rows')
        _validate_positive_int(self.max_bytes, 'max_bytes')

    @property
    def is_bounded(self) -> bool:
        """Return True when at least one local bound is configured."""
        return self.max_rows is not None or self.max_bytes is not None


@dataclass(frozen=True, slots=True, kw_only=True)
class PlannerPolicy:
    """Policy switches controlling route eligibility.

    ``require_known_region`` defaults to ``False`` and
    ``require_verified_provider`` defaults to ``False``. ``MovementMode.DENY``
    also rejects ``FEDERATED_QUERY``, while ``MovementMode.FEDERATED_ONLY``
    permits federation and rejects physical movement.
    """

    movement: MovementMode = MovementMode.ALLOW
    allow_cross_region: bool = False
    require_known_region: bool = False
    allow_federation: bool = True
    allow_direct_streaming: bool = True
    allow_staging: bool = True
    allow_alloydb_sync: bool = False
    require_same_region_staging: bool = True
    allow_movement_on_dry_run: bool = False
    require_verified_provider: bool = False
    bounded_local: BoundedLocalPolicy = field(default_factory=BoundedLocalPolicy)
    preferred_routes: tuple[TransferRouteKind, ...] = DEFAULT_ROUTE_ORDER
    max_staged_rows: int | None = None
    max_staged_bytes: int | None = None
    max_estimated_cost_usd: float | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'movement', MovementMode(self.movement))
        _validate_positive_int(self.max_staged_rows, 'max_staged_rows')
        _validate_positive_int(self.max_staged_bytes, 'max_staged_bytes')
        _validate_positive_float(self.max_estimated_cost_usd, 'max_estimated_cost_usd')


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecutionRequest:
    """Inputs describing an execution plan request."""

    sources: tuple[EffectiveCapabilities, ...]
    destination: EffectiveCapabilities | None = None
    execution_engine: EffectiveCapabilities | None = None
    write_mode: WriteMode | LoadStrategy | WriteModeKind | str | None = None
    dry_run: bool = False
    deferrable: bool = False
    require_temp_tables: bool = False
    require_session_temp_tables: bool = False
    require_dml: bool = False
    require_export_job: bool = False
    require_copy_job: bool = False
    require_clustering: bool = False
    require_rls_cls: bool = False
    estimated_rows: int | None = None
    estimated_bytes: int | None = None
    staging_routes: tuple[StagingRoute, ...] = ()
    federation_mappings: tuple[FederationMapping, ...] = ()

    def __post_init__(self) -> None:
        if not self.sources:
            raise ValueError('sources must not be empty')
        _validate_non_negative_int(self.estimated_rows, 'estimated_rows')
        _validate_non_negative_int(self.estimated_bytes, 'estimated_bytes')
        if self.write_mode is not None:
            object.__setattr__(self, 'write_mode', write_mode_kind(self.write_mode))

    @property
    def effective_execution_target(self) -> EffectiveCapabilities:
        """Return the endpoint that executes the plan."""
        return self.execution_engine or self.destination or self.sources[0]


@dataclass(frozen=True, slots=True, kw_only=True)
class RejectionReason:
    """Sanitized explanation for one rejected candidate."""

    code: RejectionCode
    message: str
    subject: str | None = None
    capability_source: Literal[
        'engine', 'connector', 'relation_kind', 'policy', 'provider', 'request'
    ] = 'policy'

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', RejectionCode(self.code))
        object.__setattr__(self, 'message', redact_secrets(self.message))
        if self.subject is not None:
            object.__setattr__(self, 'subject', redact_secrets(self.subject))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'code': self.code.value,
            'message': self.message,
            'subject': self.subject,
            'capability_source': self.capability_source,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class CandidateEvaluation:
    """Evaluation outcome for one transfer route candidate."""

    route: TransferRouteKind
    eligible: bool
    reasons: tuple[RejectionReason, ...] = ()
    staging_route: StagingRoute | None = None
    federation_mappings: tuple[FederationMapping, ...] = ()
    moved_source_conn_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'route': self.route.value,
            'eligible': self.eligible,
            'reasons': [reason.to_dict() for reason in self.reasons],
            'staging_route': (
                self.staging_route.to_dict() if self.staging_route is not None else None
            ),
            'federation_mappings': [
                mapping.to_dict() for mapping in self.federation_mappings
            ],
            'moved_source_conn_ids': list(self.moved_source_conn_ids),
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecutionPlanDecision:
    """Complete deterministic evaluation of all requested route candidates."""

    selected_route: TransferRouteKind | None
    selected_candidate: CandidateEvaluation | None
    evaluations: tuple[CandidateEvaluation, ...]
    execution_conn_id: str
    destination_conn_id: str | None
    write_mode: WriteModeKind | None
    remote_facts_used: bool

    @property
    def is_allowed(self) -> bool:
        """Return True when a route candidate was selected."""
        return self.selected_route is not None and self.selected_candidate is not None

    @property
    def rejected_candidates(self) -> tuple[CandidateEvaluation, ...]:
        """Return rejected candidate evaluations in deterministic order."""
        return tuple(
            candidate for candidate in self.evaluations if not candidate.eligible
        )

    @property
    def rejection_codes(self) -> tuple[RejectionCode, ...]:
        """Return deduplicated rejection codes sorted by value."""
        codes = {
            reason.code
            for candidate in self.evaluations
            for reason in candidate.reasons
        }
        return tuple(sorted(codes, key=lambda code: code.value))

    def explain(self) -> str:
        """Return a deterministic, redacted human-readable summary."""
        selected = (
            self.selected_route.value
            if self.selected_route is not None
            else 'NO_ELIGIBLE_ROUTE'
        )
        lines = [f'Selected route: {selected}']
        for candidate in self.rejected_candidates:
            lines.extend((
                f'Rejected route: {candidate.route.value}',
                *(
                    f'  - {reason.code.value}: {reason.message}'
                    for reason in candidate.reasons
                ),
            ))
        return redact_secrets('\n'.join(lines))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'selected_route': (
                self.selected_route.value if self.selected_route is not None else None
            ),
            'selected_candidate': (
                self.selected_candidate.to_dict()
                if self.selected_candidate is not None
                else None
            ),
            'evaluations': [candidate.to_dict() for candidate in self.evaluations],
            'execution_conn_id': self.execution_conn_id,
            'destination_conn_id': self.destination_conn_id,
            'write_mode': (
                self.write_mode.value if self.write_mode is not None else None
            ),
            'remote_facts_used': self.remote_facts_used,
        }

    def require_selected(self) -> CandidateEvaluation:
        """Return the selected candidate or raise ExecutionPolicyError."""
        if not self.is_allowed or self.selected_candidate is None:
            raise ExecutionPolicyError(self)
        return self.selected_candidate


class ExecutionPolicyError(ValueError):
    """Raised when no route candidate is eligible under the policy."""

    def __init__(self, decision: ExecutionPlanDecision) -> None:
        self.decision = decision
        super().__init__(decision.explain())


@dataclass(frozen=True, slots=True, kw_only=True)
class _PlanContext:
    request: ExecutionRequest
    policy: PlannerPolicy
    target: EffectiveCapabilities
    destination: EffectiveCapabilities | None
    endpoints: tuple[EffectiveCapabilities, ...]
    write_mode: WriteModeKind | None


def _unique_endpoints(
    endpoints: tuple[EffectiveCapabilities, ...],
) -> tuple[EffectiveCapabilities, ...]:
    seen: set[str] = set()
    unique: list[EffectiveCapabilities] = []
    for endpoint in endpoints:
        if endpoint.conn_id not in seen:
            seen.add(endpoint.conn_id)
            unique.append(endpoint)
    return tuple(unique)


def _involved_endpoints(
    request: ExecutionRequest,
    target: EffectiveCapabilities,
    destination: EffectiveCapabilities | None,
) -> tuple[EffectiveCapabilities, ...]:
    candidates: list[EffectiveCapabilities] = list(request.sources)
    candidates.append(target)
    if destination is not None:
        candidates.append(destination)
    return _unique_endpoints(tuple(candidates))


def _ordered_routes(
    routes: tuple[TransferRouteKind, ...],
) -> tuple[TransferRouteKind, ...]:
    seen: set[TransferRouteKind] = set()
    ordered: list[TransferRouteKind] = []
    for route in routes:
        kind = (
            route if isinstance(route, TransferRouteKind) else TransferRouteKind(route)
        )
        if kind not in seen:
            seen.add(kind)
            ordered.append(kind)
    return tuple(ordered)


def _compare_regions(
    policy: PlannerPolicy,
    *,
    left_region: str | None,
    left_label: str,
    right_region: str | None,
    right_label: str,
    subject: str | None,
) -> list[RejectionReason]:
    reasons: list[RejectionReason] = []
    if policy.require_known_region and (left_region is None or right_region is None):
        reasons.append(
            RejectionReason(
                code=RejectionCode.UNKNOWN_REGION,
                message=(
                    f'Unknown region while comparing {left_label} and {right_label}'
                ),
                subject=subject,
                capability_source='connector',
            )
        )
    if (
        not policy.allow_cross_region
        and left_region is not None
        and right_region is not None
        and left_region != right_region
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.REGION_MISMATCH,
                message=(
                    f'Region mismatch between {left_label} ({left_region}) '
                    f'and {right_label} ({right_region})'
                ),
                subject=subject,
                capability_source='connector',
            )
        )
    return reasons


def _region_reasons(
    policy: PlannerPolicy,
    left: EffectiveCapabilities,
    right: EffectiveCapabilities,
    *,
    subject: str | None,
) -> list[RejectionReason]:
    return _compare_regions(
        policy,
        left_region=left.normalized_region,
        left_label=repr(left.conn_id),
        right_region=right.normalized_region,
        right_label=repr(right.conn_id),
        subject=subject,
    )


def _endpoint_common_reasons(
    endpoint: EffectiveCapabilities,
    policy: PlannerPolicy,
    *,
    check_provider: bool = True,
) -> list[RejectionReason]:
    reasons: list[RejectionReason] = []
    if endpoint.engine_kind is EngineKind.UNKNOWN:
        reasons.append(
            RejectionReason(
                code=RejectionCode.UNKNOWN_ENGINE,
                message=(f'Engine for connection {endpoint.conn_id!r} is unknown'),
                subject=endpoint.conn_id,
                capability_source='engine',
            )
        )
    if not check_provider:
        return reasons
    if endpoint.provider_available is CapabilityState.UNSUPPORTED:
        extra = endpoint.engine.required_extra
        message = (
            f'Provider for connection {endpoint.conn_id!r} is unavailable; '
            f'install extra {extra!r}'
            if extra
            else f'Provider for connection {endpoint.conn_id!r} is unavailable'
        )
        reasons.append(
            RejectionReason(
                code=RejectionCode.PROVIDER_UNAVAILABLE,
                message=message,
                subject=endpoint.conn_id,
                capability_source='provider',
            )
        )
    elif (
        endpoint.provider_available is CapabilityState.UNKNOWN
        and policy.require_verified_provider
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.UNKNOWN_PROVIDER,
                message=(
                    f'Provider availability for connection '
                    f'{endpoint.conn_id!r} is unknown'
                ),
                subject=endpoint.conn_id,
                capability_source='provider',
            )
        )
    return reasons


def _write_mode_reasons(
    destination: EffectiveCapabilities, write_mode: WriteModeKind
) -> list[RejectionReason]:
    resolution = destination.resolve_write_mode(write_mode)
    if resolution.state is CapabilityState.SUPPORTED:
        return []
    code = (
        RejectionCode.READ_ONLY_TARGET
        if resolution.state is CapabilityState.UNSUPPORTED and destination.is_read_only
        else None
    )
    if code is None:
        code = (
            RejectionCode.UNSUPPORTED_WRITE_MODE
            if resolution.state is CapabilityState.UNSUPPORTED
            else RejectionCode.UNKNOWN_WRITE_MODE
        )
    return [
        RejectionReason(
            code=code,
            message=resolution.reason,
            subject=destination.conn_id,
            capability_source=resolution.source,
        )
    ]


def _require_feature(
    endpoint: EffectiveCapabilities, feature: str
) -> list[RejectionReason]:
    resolution = endpoint.resolve_feature(feature)
    if resolution.state is CapabilityState.SUPPORTED:
        return []
    code = (
        RejectionCode.UNSUPPORTED_FEATURE
        if resolution.state is CapabilityState.UNSUPPORTED
        else RejectionCode.UNKNOWN_FEATURE
    )
    return [
        RejectionReason(
            code=code,
            message=(
                f'Feature {feature!r} is {resolution.state.value}: {resolution.reason}'
            ),
            subject=endpoint.conn_id,
            capability_source=resolution.source,
        )
    ]


def _require_relation_operation(
    endpoint: EffectiveCapabilities,
    operation: Literal['dml', 'export_job', 'copy_job', 'clustering', 'rls_cls'],
) -> list[RejectionReason]:
    resolution = endpoint.resolve_relation_operation(operation)
    if resolution.state is CapabilityState.SUPPORTED:
        return []
    return [
        RejectionReason(
            code=RejectionCode.UNSUPPORTED_RELATION_OPERATION,
            message=(
                f'Relation operation {operation!r} is {resolution.state.value}: '
                f'{resolution.reason}'
            ),
            subject=endpoint.conn_id,
            capability_source=resolution.source,
        )
    ]


def _route_capability_reasons(
    endpoint: EffectiveCapabilities,
    route: TransferRouteKind,
    *,
    allow_unknown: bool = False,
) -> list[RejectionReason]:
    resolution = endpoint.resolve_route(route)
    if resolution.state is CapabilityState.SUPPORTED:
        return []
    if resolution.state is CapabilityState.UNKNOWN and allow_unknown:
        return []
    code = (
        RejectionCode.UNSUPPORTED_ROUTE
        if resolution.state is CapabilityState.UNSUPPORTED
        else RejectionCode.UNKNOWN_ROUTE
    )
    return [
        RejectionReason(
            code=code,
            message=(
                f'Route {route.value!r} is {resolution.state.value}: '
                f'{resolution.reason}'
            ),
            subject=endpoint.conn_id,
            capability_source=resolution.source,
        )
    ]


def _has_non_colocated_participant(ctx: _PlanContext) -> bool:
    participants: list[EffectiveCapabilities] = list(ctx.request.sources)
    if ctx.destination is not None:
        participants.append(ctx.destination)
    return any(
        not endpoint.is_colocated_with(ctx.target)
        for endpoint in _unique_endpoints(tuple(participants))
    )


def _relation_operation_requirement_reasons(
    ctx: _PlanContext,
) -> list[RejectionReason]:
    request = ctx.request
    reasons: list[RejectionReason] = []
    write_target = ctx.destination or ctx.target
    if request.require_dml:
        reasons.extend(_require_relation_operation(write_target, 'dml'))
    if request.require_clustering:
        reasons.extend(_require_relation_operation(write_target, 'clustering'))
    unique_sources = _unique_endpoints(request.sources)
    if request.require_export_job:
        for source in unique_sources:
            reasons.extend(_require_relation_operation(source, 'export_job'))
    if request.require_copy_job:
        for source in unique_sources:
            reasons.extend(_require_relation_operation(source, 'copy_job'))
    if request.require_rls_cls:
        rls_endpoints = _unique_endpoints((
            *request.sources,
            *(() if ctx.destination is None else (ctx.destination,)),
        ))
        for endpoint in rls_endpoints:
            reasons.extend(_require_relation_operation(endpoint, 'rls_cls'))
    return reasons


def _feature_requirement_reasons(
    route: TransferRouteKind, ctx: _PlanContext
) -> list[RejectionReason]:
    request = ctx.request
    reasons: list[RejectionReason] = []
    if request.dry_run:
        reasons.extend(_require_feature(ctx.target, 'dry_run'))
    if request.deferrable:
        reasons.extend(_require_feature(ctx.target, 'deferrable'))
        if (
            route is not TransferRouteKind.SAME_ENGINE_SQL
            and _has_non_colocated_participant(ctx)
        ):
            reasons.append(
                RejectionReason(
                    code=RejectionCode.UNSUPPORTED_FEATURE,
                    message=(
                        'deferrable execution is supported only for '
                        'same-engine operations'
                    ),
                    subject=ctx.target.conn_id,
                    capability_source='policy',
                )
            )
    if request.require_temp_tables:
        reasons.extend(_require_feature(ctx.target, 'temp_tables'))
    if request.require_session_temp_tables:
        reasons.extend(_require_feature(ctx.target, 'session_temp_tables'))
    reasons.extend(_relation_operation_requirement_reasons(ctx))
    return reasons


def _common_reasons(
    route: TransferRouteKind, ctx: _PlanContext
) -> list[RejectionReason]:
    reasons: list[RejectionReason] = []
    for endpoint in ctx.endpoints:
        check_provider = route is not TransferRouteKind.FEDERATED_QUERY or (
            endpoint.conn_id == ctx.target.conn_id
            or (
                ctx.destination is not None
                and endpoint.conn_id == ctx.destination.conn_id
            )
        )
        reasons.extend(
            _endpoint_common_reasons(
                endpoint, ctx.policy, check_provider=check_provider
            )
        )
    if ctx.destination is not None and ctx.write_mode is not None:
        reasons.extend(_write_mode_reasons(ctx.destination, ctx.write_mode))
    reasons.extend(_feature_requirement_reasons(route, ctx))
    for endpoint in ctx.endpoints:
        if (
            route is TransferRouteKind.FEDERATED_QUERY
            and endpoint.conn_id != ctx.target.conn_id
        ):
            reasons.extend(
                _route_capability_reasons(endpoint, route, allow_unknown=True)
            )
        else:
            reasons.extend(_route_capability_reasons(endpoint, route))
    return reasons


def _colocation_reasons(
    endpoint: EffectiveCapabilities, target: EffectiveCapabilities
) -> list[RejectionReason]:
    if endpoint.is_colocated_with(target):
        return []
    if endpoint.engine_kind is not target.engine_kind:
        return [
            RejectionReason(
                code=RejectionCode.ENGINE_MISMATCH,
                message=(
                    f'Engine mismatch between {endpoint.conn_id!r} '
                    f'({endpoint.engine_kind.value}) and {target.conn_id!r} '
                    f'({target.engine_kind.value})'
                ),
                subject=endpoint.conn_id,
                capability_source='engine',
            )
        ]
    return [
        RejectionReason(
            code=RejectionCode.ISOLATED_CONNECTIONS,
            message=(
                f'Connection {endpoint.conn_id!r} is not colocated with '
                f'execution connection {target.conn_id!r}'
            ),
            subject=endpoint.conn_id,
            capability_source='connector',
        )
    ]


def _same_engine_reasons(ctx: _PlanContext) -> list[RejectionReason]:
    participants: list[EffectiveCapabilities] = list(ctx.request.sources)
    if ctx.destination is not None:
        participants.append(ctx.destination)
    reasons: list[RejectionReason] = []
    for endpoint in _unique_endpoints(tuple(participants)):
        reasons.extend(_colocation_reasons(endpoint, ctx.target))
        reasons.extend(
            _region_reasons(
                ctx.policy,
                endpoint,
                ctx.target,
                subject=endpoint.conn_id,
            )
        )
    return reasons


def _mapping_region_reasons(
    policy: PlannerPolicy,
    mapping: FederationMapping,
    source: EffectiveCapabilities,
    target: EffectiveCapabilities,
) -> list[RejectionReason]:
    mapping_region = normalize_region(mapping.region)
    label = f'mapping {mapping.federation_conn_id!r}'
    if mapping_region is None:
        if not policy.require_known_region:
            return []
        return [
            RejectionReason(
                code=RejectionCode.UNKNOWN_REGION,
                message=f'{label} has an unknown region',
                subject=source.conn_id,
                capability_source='connector',
            )
        ]
    reasons = _compare_regions(
        policy,
        left_region=mapping_region,
        left_label=label,
        right_region=source.normalized_region,
        right_label=repr(source.conn_id),
        subject=source.conn_id,
    )
    reasons.extend(
        _compare_regions(
            policy,
            left_region=mapping_region,
            left_label=label,
            right_region=target.normalized_region,
            right_label=repr(target.conn_id),
            subject=source.conn_id,
        )
    )
    return reasons


def _matching_mappings(
    source: EffectiveCapabilities,
    target: EffectiveCapabilities,
    request: ExecutionRequest,
) -> tuple[FederationMapping, ...]:
    all_mappings = (
        *request.federation_mappings,
        *target.connector.federation_mappings,
        *source.connector.federation_mappings,
    )
    return tuple(
        mapping
        for mapping in all_mappings
        if mapping.source_conn_id == source.conn_id
        and mapping.target_conn_id == target.conn_id
    )


def _mechanism_compatible(
    mapping: FederationMapping,
    source: EffectiveCapabilities,
    target: EffectiveCapabilities,
) -> bool:
    allowed = _VALID_FEDERATION_MECHANISMS.get(mapping.mechanism)
    if allowed is None:
        return False
    allowed_sources, allowed_targets = allowed
    return (
        source.engine_kind in allowed_sources and target.engine_kind in allowed_targets
    )


def _resolve_federation_mapping(
    policy: PlannerPolicy,
    source: EffectiveCapabilities,
    target: EffectiveCapabilities,
    request: ExecutionRequest,
) -> tuple[FederationMapping | None, list[RejectionReason]]:
    candidates = _matching_mappings(source, target, request)
    if not candidates:
        return None, [
            RejectionReason(
                code=RejectionCode.MISSING_FEDERATION_MAPPING,
                message=(
                    f'No federation mapping for source {source.conn_id!r} '
                    f'to target {target.conn_id!r}'
                ),
                subject=source.conn_id,
                capability_source='connector',
            )
        ]
    approved = [mapping for mapping in candidates if mapping.approved]
    if not approved:
        return None, [
            RejectionReason(
                code=RejectionCode.UNAPPROVED_FEDERATION_MAPPING,
                message=(
                    f'Federation mapping for source {source.conn_id!r} '
                    f'to target {target.conn_id!r} is not approved'
                ),
                subject=source.conn_id,
                capability_source='connector',
            )
        ]
    compatible = [
        mapping
        for mapping in approved
        if _mechanism_compatible(mapping, source, target)
    ]
    if not compatible:
        mechanisms = ', '.join(
            sorted({mapping.mechanism.value for mapping in approved})
        )
        return None, [
            RejectionReason(
                code=RejectionCode.UNSUPPORTED_FEATURE,
                message=(
                    f'Federation mechanism {mechanisms!r} is not supported '
                    f'between source engine {source.engine_kind.value!r} and '
                    f'target engine {target.engine_kind.value!r}'
                ),
                subject=source.conn_id,
                capability_source='engine',
            )
        ]
    first_region_reasons: list[RejectionReason] | None = None
    for mapping in compatible:
        region_reasons = _mapping_region_reasons(policy, mapping, source, target)
        if not region_reasons:
            return mapping, []
        if first_region_reasons is None:
            first_region_reasons = region_reasons
    return None, first_region_reasons or []


def _federated_reasons(
    ctx: _PlanContext,
) -> tuple[list[RejectionReason], tuple[FederationMapping, ...], tuple[str, ...]]:
    policy = ctx.policy
    target = ctx.target
    reasons: list[RejectionReason] = []
    if not policy.allow_federation:
        reasons.append(
            RejectionReason(
                code=RejectionCode.ROUTE_DISABLED_BY_POLICY,
                message='Federated queries are disabled by planner policy',
                capability_source='policy',
            )
        )
    if policy.movement is MovementMode.DENY:
        reasons.append(
            RejectionReason(
                code=RejectionCode.MOVEMENT_DENIED,
                message='Federated queries are denied by movement policy',
                capability_source='policy',
            )
        )
    if ctx.destination is not None:
        reasons.extend(_colocation_reasons(ctx.destination, target))
        reasons.extend(
            _region_reasons(
                policy,
                ctx.destination,
                target,
                subject=ctx.destination.conn_id,
            )
        )
    reasons.extend(_require_feature(target, 'federation'))
    mappings: list[FederationMapping] = []
    moved_source_conn_ids: list[str] = []
    for source in _unique_endpoints(ctx.request.sources):
        if source.is_colocated_with(target):
            continue
        moved_source_conn_ids.append(source.conn_id)
        reasons.extend(_region_reasons(policy, source, target, subject=source.conn_id))
        mapping, mapping_reasons = _resolve_federation_mapping(
            policy, source, target, ctx.request
        )
        reasons.extend(mapping_reasons)
        if mapping is not None:
            mappings.append(mapping)
    if not moved_source_conn_ids and (
        ctx.destination is None or ctx.destination.is_colocated_with(target)
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.NO_MOVEMENT_REQUIRED,
                message=(
                    'All sources are already colocated with execution target; '
                    'federation is not required'
                ),
                capability_source='policy',
            )
        )
    return reasons, tuple(mappings), tuple(moved_source_conn_ids)


def _receiving_endpoints(
    ctx: _PlanContext,
    moved_sources: tuple[EffectiveCapabilities, ...],
    *,
    destination_moved: bool,
) -> tuple[EffectiveCapabilities, ...]:
    receivers: list[EffectiveCapabilities] = []
    if moved_sources:
        receivers.append(ctx.target)
    if destination_moved and ctx.destination is not None:
        receivers.append(ctx.destination)
    return _unique_endpoints(tuple(receivers))


def _direct_arrow_reasons(
    ctx: _PlanContext,
    moved_sources: tuple[EffectiveCapabilities, ...],
    export_sources: tuple[EffectiveCapabilities, ...],
    *,
    destination_moved: bool,
) -> list[RejectionReason]:
    reasons: list[RejectionReason] = []
    if not ctx.policy.allow_direct_streaming:
        reasons.append(
            RejectionReason(
                code=RejectionCode.ROUTE_DISABLED_BY_POLICY,
                message='Direct Arrow streaming is disabled by planner policy',
                capability_source='policy',
            )
        )
    for source in export_sources:
        reasons.extend(_require_feature(source, 'direct_arrow_read'))
    for receiver in _receiving_endpoints(
        ctx, moved_sources, destination_moved=destination_moved
    ):
        reasons.extend(_require_feature(receiver, 'direct_arrow_write'))
    return reasons


def _permitted_request_staging_routes(
    ctx: _PlanContext, endpoints: tuple[EffectiveCapabilities, ...]
) -> tuple[StagingRoute, ...]:
    restricted_sets: list[set[tuple[str, str]]] = []
    for endpoint in endpoints:
        if not endpoint.connector.staging_routes:
            continue
        restricted_sets.append({
            (route.scheme, route.bucket) for route in endpoint.connector.staging_routes
        })
    selected: dict[tuple[str, str], StagingRoute] = {}
    for route in ctx.request.staging_routes:
        key = (route.scheme, route.bucket)
        if all(key in allowed for allowed in restricted_sets):
            selected.setdefault(key, route)
    return tuple(selected.values())


def _staging_candidates(
    ctx: _PlanContext,
    staging_endpoints: tuple[EffectiveCapabilities, ...] = (),
) -> tuple[StagingRoute, ...]:
    """Return eligible staging route candidates.

    Request-level staging routes must be permitted by every endpoint that
    declares connector-level staging routes. Without request-level routes, the
    shared connector routes are the intersection across all participating
    endpoints, so every endpoint must declare the shared
    ``(route.scheme, route.bucket)`` key. ``StagingRoute.formats`` and
    ``StagingRoute.conn_id`` are metadata carried on the selected route and are
    not filtered here unless extended by callers.
    """
    endpoints = staging_endpoints or ctx.endpoints
    if ctx.request.staging_routes:
        return _permitted_request_staging_routes(ctx, endpoints)
    shared: dict[tuple[str, str], StagingRoute] | None = None
    for endpoint in endpoints:
        routes: dict[tuple[str, str], StagingRoute] = {}
        for route in endpoint.connector.staging_routes:
            routes.setdefault((route.scheme, route.bucket), route)
        if shared is None:
            shared = routes
        else:
            shared = {key: value for key, value in shared.items() if key in routes}
    return tuple((shared or {}).values())


def _staging_region_reasons(
    policy: PlannerPolicy,
    staging: StagingRoute,
    endpoints: tuple[EffectiveCapabilities, ...],
) -> list[RejectionReason]:
    reasons: list[RejectionReason] = []
    staging_region = normalize_region(staging.region)
    if policy.require_known_region and staging_region is None:
        reasons.append(
            RejectionReason(
                code=RejectionCode.UNKNOWN_REGION,
                message=(
                    f'Staging route {staging.scheme}://{staging.bucket} '
                    'has an unknown region'
                ),
                capability_source='connector',
            )
        )
    same_region_required = (
        policy.require_same_region_staging and not policy.allow_cross_region
    )
    for endpoint in endpoints:
        endpoint_region = endpoint.normalized_region
        if policy.require_known_region and endpoint_region is None:
            reasons.append(
                RejectionReason(
                    code=RejectionCode.UNKNOWN_REGION,
                    message=(f'Region is unknown for connection {endpoint.conn_id!r}'),
                    subject=endpoint.conn_id,
                    capability_source='connector',
                )
            )
        if (
            same_region_required
            and staging_region is not None
            and endpoint_region is not None
            and staging_region != endpoint_region
        ):
            reasons.append(
                RejectionReason(
                    code=RejectionCode.REGION_MISMATCH,
                    message=(
                        f'Staging region {staging_region} does not match '
                        f'{endpoint.conn_id!r} region {endpoint_region}'
                    ),
                    subject=endpoint.conn_id,
                    capability_source='connector',
                )
            )
    return reasons


def _select_staging_route(
    ctx: _PlanContext,
    staging_endpoints: tuple[EffectiveCapabilities, ...] = (),
) -> tuple[StagingRoute | None, list[RejectionReason]]:
    candidates = _staging_candidates(ctx, staging_endpoints)
    region_endpoints = staging_endpoints or ctx.endpoints
    if not candidates:
        return None, [
            RejectionReason(
                code=RejectionCode.MISSING_STAGING_ROUTE,
                message=(
                    'No configured staging route is shared by all involved connections'
                ),
                capability_source='connector',
            )
        ]
    first_reasons: list[RejectionReason] | None = None
    for candidate in candidates:
        region_reasons = _staging_region_reasons(
            ctx.policy, candidate, region_endpoints
        )
        if not region_reasons:
            return candidate, []
        if first_reasons is None:
            first_reasons = region_reasons
    return None, first_reasons or [
        RejectionReason(
            code=RejectionCode.MISSING_STAGING_ROUTE,
            message='No eligible staging route is available',
            capability_source='connector',
        )
    ]


def _staging_reasons(
    ctx: _PlanContext,
    moved_sources: tuple[EffectiveCapabilities, ...],
    export_sources: tuple[EffectiveCapabilities, ...],
    *,
    destination_moved: bool,
) -> tuple[StagingRoute | None, list[RejectionReason]]:
    reasons: list[RejectionReason] = []
    if not ctx.policy.allow_staging:
        reasons.append(
            RejectionReason(
                code=RejectionCode.ROUTE_DISABLED_BY_POLICY,
                message='Staged object storage transfers are disabled by policy',
                capability_source='policy',
            )
        )
    for source in export_sources:
        reasons.extend(_require_feature(source, 'staging_export'))
    receivers = _receiving_endpoints(
        ctx, moved_sources, destination_moved=destination_moved
    )
    for receiver in receivers:
        reasons.extend(_require_feature(receiver, 'staging_import'))
    staging_endpoints = _unique_endpoints((*export_sources, *receivers))
    staging_route, staging_reasons = _select_staging_route(ctx, staging_endpoints)
    reasons.extend(staging_reasons)
    return staging_route, reasons


def _bounded_local_reasons(ctx: _PlanContext) -> list[RejectionReason]:
    bounded = ctx.policy.bounded_local
    request = ctx.request
    if not bounded.enabled:
        return [
            RejectionReason(
                code=RejectionCode.LOCAL_EXECUTION_DISABLED,
                message='Bounded local fallback execution is disabled by policy',
                capability_source='policy',
            )
        ]
    reasons: list[RejectionReason] = []
    if not bounded.is_bounded:
        reasons.append(
            RejectionReason(
                code=RejectionCode.LOCAL_EXECUTION_UNBOUNDED,
                message=('Bounded local fallback requires max_rows or max_bytes'),
                capability_source='policy',
            )
        )
    if bounded.require_known_estimate:
        if bounded.max_rows is not None and request.estimated_rows is None:
            reasons.append(
                RejectionReason(
                    code=RejectionCode.LOCAL_EXECUTION_UNBOUNDED,
                    message=('Row estimate is required for bounded local execution'),
                    capability_source='request',
                )
            )
        if bounded.max_bytes is not None and request.estimated_bytes is None:
            reasons.append(
                RejectionReason(
                    code=RejectionCode.LOCAL_EXECUTION_UNBOUNDED,
                    message=('Byte estimate is required for bounded local execution'),
                    capability_source='request',
                )
            )
    if (
        bounded.max_rows is not None
        and request.estimated_rows is not None
        and request.estimated_rows > bounded.max_rows
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED,
                message=(
                    f'Estimated rows {request.estimated_rows} exceeds '
                    f'limit {bounded.max_rows}'
                ),
                capability_source='request',
            )
        )
    if (
        bounded.max_bytes is not None
        and request.estimated_bytes is not None
        and request.estimated_bytes > bounded.max_bytes
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED,
                message=(
                    f'Estimated bytes {request.estimated_bytes} exceeds '
                    f'limit {bounded.max_bytes}'
                ),
                capability_source='request',
            )
        )
    return reasons


def _staging_limit_reasons(ctx: _PlanContext) -> list[RejectionReason]:
    policy = ctx.policy
    reasons: list[RejectionReason] = []
    if (
        policy.max_staged_rows is not None
        and ctx.request.estimated_rows is not None
        and ctx.request.estimated_rows > policy.max_staged_rows
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.STAGING_ROW_LIMIT_EXCEEDED,
                message=(
                    f'Estimated rows {ctx.request.estimated_rows} exceeds '
                    f'max_staged_rows limit {policy.max_staged_rows}'
                ),
                capability_source='policy',
            )
        )
    if (
        policy.max_staged_bytes is not None
        and ctx.request.estimated_bytes is not None
        and ctx.request.estimated_bytes > policy.max_staged_bytes
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.STAGING_BYTE_LIMIT_EXCEEDED,
                message=(
                    f'Estimated bytes {ctx.request.estimated_bytes} exceeds '
                    f'max_staged_bytes limit {policy.max_staged_bytes}'
                ),
                capability_source='policy',
            )
        )
    return reasons


def _alloydb_sync_reasons(
    ctx: _PlanContext,
    moved_sources: tuple[EffectiveCapabilities, ...],
) -> list[RejectionReason]:
    target = ctx.destination or ctx.target
    reasons: list[RejectionReason] = []
    if not ctx.policy.allow_alloydb_sync:
        reasons.append(
            RejectionReason(
                code=RejectionCode.ROUTE_DISABLED_BY_POLICY,
                message=(
                    'AlloyDB BigQuery sync (alloydb_sync) is disabled by '
                    'policy; opt in with PlannerPolicy(allow_alloydb_sync=True)'
                ),
                capability_source='policy',
            )
        )
    if ctx.write_mode is WriteModeKind.READER_SAFE_REPLACE:
        reasons.append(
            RejectionReason(
                code=RejectionCode.UNSAFE_REPLACE_STRATEGY,
                message=(
                    'alloydb_sync replace drops and recreates the target table '
                    'upfront, exposing an empty or partial table to concurrent '
                    'readers during import; it cannot satisfy reader-safe '
                    'replacement (#77)'
                ),
                subject=target.conn_id,
                capability_source='engine',
            )
        )
    source_endpoints = moved_sources or ctx.request.sources
    if (
        any(
            source.engine_kind is not EngineKind.BIGQUERY for source in source_endpoints
        )
        or target.engine_kind is not EngineKind.ALLOYDB
    ):
        reasons.append(
            RejectionReason(
                code=RejectionCode.ENGINE_MISMATCH,
                message=(
                    'alloydb_sync requires a BigQuery source and an AlloyDB destination'
                ),
                subject=target.conn_id,
                capability_source='engine',
            )
        )
    if ctx.write_mode is not None and ctx.write_mode not in {
        WriteModeKind.APPEND,
        WriteModeKind.REPLACE,
        WriteModeKind.REPLACE_TRUNCATE,
        WriteModeKind.READER_SAFE_REPLACE,
    }:
        reasons.append(
            RejectionReason(
                code=RejectionCode.UNSUPPORTED_WRITE_MODE,
                message=(
                    f'Write mode {ctx.write_mode.value!r} is not supported '
                    'by alloydb_sync'
                ),
                subject=target.conn_id,
                capability_source='engine',
            )
        )
    return reasons


def _duckdb_download_reasons(
    target: EffectiveCapabilities,
    moved_sources: tuple[EffectiveCapabilities, ...],
) -> list[RejectionReason]:
    if target.engine_kind is EngineKind.DUCKDB and moved_sources:
        return [
            RejectionReason(
                code=RejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN,
                message=(
                    'Implicit local download from remote source(s) to DuckDB is '
                    'forbidden; declare explicitly approved local files only'
                ),
                subject=target.conn_id,
                capability_source='policy',
            )
        ]
    return []


def _physical_reasons(
    route: TransferRouteKind, ctx: _PlanContext
) -> tuple[list[RejectionReason], StagingRoute | None, tuple[str, ...]]:
    policy = ctx.policy
    target = ctx.target
    destination = ctx.destination
    moved_sources = tuple(
        source for source in ctx.request.sources if not source.is_colocated_with(target)
    )
    destination_moved = destination is not None and not destination.is_colocated_with(
        target
    )
    reasons: list[RejectionReason] = []
    if policy.movement in {MovementMode.DENY, MovementMode.FEDERATED_ONLY}:
        reasons.append(
            RejectionReason(
                code=RejectionCode.MOVEMENT_DENIED,
                message=(
                    f'Physical data movement is denied by movement policy '
                    f'{policy.movement.value!r}'
                ),
                capability_source='policy',
            )
        )
    if ctx.request.dry_run and not policy.allow_movement_on_dry_run:
        reasons.append(
            RejectionReason(
                code=RejectionCode.DRY_RUN_MOVEMENT_FORBIDDEN,
                message='Physical data movement is forbidden on dry runs',
                capability_source='policy',
            )
        )
    if not moved_sources and not destination_moved:
        reasons.append(
            RejectionReason(
                code=RejectionCode.NO_MOVEMENT_REQUIRED,
                message=(
                    'All endpoints are already colocated; physical movement '
                    'route is not applicable'
                ),
                capability_source='policy',
            )
        )
        reasons.extend(_same_engine_reasons(ctx))
    for source in moved_sources:
        reasons.extend(_region_reasons(policy, source, target, subject=source.conn_id))
    if destination_moved and destination is not None:
        reasons.extend(
            _region_reasons(policy, target, destination, subject=destination.conn_id)
        )
    reasons.extend(_staging_limit_reasons(ctx))
    reasons.extend(_duckdb_download_reasons(target, moved_sources))
    export_sources = (
        _unique_endpoints((*moved_sources, target))
        if destination_moved
        else moved_sources
    )
    staging_route: StagingRoute | None = None
    if route is TransferRouteKind.DIRECT_ARROW_STREAM:
        reasons.extend(
            _direct_arrow_reasons(
                ctx,
                moved_sources,
                export_sources,
                destination_moved=destination_moved,
            )
        )
    elif route is TransferRouteKind.STAGED_OBJECT_STORAGE:
        staging_route, staging_reasons = _staging_reasons(
            ctx,
            moved_sources,
            export_sources,
            destination_moved=destination_moved,
        )
        reasons.extend(staging_reasons)
    elif route is TransferRouteKind.BOUNDED_LOCAL_FALLBACK:
        reasons.extend(_bounded_local_reasons(ctx))
    elif route is TransferRouteKind.ALLOYDB_SYNC:
        reasons.extend(_alloydb_sync_reasons(ctx, moved_sources))
    moved_ids = tuple(source.conn_id for source in moved_sources)
    return reasons, staging_route, moved_ids


def _evaluate_route(route: TransferRouteKind, ctx: _PlanContext) -> CandidateEvaluation:
    reasons = _common_reasons(route, ctx)
    staging_route: StagingRoute | None = None
    federation_mappings: tuple[FederationMapping, ...] = ()
    moved_source_conn_ids: tuple[str, ...] = ()
    if route is TransferRouteKind.SAME_ENGINE_SQL:
        reasons.extend(_same_engine_reasons(ctx))
    elif route is TransferRouteKind.FEDERATED_QUERY:
        federated_reasons, federation_mappings, moved_source_conn_ids = (
            _federated_reasons(ctx)
        )
        reasons.extend(federated_reasons)
    else:
        physical_reasons, staging_route, moved_source_conn_ids = _physical_reasons(
            route, ctx
        )
        reasons.extend(physical_reasons)
    unique_reasons: list[RejectionReason] = []
    seen_reasons: set[tuple[RejectionCode, str, str | None]] = set()
    for reason in reasons:
        key = (reason.code, reason.message, reason.subject)
        if key not in seen_reasons:
            seen_reasons.add(key)
            unique_reasons.append(reason)
    return CandidateEvaluation(
        route=route,
        eligible=not unique_reasons,
        reasons=tuple(unique_reasons),
        staging_route=staging_route,
        federation_mappings=federation_mappings,
        moved_source_conn_ids=moved_source_conn_ids,
    )


def evaluate_execution_plan(
    request: ExecutionRequest, policy: PlannerPolicy | None = None
) -> ExecutionPlanDecision:
    """Evaluate all preferred routes and select the first eligible one."""
    active_policy = policy or PlannerPolicy()
    target = request.effective_execution_target
    destination = request.destination
    endpoints = _involved_endpoints(request, target, destination)
    write_mode = (
        None if request.write_mode is None else write_mode_kind(request.write_mode)
    )
    ctx = _PlanContext(
        request=request,
        policy=active_policy,
        target=target,
        destination=destination,
        endpoints=endpoints,
        write_mode=write_mode,
    )
    evaluations: list[CandidateEvaluation] = []
    selected_route: TransferRouteKind | None = None
    selected_candidate: CandidateEvaluation | None = None
    for route in _ordered_routes(active_policy.preferred_routes):
        evaluation = _evaluate_route(route, ctx)
        evaluations.append(evaluation)
        if evaluation.eligible and selected_candidate is None:
            selected_route = route
            selected_candidate = evaluation
    return ExecutionPlanDecision(
        selected_route=selected_route,
        selected_candidate=selected_candidate,
        evaluations=tuple(evaluations),
        execution_conn_id=target.conn_id,
        destination_conn_id=(destination.conn_id if destination is not None else None),
        write_mode=write_mode,
        remote_facts_used=any(endpoint.remote_facts_resolved for endpoint in endpoints),
    )


def select_execution_route(
    request: ExecutionRequest, policy: PlannerPolicy | None = None
) -> CandidateEvaluation:
    """Return the selected candidate or raise ExecutionPolicyError."""
    return evaluate_execution_plan(request, policy).require_selected()
