"""Capability-aware transfer routing planner with strict route guarantees."""

from __future__ import annotations

import importlib.util
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from airsql.modes import Append, DeleteInsert, ExecuteDDL, Merge, Replace
from airsql.planner.capabilities import (
    EngineKind,
    TransferRouteKind,
    WriteModeKind,
    describe_direct_arrow_readiness,
    redact_secrets,
    write_mode_kind,
)
from airsql.planner.policies import (
    BoundedLocalPolicy,
    ExecutionPolicyError,
    ExecutionRequest,
    MovementMode,
    PlannerPolicy,
    evaluate_execution_plan,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from airsql.modes import WriteMode
    from airsql.planner.capabilities import (
        DirectArrowReadiness,
        EffectiveCapabilities,
        StagingRoute,
    )
    from airsql.planner.policies import CandidateEvaluation, ExecutionPlanDecision
    from airsql.schema import SchemaContract

DEFAULT_BOUNDED_LOCAL_MAX_ROWS = 10_000_000

_BQ_PG_DESTINATIONS: frozenset[EngineKind] = frozenset({
    EngineKind.POSTGRES,
    EngineKind.ALLOYDB,
})
_PG_SOURCES: frozenset[EngineKind] = frozenset({
    EngineKind.POSTGRES,
    EngineKind.ALLOYDB,
})
_BQ_PG_ALLOWED_KINDS: frozenset[WriteModeKind] = frozenset({
    WriteModeKind.APPEND,
    WriteModeKind.REPLACE_TRUNCATE,
    WriteModeKind.READER_SAFE_REPLACE,
    WriteModeKind.DELETE_INSERT,
    WriteModeKind.MERGE,
})
_GCS_STAGING_ALLOWED_KINDS: frozenset[WriteModeKind] = frozenset({
    WriteModeKind.APPEND,
    WriteModeKind.REPLACE,
    WriteModeKind.REPLACE_TRUNCATE,
    WriteModeKind.FAIL_IF_EXISTS,
})


class ExecutionStrategyKind(StrEnum):
    """Concrete execution strategies an operator can execute."""

    SAME_CONNECTION_SQL = 'same_connection_sql'
    BQ_TO_PG_DIRECT_ARROW = 'bq_to_pg_direct_arrow'
    BQ_TO_PG_GCS_STAGING = 'bq_to_pg_gcs_staging'
    PG_TO_BQ_GCS_STAGING = 'pg_to_bq_gcs_staging'
    OBJECT_STORAGE_STAGED = 'object_storage_staged'
    ALLOYDB_SYNC = 'alloydb_sync'
    BOUNDED_GENERIC = 'bounded_generic'


_ROUTE_STRATEGIES: dict[TransferRouteKind, tuple[ExecutionStrategyKind, ...]] = {
    TransferRouteKind.SAME_ENGINE_SQL: (ExecutionStrategyKind.SAME_CONNECTION_SQL,),
    TransferRouteKind.DIRECT_ARROW_STREAM: (
        ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW,
    ),
    TransferRouteKind.STAGED_OBJECT_STORAGE: (
        ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING,
        ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING,
        ExecutionStrategyKind.OBJECT_STORAGE_STAGED,
    ),
    TransferRouteKind.ALLOYDB_SYNC: (ExecutionStrategyKind.ALLOYDB_SYNC,),
    TransferRouteKind.BOUNDED_LOCAL_FALLBACK: (ExecutionStrategyKind.BOUNDED_GENERIC,),
}


def _module_available(module_name: str) -> bool:
    try:
        return importlib.util.find_spec(module_name) is not None
    except (ImportError, ValueError):
        return False


def _redact_json(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, str):
        return redact_secrets(value)
    if isinstance(value, dict):
        return {key: _redact_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_json(item) for item in value]
    return value


def _redact_mapping(mapping: dict[str, Any]) -> dict[str, Any]:
    return {key: _redact_json(value) for key, value in mapping.items()}


@dataclass(frozen=True, slots=True, kw_only=True)
class TransferRoutingRequest:
    """Inputs describing a capability-aware transfer routing decision."""

    source: EffectiveCapabilities
    destination: EffectiveCapabilities
    write_mode: WriteMode | WriteModeKind
    schema_contract: SchemaContract | None = None
    staging_routes: tuple[StagingRoute, ...] = ()
    has_query_params: bool = False
    has_timestamp_column: bool = False
    is_session_temp_target: bool = False
    deferrable: bool = False
    dry_run: bool = False
    estimated_rows: int | None = None
    estimated_bytes: int | None = None

    @property
    def mode_kind(self) -> WriteModeKind:
        """Return the normalized write mode kind."""
        return write_mode_kind(self.write_mode)


@dataclass(frozen=True, slots=True, kw_only=True)
class StrategyCandidateEvaluation:
    """Evaluation outcome for one concrete execution strategy."""

    strategy: ExecutionStrategyKind
    route: TransferRouteKind
    eligible: bool
    reasons: tuple[str, ...] = ()
    staging_route: StagingRoute | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'strategy', ExecutionStrategyKind(self.strategy))
        object.__setattr__(self, 'route', TransferRouteKind(self.route))
        object.__setattr__(
            self,
            'reasons',
            tuple(redact_secrets(str(reason)) for reason in self.reasons),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return _redact_mapping({
            'strategy': self.strategy.value,
            'route': self.route.value,
            'eligible': self.eligible,
            'reasons': list(self.reasons),
            'staging_route': (
                self.staging_route.to_dict() if self.staging_route is not None else None
            ),
        })


@dataclass(frozen=True, slots=True, kw_only=True)
class TransferRoutingDecision:
    """Deterministic transfer routing decision across all strategy candidates."""

    selected_strategy: ExecutionStrategyKind | None
    selected_route: TransferRouteKind | None
    selected_staging_route: StagingRoute | None
    selection_reason: str
    will_move_data: bool
    dry_run: bool
    source_conn_id: str
    destination_conn_id: str
    source_engine: EngineKind
    destination_engine: EngineKind
    write_mode: WriteModeKind
    plan_decision: ExecutionPlanDecision
    direct_arrow_readiness: DirectArrowReadiness | None
    evaluations: tuple[StrategyCandidateEvaluation, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, 'selection_reason', redact_secrets(self.selection_reason)
        )

    @property
    def is_allowed(self) -> bool:
        """Return True when an execution strategy was selected."""
        return self.selected_strategy is not None

    def explain(self) -> str:
        """Return a deterministic, redacted summary of the routing decision."""
        selected = (
            self.selected_strategy.value
            if self.selected_strategy is not None
            else 'NO_ELIGIBLE_STRATEGY'
        )
        lines = [
            f'Selected strategy: {selected}',
            f'Selection reason: {self.selection_reason}',
        ]
        for evaluation in self.evaluations:
            if evaluation.eligible:
                continue
            details = '; '.join(evaluation.reasons) or 'rejected'
            lines.append(f'Rejected strategy {evaluation.strategy.value}: {details}')
        return redact_secrets('\n'.join(lines))

    def format_log_message(self) -> str:
        """Return a single concise, redacted log line."""
        prefix = '[DRY RUN] ' if self.dry_run else ''
        selected = (
            self.selected_strategy.value
            if self.selected_strategy is not None
            else 'NO_ELIGIBLE_STRATEGY'
        )
        route = self.selected_route.value if self.selected_route is not None else 'none'
        reason = ' '.join(self.selection_reason.splitlines())
        message = (
            f'{prefix}Execution strategy: {selected} '
            f'(route={route}, src={self.source_conn_id}->{self.destination_conn_id}, '
            f'mode={self.write_mode.value}) | reason: {reason}'
        )
        return redact_secrets(message)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic, redacted dictionary."""
        return _redact_mapping({
            'selected_strategy': (
                self.selected_strategy.value
                if self.selected_strategy is not None
                else None
            ),
            'selected_route': (
                self.selected_route.value if self.selected_route is not None else None
            ),
            'selected_staging_route': (
                self.selected_staging_route.to_dict()
                if self.selected_staging_route is not None
                else None
            ),
            'selection_reason': self.selection_reason,
            'will_move_data': self.will_move_data,
            'dry_run': self.dry_run,
            'source_conn_id': self.source_conn_id,
            'destination_conn_id': self.destination_conn_id,
            'source_engine': self.source_engine.value,
            'destination_engine': self.destination_engine.value,
            'write_mode': self.write_mode.value,
            'plan_decision': self.plan_decision.to_dict(),
            'direct_arrow_readiness': (
                self.direct_arrow_readiness.to_dict()
                if self.direct_arrow_readiness is not None
                else None
            ),
            'evaluations': [item.to_dict() for item in self.evaluations],
        })

    def require_selected(self) -> StrategyCandidateEvaluation:
        """Return the selected evaluation or raise TransferRoutingError."""
        target = self.selected_strategy
        if target is None:
            raise TransferRoutingError(self)
        selected = next(
            (
                item
                for item in self.evaluations
                if item.eligible and item.strategy is target
            ),
            None,
        )
        if selected is None:
            raise TransferRoutingError(self)
        return selected


class TransferRoutingError(ExecutionPolicyError):
    """Raised when no transfer execution strategy is eligible."""

    def __init__(self, decision: TransferRoutingDecision) -> None:
        self.decision = decision.plan_decision
        self.routing_decision = decision
        ValueError.__init__(self, decision.explain())


@dataclass(frozen=True, slots=True, kw_only=True)
class _RouteContext:
    request: TransferRoutingRequest
    execution_request: ExecutionRequest
    policy: PlannerPolicy
    plan_decision: ExecutionPlanDecision
    capability_decision: ExecutionPlanDecision
    module_checker: Callable[[str], bool]
    direct_arrow_readiness: DirectArrowReadiness | None


def default_operator_routing_policy() -> PlannerPolicy:
    """Return the default bounded routing policy used by operators."""
    return PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_direct_streaming=True,
        allow_staging=True,
        bounded_local=BoundedLocalPolicy(
            enabled=True,
            max_rows=DEFAULT_BOUNDED_LOCAL_MAX_ROWS,
            require_known_estimate=False,
        ),
    )


def _ordered_strategy_candidates(
    routes: tuple[TransferRouteKind, ...],
) -> tuple[ExecutionStrategyKind, ...]:
    seen: set[TransferRouteKind] = set()
    ordered: list[ExecutionStrategyKind] = []
    for route in routes:
        kind = TransferRouteKind(route)
        if kind in seen:
            continue
        seen.add(kind)
        ordered.extend(_ROUTE_STRATEGIES.get(kind, ()))
    return tuple(ordered)


def _route_evaluation(
    decision: ExecutionPlanDecision,
    route: TransferRouteKind,
) -> CandidateEvaluation | None:
    return next(
        (
            evaluation
            for evaluation in decision.evaluations
            if evaluation.route is route
        ),
        None,
    )


def _capability_reasons(
    evaluation: CandidateEvaluation | None,
) -> tuple[str, ...]:
    if evaluation is None:
        return ('Capability evaluation is unavailable for this route',)
    reasons = tuple(
        redact_secrets(f'{reason.code.value}: {reason.message}')
        for reason in evaluation.reasons
    )
    return reasons or ('Route is not eligible under the active planner policy',)


def _unique_endpoints(
    endpoints: tuple[EffectiveCapabilities | None, ...],
) -> tuple[EffectiveCapabilities, ...]:
    seen: set[str] = set()
    unique: list[EffectiveCapabilities] = []
    for endpoint in endpoints:
        if endpoint is None or endpoint.conn_id in seen:
            continue
        seen.add(endpoint.conn_id)
        unique.append(endpoint)
    return tuple(unique)


def _permitted_request_routes(
    routes: tuple[StagingRoute, ...],
    endpoints: tuple[EffectiveCapabilities, ...],
) -> tuple[StagingRoute, ...]:
    allowed_sets = [
        {(route.scheme, route.bucket) for route in endpoint.connector.staging_routes}
        for endpoint in endpoints
        if endpoint.connector.staging_routes
    ]
    selected: dict[tuple[str, str], StagingRoute] = {}
    for route in routes:
        key = (route.scheme, route.bucket)
        if all(key in allowed for allowed in allowed_sets):
            selected.setdefault(key, route)
    return tuple(selected.values())


def _shared_staging_routes(
    endpoints: tuple[EffectiveCapabilities, ...],
) -> tuple[StagingRoute, ...]:
    shared: dict[tuple[str, str], StagingRoute] | None = None
    for endpoint in endpoints:
        current: dict[tuple[str, str], StagingRoute] = {}
        for route in endpoint.connector.staging_routes:
            current.setdefault((route.scheme, route.bucket), route)
        if shared is None:
            shared = current
        else:
            shared = {key: value for key, value in shared.items() if key in current}
    return tuple((shared or {}).values())


def _staging_candidates_for(
    routes: tuple[StagingRoute, ...],
    endpoints: tuple[EffectiveCapabilities, ...],
) -> tuple[StagingRoute, ...]:
    if routes:
        return _permitted_request_routes(routes, endpoints)
    return _shared_staging_routes(endpoints)


def _norm_scheme(scheme: str) -> str:
    normalized = scheme.strip().lower()
    return 'gs' if normalized == 'gcs' else normalized


def _staging_route_matches(
    route: StagingRoute,
    *,
    required_format: str,
    gs_conn_id: str | None,
    require_gs: bool,
) -> bool:
    if require_gs and _norm_scheme(route.scheme) != 'gs':
        return False
    if required_format.lower() not in {fmt.lower() for fmt in route.formats}:
        return False
    return not (
        gs_conn_id is not None
        and route.conn_id is not None
        and route.conn_id != gs_conn_id
    )


def _staging_filter_reasons(
    candidates: tuple[StagingRoute, ...],
    *,
    required_format: str,
    gs_conn_id: str | None,
    require_gs: bool,
) -> tuple[str, ...]:
    label = 'gs staging route' if require_gs else 'staging route'
    if not candidates:
        return (f'No configured {label} supports format {required_format}',)
    scheme_ok = tuple(
        route
        for route in candidates
        if not require_gs or _norm_scheme(route.scheme) == 'gs'
    )
    if not scheme_ok:
        return ('No configured gs staging route is available',)
    format_ok = tuple(
        route
        for route in scheme_ok
        if required_format.lower() in {fmt.lower() for fmt in route.formats}
    )
    if not format_ok:
        return (f'No configured {label} supports format {required_format}',)
    if gs_conn_id is not None and all(
        route.conn_id is not None and route.conn_id != gs_conn_id for route in format_ok
    ):
        return (
            'Staging route conn_id does not match BigQuery connection id '
            f'{gs_conn_id!r}',
        )
    return (f'No configured {label} supports format {required_format}',)


def _resolve_staging_route(
    exec_request: ExecutionRequest,
    policy: PlannerPolicy,
    capability_eval: CandidateEvaluation,
    *,
    required_format: str,
    gs_conn_id: str | None = None,
    require_gs: bool = False,
) -> tuple[StagingRoute | None, tuple[str, ...]]:
    if not capability_eval.eligible:
        return None, _capability_reasons(capability_eval)
    current = capability_eval.staging_route
    if current is not None and _staging_route_matches(
        current,
        required_format=required_format,
        gs_conn_id=gs_conn_id,
        require_gs=require_gs,
    ):
        return current, ()
    endpoints = _unique_endpoints((*exec_request.sources, exec_request.destination))
    candidates = _staging_candidates_for(exec_request.staging_routes, endpoints)
    filtered = tuple(
        route
        for route in candidates
        if _staging_route_matches(
            route,
            required_format=required_format,
            gs_conn_id=gs_conn_id,
            require_gs=require_gs,
        )
    )
    if not filtered:
        return None, _staging_filter_reasons(
            candidates,
            required_format=required_format,
            gs_conn_id=gs_conn_id,
            require_gs=require_gs,
        )
    narrowed = replace(exec_request, staging_routes=filtered)
    narrowed_decision = evaluate_execution_plan(narrowed, policy)
    narrowed_eval = _route_evaluation(
        narrowed_decision, TransferRouteKind.STAGED_OBJECT_STORAGE
    )
    if narrowed_eval is None:
        return None, _staging_filter_reasons(
            candidates,
            required_format=required_format,
            gs_conn_id=gs_conn_id,
            require_gs=require_gs,
        )
    if not narrowed_eval.eligible or narrowed_eval.staging_route is None:
        return None, _capability_reasons(narrowed_eval)
    return narrowed_eval.staging_route, ()


def _is_bq_to_pg(
    source: EffectiveCapabilities, destination: EffectiveCapabilities
) -> bool:
    return (
        source.engine_kind is EngineKind.BIGQUERY
        and destination.engine_kind in _BQ_PG_DESTINATIONS
    )


def _is_pg_to_bq(
    source: EffectiveCapabilities, destination: EffectiveCapabilities
) -> bool:
    return (
        source.engine_kind in _PG_SOURCES
        and destination.engine_kind is EngineKind.BIGQUERY
    )


def _bq_pg_mode_supported(mode: WriteMode | WriteModeKind) -> bool:
    if isinstance(mode, str):
        try:
            return WriteModeKind(mode) in _BQ_PG_ALLOWED_KINDS
        except ValueError:
            return False
    if isinstance(mode, (Append, DeleteInsert)):
        return True
    if isinstance(mode, Replace):
        return mode.truncate or mode.reader_safe
    if isinstance(mode, Merge):
        return mode.update_columns is None and not mode.pre_truncate
    return False


def _bq_pg_mode_reasons(request: TransferRoutingRequest) -> list[str]:
    if _bq_pg_mode_supported(request.write_mode):
        return []
    return [
        f'Write mode {request.mode_kind.value!r} is not supported by '
        'BigQueryToPostgresOperator'
    ]


def _kind_mode_reasons(
    request: TransferRoutingRequest,
    allowed: frozenset[WriteModeKind],
    strategy_label: str,
) -> list[str]:
    kind = request.mode_kind
    if kind in allowed:
        return []
    return [f'Write mode {kind.value!r} is not supported by {strategy_label}']


def _feature_reasons(
    request: TransferRoutingRequest,
    *,
    reject_query_params: bool = False,
    reject_timestamp_column: bool = False,
    reject_session_temp_target: bool = False,
    reject_deferrable: bool = False,
    reject_schema_contract: bool = False,
) -> list[str]:
    checks = (
        (
            reject_query_params,
            request.has_query_params,
            'has_query_params is not supported by this transfer strategy',
        ),
        (
            reject_timestamp_column,
            request.has_timestamp_column,
            'has_timestamp_column is not supported by this transfer strategy',
        ),
        (
            reject_session_temp_target,
            request.is_session_temp_target,
            'is_session_temp_target is not supported by this transfer strategy',
        ),
        (
            reject_deferrable,
            request.deferrable,
            'deferrable is not supported by this transfer strategy',
        ),
        (
            reject_schema_contract,
            request.schema_contract is not None,
            'schema_contract is not supported by this transfer strategy',
        ),
    )
    return [message for enabled, present, message in checks if enabled and present]


def _same_connection_eval(ctx: _RouteContext) -> StrategyCandidateEvaluation:
    request = ctx.request
    route = TransferRouteKind.SAME_ENGINE_SQL
    strategy = ExecutionStrategyKind.SAME_CONNECTION_SQL
    cap_eval = _route_evaluation(ctx.plan_decision, route)
    reasons: list[str] = []
    if request.source.conn_id != request.destination.conn_id:
        reasons.append('Source and destination use different connection IDs')
    if cap_eval is None or not cap_eval.eligible:
        reasons.extend(_capability_reasons(cap_eval))
    return StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=not reasons,
        reasons=tuple(reasons),
    )


def _bq_to_pg_direct_arrow_eval(
    ctx: _RouteContext,
) -> StrategyCandidateEvaluation:
    request = ctx.request
    route = TransferRouteKind.DIRECT_ARROW_STREAM
    strategy = ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
    cap_eval = _route_evaluation(ctx.capability_decision, route)
    if cap_eval is None or not cap_eval.eligible:
        return StrategyCandidateEvaluation(
            strategy=strategy,
            route=route,
            eligible=False,
            reasons=_capability_reasons(cap_eval),
        )
    reasons: list[str] = []
    if not _is_bq_to_pg(request.source, request.destination):
        reasons.append(
            'Direct Arrow streaming requires BigQuery source and '
            'PostgreSQL or AlloyDB destination'
        )
    readiness = ctx.direct_arrow_readiness
    if readiness is None:
        reasons.append('Direct Arrow readiness is unavailable for this pair')
    elif not readiness.eligible:
        reasons.extend(readiness.reasons)
    reasons.extend(_bq_pg_mode_reasons(request))
    reasons.extend(
        _feature_reasons(
            request,
            reject_query_params=True,
            reject_timestamp_column=True,
            reject_session_temp_target=True,
            reject_deferrable=True,
        )
    )
    return StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=not reasons,
        reasons=tuple(reasons),
    )


def _bq_to_pg_gcs_staging_eval(
    ctx: _RouteContext,
) -> StrategyCandidateEvaluation:
    request = ctx.request
    route = TransferRouteKind.STAGED_OBJECT_STORAGE
    strategy = ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING
    cap_eval = _route_evaluation(ctx.capability_decision, route)
    if cap_eval is None or not cap_eval.eligible:
        return StrategyCandidateEvaluation(
            strategy=strategy,
            route=route,
            eligible=False,
            reasons=_capability_reasons(cap_eval),
        )
    reasons: list[str] = []
    if not _is_bq_to_pg(request.source, request.destination):
        reasons.append(
            'BigQuery-to-Postgres GCS staging requires BigQuery source and '
            'PostgreSQL or AlloyDB destination'
        )
    export_res = request.source.resolve_relation_operation('export_job')
    if export_res.state.is_unsupported:
        reasons.append(
            'BigQuery export jobs are unsupported on read-only external/BigLake '
            'tables; read via SQL query or materialize from a managed table'
        )
    staging_route, staging_reasons = _resolve_staging_route(
        ctx.execution_request,
        ctx.policy,
        cap_eval,
        required_format='parquet',
        gs_conn_id=request.source.conn_id,
        require_gs=True,
    )
    reasons.extend(staging_reasons)
    reasons.extend(_bq_pg_mode_reasons(request))
    reasons.extend(
        _feature_reasons(
            request,
            reject_query_params=True,
            reject_timestamp_column=True,
            reject_session_temp_target=True,
            reject_deferrable=True,
        )
    )
    return StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=not reasons,
        reasons=tuple(reasons),
        staging_route=staging_route,
    )


def _pg_to_bq_gcs_staging_eval(
    ctx: _RouteContext,
) -> StrategyCandidateEvaluation:
    request = ctx.request
    route = TransferRouteKind.STAGED_OBJECT_STORAGE
    strategy = ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
    cap_eval = _route_evaluation(ctx.capability_decision, route)
    if cap_eval is None or not cap_eval.eligible:
        return StrategyCandidateEvaluation(
            strategy=strategy,
            route=route,
            eligible=False,
            reasons=_capability_reasons(cap_eval),
        )
    reasons: list[str] = []
    if not _is_pg_to_bq(request.source, request.destination):
        reasons.append(
            'Postgres-to-BigQuery GCS staging requires PostgreSQL or '
            'AlloyDB source and BigQuery destination'
        )
    staging_route, staging_reasons = _resolve_staging_route(
        ctx.execution_request,
        ctx.policy,
        cap_eval,
        required_format='csv',
        gs_conn_id=request.destination.conn_id,
        require_gs=True,
    )
    reasons.extend(staging_reasons)
    reasons.extend(
        _kind_mode_reasons(
            request,
            _GCS_STAGING_ALLOWED_KINDS,
            'Postgres-to-BigQuery GCS staging',
        )
    )
    reasons.extend(
        _feature_reasons(
            request,
            reject_query_params=True,
            reject_timestamp_column=True,
            reject_deferrable=True,
            reject_schema_contract=True,
        )
    )
    return StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=not reasons,
        reasons=tuple(reasons),
        staging_route=staging_route,
    )


def _object_storage_staged_eval(
    ctx: _RouteContext,
) -> StrategyCandidateEvaluation:
    request = ctx.request
    route = TransferRouteKind.STAGED_OBJECT_STORAGE
    strategy = ExecutionStrategyKind.OBJECT_STORAGE_STAGED
    cap_eval = _route_evaluation(ctx.capability_decision, route)
    if cap_eval is None or not cap_eval.eligible:
        return StrategyCandidateEvaluation(
            strategy=strategy,
            route=route,
            eligible=False,
            reasons=_capability_reasons(cap_eval),
        )
    reasons: list[str] = []
    if request.source.conn_id == request.destination.conn_id:
        reasons.append(
            'Object-storage staged transfer requires distinct source and '
            'destination connections'
        )
    staging_route, staging_reasons = _resolve_staging_route(
        ctx.execution_request,
        ctx.policy,
        cap_eval,
        required_format='parquet',
    )
    reasons.extend(staging_reasons)
    if not ctx.module_checker('pyarrow'):
        reasons.append('Required module pyarrow is not available')
    reasons.extend(
        _kind_mode_reasons(
            request, _GCS_STAGING_ALLOWED_KINDS, 'object-storage staged transfer'
        )
    )
    reasons.extend(
        _feature_reasons(
            request,
            reject_session_temp_target=True,
            reject_deferrable=True,
            reject_schema_contract=True,
        )
    )
    return StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=not reasons,
        reasons=tuple(reasons),
        staging_route=staging_route,
    )


def _bounded_generic_eval(ctx: _RouteContext) -> StrategyCandidateEvaluation:
    request = ctx.request
    route = TransferRouteKind.BOUNDED_LOCAL_FALLBACK
    strategy = ExecutionStrategyKind.BOUNDED_GENERIC
    cap_eval = _route_evaluation(ctx.capability_decision, route)
    if cap_eval is None or not cap_eval.eligible:
        return StrategyCandidateEvaluation(
            strategy=strategy,
            route=route,
            eligible=False,
            reasons=_capability_reasons(cap_eval),
        )
    reasons: list[str] = []
    if request.source.conn_id == request.destination.conn_id:
        reasons.append(
            'Bounded generic execution requires distinct source and '
            'destination connections'
        )
    if request.destination.engine_kind is EngineKind.DUCKDB:
        reasons.append(
            'DuckDB target is read-only; bounded generic execution cannot write '
            'to DuckDB'
        )
        if request.source.engine_kind is not EngineKind.DUCKDB:
            reasons.append(
                'Implicit remote download into DuckDB is forbidden; declare '
                'explicitly approved local files only'
            )
    if not ctx.module_checker('pyarrow'):
        reasons.append('Required module pyarrow is not available')
    if (
        isinstance(request.write_mode, ExecuteDDL)
        or request.mode_kind is WriteModeKind.EXECUTE_DDL
    ):
        reasons.append(
            'ExecuteDDL write mode is not supported by bounded generic execution'
        )
    if request.deferrable:
        reasons.append(
            'Deferrable execution is not supported by bounded generic execution'
        )
    return StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=not reasons,
        reasons=tuple(reasons),
    )


def _alloydb_sync_eval(ctx: _RouteContext) -> StrategyCandidateEvaluation:
    from airsql.planner.alloydb_fdw import (  # noqa: PLC0415
        evaluate_alloydb_sync_strategy,
    )

    request = ctx.request
    route = TransferRouteKind.ALLOYDB_SYNC
    strategy = ExecutionStrategyKind.ALLOYDB_SYNC
    cap_eval = _route_evaluation(ctx.capability_decision, route)
    sync_eval = evaluate_alloydb_sync_strategy(
        source_caps=request.source,
        target_caps=request.destination,
        write_mode=request.write_mode,
        policy=ctx.policy,
        require_reader_safe_replace=(
            request.mode_kind is WriteModeKind.READER_SAFE_REPLACE
        ),
    )
    reasons: list[str] = []
    if cap_eval is None or not cap_eval.eligible:
        reasons.extend(_capability_reasons(cap_eval))
    reasons.extend(f'{rej.code.value}: {rej.message}' for rej in sync_eval.rejections)
    reasons.extend(
        _feature_reasons(
            request,
            reject_query_params=True,
            reject_timestamp_column=True,
            reject_session_temp_target=True,
            reject_deferrable=True,
            reject_schema_contract=True,
        )
    )
    deduped = tuple(dict.fromkeys(reasons))
    return StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=not deduped,
        reasons=deduped,
    )


_STRATEGY_EVALUATORS = {
    ExecutionStrategyKind.SAME_CONNECTION_SQL: _same_connection_eval,
    ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW: _bq_to_pg_direct_arrow_eval,
    ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING: _bq_to_pg_gcs_staging_eval,
    ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING: _pg_to_bq_gcs_staging_eval,
    ExecutionStrategyKind.OBJECT_STORAGE_STAGED: _object_storage_staged_eval,
    ExecutionStrategyKind.ALLOYDB_SYNC: _alloydb_sync_eval,
    ExecutionStrategyKind.BOUNDED_GENERIC: _bounded_generic_eval,
}


def _build_execution_request(
    request: TransferRoutingRequest,
    mode_kind: WriteModeKind,
) -> ExecutionRequest:
    return ExecutionRequest(
        sources=(request.source,),
        destination=request.destination,
        execution_engine=request.destination,
        write_mode=mode_kind,
        dry_run=request.dry_run,
        deferrable=request.deferrable,
        estimated_rows=request.estimated_rows,
        estimated_bytes=request.estimated_bytes,
        staging_routes=request.staging_routes,
    )


def _capability_request(
    request: TransferRoutingRequest,
    exec_request: ExecutionRequest,
    policy: PlannerPolicy,
) -> ExecutionRequest:
    if request.dry_run and not policy.allow_movement_on_dry_run:
        return replace(exec_request, dry_run=False)
    return exec_request


def _direct_arrow_readiness(
    request: TransferRoutingRequest,
    module_checker: Callable[[str], bool] | None,
) -> DirectArrowReadiness | None:
    if not _is_bq_to_pg(request.source, request.destination):
        return None
    return describe_direct_arrow_readiness(
        request.source,
        request.destination,
        estimated_bytes=request.estimated_bytes,
        estimated_rows=request.estimated_rows,
        module_checker=module_checker,
    )


def _selection_reason(
    request: TransferRoutingRequest,
    selected: StrategyCandidateEvaluation | None,
    evaluations: tuple[StrategyCandidateEvaluation, ...],
) -> str:
    if selected is not None:
        reason = (
            f'Selected strategy {selected.strategy.value} on route '
            f'{selected.route.value} for {request.source.engine_kind.value}->'
            f'{request.destination.engine_kind.value}'
        )
        if selected.staging_route is not None:
            staging = selected.staging_route
            reason += f' via {staging.scheme}://{staging.bucket}'
        return reason
    if not evaluations:
        return 'No eligible execution strategy: no strategies configured by policy'
    details = '; '.join(
        f'{item.strategy.value}: ' + (', '.join(item.reasons) or 'rejected')
        for item in evaluations
    )
    return f'No eligible execution strategy: {details}'


def _decision_from_evaluations(
    *,
    request: TransferRoutingRequest,
    mode_kind: WriteModeKind,
    plan_decision: ExecutionPlanDecision,
    readiness: DirectArrowReadiness | None,
    evaluations: tuple[StrategyCandidateEvaluation, ...],
    selected: StrategyCandidateEvaluation | None,
) -> TransferRoutingDecision:
    selected_strategy = selected.strategy if selected is not None else None
    selected_route = selected.route if selected is not None else None
    selected_staging_route = selected.staging_route if selected is not None else None
    will_move_data = (
        not request.dry_run
        and selected_strategy is not None
        and selected_strategy is not ExecutionStrategyKind.SAME_CONNECTION_SQL
    )
    return TransferRoutingDecision(
        selected_strategy=selected_strategy,
        selected_route=selected_route,
        selected_staging_route=selected_staging_route,
        selection_reason=_selection_reason(request, selected, evaluations),
        will_move_data=will_move_data,
        dry_run=request.dry_run,
        source_conn_id=request.source.conn_id,
        destination_conn_id=request.destination.conn_id,
        source_engine=request.source.engine_kind,
        destination_engine=request.destination.engine_kind,
        write_mode=mode_kind,
        plan_decision=plan_decision,
        direct_arrow_readiness=readiness,
        evaluations=evaluations,
    )


def plan_transfer_execution(
    request: TransferRoutingRequest,
    policy: PlannerPolicy | None = None,
    *,
    module_checker: Callable[[str], bool] | None = None,
) -> TransferRoutingDecision:
    """Evaluate all configured strategies in policy order without side effects."""
    active_policy = policy or PlannerPolicy()
    effective_policy = (
        replace(
            active_policy,
            preferred_routes=(
                *active_policy.preferred_routes,
                TransferRouteKind.ALLOYDB_SYNC,
            ),
        )
        if active_policy.allow_alloydb_sync
        and TransferRouteKind.ALLOYDB_SYNC not in active_policy.preferred_routes
        else active_policy
    )
    mode_kind = request.mode_kind
    exec_request = _build_execution_request(request, mode_kind)
    # plan_decision keeps request.dry_run while capability_decision validates
    # non-dry-run eligibility, so dry_run=True fails closed on missing
    # staging/unsupported modes while will_move_data stays False.
    plan_decision = evaluate_execution_plan(exec_request, effective_policy)
    capability_request = _capability_request(request, exec_request, effective_policy)
    capability_decision = (
        plan_decision
        if capability_request is exec_request
        else evaluate_execution_plan(capability_request, effective_policy)
    )
    checker = module_checker or _module_available
    readiness = _direct_arrow_readiness(request, module_checker)
    ctx = _RouteContext(
        request=request,
        execution_request=capability_request,
        policy=effective_policy,
        plan_decision=plan_decision,
        capability_decision=capability_decision,
        module_checker=checker,
        direct_arrow_readiness=readiness,
    )
    evaluations = tuple(
        _STRATEGY_EVALUATORS[strategy](ctx)
        for strategy in _ordered_strategy_candidates(effective_policy.preferred_routes)
    )
    selected = next((item for item in evaluations if item.eligible), None)
    return _decision_from_evaluations(
        request=request,
        mode_kind=mode_kind,
        plan_decision=plan_decision,
        readiness=readiness,
        evaluations=evaluations,
        selected=selected,
    )


def select_transfer_strategy(
    request: TransferRoutingRequest,
    policy: PlannerPolicy | None = None,
    *,
    module_checker: Callable[[str], bool] | None = None,
) -> TransferRoutingDecision:
    """Return a routing decision with an eligible strategy or raise."""
    decision = plan_transfer_execution(request, policy, module_checker=module_checker)
    decision.require_selected()
    return decision


__all__ = [
    'DEFAULT_BOUNDED_LOCAL_MAX_ROWS',
    'ExecutionStrategyKind',
    'StrategyCandidateEvaluation',
    'TransferRoutingDecision',
    'TransferRoutingError',
    'TransferRoutingRequest',
    'default_operator_routing_policy',
    'plan_transfer_execution',
    'select_transfer_strategy',
]
