"""Cross-database join materialization with minimal staging.

Executes planned cross-engine SQL joins by staging only the remote sources
selected for movement with sound projection pruning and predicate pushdown,
rewriting the execution query to target attempt-scoped staging tables,
publishing to the optional destination, and cleaning up staging artifacts
idempotently.

Optional provider and SQL analysis dependencies (``sqlglot``, ``pyarrow``,
``psycopg``, ``google.cloud.bigquery``) are loaded lazily inside functions so
importing this module never imports them.
"""

from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

from airsql import modes
from airsql._recovery import (
    JobCheckpoint,
    RecoveryPlanMismatchError,
    TaskExecutionIdentity,
    TaskStateCheckpointStore,
    build_deterministic_job_id,
    compare_checkpoint_plan,
    extract_task_identity,
)
from airsql.analysis._adapter import (
    extract_parameters,
    identifier_needs_quoting,
    iter_scope_selected_sources,
    normalize_dialect,
    parse_predicate_expression,
    parse_single_query,
    table_identifier_from_exp,
)
from airsql.analysis.types import (
    AnalysisDialect,
    SQLParseError,
    TableIdentifier,
)
from airsql.planner.capabilities import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    StagingRoute,
    TransferRouteKind,
    redact_secrets,
)
from airsql.planner.cross_engine import (
    CrossEnginePlanError,
    CrossEnginePlanRequest,
    PlacementKind,
    RemoteCostEstimate,
    RemoteCostEstimator,
    SourceBindingPlan,
    SQLExecutionPlan,
    default_cross_engine_policy,
    estimate_plan_cost,
    plan_cross_engine_sql,
)
from airsql.planner.policies import MovementMode
from airsql.planner.routing import ExecutionStrategyKind
from airsql.table import Table

if TYPE_CHECKING:
    from airsql._recovery import RecoveryPhase
    from airsql.analysis.types import SchemaCatalogInput
    from airsql.backends.duckdb import DuckDBExecutionPolicy, LocalFileSource
    from airsql.planner.alloydb_fdw import ForeignTableMetadata
    from airsql.planner.external_tables import ExternalTableSpec
    from airsql.planner.policies import PlannerPolicy
    from airsql.planner.pushdown import SourceOptimizationPlan, TableStatistics
    from airsql.planner.trino_catalog import TrinoCatalogMapping
    from airsql.schema import SchemaContract

_logger = logging.getLogger(__name__)

_SAFE_NAME_RE = re.compile(r'[^a-z0-9_]+')
_NONCE_RE = re.compile(r'[^a-z0-9]+')
_DUMMY_ROW_ALIAS = '__airsql_row'
_LIMIT_ALIAS = '_airsql_lim'
_STAGING_PREFIX_DEFAULT = 'airsql_xjoin'
_BQ_STAGING_EXPIRY_HOURS = 24
_PHASE_KEY = 'cross_engine_publish'
_OPERATION_NAME = 'cross_engine_join'
_MIN_BQ_THREE_PART = 3
_MIN_BQ_TWO_PART = 2
_DIALECT_ALIASES: frozenset[str] = frozenset({
    'postgres',
    'postgresql',
    'alloydb',
    'bigquery',
    'trino',
    'duckdb',
})
_ENGINE_FROM_DIALECT: dict[str, EngineKind] = {
    'postgres': EngineKind.POSTGRES,
    'postgresql': EngineKind.POSTGRES,
    'alloydb': EngineKind.ALLOYDB,
    'bigquery': EngineKind.BIGQUERY,
    'trino': EngineKind.TRINO,
    'duckdb': EngineKind.DUCKDB,
}
_WRAPPER_BARRIER_ARGS: tuple[str, ...] = (
    'joins',
    'group',
    'having',
    'windows',
    'limit',
    'offset',
    'fetch',
    'distinct',
    'qualify',
    'sample',
    'with_',
)
_INTROSPECT_ERRORS: tuple[type[Exception], ...] = (
    ValueError,
    RuntimeError,
    OSError,
    LookupError,
    TypeError,
)


def _redact_json(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, str):
        return redact_secrets(value)
    if isinstance(value, Mapping):
        return {redact_secrets(str(k)): _redact_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_json(item) for item in value]
    return value


def _table_to_dict(table: Table) -> dict[str, Any]:
    return {
        'conn_id': table.conn_id,
        'table_name': table.table_name,
        'project': table.project,
        'location': table.location,
        'db_type': table.db_type,
        'temporary': table.temporary,
        'temp_schema': table.temp_schema,
        'temporary_mode': table.temporary_mode,
    }


def _validate_positive_int(value: int, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f'{name} must be a positive integer, got {value!r}')


def _validate_non_negative_int(value: int, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f'{name} must be a non-negative integer, got {value!r}')


def _optional_int(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return int(value)
    return None


def _log_warning(log: object, message: str) -> None:
    redacted = redact_secrets(message)
    warn_fn = getattr(log, 'warning', None) if log is not None else None
    if callable(warn_fn):
        warn_fn('%s', redacted)
    else:
        _logger.warning('%s', redacted)


def _log_info(log: object, message: str) -> None:
    redacted = redact_secrets(message)
    info_fn = getattr(log, 'info', None) if log is not None else None
    if callable(info_fn):
        info_fn('%s', redacted)
    else:
        _logger.info('%s', redacted)


@dataclass(frozen=True, slots=True, kw_only=True)
class StagedSourceSpec:
    """Metadata describing one remote source staged into the execution engine."""

    binding_name: str
    source_table: Table
    staging_table: Table
    source_dialect: AnalysisDialect
    execution_dialect: AnalysisDialect
    extract_sql: str
    projected_columns: tuple[str, ...] = ()
    pushed_predicates: tuple[str, ...] = ()
    pushed_at_extract: bool = False
    selected_route: TransferRouteKind
    selected_strategy: ExecutionStrategyKind | None = None
    staging_route: StagingRoute | None = None
    rows_staged: int = 0
    bytes_staged: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'projected_columns', tuple(self.projected_columns))
        object.__setattr__(self, 'pushed_predicates', tuple(self.pushed_predicates))
        object.__setattr__(
            self, 'selected_route', TransferRouteKind(self.selected_route)
        )
        if self.selected_strategy is not None:
            object.__setattr__(
                self,
                'selected_strategy',
                ExecutionStrategyKind(self.selected_strategy),
            )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'binding_name': self.binding_name,
            'source_table': _table_to_dict(self.source_table),
            'staging_table': _table_to_dict(self.staging_table),
            'source_dialect': self.source_dialect,
            'execution_dialect': self.execution_dialect,
            'extract_sql': redact_secrets(self.extract_sql),
            'projected_columns': list(self.projected_columns),
            'pushed_predicates': [redact_secrets(p) for p in self.pushed_predicates],
            'pushed_at_extract': self.pushed_at_extract,
            'selected_route': self.selected_route.value,
            'selected_strategy': (
                self.selected_strategy.value
                if self.selected_strategy is not None
                else None
            ),
            'staging_route': (
                self.staging_route.to_dict() if self.staging_route is not None else None
            ),
            'rows_staged': self.rows_staged,
            'bytes_staged': self.bytes_staged,
        })


@dataclass(frozen=True, slots=True, kw_only=True)
class CrossEngineExecutionResult:
    """Result returned by :func:`execute_cross_engine_materialization`."""

    plan: SQLExecutionPlan
    execution_sql: str
    staged_sources: tuple[StagedSourceSpec, ...] = ()
    native_sources: tuple[str, ...] = ()
    federated_sources: tuple[str, ...] = ()
    summary: modes.OperationSummary
    destination_table: str | None = None
    recovered_from_checkpoint: bool = False
    original_source_uris: tuple[str, ...] = ()
    destination_uri: str | None = None
    cleaned_staging_tables: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'staged_sources', tuple(self.staged_sources))
        object.__setattr__(self, 'native_sources', tuple(self.native_sources))
        object.__setattr__(self, 'federated_sources', tuple(self.federated_sources))
        object.__setattr__(
            self, 'original_source_uris', tuple(self.original_source_uris)
        )
        object.__setattr__(
            self, 'cleaned_staging_tables', tuple(self.cleaned_staging_tables)
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return _redact_json({
            'plan': self.plan.to_dict(),
            'execution_sql': redact_secrets(self.execution_sql),
            'staged_sources': [spec.to_dict() for spec in self.staged_sources],
            'native_sources': list(self.native_sources),
            'federated_sources': list(self.federated_sources),
            'summary': self.summary.to_dict(),
            'destination_table': self.destination_table,
            'recovered_from_checkpoint': self.recovered_from_checkpoint,
            'original_source_uris': list(self.original_source_uris),
            'destination_uri': self.destination_uri,
            'cleaned_staging_tables': list(self.cleaned_staging_tables),
        })


class ActiveStagingRegistry:
    """Thread-safe, idempotent tracker of attempt-scoped staging artifacts."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tables: list[tuple[Any, Table]] = []
        self._uris: list[tuple[str, str | None]] = []
        self._temp_externals: list[tuple[Any, str, str | None, str | None]] = []

    def register_table(self, backend: Any, table: Table) -> None:  # noqa: ANN401
        """Register a staging table for cleanup."""
        with self._lock:
            self._tables.append((backend, table))

    def register_uri(self, uri: str, conn_id: str | None = None) -> None:
        """Register a staging object-storage URI for cleanup."""
        with self._lock:
            self._uris.append((uri, conn_id))

    def register_temp_external(
        self,
        backend: Any,  # noqa: ANN401
        table_name: str,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> None:
        """Register a temporary external table for idempotent cleanup."""
        with self._lock:
            self._temp_externals.append((backend, table_name, location, project))

    def cleanup_all(self, log: object = None) -> tuple[str, ...]:
        """Drop all registered staging tables and delete registered URIs once."""
        with self._lock:
            tables = self._tables
            uris = self._uris
            temp_externals = self._temp_externals
            self._tables = []
            self._uris = []
            self._temp_externals = []
        cleaned: list[str] = []
        for backend, table in tables:
            try:
                backend.drop_table(table)
                cleaned.append(str(table))
            except Exception as exc:  # noqa: BLE001
                _log_warning(
                    log,
                    f'Failed to drop staging table {table}: {exc}',
                )
        if uris:
            from airsql.storage import resolve_storage_path  # noqa: PLC0415

            for uri, conn_id in uris:
                try:
                    resolve_storage_path(uri, conn_id=conn_id).unlink(missing_ok=True)
                    cleaned.append(redact_secrets(uri))
                except Exception as exc:  # noqa: BLE001
                    _log_warning(
                        log,
                        f'Failed to delete staging URI {uri}: {exc}',
                    )
        for backend, table_name, location, project in temp_externals:
            try:
                drop_method = getattr(backend, 'drop_external_table', None)
                if callable(drop_method):
                    drop_method(table_name, location=location, project=project)
                else:
                    from airsql.planner.external_tables import (  # noqa: PLC0415
                        build_drop_temp_external_table_sql,
                    )

                    backend.execute_ddl(
                        build_drop_temp_external_table_sql(table_name),
                        location=location,
                        project=project,
                    )
                cleaned.append(redact_secrets(table_name))
            except Exception as exc:  # noqa: BLE001
                _log_warning(
                    log,
                    f'Failed to drop temporary external table {table_name}: {exc}',
                )
        return tuple(cleaned)


def _safe_binding_label(binding_name: str) -> str:
    cleaned = _SAFE_NAME_RE.sub('_', binding_name.lower()).strip('_')
    return cleaned[:12] or 'src'


def _is_pg_table_offline(table: Table) -> bool:
    return table.db_type == 'postgres' or (
        table.db_type is None and table.project is None
    )


def _is_bq_table_offline(table: Table) -> bool:
    return table.db_type == 'bigquery' or (
        table.db_type is None and table.project is not None
    )


def _extract_bq_location_info(
    table: Table,
) -> tuple[str | None, str | None, str | None]:
    try:
        fq = table.bigquery_table_id()
    except ValueError:
        return table.project, None, table.location
    parts = [part for part in fq.split('.') if part]
    if len(parts) == _MIN_BQ_THREE_PART:
        return table.project or parts[0], parts[1], table.location
    if len(parts) == _MIN_BQ_TWO_PART:
        return table.project, parts[0], table.location
    return table.project, None, table.location


def _resolve_pg_stage_schema(
    execution_conn_id: str,
    destination: Table | None,
    sources: Sequence[Table],
) -> str:
    if (
        destination is not None
        and _is_pg_table_offline(destination)
        and destination.conn_id == execution_conn_id
    ):
        return destination.temp_schema or destination.split_postgres_name()[0]
    for source in sources:
        if source.conn_id == execution_conn_id and _is_pg_table_offline(source):
            return source.temp_schema or source.split_postgres_name()[0]
    return 'public'


def _resolve_bq_stage_target(
    execution_conn_id: str,
    destination: Table | None,
    sources: Sequence[Table],
) -> tuple[str, str, str | None]:
    candidates: list[Table] = []
    if (
        destination is not None
        and _is_bq_table_offline(destination)
        and destination.conn_id == execution_conn_id
    ):
        candidates.append(destination)
    candidates.extend(
        source
        for source in sources
        if source.conn_id == execution_conn_id and _is_bq_table_offline(source)
    )
    if (
        destination is not None
        and _is_bq_table_offline(destination)
        and destination not in candidates
    ):
        candidates.append(destination)
    for candidate in candidates:
        project, dataset, location = _extract_bq_location_info(candidate)
        if project and dataset:
            return project, dataset, location
    raise CrossEnginePlanError(
        'Cannot determine BigQuery staging project and dataset for '
        f'execution connection {execution_conn_id!r}'
    )


def build_attempt_staging_table(
    binding_name: str,
    *,
    execution_conn_id: str,
    execution_engine: EngineKind,
    destination: Table | None,
    sources: Sequence[Table],
    identity: TaskExecutionIdentity | None = None,
    plan_digest: str = '',
    nonce: str | None = None,
) -> Table:
    """Build an attempt-scoped temporary staging table reference.

    Args:
        binding_name: Logical source binding name being staged.
        execution_conn_id: Airflow connection ID of the execution engine.
        execution_engine: Resolved execution engine kind.
        destination: Optional destination table reference.
        sources: Source table references available for colocation lookup.
        identity: Optional Airflow task execution identity.
        plan_digest: Execution plan fingerprint digest.
        nonce: Optional nonce override for deterministic testing.

    Returns:
        A temporary :class:`~airsql.table.Table` scoped to the attempt.

    Raises:
        CrossEnginePlanError: If the execution engine is unsupported or
            required BigQuery project/dataset metadata cannot be determined.
    """
    engine = EngineKind(execution_engine)
    safe_binding = _safe_binding_label(binding_name)
    hash_parts: tuple[object, ...] = (
        (
            identity.dag_id,
            identity.run_id,
            identity.task_id,
            identity.map_index,
            identity.try_number,
            plan_digest,
        )
        if identity is not None
        else (plan_digest,)
    )
    hash_payload = '|'.join(str(part) for part in hash_parts)
    attempt_hash = hashlib.sha256(hash_payload.encode('utf-8')).hexdigest()[:12]
    raw_nonce = nonce if nonce is not None else uuid4().hex[:8]
    safe_nonce = _NONCE_RE.sub('', raw_nonce.lower())[:8] or uuid4().hex[:8]
    stage_name = f'_airsql_xjoin_{safe_binding}_{attempt_hash}_{safe_nonce}'
    if engine in {EngineKind.POSTGRES, EngineKind.ALLOYDB}:
        stage_schema = _resolve_pg_stage_schema(execution_conn_id, destination, sources)
        return Table(
            conn_id=execution_conn_id,
            table_name=f'{stage_schema}.{stage_name}',
            temporary=True,
            temp_schema=stage_schema,
            temporary_mode='schema',
            db_type='postgres',
        )
    if engine is EngineKind.BIGQUERY:
        bq_project, dataset, bq_location = _resolve_bq_stage_target(
            execution_conn_id, destination, sources
        )
        return Table(
            conn_id=execution_conn_id,
            table_name=f'{dataset}.{stage_name}',
            project=bq_project,
            location=bq_location,
            temporary=True,
            db_type='bigquery',
        )
    raise CrossEnginePlanError(
        f'Unsupported execution engine for cross-engine staging: {engine.value!r}'
    )


def _quote_identifier(
    part: str, dialect: AnalysisDialect, *, quoted: bool = False
) -> str:
    if not identifier_needs_quoting(part, dialect=dialect, quoted=quoted):
        return part
    if dialect == 'bigquery':
        return f'`{part}`'
    escaped = part.replace('"', '""')
    return f'"{escaped}"'


def _format_table_sql(ident: TableIdentifier, dialect: AnalysisDialect) -> str:
    if dialect == 'bigquery':
        parts_with_flags: list[tuple[str, bool]] = []
        if ident.catalog is not None:
            parts_with_flags.append((ident.catalog, ident.quoted_catalog))
        if ident.schema is not None:
            parts_with_flags.append((ident.schema, ident.quoted_schema))
        parts_with_flags.append((ident.name, ident.quoted_name))
        needs_quote = any(
            identifier_needs_quoting(name, dialect=dialect, quoted=is_quoted)
            for name, is_quoted in parts_with_flags
        )
        joined = '.'.join(name for name, _ in parts_with_flags)
        return f'`{joined}`' if needs_quote else joined
    rendered: list[str] = []
    if ident.catalog is not None:
        rendered.append(
            _quote_identifier(ident.catalog, dialect, quoted=ident.quoted_catalog)
        )
    if ident.schema is not None:
        rendered.append(
            _quote_identifier(ident.schema, dialect, quoted=ident.quoted_schema)
        )
    rendered.append(_quote_identifier(ident.name, dialect, quoted=ident.quoted_name))
    return '.'.join(rendered)


def _opt_is_prunable(opt: SourceOptimizationPlan) -> bool:
    if not opt.available_columns:
        return False
    if opt.projection_pruned:
        return True
    reason_lower = opt.projection_reason.lower()
    return (
        'prevents' not in reason_lower
        and 'unknown' not in reason_lower
        and 'disabled' not in reason_lower
    )


def _matching_optimization_plans(
    binding_plan: SourceBindingPlan,
    source_table: Table,
    optimization_plans: Sequence[SourceOptimizationPlan],
    *,
    source_dialect: AnalysisDialect,
) -> list[SourceOptimizationPlan]:
    by_binding = [
        opt
        for opt in optimization_plans
        if opt.binding_name == binding_plan.binding_name
    ]
    if by_binding:
        return by_binding
    try:
        src_key = TableIdentifier.from_table(
            source_table, dialect=source_dialect
        ).normalized_key(source_dialect)
    except ValueError:
        return []
    return [
        opt
        for opt in optimization_plans
        if opt.source.normalized_key(source_dialect) == src_key
    ]


def _ordered_union(groups: Sequence[Sequence[str]]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for group in groups:
        for item in group:
            if item not in seen:
                seen.add(item)
                ordered.append(item)
    return tuple(ordered)


def _render_select_list(
    columns: tuple[str, ...],
    *,
    pruned: bool,
    source_dialect: AnalysisDialect,
) -> str:
    if not pruned:
        return '*'
    if not columns:
        return f'1 AS {_DUMMY_ROW_ALIAS}'
    return ', '.join(_quote_identifier(col, source_dialect) for col in columns)


def _render_where_clause(predicates: tuple[str, ...]) -> str:
    if not predicates:
        return ''
    if len(predicates) == 1:
        return f' WHERE {predicates[0]}'
    joined = ' AND '.join(f'({pred})' for pred in predicates)
    return f' WHERE {joined}'


def _predicate_has_parameters(pred_sql: str, dialect: AnalysisDialect) -> bool:
    try:
        node, rt = parse_predicate_expression(pred_sql, dialect=dialect)
        return bool(extract_parameters(node, dialect=dialect, rt=rt))
    except SQLParseError:
        return True


def build_remote_extract_sql(
    binding_plan: SourceBindingPlan,
    source_table: Table,
    optimization_plans: Sequence[SourceOptimizationPlan],
    *,
    source_dialect: AnalysisDialect,
    row_limit: int | None = None,
) -> tuple[str, tuple[str, ...], tuple[str, ...], bool]:
    """Build minimal remote extraction SQL for one staged source binding.

    Args:
        binding_plan: Resolved source binding plan.
        source_table: Physical remote source table.
        optimization_plans: Per-occurrence optimization plans from pushdown.
        source_dialect: SQL dialect of the remote source.
        row_limit: Optional non-negative row limit; wraps query with
            ``LIMIT row_limit + 1`` to detect overflow before publish.

    Returns:
        Tuple ``(extract_sql, projected_columns, pushed_predicates, pushed_at_extract)``.
    """
    normalized_dialect = normalize_dialect(source_dialect)
    if row_limit is not None:
        _validate_non_negative_int(row_limit, 'row_limit')
    src_id = TableIdentifier.from_table(source_table, dialect=normalized_dialect)
    table_sql = _format_table_sql(src_id, normalized_dialect)
    matching = _matching_optimization_plans(
        binding_plan,
        source_table,
        optimization_plans,
        source_dialect=normalized_dialect,
    )
    if not matching:
        extract_sql = f'SELECT * FROM {table_sql}'  # noqa: S608
        projected_columns: tuple[str, ...] = ()
        pushed_predicates: tuple[str, ...] = ()
        pushed_at_extract = False
    else:
        predicate_keys = {tuple(sorted(opt.pushed_predicates)) for opt in matching}
        can_prune = all(_opt_is_prunable(opt) for opt in matching)
        has_parameterized_predicate = any(
            _predicate_has_parameters(pred, normalized_dialect)
            for opt in matching
            for pred in opt.pushed_predicates
            if pred
        )
        if len(predicate_keys) == 1 and not has_parameterized_predicate:
            pushed_predicates = tuple(
                dict.fromkeys(p for p in matching[0].pushed_predicates if p)
            )
            if can_prune:
                projected_columns = _ordered_union([
                    opt.projected_columns or opt.required_columns for opt in matching
                ])
            else:
                projected_columns = ()
            select_sql = _render_select_list(
                projected_columns,
                pruned=can_prune,
                source_dialect=normalized_dialect,
            )
            where_sql = _render_where_clause(pushed_predicates)
            extract_sql = f'SELECT {select_sql} FROM {table_sql}{where_sql}'  # noqa: S608
            pushed_at_extract = True
        else:
            pushed_predicates = ()
            pushed_at_extract = False
            if can_prune:
                projected_columns = _ordered_union([
                    opt.required_columns for opt in matching
                ])
            else:
                projected_columns = ()
            select_sql = _render_select_list(
                projected_columns,
                pruned=can_prune,
                source_dialect=normalized_dialect,
            )
            extract_sql = f'SELECT {select_sql} FROM {table_sql}'  # noqa: S608
    if row_limit is not None:
        extract_sql = (
            f'SELECT * FROM ({extract_sql}) AS {_LIMIT_ALIAS} '  # noqa: S608
            f'LIMIT {row_limit + 1}'
        )
    return extract_sql, projected_columns, pushed_predicates, pushed_at_extract


def _safe_identifier_key(
    raw: str | Table,
    dialect: AnalysisDialect,
) -> tuple[str | None, str | None, str] | None:
    try:
        ident = (
            TableIdentifier.from_table(raw, dialect=dialect)
            if isinstance(raw, Table)
            else TableIdentifier.parse(raw, dialect=dialect)
        )
        return ident.normalized_key(dialect)
    except ValueError:
        return None


def _build_collapse_lookup(
    staged_specs: Sequence[StagedSourceSpec],
    execution_dialect: AnalysisDialect,
) -> dict[tuple[str | None, str | None, str], StagedSourceSpec]:
    lookup: dict[tuple[str | None, str | None, str], StagedSourceSpec] = {}
    for spec in staged_specs:
        if not spec.pushed_at_extract:
            continue
        binding_key = _safe_identifier_key(spec.binding_name, execution_dialect)
        if binding_key is not None:
            lookup.setdefault(binding_key, spec)
        src_key_exec = _safe_identifier_key(spec.source_table, execution_dialect)
        if src_key_exec is not None:
            lookup.setdefault(src_key_exec, spec)
        src_key_orig = _safe_identifier_key(spec.source_table, spec.source_dialect)
        if src_key_orig is not None:
            lookup.setdefault(src_key_orig, spec)
    return lookup


def _collect_all_scopes(root_scope: Any) -> list[Any]:  # noqa: ANN401
    scopes: list[Any] = []
    stack: list[Any] = [root_scope]
    while stack:
        current = stack.pop()
        scopes.append(current)
        stack.extend(getattr(current, 'cte_scopes', ()))
        stack.extend(getattr(current, 'derived_table_scopes', ()))
        stack.extend(getattr(current, 'subquery_scopes', ()))
        branches = getattr(current, 'set_operation_scopes', None)
        if branches is None:
            branches = getattr(current, 'union_scopes', ())
        stack.extend(branches)
    return scopes


def _split_and_conjuncts(node: Any, rt: Any) -> list[Any]:  # noqa: ANN401
    current = node
    while isinstance(current, rt.exp.Paren) and current.this is not None:
        current = current.this
    if isinstance(current, rt.exp.And):
        return [
            *_split_and_conjuncts(current.this, rt),
            *_split_and_conjuncts(current.expression, rt),
        ]
    return [current]


def _normalize_predicate_set(
    predicates: Sequence[str],
    *,
    source_dialect: AnalysisDialect,
    execution_dialect: AnalysisDialect,
) -> tuple[str, ...] | None:
    normalized: list[str] = []
    for pred in predicates:
        try:
            node, _ = parse_predicate_expression(pred, dialect=source_dialect)
            normalized.append(node.sql(dialect=execution_dialect))
        except SQLParseError:
            return None
    return tuple(sorted(normalized))


def _wrapper_predicates_match(
    inner: Any,  # noqa: ANN401
    spec: StagedSourceSpec,
    execution_dialect: AnalysisDialect,
    rt: Any,  # noqa: ANN401
) -> bool:
    where = inner.args.get('where')
    if where is None or where.this is None:
        return True
    if not spec.pushed_predicates:
        return False
    inner_conjuncts = [
        node.sql(dialect=execution_dialect)
        for node in _split_and_conjuncts(where.this, rt)
    ]
    inner_sorted = tuple(sorted(inner_conjuncts))
    spec_norm = _normalize_predicate_set(
        spec.pushed_predicates,
        source_dialect=spec.source_dialect,
        execution_dialect=execution_dialect,
    )
    if spec_norm is not None:
        return inner_sorted == spec_norm
    spec_exec = _normalize_predicate_set(
        spec.pushed_predicates,
        source_dialect=execution_dialect,
        execution_dialect=execution_dialect,
    )
    if spec_exec is not None:
        return inner_sorted == spec_exec
    return False


def _extract_wrapper_table(
    inner: Any,  # noqa: ANN401
    execution_dialect: AnalysisDialect,
    rt: Any,  # noqa: ANN401
) -> TableIdentifier | None:
    if not isinstance(inner, rt.exp.Select):
        return None
    if any(inner.args.get(arg) for arg in _WRAPPER_BARRIER_ARGS):
        return None
    from_clause = inner.args.get('from_')
    if (
        from_clause is None
        or not isinstance(from_clause.this, rt.exp.Table)
        or not getattr(from_clause.this, 'name', '')
    ):
        return None
    try:
        return table_identifier_from_exp(from_clause.this, dialect=execution_dialect)
    except SQLParseError:
        return None


def _match_collapsible_subquery(
    subquery: Any,  # noqa: ANN401
    collapse_lookup: Mapping[tuple[str | None, str | None, str], StagedSourceSpec],
    execution_dialect: AnalysisDialect,
    rt: Any,  # noqa: ANN401
) -> StagedSourceSpec | None:
    inner = subquery.this
    table_id = _extract_wrapper_table(inner, execution_dialect, rt)
    if table_id is None:
        return None
    spec = collapse_lookup.get(table_id.normalized_key(execution_dialect))
    if spec is None or not _wrapper_predicates_match(
        inner, spec, execution_dialect, rt
    ):
        return None
    return spec


def _build_staging_table_exp(
    staging_table: Table,
    alias_node: Any,  # noqa: ANN401
    execution_dialect: AnalysisDialect,
    rt: Any,  # noqa: ANN401
) -> Any:  # noqa: ANN401
    target = TableIdentifier.from_table(staging_table, dialect=execution_dialect)
    name_id = rt.exp.Identifier(
        this=target.name,
        quoted=identifier_needs_quoting(
            target.name, dialect=execution_dialect, quoted=target.quoted_name
        ),
    )
    db_id = (
        rt.exp.Identifier(
            this=target.schema,
            quoted=identifier_needs_quoting(
                target.schema, dialect=execution_dialect, quoted=target.quoted_schema
            ),
        )
        if target.schema is not None
        else None
    )
    catalog_id = (
        rt.exp.Identifier(
            this=target.catalog,
            quoted=identifier_needs_quoting(
                target.catalog,
                dialect=execution_dialect,
                quoted=target.quoted_catalog,
            ),
        )
        if target.catalog is not None
        else None
    )
    return rt.exp.Table(
        this=name_id,
        db=db_id,
        catalog=catalog_id,
        alias=alias_node.copy() if alias_node is not None else None,
    )


def _normalize_scope_column_qualifiers(
    select_expr: Any,  # noqa: ANN401
    rewritten_aliases: set[str],
    rt: Any,  # noqa: ANN401
) -> None:
    lowered = {alias.lower() for alias in rewritten_aliases if alias}
    for col in select_expr.find_all(rt.exp.Column):
        if col.find_ancestor(rt.exp.Select) is not select_expr:
            continue
        if not (col.args.get('db') or col.args.get('catalog')):
            continue
        if col.table and col.table.lower() in lowered:
            col.set('db', None)
            col.set('catalog', None)


def _collapse_scope_subqueries(
    scope: Any,  # noqa: ANN401
    collapse_lookup: Mapping[tuple[str | None, str | None, str], StagedSourceSpec],
    execution_dialect: AnalysisDialect,
    rt: Any,  # noqa: ANN401
) -> bool:
    scope_expr = scope.expression
    if not isinstance(scope_expr, rt.exp.Select):
        return False
    rewritten_aliases: set[str] = set()
    for alias, source_obj in iter_scope_selected_sources(scope, rt):
        if not isinstance(source_obj, rt.scope_cls):
            continue
        subquery = getattr(source_obj.expression, 'parent', None)
        if not isinstance(subquery, rt.exp.Subquery):
            continue
        spec = _match_collapsible_subquery(
            subquery, collapse_lookup, execution_dialect, rt
        )
        if spec is None:
            continue
        alias_node = subquery.args.get('alias')
        replacement = _build_staging_table_exp(
            spec.staging_table, alias_node, execution_dialect, rt
        )
        subquery.replace(replacement)
        if alias:
            rewritten_aliases.add(alias)
        subquery_alias = str(getattr(subquery, 'alias', '') or '')
        if subquery_alias:
            rewritten_aliases.add(subquery_alias)
    if rewritten_aliases:
        _normalize_scope_column_qualifiers(scope_expr, rewritten_aliases, rt)
        return True
    return False


def _collapse_pushed_subqueries(
    sql: str,
    collapse_lookup: Mapping[tuple[str | None, str | None, str], StagedSourceSpec],
    execution_dialect: AnalysisDialect,
) -> tuple[str, bool]:
    expr, _kind, rt = parse_single_query(sql, dialect=execution_dialect)
    try:
        root_scope = rt.build_scope(expr)
    except (rt.parse_error, rt.optimize_error, rt.sqlglot_error) as exc:
        raise SQLParseError(
            redact_secrets(f'Failed to rewrite cross-engine execution SQL: {exc}')
        ) from None
    if root_scope is None:
        raise SQLParseError('SQL expression does not contain an analyzable query scope')
    try:
        collapsed = False
        for scope in _collect_all_scopes(root_scope):
            collapsed = (
                _collapse_scope_subqueries(
                    scope, collapse_lookup, execution_dialect, rt
                )
                or collapsed
            )
        return (expr.sql(dialect=execution_dialect) if collapsed else sql), collapsed
    except SQLParseError:
        raise
    except (rt.parse_error, rt.optimize_error, rt.sqlglot_error) as exc:
        raise SQLParseError(
            redact_secrets(f'Failed to rewrite cross-engine execution SQL: {exc}')
        ) from None


def _staged_binding_replacements(
    spec: StagedSourceSpec,
    execution_dialect: AnalysisDialect,
) -> list[tuple[str | TableIdentifier | Table, TableIdentifier]]:
    target_id = TableIdentifier.from_table(
        spec.staging_table, dialect=execution_dialect
    )
    items: list[tuple[str | TableIdentifier | Table, TableIdentifier]] = [
        (spec.binding_name, target_id)
    ]
    if _safe_identifier_key(spec.source_table, execution_dialect) is not None:
        items.append((spec.source_table, target_id))
    elif _safe_identifier_key(spec.source_table, spec.source_dialect) is not None:
        items.append((
            TableIdentifier.from_table(spec.source_table, dialect=spec.source_dialect),
            target_id,
        ))
    return items


def _build_table_replacements(
    plan: SQLExecutionPlan,
    sources: Mapping[str, Table],
    staged_specs: Sequence[StagedSourceSpec],
    execution_dialect: AnalysisDialect,
) -> list[tuple[str | TableIdentifier | Table, TableIdentifier]]:
    staged_by_binding = {spec.binding_name: spec for spec in staged_specs}
    replacements: list[tuple[str | TableIdentifier | Table, TableIdentifier]] = []
    for binding in plan.source_bindings:
        if not binding.used or binding.placement is PlacementKind.FEDERATED_READ:
            continue
        if binding.placement is PlacementKind.STAGED_MOVE:
            spec = staged_by_binding.get(binding.binding_name)
            if spec is not None:
                replacements.extend(
                    _staged_binding_replacements(spec, execution_dialect)
                )
            continue
        if binding.placement is PlacementKind.IN_PLACE:
            if (
                binding.external_table_plan is not None
                and binding.external_table_plan.is_temporary
            ) or binding.local_duckdb_plan is not None:
                continue
            src_table = sources.get(binding.binding_name)
            if src_table is None:
                continue
            phys_id = TableIdentifier.from_table(src_table, dialect=execution_dialect)
            binding_key = _safe_identifier_key(binding.binding_name, execution_dialect)
            if binding_key != phys_id.normalized_key(execution_dialect):
                replacements.append((binding.binding_name, phys_id))
    return replacements


def rewrite_execution_sql(
    plan: SQLExecutionPlan,
    *,
    sources: Mapping[str, Table],
    staged_specs: Sequence[StagedSourceSpec],
    execution_dialect: AnalysisDialect,
) -> str:
    """Rewrite planned SQL to reference attempt-scoped staging and native tables.

    Args:
        plan: Allowed cross-engine execution plan.
        sources: Declared logical binding name to physical Table mapping.
        staged_specs: Staged source descriptors produced during extraction.
        execution_dialect: SQL dialect of the execution engine.

    Returns:
        Executable SQL targeting the execution engine.
    """
    from airsql.analysis import rewrite_sql_tables  # noqa: PLC0415

    normalized_dialect = normalize_dialect(execution_dialect)
    sql = plan.executable_sql or plan.original_sql
    collapse_lookup = _build_collapse_lookup(staged_specs, normalized_dialect)
    if collapse_lookup:
        sql, _ = _collapse_pushed_subqueries(sql, collapse_lookup, normalized_dialect)
    replacements = _build_table_replacements(
        plan, sources, staged_specs, normalized_dialect
    )
    if not replacements:
        return sql
    result = rewrite_sql_tables(
        sql,
        replacements,
        dialect=normalized_dialect,
        preserve_implicit_alias=True,
    )
    return result.rewritten_sql


def enforce_cost_limits(
    plan: SQLExecutionPlan,
    estimate: RemoteCostEstimate,
    policy: PlannerPolicy,
) -> None:
    """Enforce policy cost, byte, and row limits against a remote cost estimate.

    Raises:
        ValueError: If ``estimate.plan_digest`` does not match ``plan.fingerprint.digest``.
        CrossEnginePlanError: If any configured limit is exceeded.
    """
    if estimate.plan_digest != plan.fingerprint.digest:
        raise ValueError(
            f'Remote cost estimate plan_digest '
            f'{redact_secrets(estimate.plan_digest)!r} does not match plan '
            f'fingerprint digest {plan.fingerprint.digest!r}'
        )
    if (
        policy.max_estimated_cost_usd is not None
        and estimate.total_estimated_cost_usd is not None
        and estimate.total_estimated_cost_usd > policy.max_estimated_cost_usd
    ):
        raise CrossEnginePlanError(
            redact_secrets(
                f'cost_limit_exceeded: Estimated cost '
                f'${estimate.total_estimated_cost_usd:.4f} exceeds '
                f'max_estimated_cost_usd limit ${policy.max_estimated_cost_usd:.4f}'
            ),
            plan=plan,
        )
    if (
        policy.max_staged_bytes is not None
        and estimate.total_estimated_bytes is not None
        and estimate.total_estimated_bytes > policy.max_staged_bytes
    ):
        raise CrossEnginePlanError(
            redact_secrets(
                f'staging_byte_limit_exceeded: Estimated bytes '
                f'{estimate.total_estimated_bytes} exceeds '
                f'max_staged_bytes limit {policy.max_staged_bytes}'
            ),
            plan=plan,
        )
    if (
        policy.max_staged_rows is not None
        and estimate.total_estimated_rows is not None
        and estimate.total_estimated_rows > policy.max_staged_rows
    ):
        raise CrossEnginePlanError(
            redact_secrets(
                f'staging_row_limit_exceeded: Estimated rows '
                f'{estimate.total_estimated_rows} exceeds '
                f'max_staged_rows limit {policy.max_staged_rows}'
            ),
            plan=plan,
        )


def _is_duckdb_execution_engine(
    execution_engine: str | ConnectorCapabilities | Table,
    endpoint_capabilities: Mapping[str, ConnectorCapabilities] | None,
    sources: Mapping[str, Table],
) -> bool:
    if isinstance(execution_engine, ConnectorCapabilities):
        return execution_engine.engine is EngineKind.DUCKDB
    if isinstance(execution_engine, Table):
        if execution_engine.db_type == 'duckdb':
            return True
        caps = (endpoint_capabilities or {}).get(execution_engine.conn_id)
        return caps is not None and caps.engine is EngineKind.DUCKDB
    stripped = execution_engine.strip()
    if stripped.lower() == 'duckdb':
        return True
    caps = (endpoint_capabilities or {}).get(stripped)
    if caps is not None and caps.engine is EngineKind.DUCKDB:
        return True
    return any(
        table.conn_id == stripped and table.db_type == 'duckdb'
        for table in sources.values()
    )


def _enrich_endpoint_capabilities(
    sources: Mapping[str, Table],
    destination: Table | None,
    execution_engine: str | ConnectorCapabilities | Table,
    explicit_caps: Mapping[str, ConnectorCapabilities] | None,
    get_backend: Callable[[str], Any],
    *,
    local_file_sources: Mapping[str, LocalFileSource] | None = None,
) -> dict[str, ConnectorCapabilities]:
    enriched = dict(explicit_caps or {})
    if _is_duckdb_execution_engine(execution_engine, enriched, sources):
        return enriched
    local_keys = local_file_sources or {}
    conn_ids: list[str] = [
        table.conn_id
        for binding_name, table in sources.items()
        if binding_name not in local_keys
    ]
    if destination is not None:
        conn_ids.append(destination.conn_id)
    if isinstance(execution_engine, Table):
        conn_ids.append(execution_engine.conn_id)
    elif isinstance(execution_engine, str):
        stripped = execution_engine.strip()
        if stripped and stripped.lower() not in _DIALECT_ALIASES:
            conn_ids.append(stripped)
    for conn_id in dict.fromkeys(conn_ids):
        if conn_id in enriched:
            continue
        try:
            backend = get_backend(conn_id)
        except _INTROSPECT_ERRORS:
            continue
        raw_dialect = getattr(backend, 'dialect', None)
        engine = (
            _ENGINE_FROM_DIALECT.get(str(raw_dialect).lower(), EngineKind.UNKNOWN)
            if raw_dialect is not None
            else EngineKind.UNKNOWN
        )
        if engine is not EngineKind.UNKNOWN:
            enriched[conn_id] = ConnectorCapabilities(conn_id=conn_id, engine=engine)
    return enriched


def _collect_known_schema_keys(
    source_schemas: SchemaCatalogInput | None,
) -> tuple[set[str], set[tuple[str | None, str | None, str]]]:
    raw_keys: set[str] = set()
    norm_keys: set[tuple[str | None, str | None, str]] = set()
    if not source_schemas:
        return raw_keys, norm_keys
    entries = (
        list(source_schemas.keys())
        if isinstance(source_schemas, Mapping)
        else [item[0] for item in source_schemas]
    )
    for entry in entries:
        if isinstance(entry, TableIdentifier):
            raw_keys.add(entry.qualified_name)
            for dialect in ('postgres', 'bigquery'):
                norm_keys.add(entry.normalized_key(dialect))
        elif isinstance(entry, Table):
            raw_keys.add(entry.table_name)
            for dialect in ('postgres', 'bigquery'):
                key = _safe_identifier_key(entry, dialect)
                if key is not None:
                    norm_keys.add(key)
        else:
            raw_keys.add(str(entry))
            for dialect in ('postgres', 'bigquery'):
                key = _safe_identifier_key(str(entry), dialect)
                if key is not None:
                    norm_keys.add(key)
    return raw_keys, norm_keys


def _is_schema_known(
    binding_name: str,
    table: Table,
    raw_keys: set[str],
    norm_keys: set[tuple[str | None, str | None, str]],
) -> bool:
    if binding_name in raw_keys or table.table_name in raw_keys:
        return True
    for dialect in ('postgres', 'bigquery'):
        b_key = _safe_identifier_key(binding_name, dialect)
        if b_key is not None and b_key in norm_keys:
            return True
        t_key = _safe_identifier_key(table, dialect)
        if t_key is not None and t_key in norm_keys:
            return True
    return False


def _merge_discovered_schemas(
    source_schemas: SchemaCatalogInput | None,
    discovered: Mapping[str | TableIdentifier, Any],
) -> SchemaCatalogInput | None:
    if not discovered:
        return source_schemas
    if source_schemas is None:
        return dict(discovered)
    if isinstance(source_schemas, Mapping):
        merged: dict[str | TableIdentifier, Any] = dict(source_schemas)
        merged.update(discovered)
        return merged
    merged_seq: dict[str | TableIdentifier, Any] = {
        key.table_name if isinstance(key, Table) else key: cols
        for key, cols in source_schemas
    }
    merged_seq.update(discovered)
    return merged_seq


def _introspect_missing_schemas(
    sources: Mapping[str, Table],
    source_schemas: SchemaCatalogInput | None,
    get_backend: Callable[[str], Any],
    log: object,
    *,
    external_tables: Mapping[str, ExternalTableSpec] | None = None,
    local_file_sources: Mapping[str, LocalFileSource] | None = None,
) -> SchemaCatalogInput | None:
    raw_keys, norm_keys = _collect_known_schema_keys(source_schemas)
    discovered: dict[str | TableIdentifier, Any] = {}
    for binding_name, table in sources.items():
        if local_file_sources is not None and binding_name in local_file_sources:
            continue
        if (
            external_tables is not None
            and binding_name in external_tables
            and external_tables[binding_name].temporary
        ):
            continue
        if _is_schema_known(binding_name, table, raw_keys, norm_keys):
            continue
        try:
            backend = get_backend(table.conn_id)
            schema_map = backend.get_table_schema(table)
        except _INTROSPECT_ERRORS as exc:
            _log_warning(
                log,
                f'Schema introspection skipped for source {binding_name}: {exc}',
            )
            continue
        if isinstance(schema_map, Mapping) and schema_map:
            discovered[binding_name] = dict(schema_map)
    return _merge_discovered_schemas(source_schemas, discovered)


def _resolve_source_dialect(
    binding: SourceBindingPlan,
    source_table: Table,
    src_backend: Any,  # noqa: ANN401
    fallback: AnalysisDialect,
) -> AnalysisDialect:
    if binding.dialect is not None:
        return binding.dialect
    raw_dialect = getattr(src_backend, 'dialect', None)
    if raw_dialect in {'postgres', 'bigquery'}:
        return raw_dialect
    if source_table.db_type in {'postgres', 'bigquery'}:
        return source_table.db_type
    return fallback


def _inspect_bq_table_stats(
    exec_backend: Any,  # noqa: ANN401
    staging_table: Table,
) -> tuple[int | None, int | None]:
    try:
        cl, tid, _ = exec_backend._ctx(staging_table)
        tbl = cl.get_table(tid)
        num_rows = getattr(tbl, 'num_rows', None)
        num_bytes = getattr(tbl, 'num_bytes', None)
        rows = _optional_int(num_rows)
        bytes_val = _optional_int(num_bytes)
    except Exception:  # noqa: BLE001
        return None, None
    return rows, bytes_val


def _set_bq_staging_expiration(
    exec_backend: Any,  # noqa: ANN401
    staging_table: Table,
    log: object,
) -> None:
    try:
        cl, tid, _ = exec_backend._ctx(staging_table)
        tbl = cl.get_table(tid)
        tbl.expires = datetime.now(UTC) + timedelta(hours=_BQ_STAGING_EXPIRY_HOURS)
        cl.update_table(tbl, ['expires'])
    except Exception as exc:  # noqa: BLE001
        _log_warning(
            log,
            f'Could not set {_BQ_STAGING_EXPIRY_HOURS}h expiration on staging table '
            f'{staging_table}: {exc}',
        )


def _compute_row_limit(
    binding: SourceBindingPlan,
    policy: PlannerPolicy,
) -> int | None:
    limits: list[int] = []
    if policy.max_staged_rows is not None:
        limits.append(policy.max_staged_rows)
    if (
        binding.selected_route is TransferRouteKind.BOUNDED_LOCAL_FALLBACK
        and policy.bounded_local.max_rows is not None
    ):
        limits.append(policy.bounded_local.max_rows)
    return min(limits) if limits else None


def _enforce_staged_runtime_limits(
    *,
    binding: SourceBindingPlan,
    policy: PlannerPolicy,
    plan: SQLExecutionPlan,
    rows_staged: int | None,
    bytes_staged: int | None,
    row_limit: int | None,
) -> None:
    if row_limit is not None:
        if rows_staged is None:
            raise CrossEnginePlanError(
                redact_secrets(
                    f'staging_row_limit_exceeded: Could not verify staged row count '
                    f'for source {binding.binding_name!r} against limit {row_limit}'
                ),
                plan=plan,
            )
        if rows_staged > row_limit:
            raise CrossEnginePlanError(
                redact_secrets(
                    f'staging_row_limit_exceeded: Source {binding.binding_name!r} '
                    f'staged {rows_staged} rows exceeding limit {row_limit}'
                ),
                plan=plan,
            )
    if policy.max_staged_bytes is not None:
        if bytes_staged is None:
            raise CrossEnginePlanError(
                redact_secrets(
                    f'staging_byte_limit_exceeded: Could not verify staged byte count '
                    f'for source {binding.binding_name!r} against max_staged_bytes '
                    f'limit {policy.max_staged_bytes}'
                ),
                plan=plan,
            )
        if bytes_staged > policy.max_staged_bytes:
            raise CrossEnginePlanError(
                redact_secrets(
                    f'staging_byte_limit_exceeded: Source {binding.binding_name!r} '
                    f'staged {bytes_staged} bytes exceeding max_staged_bytes limit '
                    f'{policy.max_staged_bytes}'
                ),
                plan=plan,
            )
    if (
        binding.selected_route is TransferRouteKind.BOUNDED_LOCAL_FALLBACK
        and policy.bounded_local.max_bytes is not None
    ):
        if bytes_staged is None:
            raise CrossEnginePlanError(
                redact_secrets(
                    f'local_execution_limit_exceeded: Could not verify staged byte '
                    f'count for source {binding.binding_name!r} against '
                    f'bounded_local max_bytes limit {policy.bounded_local.max_bytes}'
                ),
                plan=plan,
            )
        if bytes_staged > policy.bounded_local.max_bytes:
            raise CrossEnginePlanError(
                redact_secrets(
                    f'local_execution_limit_exceeded: Source {binding.binding_name!r} '
                    f'staged {bytes_staged} bytes exceeding bounded_local max_bytes '
                    f'limit {policy.bounded_local.max_bytes}'
                ),
                plan=plan,
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class _StagingContext:
    plan: SQLExecutionPlan
    policy: PlannerPolicy
    exec_backend: Any
    registry: ActiveStagingRegistry
    staging_prefix: str | None
    batch_size: int
    context: Mapping[str, Any] | None
    log: object
    task_id: str


@dataclass(frozen=True, slots=True, kw_only=True)
class _PublishOptions:
    mode: modes.WriteMode | None
    batch_size: int
    timestamp_column: str | None
    schema_contract: SchemaContract | None
    params: Mapping[str, Any] | None = None
    context: Mapping[str, Any] | None
    durable: bool
    log: object


def _stage_via_pg_to_bq_operator(
    ctx: _StagingContext,
    *,
    binding: SourceBindingPlan,
    source_table: Table,
    staging_table: Table,
    extract_sql: str,
    staging_route: StagingRoute,
) -> tuple[int | None, int | None]:
    from airsql.transfers.postgres_bigquery import (  # noqa: PLC0415
        PostgresToBigQueryOperator,
    )

    safe_binding = _safe_binding_label(binding.binding_name)
    op = PostgresToBigQueryOperator(
        task_id=f'{ctx.task_id}_stage_{safe_binding}',
        postgres_conn_id=source_table.conn_id,
        sql=extract_sql,
        destination_project_dataset_table=staging_table.bigquery_table_id(),
        gcp_conn_id=staging_table.conn_id,
        gcs_bucket=staging_route.bucket,
        gcs_temp_path=(
            f'{ctx.staging_prefix.strip("/")}/{uuid4().hex[:12]}'
            if ctx.staging_prefix
            else None
        ),
        batch_size=ctx.batch_size,
        write_disposition='WRITE_TRUNCATE',
        create_if_empty=True,
        emit_asset=False,
        cleanup_temp_files=True,
        dataset_location=staging_table.location,
        check_source_exists=False,
        durable=False,
    )
    exec_ctx = cast('Any', dict(ctx.context) if ctx.context is not None else {})
    op.execute(exec_ctx)
    return _inspect_bq_table_stats(ctx.exec_backend, staging_table)


def _stage_via_bq_to_pg_operator(
    ctx: _StagingContext,
    *,
    binding: SourceBindingPlan,
    source_table: Table,
    staging_table: Table,
    extract_sql: str,
    staging_route: StagingRoute | None,
    strategy: ExecutionStrategyKind,
) -> tuple[int | None, int | None]:
    from airsql.transfers.bigquery_postgres import (  # noqa: PLC0415
        BigQueryToPostgresOperator,
    )

    safe_binding = _safe_binding_label(binding.binding_name)
    transfer_mode = (
        'direct_arrow'
        if strategy is ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
        else 'gcs_staging'
    )
    gcs_bucket = (
        staging_route.bucket
        if (staging_route is not None and transfer_mode == 'gcs_staging')
        else None
    )
    gcs_temp_path = (
        f'{ctx.staging_prefix.strip("/")}/{uuid4().hex[:12]}'
        if (ctx.staging_prefix and transfer_mode == 'gcs_staging')
        else None
    )
    op = BigQueryToPostgresOperator(
        task_id=f'{ctx.task_id}_stage_{safe_binding}',
        sql=extract_sql,
        postgres_conn_id=staging_table.conn_id,
        destination_table=str(staging_table),
        gcp_conn_id=source_table.conn_id,
        gcs_bucket=gcs_bucket,
        gcs_temp_path=gcs_temp_path,
        replace=True,
        replace_mode='truncate',
        create_if_missing=True,
        create_if_empty=True,
        emit_asset=False,
        cleanup_temp_files=True,
        batch_size=ctx.batch_size,
        location=source_table.location,
        transfer_mode=transfer_mode,
        check_source_exists=False,
        durable=False,
    )
    exec_ctx = cast('Any', dict(ctx.context) if ctx.context is not None else {})
    op.execute(exec_ctx)
    last_summary = getattr(op, 'last_summary', None)
    if last_summary is not None:
        return (
            _optional_int(getattr(last_summary, 'rows_loaded', None)),
            _optional_int(getattr(last_summary, 'bytes_processed', None)),
        )
    return None, None


def _stage_via_object_storage(
    ctx: _StagingContext,
    *,
    src_backend: Any,  # noqa: ANN401
    staging_table: Table,
    extract_sql: str,
    staging_route: StagingRoute,
) -> tuple[int | None, int | None]:
    from airsql._file_io import (  # noqa: PLC0415
        ExportOptions,
        LoadOptions,
        export_sql_to_parquet,
        load_parquet_to_table,
    )

    prefix = (
        ctx.staging_prefix.strip('/') if ctx.staging_prefix else _STAGING_PREFIX_DEFAULT
    )
    stage_name = staging_table.table_name.split('.')[-1]
    stage_uri = (
        f'{staging_route.scheme}://{staging_route.bucket}/{prefix}/{stage_name}.parquet'
    )
    storage_conn_id = staging_route.conn_id
    ctx.registry.register_uri(stage_uri, conn_id=storage_conn_id)
    export_res = export_sql_to_parquet(
        src_backend,
        extract_sql,
        stage_uri,
        options=ExportOptions(
            storage_conn_id=storage_conn_id,
            batch_size=ctx.batch_size,
        ),
        log=ctx.log,
    )
    for written_uri in export_res.written_uris:
        if written_uri != stage_uri:
            ctx.registry.register_uri(written_uri, conn_id=storage_conn_id)
    load_res = load_parquet_to_table(
        ctx.exec_backend,
        staging_table,
        export_res.ref,
        options=LoadOptions(
            if_exists='replace',
            storage_conn_id=storage_conn_id,
            batch_size=ctx.batch_size,
            create_if_missing=True,
            create_if_empty=True,
        ),
        log=ctx.log,
    )
    return (
        _optional_int(getattr(load_res.summary, 'rows_loaded', None)),
        _optional_int(getattr(load_res.summary, 'bytes_processed', None)),
    )


def _stage_remote_source(
    ctx: _StagingContext,
    *,
    binding: SourceBindingPlan,
    source_table: Table,
    staging_table: Table,
    src_backend: Any,  # noqa: ANN401
) -> StagedSourceSpec:
    source_dialect = _resolve_source_dialect(
        binding, source_table, src_backend, ctx.plan.execution_dialect
    )
    execution_dialect = ctx.plan.execution_dialect
    optimization_plans = (
        ctx.plan.optimization.sources if ctx.plan.optimization is not None else ()
    )
    row_limit = _compute_row_limit(binding, ctx.policy)
    extract_sql, proj_cols, pushed_preds, pushed_at_extract = build_remote_extract_sql(
        binding,
        source_table,
        optimization_plans,
        source_dialect=source_dialect,
        row_limit=row_limit,
    )
    strategy = binding.selected_strategy
    staging_route = binding.staging_route
    if (
        strategy is ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
        and staging_route is not None
        and source_dialect != 'bigquery'
        and execution_dialect == 'bigquery'
    ):
        rows_staged, bytes_staged = _stage_via_pg_to_bq_operator(
            ctx,
            binding=binding,
            source_table=source_table,
            staging_table=staging_table,
            extract_sql=extract_sql,
            staging_route=staging_route,
        )
    elif (
        strategy
        in {
            ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING,
            ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW,
        }
        and source_dialect == 'bigquery'
        and execution_dialect == 'postgres'
    ):
        rows_staged, bytes_staged = _stage_via_bq_to_pg_operator(
            ctx,
            binding=binding,
            source_table=source_table,
            staging_table=staging_table,
            extract_sql=extract_sql,
            staging_route=staging_route,
            strategy=strategy,
        )
    elif (
        strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
        and staging_route is not None
    ):
        rows_staged, bytes_staged = _stage_via_object_storage(
            ctx,
            src_backend=src_backend,
            staging_table=staging_table,
            extract_sql=extract_sql,
            staging_route=staging_route,
        )
    else:
        from airsql._cross_conn import (  # noqa: PLC0415
            CrossConnWriteOptions,
            execute_cross_connection_write,
        )

        stage_summary = execute_cross_connection_write(
            src_backend,
            ctx.exec_backend,
            extract_sql,
            staging_table,
            modes.Replace(truncate=False),
            options=CrossConnWriteOptions(batch_size=ctx.batch_size),
            log=ctx.log,
        )
        rows_staged = _optional_int(getattr(stage_summary, 'rows_loaded', None))
        bytes_staged = _optional_int(getattr(stage_summary, 'bytes_processed', None))
    if getattr(ctx.exec_backend, 'dialect', None) == 'bigquery':
        _set_bq_staging_expiration(ctx.exec_backend, staging_table, ctx.log)
    _enforce_staged_runtime_limits(
        binding=binding,
        policy=ctx.policy,
        plan=ctx.plan,
        rows_staged=rows_staged,
        bytes_staged=bytes_staged,
        row_limit=row_limit,
    )
    selected_route = (
        binding.selected_route
        if binding.selected_route is not None
        else TransferRouteKind.BOUNDED_LOCAL_FALLBACK
    )
    return StagedSourceSpec(
        binding_name=binding.binding_name,
        source_table=source_table,
        staging_table=staging_table,
        source_dialect=source_dialect,
        execution_dialect=execution_dialect,
        extract_sql=extract_sql,
        projected_columns=proj_cols,
        pushed_predicates=pushed_preds,
        pushed_at_extract=pushed_at_extract,
        selected_route=selected_route,
        selected_strategy=strategy,
        staging_route=staging_route,
        rows_staged=rows_staged or 0,
        bytes_staged=bytes_staged,
    )


def _save_checkpoint(
    store: TaskStateCheckpointStore,
    identity: TaskExecutionIdentity | None,
    plan: SQLExecutionPlan,
    *,
    phase: RecoveryPhase,
    generation: int,
    metadata: Mapping[str, Any] | None = None,
) -> None:
    if not store.is_active or identity is None:
        return
    job_id = build_deterministic_job_id(
        identity,
        operation=_OPERATION_NAME,
        fingerprint=plan.fingerprint,
        phase_key=_PHASE_KEY,
        generation=generation,
    )
    store.save(
        JobCheckpoint(
            backend=plan.execution_engine.value,
            operation=_OPERATION_NAME,
            phase=phase,
            phase_key=_PHASE_KEY,
            job_id=job_id,
            fingerprint=plan.fingerprint.digest,
            fingerprint_version=plan.fingerprint.fingerprint_version,
            component_digests=dict(plan.fingerprint.short_component_digests),
            conn_id=plan.execution_conn_id,
            generation=generation,
            metadata=dict(metadata) if metadata is not None else {},
        )
    )


def _publish_destination(
    *,
    plan: SQLExecutionPlan,
    execution_sql: str,
    destination: Table,
    exec_backend: Any,  # noqa: ANN401
    get_backend: Callable[[str], Any],
    options: _PublishOptions,
) -> modes.OperationSummary:
    mode_to_use: modes.WriteMode = (
        options.mode if options.mode is not None else modes.Append()
    )
    if (
        plan.destination is not None
        and plan.destination.placement is PlacementKind.IN_PLACE
    ):
        kwargs: dict[str, Any] = {
            'dry_run': False,
            'timestamp_column': options.timestamp_column,
            'params': options.params,
        }
        if options.schema_contract is not None:
            kwargs['schema_contract'] = options.schema_contract
        if getattr(exec_backend, 'dialect', None) == 'bigquery':
            kwargs['context'] = options.context
            kwargs['durable'] = options.durable
        return exec_backend.execute_sql_to_table(
            execution_sql, destination, mode_to_use, **kwargs
        )
    from airsql._cross_conn import (  # noqa: PLC0415
        CrossConnWriteOptions,
        execute_cross_connection_write,
    )

    dst_backend = get_backend(destination.conn_id)
    return execute_cross_connection_write(
        exec_backend,
        dst_backend,
        execution_sql,
        destination,
        mode_to_use,
        options=CrossConnWriteOptions(
            batch_size=options.batch_size,
            timestamp_column=options.timestamp_column,
            schema_contract=options.schema_contract,
            dry_run=False,
        ),
        params=options.params,
        log=options.log,
    )


def _require_exec_conn_id(plan: SQLExecutionPlan) -> str:
    if plan.execution_conn_id is None:
        raise CrossEnginePlanError(
            'Execution connection ID is required to execute cross-engine '
            'materialization',
            plan=plan,
        )
    return plan.execution_conn_id


def _check_existing_checkpoint(
    store: TaskStateCheckpointStore,
    plan: SQLExecutionPlan,
    *,
    destination: Table | None,
    mode: modes.WriteMode | None,
    durable: bool,
) -> tuple[bool, int, int]:
    """Return ``(recovered, generation, rows_loaded)`` for an existing checkpoint."""
    checkpoint = store.load(_PHASE_KEY) if store.is_active else None
    if checkpoint is None:
        return False, 0, 0
    comparison = compare_checkpoint_plan(checkpoint, plan.fingerprint)
    if not comparison.matched:
        raise RecoveryPlanMismatchError(checkpoint, comparison)
    if checkpoint.phase == 'completed':
        return (
            True,
            checkpoint.generation,
            int(checkpoint.metadata.get('rows_loaded') or 0),
        )
    if checkpoint.phase == 'submitted':
        safe_retry = (
            destination is None
            or (
                plan.destination is not None
                and plan.destination.placement is PlacementKind.IN_PLACE
                and plan.execution_engine is EngineKind.BIGQUERY
                and durable
            )
            or isinstance(mode, (modes.Replace, modes.Merge, modes.DeleteInsert))
        )
        if not safe_retry:
            raise CrossEnginePlanError(
                redact_secrets(
                    f'Prior attempt {checkpoint.job_id!r} already submitted a '
                    'non-idempotent publication for plan fingerprint '
                    f'{plan.fingerprint.versioned_digest}; refusing automatic '
                    'retry to prevent duplicate publication. Reconcile the '
                    'destination manually before retrying.'
                ),
                plan=plan,
            )
    generation = (
        checkpoint.generation + 1
        if checkpoint.phase == 'failed'
        else checkpoint.generation
    )
    return False, generation, 0


@dataclass(frozen=True, slots=True, kw_only=True)
class _MaterializeRequest:
    plan: SQLExecutionPlan
    sources: Mapping[str, Table]
    destination: Table | None
    policy: PlannerPolicy
    get_backend: Callable[[str], Any]
    identity: TaskExecutionIdentity | None
    registry: ActiveStagingRegistry
    staging_prefix: str | None
    publish_options: _PublishOptions
    task_id: str
    t0: float
    checkpoint_cb: Callable[[RecoveryPhase], None] | None = None
    on_published: Callable[[], None] | None = None


def _stage_and_publish(
    req: _MaterializeRequest,
) -> tuple[str, list[StagedSourceSpec], modes.OperationSummary]:
    to_stage = [
        binding
        for binding in req.plan.source_bindings
        if binding.used and binding.placement is PlacementKind.STAGED_MOVE
    ]
    exec_conn_id = _require_exec_conn_id(req.plan)
    exec_backend = req.get_backend(exec_conn_id)
    staging_ctx = _StagingContext(
        plan=req.plan,
        policy=req.policy,
        exec_backend=exec_backend,
        registry=req.registry,
        staging_prefix=req.staging_prefix,
        batch_size=req.publish_options.batch_size,
        context=req.publish_options.context,
        log=req.publish_options.log,
        task_id=req.task_id,
    )
    all_source_tables = tuple(req.sources.values())
    for binding in req.plan.source_bindings:
        ext_plan = binding.external_table_plan
        if (
            not binding.used
            or binding.placement is not PlacementKind.IN_PLACE
            or ext_plan is None
            or not ext_plan.is_temporary
            or not ext_plan.create_sql
            or not ext_plan.temp_table_name
        ):
            continue
        temp_name = ext_plan.temp_table_name
        src_table = req.sources.get(binding.binding_name)
        loc = ext_plan.spec.location or (
            req.destination.location if req.destination is not None else None
        )
        proj = (
            req.destination.project
            if req.destination is not None and req.destination.project is not None
            else (src_table.project if src_table is not None else None)
        )
        req.registry.register_temp_external(
            exec_backend,
            temp_name,
            location=loc,
            project=proj,
        )
        _log_info(
            req.publish_options.log,
            f'Creating temporary external table {temp_name!r} '
            f'for source {binding.binding_name!r}',
        )
        exec_backend.execute_ddl(
            ext_plan.create_sql,
            location=loc,
            project=proj,
        )
    staged_specs: list[StagedSourceSpec] = []
    for binding in to_stage:
        source_table = req.sources[binding.binding_name]
        src_backend = req.get_backend(source_table.conn_id)
        staging_table = build_attempt_staging_table(
            binding.binding_name,
            execution_conn_id=exec_conn_id,
            execution_engine=req.plan.execution_engine,
            destination=req.destination,
            sources=all_source_tables,
            identity=req.identity,
            plan_digest=req.plan.fingerprint.digest,
        )
        req.registry.register_table(exec_backend, staging_table)
        _log_info(
            req.publish_options.log,
            f'Staging source {binding.binding_name!r} to {staging_table}',
        )
        staged_specs.append(
            _stage_remote_source(
                staging_ctx,
                binding=binding,
                source_table=source_table,
                staging_table=staging_table,
                src_backend=src_backend,
            )
        )
    execution_sql = rewrite_execution_sql(
        req.plan,
        sources=req.sources,
        staged_specs=staged_specs,
        execution_dialect=req.plan.execution_dialect,
    )
    if req.destination is not None:
        if req.checkpoint_cb is not None:
            req.checkpoint_cb('submitted')
        summary = _publish_destination(
            plan=req.plan,
            execution_sql=execution_sql,
            destination=req.destination,
            exec_backend=exec_backend,
            get_backend=req.get_backend,
            options=req.publish_options,
        )
        if req.on_published is not None:
            req.on_published()
    elif req.plan.execution_engine is EngineKind.DUCKDB:
        rows = exec_backend.read_records(
            execution_sql, params=req.publish_options.params
        )
        summary = modes.OperationSummary(
            _OPERATION_NAME,
            len(rows),
            0,
            0,
            time.monotonic() - req.t0,
            None,
            'sql',
            dry_run=False,
        )
    else:
        total_rows = sum(spec.rows_staged for spec in staged_specs)
        summary = modes.OperationSummary(
            _OPERATION_NAME,
            total_rows,
            0,
            0,
            time.monotonic() - req.t0,
            None,
            'sql',
            dry_run=False,
        )
    return execution_sql, staged_specs, summary


def _run_with_checkpoints(
    req: _MaterializeRequest,
    *,
    store: TaskStateCheckpointStore,
    generation: int,
) -> tuple[str, list[StagedSourceSpec], modes.OperationSummary, tuple[str, ...]]:
    submitted = False
    published = False
    active_log = req.publish_options.log

    def _checkpoint_phase(phase: RecoveryPhase) -> None:
        nonlocal submitted
        _save_checkpoint(
            store, req.identity, req.plan, phase=phase, generation=generation
        )
        if phase == 'submitted':
            submitted = True

    def _mark_published() -> None:
        nonlocal published
        published = True

    cleaned: tuple[str, ...] = ()
    try:
        execution_sql, staged_specs, summary = _stage_and_publish(
            _MaterializeRequest(
                plan=req.plan,
                sources=req.sources,
                destination=req.destination,
                policy=req.policy,
                get_backend=req.get_backend,
                identity=req.identity,
                registry=req.registry,
                staging_prefix=req.staging_prefix,
                publish_options=req.publish_options,
                task_id=req.task_id,
                t0=req.t0,
                checkpoint_cb=_checkpoint_phase,
                on_published=_mark_published,
            )
        )
        _save_checkpoint(
            store,
            req.identity,
            req.plan,
            phase='completed',
            generation=generation,
            metadata={
                'rows_loaded': summary.rows_loaded,
                'staged_count': len(staged_specs),
            },
        )
    except Exception:
        if published:
            _log_warning(
                active_log,
                'Destination publication already succeeded, but completion '
                'checkpoint persistence failed; leaving checkpoint intact to '
                'avoid duplicate publication.',
            )
        elif submitted:
            _log_warning(
                active_log,
                'Publication was already attempted and may have committed; '
                'preserving submitted checkpoint without marking failed to '
                'prevent duplicate publication.',
            )
        else:
            try:
                _save_checkpoint(
                    store,
                    req.identity,
                    req.plan,
                    phase='failed',
                    generation=generation,
                )
            except Exception as ckpt_exc:  # noqa: BLE001
                _log_warning(
                    active_log, f'Failed to persist failure checkpoint: {ckpt_exc}'
                )
        raise
    finally:
        cleaned = req.registry.cleanup_all(active_log)
    return execution_sql, staged_specs, summary, cleaned


@dataclass(frozen=True, slots=True, kw_only=True)
class _PlanningInputsContext:
    sources: Mapping[str, Table]
    destination: Table | None
    execution_engine: str | ConnectorCapabilities | Table
    endpoint_capabilities: Mapping[str, ConnectorCapabilities] | None
    source_schemas: SchemaCatalogInput | None
    external_tables: Mapping[str, ExternalTableSpec] | None = None
    local_file_sources: Mapping[str, LocalFileSource] | None = None
    get_backend: Callable[[str], Any]
    log: object


def _resolve_planning_inputs(
    ctx: _PlanningInputsContext,
) -> tuple[dict[str, ConnectorCapabilities], SchemaCatalogInput | None]:
    enriched_caps = _enrich_endpoint_capabilities(
        ctx.sources,
        ctx.destination,
        ctx.execution_engine,
        ctx.endpoint_capabilities,
        ctx.get_backend,
        local_file_sources=ctx.local_file_sources,
    )
    if _is_duckdb_execution_engine(ctx.execution_engine, enriched_caps, ctx.sources):
        return enriched_caps, ctx.source_schemas
    resolved_schemas = _introspect_missing_schemas(
        ctx.sources,
        ctx.source_schemas,
        ctx.get_backend,
        ctx.log,
        external_tables=ctx.external_tables,
        local_file_sources=ctx.local_file_sources,
    )
    return enriched_caps, resolved_schemas


def execute_cross_engine_materialization(  # noqa: PLR0913
    *,
    sql: str,
    sources: Mapping[str, Table],
    destination: Table | None,
    execution_engine: str | ConnectorCapabilities | Table,
    mode: modes.WriteMode | None = None,
    context: Mapping[str, Any] | None = None,
    authored_dialect: str | None = None,
    execution_dialect: str | None = None,
    planner_policy: PlannerPolicy | None = None,
    source_schemas: SchemaCatalogInput | None = None,
    source_stats: Mapping[str, TableStatistics] | None = None,
    endpoint_capabilities: Mapping[str, ConnectorCapabilities] | None = None,
    staging_routes: Sequence[StagingRoute] = (),
    staging_prefix: str | None = None,
    federation_mappings: Sequence[FederationMapping] = (),
    external_tables: Mapping[str, ExternalTableSpec] | None = None,
    destination_external_table: ExternalTableSpec | None = None,
    alloydb_foreign_tables: Mapping[str, ForeignTableMetadata] | None = None,
    trino_catalogs: Mapping[str, TrinoCatalogMapping] | None = None,
    local_file_sources: Mapping[str, LocalFileSource] | None = None,
    duckdb_policy: DuckDBExecutionPolicy | None = None,
    batch_size: int = 50_000,
    timestamp_column: str | None = None,
    schema_contract: SchemaContract | None = None,
    params: Mapping[str, Any] | None = None,
    dry_run: bool = False,
    durable: bool = True,
    remote_cost_estimator: RemoteCostEstimator | None = None,
    staging_registry: ActiveStagingRegistry | None = None,
    backend_resolver: Callable[..., Any] | None = None,
    log: object = None,
    task_id: str = 'airsql_cross_engine',
) -> CrossEngineExecutionResult:
    """Plan and execute a cross-database SQL join with minimal staging.

    Args:
        sql: Single SQL ``SELECT`` or set-operation query.
        sources: Mapping of logical binding names to :class:`~airsql.table.Table`.
        destination: Optional destination table to materialize the result into.
        execution_engine: Target execution engine (conn ID, dialect alias,
            :class:`ConnectorCapabilities`, or :class:`Table`).
        mode: Write mode for destination publication (defaults to ``Append()``).
        context: Optional Airflow execution context mapping.
        authored_dialect: Optional authored SQL dialect override.
        execution_dialect: Optional execution SQL dialect override.
        planner_policy: Optional :class:`PlannerPolicy` (defaults to fail-closed).
        source_schemas: Optional pre-supplied source schema catalog.
        source_stats: Optional per-source size statistics.
        endpoint_capabilities: Optional explicit connector capability overrides.
        staging_routes: Optional object-storage staging routes.
        staging_prefix: Optional object-storage key prefix for staged Parquet.
        federation_mappings: Optional approved federation mappings.
        external_tables: Optional mapping of binding names to BigQuery external
            or BigLake table specifications.
        destination_external_table: Optional destination BigQuery external or
            BigLake table specification.
        alloydb_foreign_tables: Optional mapping of binding names to AlloyDB
            foreign table metadata.
        batch_size: Streaming batch size (positive integer).
        timestamp_column: Optional timestamp column for destination publication.
        schema_contract: Optional schema contract for destination publication.
        params: Optional query parameters forwarded to destination execution.
        dry_run: When True, plan and validate without staging or writing.
        durable: Whether to persist recovery checkpoints when state store exists.
        remote_cost_estimator: Optional opt-in remote cost estimator.
        staging_registry: Optional caller-owned :class:`ActiveStagingRegistry`
            for cooperative cancellation cleanup.
        backend_resolver: Optional callable replacing
            :func:`airsql.backends.resolve_backend`.
        log: Optional logger object.
        task_id: Task identifier used for staging names and checkpoint identity.

    Returns:
        :class:`CrossEngineExecutionResult` describing plan, execution SQL,
        staged artifacts, summary metrics, and cleanup outcome.
    """
    _validate_positive_int(batch_size, 'batch_size')
    t0 = time.monotonic()
    active_log = log if log is not None else _logger
    if backend_resolver is None:
        from airsql.backends import resolve_backend  # noqa: PLC0415

        resolver: Callable[..., Any] = resolve_backend
    else:
        resolver = backend_resolver
    backends: dict[str, Any] = {}

    def get_backend(conn_id: str) -> Any:  # noqa: ANN401
        if conn_id not in backends:
            backends[conn_id] = resolver(conn_id)
        return backends[conn_id]

    policy = (
        planner_policy if planner_policy is not None else default_cross_engine_policy()
    )
    enriched_caps, resolved_schemas = (
        (dict(endpoint_capabilities or {}), source_schemas)
        if dry_run or policy.movement is MovementMode.DENY
        else _resolve_planning_inputs(
            _PlanningInputsContext(
                sources=sources,
                destination=destination,
                execution_engine=execution_engine,
                endpoint_capabilities=endpoint_capabilities,
                source_schemas=source_schemas,
                external_tables=external_tables,
                local_file_sources=local_file_sources,
                get_backend=get_backend,
                log=active_log,
            )
        )
    )
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=sql,
            sources=sources,
            execution_engine=execution_engine,
            destination=destination,
            authored_dialect=authored_dialect,
            execution_dialect=execution_dialect,
            write_mode=mode,
            planner_policy=policy,
            schemas=resolved_schemas,
            source_stats=source_stats,
            endpoint_capabilities=enriched_caps,
            staging_routes=tuple(staging_routes),
            federation_mappings=tuple(federation_mappings),
            external_tables=dict(external_tables) if external_tables else {},
            destination_external_table=destination_external_table,
            alloydb_foreign_tables=(
                dict(alloydb_foreign_tables) if alloydb_foreign_tables else {}
            ),
            trino_catalogs=dict(trino_catalogs) if trino_catalogs else {},
            local_file_sources=(dict(local_file_sources) if local_file_sources else {}),
            duckdb_policy=duckdb_policy,
            dry_run=dry_run,
        )
    ).require_allowed()
    if remote_cost_estimator is not None:
        enforce_cost_limits(
            plan, estimate_plan_cost(plan, estimator=remote_cost_estimator), policy
        )
    original_source_uris = tuple(
        dict.fromkeys(
            sources[b.binding_name].as_asset().uri
            for b in plan.source_bindings
            if b.used
        )
    )
    destination_uri = destination.as_asset().uri if destination is not None else None
    destination_label = str(destination) if destination is not None else None
    native_sources = tuple(
        b.binding_name
        for b in plan.source_bindings
        if b.used and b.placement is PlacementKind.IN_PLACE
    )
    federated_sources = tuple(
        b.binding_name
        for b in plan.source_bindings
        if b.used and b.placement is PlacementKind.FEDERATED_READ
    )
    identity = extract_task_identity(context, fallback_task_id=task_id)
    store = TaskStateCheckpointStore(context, durable=durable)
    recovered, generation, recovered_rows = _check_existing_checkpoint(
        store, plan, destination=destination, mode=mode, durable=durable
    )
    if recovered or dry_run:
        return CrossEngineExecutionResult(
            plan=plan,
            execution_sql=plan.executable_sql or plan.original_sql,
            native_sources=native_sources,
            federated_sources=federated_sources,
            summary=modes.OperationSummary(
                _OPERATION_NAME,
                0,
                recovered_rows if recovered else 0,
                0,
                time.monotonic() - t0,
                None,
                'sql',
                dry_run=dry_run and not recovered,
            ),
            destination_table=destination_label,
            recovered_from_checkpoint=recovered,
            original_source_uris=original_source_uris,
            destination_uri=destination_uri,
        )
    _save_checkpoint(store, identity, plan, phase='preparing', generation=generation)
    registry = (
        staging_registry if staging_registry is not None else ActiveStagingRegistry()
    )
    publish_options = _PublishOptions(
        mode=mode,
        batch_size=batch_size,
        timestamp_column=timestamp_column,
        schema_contract=schema_contract,
        params=params,
        context=context,
        durable=durable,
        log=active_log,
    )
    execution_sql, staged_specs, summary, cleaned = _run_with_checkpoints(
        _MaterializeRequest(
            plan=plan,
            sources=sources,
            destination=destination,
            policy=policy,
            get_backend=get_backend,
            identity=identity,
            registry=registry,
            staging_prefix=staging_prefix,
            publish_options=publish_options,
            task_id=task_id,
            t0=t0,
        ),
        store=store,
        generation=generation,
    )
    return CrossEngineExecutionResult(
        plan=plan,
        execution_sql=execution_sql,
        staged_sources=tuple(staged_specs),
        native_sources=native_sources,
        federated_sources=federated_sources,
        summary=summary,
        destination_table=destination_label,
        recovered_from_checkpoint=False,
        original_source_uris=original_source_uris,
        destination_uri=destination_uri,
        cleaned_staging_tables=cleaned,
    )


__all__ = [
    'ActiveStagingRegistry',
    'CrossEngineExecutionResult',
    'StagedSourceSpec',
    'build_attempt_staging_table',
    'build_remote_extract_sql',
    'enforce_cost_limits',
    'execute_cross_engine_materialization',
    'rewrite_execution_sql',
]
