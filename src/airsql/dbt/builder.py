"""Airflow operator builders and cross-engine planner bridge for compiled dbt models."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from airsql import modes
from airsql.dbt.loader import (
    CompiledDbtModel,
    DbtArtifactLoadOptions,
    DbtRuntimeVerificationSpec,
    LoadedDbtProject,
    load_dbt_project,
    verify_dbt_runtime_artifacts,
)
from airsql.dbt.manifest import (
    DbtManifestError,
    DbtSecurityBoundaryError,
    Dialect,
    Materialization,
    TaskIdStrategy,
    UnsupportedDbtFeatureError,
    derive_task_id,
)
from airsql.operators import SQLReplaceOperator, SQLToTableOperator

if TYPE_CHECKING:
    from airsql.analysis.types import SchemaCatalogInput
    from airsql.planner import (
        ConnectorCapabilities,
        FederationMapping,
        PlannerPolicy,
        SQLExecutionPlan,
        StagingRoute,
        TableStatistics,
    )
    from airsql.table import Table

_DBT_SERIALIZED_FIELDS: frozenset[str] = frozenset({
    'dbt_unique_id',
    'dbt_materialized',
    'dbt_project_root',
    'dbt_manifest_path',
    'dbt_compiled_path',
    'dbt_manifest_sha256',
    'dbt_compiled_sha256',
    'dbt_expected_bundle_version',
    'dbt_bundle_manifest',
    'dbt_require_bundle_manifest_version',
    'dbt_max_artifact_age_seconds',
    'dbt_verify_artifacts_at_runtime',
})

_RESERVED_OPERATOR_KWARGS: frozenset[str] = (
    frozenset({
        'task_id',
        'sql',
        'output_table',
        'ddl_output_table',
        'mode',
        'source_conn',
        'source_table',
        'sources',
        'dag',
        'inlets',
        'outlets',
        '_airsql_auto_outlets',
        'bundle_manifest',
        'require_manifest_version',
        'prefer_compiled_sql',
        'replace_mode',
        'dry_run_flag',
        'execution_engine',
        'authored_dialect',
        'execution_dialect',
        'planner_policy',
        'source_schemas',
        'source_stats',
        'endpoint_capabilities',
        'staging_routes',
        'federation_mappings',
        'dbt_metadata',
    })
    | _DBT_SERIALIZED_FIELDS
)

_ASCII_DEL = 127
_ASCII_SPACE = 32


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtCrossEngineModelConfig:
    """Explicit cross-engine planner configuration for a single dbt table model."""

    execution_engine: str | ConnectorCapabilities | Table
    source_bindings: Mapping[str, Table] = field(
        default_factory=lambda: MappingProxyType({})
    )
    destination: Table | None = None
    authored_dialect: str | None = None
    execution_dialect: str | None = None
    planner_policy: PlannerPolicy | None = None
    source_schemas: SchemaCatalogInput | None = None
    source_stats: Mapping[str, TableStatistics] | None = None
    endpoint_capabilities: Mapping[str, ConnectorCapabilities] = field(
        default_factory=lambda: MappingProxyType({})
    )
    staging_routes: tuple[StagingRoute, ...] = ()
    federation_mappings: tuple[FederationMapping, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtBuildConfig:
    """Configuration controlling how compiled dbt models map to AirSQL operators."""

    conn_id: str
    model_conn_ids: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({})
    )
    source_tables: Mapping[str, Table] = field(
        default_factory=lambda: MappingProxyType({})
    )
    project: str | None = None
    location: str | None = None
    task_id_prefix: str | None = None
    task_id_strategy: TaskIdStrategy = 'unique_id'
    replace_mode: modes.ReplaceMode | None = None
    dry_run: bool = False
    cross_engine_models: Mapping[str, DbtCrossEngineModelConfig] = field(
        default_factory=lambda: MappingProxyType({})
    )
    verify_artifacts_at_runtime: bool = True
    expected_bundle_version: str | None = None
    bundle_manifest_path: str | Path | None = None
    require_bundle_manifest_version: bool = False
    max_artifact_age_seconds: float | None = None
    operator_kwargs: Mapping[str, Any] = field(
        default_factory=lambda: MappingProxyType({})
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtOperatorMetadata:
    """Flat integrity and lineage metadata attached to dbt-generated operators."""

    unique_id: str
    materialized: Materialization
    project_root: str
    manifest_path: str
    compiled_path: str | None = None
    manifest_sha256: str
    compiled_sha256: str
    expected_bundle_version: str | None = None
    bundle_manifest: str | None = None
    require_bundle_manifest_version: bool = False
    max_artifact_age_seconds: float | None = None
    verify_artifacts_at_runtime: bool = True


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtModelTask:
    """Compiled dbt model paired with its generated AirSQL operator and lineage."""

    unique_id: str
    task_id: str
    materialized: Materialization
    target_table: Table
    asset_uri: str
    inlet_uris: tuple[str, ...]
    upstream_unique_ids: tuple[str, ...]
    operator: DbtTableModelOperator | DbtViewModelOperator
    is_cross_engine: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtTaskGraph:
    """Topologically ordered graph of AirSQL operators built from a dbt project."""

    project: LoadedDbtProject
    tasks: Mapping[str, DbtModelTask]
    tasks_by_id: Mapping[str, DbtModelTask]
    topological_order: tuple[str, ...]
    edges: tuple[tuple[str, str], ...]

    def task(self, unique_id: str) -> DbtModelTask:
        """Return the ``DbtModelTask`` for ``unique_id``."""
        return self.tasks[unique_id]

    def operators(self) -> tuple[DbtTableModelOperator | DbtViewModelOperator, ...]:
        """Return all generated operators in topological order."""
        return tuple(self.tasks[mid].operator for mid in self.topological_order)


def _assign_dbt_metadata(
    op: DbtTableModelOperator | DbtViewModelOperator,
    metadata: DbtOperatorMetadata | None,
) -> None:
    """Store flat JSON-safe dbt metadata attributes on an operator instance."""
    if metadata is None:
        op.dbt_unique_id = None
        op.dbt_materialized = None
        op.dbt_project_root = None
        op.dbt_manifest_path = None
        op.dbt_compiled_path = None
        op.dbt_manifest_sha256 = None
        op.dbt_compiled_sha256 = None
        op.dbt_expected_bundle_version = None
        op.dbt_bundle_manifest = None
        op.dbt_require_bundle_manifest_version = False
        op.dbt_max_artifact_age_seconds = None
        op.dbt_verify_artifacts_at_runtime = False
        return
    op.dbt_unique_id = metadata.unique_id
    op.dbt_materialized = metadata.materialized
    op.dbt_project_root = metadata.project_root
    op.dbt_manifest_path = metadata.manifest_path
    op.dbt_compiled_path = metadata.compiled_path
    op.dbt_manifest_sha256 = metadata.manifest_sha256
    op.dbt_compiled_sha256 = metadata.compiled_sha256
    op.dbt_expected_bundle_version = metadata.expected_bundle_version
    op.dbt_bundle_manifest = metadata.bundle_manifest
    op.dbt_require_bundle_manifest_version = metadata.require_bundle_manifest_version
    op.dbt_max_artifact_age_seconds = metadata.max_artifact_age_seconds
    op.dbt_verify_artifacts_at_runtime = metadata.verify_artifacts_at_runtime


def _verify_operator_artifacts(
    op: DbtTableModelOperator | DbtViewModelOperator,
    context: Any,  # noqa: ANN401
) -> None:
    """Re-verify dbt manifest and compiled SQL integrity before executing SQL."""
    if not op.dbt_verify_artifacts_at_runtime:
        return
    spec = DbtRuntimeVerificationSpec(
        manifest_path=op.dbt_manifest_path,
        compiled_path=op.dbt_compiled_path,
        expected_manifest_sha256=op.dbt_manifest_sha256,
        expected_compiled_sha256=op.dbt_compiled_sha256,
        expected_bundle_version=op.dbt_expected_bundle_version,
        bundle_manifest_path=op.dbt_bundle_manifest,
        require_bundle_manifest_version=op.dbt_require_bundle_manifest_version,
        max_artifact_age_seconds=op.dbt_max_artifact_age_seconds,
        project_root=op.dbt_project_root,
    )
    verify_dbt_runtime_artifacts(spec, context=context)


class DbtTableModelOperator(SQLReplaceOperator):
    """Native AirSQL replace operator for compiled dbt table models."""

    dbt_unique_id: str | None
    dbt_materialized: Materialization | None
    dbt_project_root: str | None
    dbt_manifest_path: str | None
    dbt_compiled_path: str | None
    dbt_manifest_sha256: str | None
    dbt_compiled_sha256: str | None
    dbt_expected_bundle_version: str | None
    dbt_bundle_manifest: str | None
    dbt_require_bundle_manifest_version: bool
    dbt_max_artifact_age_seconds: float | None
    dbt_verify_artifacts_at_runtime: bool

    def __init__(
        self,
        *,
        dbt_metadata: DbtOperatorMetadata | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**kwargs)
        _assign_dbt_metadata(self, dbt_metadata)

    @classmethod
    def get_serialized_fields(cls) -> frozenset[str]:
        """Include dbt integrity attributes in Airflow DAG serialization."""
        return super().get_serialized_fields() | _DBT_SERIALIZED_FIELDS

    def execute(self, context: Any) -> str:  # noqa: ANN401
        """Verify dbt artifact integrity and execute the table materialization."""
        _verify_operator_artifacts(self, context)
        return super().execute(context)


class DbtViewModelOperator(SQLToTableOperator):
    """Native AirSQL DDL operator for compiled dbt view models."""

    dbt_unique_id: str | None
    dbt_materialized: Materialization | None
    dbt_project_root: str | None
    dbt_manifest_path: str | None
    dbt_compiled_path: str | None
    dbt_manifest_sha256: str | None
    dbt_compiled_sha256: str | None
    dbt_expected_bundle_version: str | None
    dbt_bundle_manifest: str | None
    dbt_require_bundle_manifest_version: bool
    dbt_max_artifact_age_seconds: float | None
    dbt_verify_artifacts_at_runtime: bool

    def __init__(
        self,
        *,
        dbt_metadata: DbtOperatorMetadata | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**kwargs)
        _assign_dbt_metadata(self, dbt_metadata)

    @classmethod
    def get_serialized_fields(cls) -> frozenset[str]:
        """Include dbt integrity attributes in Airflow DAG serialization."""
        return super().get_serialized_fields() | _DBT_SERIALIZED_FIELDS

    def execute(self, context: Any) -> str:  # noqa: ANN401
        """Verify dbt artifact integrity and execute the view DDL."""
        _verify_operator_artifacts(self, context)
        return super().execute(context)


def _validate_identifier_segment(segment: str, *, dialect: Dialect) -> str:
    """Reject empty, whitespace, control characters, or backticks in identifiers."""
    if not segment or not segment.strip():
        raise DbtSecurityBoundaryError(
            f"View DDL target identifier segment for dialect '{dialect}' is empty."
        )
    if '`' in segment:
        raise DbtSecurityBoundaryError(
            f"View DDL target identifier segment '{segment}' contains a backtick."
        )
    if any(ord(ch) < _ASCII_SPACE or ord(ch) == _ASCII_DEL for ch in segment):
        raise DbtSecurityBoundaryError(
            f"View DDL target identifier segment '{segment}' contains control characters."
        )
    return segment


def _quote_double_ident(segment: str, *, dialect: Dialect) -> str:
    """Validate and double-quote a SQL identifier segment."""
    clean = _validate_identifier_segment(segment, dialect=dialect)
    escaped = clean.replace('"', '""')
    return f'"{escaped}"'


def build_view_ddl(
    compiled_sql: str,
    target: Table,
    *,
    dialect: Dialect,
) -> str:
    """Wrap untouched compiled SELECT SQL in a dialect-safe ``CREATE OR REPLACE VIEW``."""
    if dialect == 'bigquery':
        table_id = target.bigquery_table_id()
        for segment in table_id.split('.'):
            _validate_identifier_segment(segment, dialect=dialect)
        return f'CREATE OR REPLACE VIEW `{table_id}` AS\n{compiled_sql}'
    if dialect in {'postgres', 'duckdb'}:
        schema, name = target.split_postgres_name()
        q_schema = _quote_double_ident(schema, dialect=dialect)
        q_name = _quote_double_ident(name, dialect=dialect)
        return f'CREATE OR REPLACE VIEW {q_schema}.{q_name} AS\n{compiled_sql}'
    if dialect == 'trino':
        catalog, schema, name = target.split_trino_name()
        segments = [seg for seg in (catalog, schema, name) if seg is not None]
        quoted = '.'.join(_quote_double_ident(seg, dialect=dialect) for seg in segments)
        return f'CREATE OR REPLACE VIEW {quoted} AS\n{compiled_sql}'
    raise UnsupportedDbtFeatureError(f"Unsupported view DDL dialect '{dialect}'.")


def _validate_operator_kwargs(operator_kwargs: Mapping[str, Any]) -> None:
    """Reject reserved operator kwargs managed by the dbt builder."""
    reserved = sorted(set(operator_kwargs) & _RESERVED_OPERATOR_KWARGS)
    if reserved:
        joined = ', '.join(reserved)
        raise ValueError(
            f'operator_kwargs cannot override reserved dbt builder keys: {joined}.'
        )


def _validate_cross_engine_models(
    loaded: LoadedDbtProject,
    config: DbtBuildConfig,
) -> None:
    """Fail closed on unknown or non-table entries in ``cross_engine_models``."""
    for model_id in sorted(config.cross_engine_models):
        compiled = loaded.compiled_models.get(model_id)
        if compiled is None:
            raise DbtManifestError(
                f"cross_engine_models references unknown model '{model_id}'."
            )
        if compiled.node.materialized != 'table':
            raise UnsupportedDbtFeatureError(
                f'Cross-engine execution is only supported for table models; '
                f"'{model_id}' is materialized as '{compiled.node.materialized}'."
            )


def _derive_task_ids(
    loaded: LoadedDbtProject,
    config: DbtBuildConfig,
) -> dict[str, str]:
    """Derive deterministic task IDs and fail closed on collisions."""
    task_ids: dict[str, str] = {}
    seen: dict[str, str] = {}
    for model_id in loaded.graph.topological_order:
        task_id = derive_task_id(
            model_id,
            prefix=config.task_id_prefix,
            strategy=config.task_id_strategy,
        )
        previous = seen.get(task_id)
        if previous is not None:
            raise DbtManifestError(
                f"Derived task ID '{task_id}' collides between "
                f"'{previous}' and '{model_id}'."
            )
        seen[task_id] = model_id
        task_ids[model_id] = task_id
    return task_ids


def _resolve_target_table(
    compiled: CompiledDbtModel,
    *,
    dialect: Dialect,
    config: DbtBuildConfig,
    cross_cfg: DbtCrossEngineModelConfig | None,
) -> tuple[str, Table]:
    """Resolve target connection ID and AirSQL ``Table`` for a dbt model."""
    model_id = compiled.node.unique_id
    target_conn_id = config.model_conn_ids.get(model_id, config.conn_id)
    if cross_cfg is not None and cross_cfg.destination is not None:
        return target_conn_id, cross_cfg.destination
    table = compiled.node.to_table(
        target_conn_id,
        dialect=dialect,
        project=config.project,
        location=config.location,
    )
    return target_conn_id, table


def _lookup_bound_table(
    parent_id: str,
    sql_key: str,
    *,
    config: DbtBuildConfig,
    cross_cfg: DbtCrossEngineModelConfig | None,
) -> Table | None:
    """Look up an explicit source binding by unique_id or SQL relation key."""
    if cross_cfg is not None:
        bound = cross_cfg.source_bindings.get(
            parent_id
        ) or cross_cfg.source_bindings.get(sql_key)
        if bound is not None:
            return bound
    return config.source_tables.get(parent_id) or config.source_tables.get(sql_key)


def _resolve_parent_entry(
    loaded: LoadedDbtProject,
    parent_id: str,
    *,
    target_conn_id: str,
    config: DbtBuildConfig,
    cross_cfg: DbtCrossEngineModelConfig | None,
    built_targets: Mapping[str, Table],
) -> tuple[str, Table]:
    """Resolve a single upstream dependency into ``(sql_relation_key, Table)``."""
    dialect = loaded.graph.metadata.dialect
    source_node = loaded.graph.sources.get(parent_id)
    if source_node is not None:
        sql_key = source_node.sql_relation_key(dialect)
        table = _lookup_bound_table(
            parent_id, sql_key, config=config, cross_cfg=cross_cfg
        )
        if table is None:
            table = source_node.to_table(
                target_conn_id,
                dialect=dialect,
                project=config.project,
                location=config.location,
            )
        return sql_key, table

    model_node = loaded.graph.models.get(parent_id)
    if model_node is not None:
        sql_key = model_node.sql_relation_key(dialect)
        table = _lookup_bound_table(
            parent_id, sql_key, config=config, cross_cfg=cross_cfg
        )
        if table is None:
            table = built_targets.get(parent_id)
        if table is None:
            parent_conn_id = config.model_conn_ids.get(parent_id, config.conn_id)
            table = model_node.to_table(
                parent_conn_id,
                dialect=dialect,
                project=config.project,
                location=config.location,
            )
        return sql_key, table

    table = _lookup_bound_table(
        parent_id, parent_id, config=config, cross_cfg=cross_cfg
    )
    if table is None:
        raise DbtManifestError(
            f"Cannot resolve upstream dependency '{parent_id}' without a binding."
        )
    return parent_id, table


def _resolve_upstream_sources(
    loaded: LoadedDbtProject,
    model_id: str,
    *,
    target_conn_id: str,
    config: DbtBuildConfig,
    cross_cfg: DbtCrossEngineModelConfig | None,
    built_targets: Mapping[str, Table],
) -> tuple[dict[str, Table], dict[str, str]]:
    """Resolve upstream parents (and extra bindings) to SQL relation keys."""
    resolved: dict[str, Table] = {}
    id_to_sql_key: dict[str, str] = {}
    parent_ids = loaded.graph.parent_map[model_id]
    parent_set = set(parent_ids)
    for parent_id in parent_ids:
        sql_key, table = _resolve_parent_entry(
            loaded,
            parent_id,
            target_conn_id=target_conn_id,
            config=config,
            cross_cfg=cross_cfg,
            built_targets=built_targets,
        )
        resolved[sql_key] = table
        id_to_sql_key[parent_id] = sql_key
    if cross_cfg is not None:
        for key, table in cross_cfg.source_bindings.items():
            if key not in parent_set and key not in resolved:
                resolved[key] = table
    return resolved, id_to_sql_key


def _assert_no_remap_collision(
    origins: dict[object, object],
    *,
    new_key: object,
    raw_key: object,
    label: str,
) -> None:
    """Fail closed when remapping dbt IDs produces duplicate SQL relation keys."""
    previous = origins.get(new_key)
    if previous is not None:
        raise DbtManifestError(
            f"{label} key '{raw_key}' maps to '{new_key}', "
            f"which collides with '{previous}'."
        )
    origins[new_key] = raw_key


def _resolve_source_schemas(
    schemas: SchemaCatalogInput | None,
    id_to_sql_key: Mapping[str, str],
) -> SchemaCatalogInput | None:
    """Remap dbt ``unique_id`` keys in ``source_schemas`` to SQL relation keys."""
    if schemas is None or not isinstance(schemas, Mapping):
        return schemas
    remapped: dict[Any, Any] = {}
    origins: dict[object, object] = {}
    for key, value in schemas.items():
        new_key = id_to_sql_key.get(key, key) if isinstance(key, str) else key
        _assert_no_remap_collision(
            origins,
            new_key=new_key,
            raw_key=key,
            label='source_schemas',
        )
        remapped[new_key] = value
    return remapped


def _resolve_source_stats(
    stats: Mapping[str, TableStatistics] | None,
    id_to_sql_key: Mapping[str, str],
) -> Mapping[str, TableStatistics] | None:
    """Remap dbt ``unique_id`` keys in ``source_stats`` to SQL relation keys."""
    if stats is None:
        return None
    remapped: dict[str, TableStatistics] = {}
    origins: dict[object, object] = {}
    for key, value in stats.items():
        new_key = id_to_sql_key.get(key, key)
        _assert_no_remap_collision(
            origins,
            new_key=new_key,
            raw_key=key,
            label='source_stats',
        )
        remapped[new_key] = value
    return remapped


def _resolve_bundle_defaults(
    loaded: LoadedDbtProject,
    config: DbtBuildConfig,
) -> tuple[str | None, str | None]:
    """Resolve inherited bundle version and bundle manifest relative path."""
    expected_version = config.expected_bundle_version
    if expected_version is None and loaded.active_bundle is not None:
        expected_version = loaded.active_bundle.version
    if config.bundle_manifest_path is not None:
        bundle_manifest = str(config.bundle_manifest_path)
    elif loaded.bundle_manifest is not None:
        bundle_manifest = loaded.bundle_manifest.relative_path
    else:
        bundle_manifest = None
    return expected_version, bundle_manifest


def _build_metadata(
    loaded: LoadedDbtProject,
    compiled: CompiledDbtModel,
    *,
    config: DbtBuildConfig,
    expected_bundle_version: str | None,
    bundle_manifest: str | None,
) -> DbtOperatorMetadata:
    """Create flat operator integrity metadata for one compiled dbt model."""
    return DbtOperatorMetadata(
        unique_id=compiled.node.unique_id,
        materialized=compiled.node.materialized,
        project_root=str(loaded.project_root),
        manifest_path=loaded.manifest_relative_path,
        compiled_path=compiled.compiled_relative_path,
        manifest_sha256=loaded.manifest_sha256,
        compiled_sha256=compiled.compiled_sha256,
        expected_bundle_version=expected_bundle_version,
        bundle_manifest=bundle_manifest,
        require_bundle_manifest_version=config.require_bundle_manifest_version,
        max_artifact_age_seconds=config.max_artifact_age_seconds,
        verify_artifacts_at_runtime=config.verify_artifacts_at_runtime,
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class _ModelOperatorBuildContext:
    """Bundled per-model inputs passed to operator factory helpers."""

    task_id: str
    target_conn_id: str
    target_table: Table
    resolved_sources: Mapping[str, Table]
    resolved_schemas: SchemaCatalogInput | None = None
    resolved_stats: Mapping[str, TableStatistics] | None = None
    dialect: Dialect
    config: DbtBuildConfig
    cross_cfg: DbtCrossEngineModelConfig | None
    metadata: DbtOperatorMetadata
    dag: Any | None


def _instantiate_table_operator(
    compiled: CompiledDbtModel,
    ctx: _ModelOperatorBuildContext,
) -> DbtTableModelOperator:
    """Create a ``DbtTableModelOperator`` for a same- or cross-engine table model."""
    kwargs: dict[str, Any] = {
        'task_id': ctx.task_id,
        'sql': compiled.compiled_sql,
        'output_table': ctx.target_table,
        'replace_mode': ctx.config.replace_mode,
        'source_conn': None if ctx.cross_cfg is not None else ctx.target_conn_id,
        'source_table': tuple(ctx.resolved_sources.values()),
        'dry_run_flag': ctx.config.dry_run,
        'dbt_metadata': ctx.metadata,
        'dag': ctx.dag,
        **ctx.config.operator_kwargs,
    }
    if ctx.cross_cfg is not None:
        kwargs.update({
            'sources': dict(ctx.resolved_sources),
            'execution_engine': ctx.cross_cfg.execution_engine,
            'authored_dialect': ctx.cross_cfg.authored_dialect or ctx.dialect,
            'execution_dialect': ctx.cross_cfg.execution_dialect,
            'planner_policy': ctx.cross_cfg.planner_policy,
            'source_schemas': ctx.resolved_schemas,
            'source_stats': ctx.resolved_stats,
            'endpoint_capabilities': ctx.cross_cfg.endpoint_capabilities,
            'staging_routes': ctx.cross_cfg.staging_routes,
            'federation_mappings': ctx.cross_cfg.federation_mappings,
        })
    return DbtTableModelOperator(**kwargs)


def _instantiate_view_operator(
    compiled: CompiledDbtModel,
    ctx: _ModelOperatorBuildContext,
) -> DbtViewModelOperator:
    """Create a ``DbtViewModelOperator`` executing dialect-safe view DDL."""
    ddl_sql = build_view_ddl(
        compiled.compiled_sql, ctx.target_table, dialect=ctx.dialect
    )
    return DbtViewModelOperator(
        task_id=ctx.task_id,
        sql=ddl_sql,
        output_table=None,
        ddl_output_table=ctx.target_table,
        mode=modes.ExecuteDDL(),
        source_conn=ctx.target_conn_id,
        source_table=tuple(ctx.resolved_sources.values()),
        dry_run_flag=ctx.config.dry_run,
        dbt_metadata=ctx.metadata,
        dag=ctx.dag,
        **ctx.config.operator_kwargs,
    )


def _assert_same_connection(
    model_id: str,
    *,
    target_conn_id: str,
    upstream_tables: tuple[Table, ...],
) -> None:
    """Fail closed when a non-cross-engine model reads from another connection."""
    foreign = sorted({
        tbl.conn_id for tbl in upstream_tables if tbl.conn_id != target_conn_id
    })
    if foreign:
        joined = ', '.join(foreign)
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' targets connection '{target_conn_id}' but depends on "
            f'upstream connection(s) {joined}. Configure DbtCrossEngineModelConfig '
            'in config.cross_engine_models to route it through airsql.planner.'
        )


def plan_dbt_cross_engine_model(
    project: LoadedDbtProject,
    model_id: str,
    *,
    config: DbtBuildConfig,
) -> SQLExecutionPlan:
    """Build an offline ``SQLExecutionPlan`` for a cross-engine dbt table model."""
    compiled = project.compiled_models.get(model_id)
    if compiled is None:
        raise DbtManifestError(f"Unknown compiled dbt model '{model_id}'.")
    cross_cfg = config.cross_engine_models.get(model_id)
    if cross_cfg is None:
        raise DbtManifestError(
            f"Model '{model_id}' is not configured in config.cross_engine_models."
        )
    if compiled.node.materialized != 'table':
        raise UnsupportedDbtFeatureError(
            f'Cross-engine planning is only supported for table models; '
            f"'{model_id}' is materialized as '{compiled.node.materialized}'."
        )
    dialect = project.graph.metadata.dialect
    target_conn_id, target_table = _resolve_target_table(
        compiled, dialect=dialect, config=config, cross_cfg=cross_cfg
    )
    resolved, id_to_sql_key = _resolve_upstream_sources(
        project,
        model_id,
        target_conn_id=target_conn_id,
        config=config,
        cross_cfg=cross_cfg,
        built_targets={},
    )
    resolved_schemas = _resolve_source_schemas(cross_cfg.source_schemas, id_to_sql_key)
    resolved_stats = _resolve_source_stats(cross_cfg.source_stats, id_to_sql_key)
    from airsql.planner import (  # noqa: PLC0415
        CrossEnginePlanRequest,
        plan_cross_engine_sql,
    )

    return plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=compiled.compiled_sql,
            sources=resolved,
            execution_engine=cross_cfg.execution_engine,
            destination=target_table,
            authored_dialect=cross_cfg.authored_dialect or dialect,
            execution_dialect=cross_cfg.execution_dialect,
            write_mode='replace',
            planner_policy=cross_cfg.planner_policy,
            schemas=resolved_schemas,
            source_stats=resolved_stats,
            endpoint_capabilities=cross_cfg.endpoint_capabilities,
            staging_routes=cross_cfg.staging_routes,
            federation_mappings=cross_cfg.federation_mappings,
            dry_run=config.dry_run,
        )
    )


def _wire_dependencies(
    loaded: LoadedDbtProject,
    tasks: Mapping[str, DbtModelTask],
) -> tuple[tuple[str, str], ...]:
    """Wire Airflow upstream/downstream operator edges for all in-graph models."""
    edges: list[tuple[str, str]] = []
    for model_id in loaded.graph.topological_order:
        downstream = tasks[model_id].operator
        for parent_id in loaded.graph.parent_map[model_id]:
            upstream = tasks.get(parent_id)
            if upstream is None:
                continue
            if upstream.operator.has_dag() and downstream.has_dag():
                upstream.operator >> downstream
            edges.append((parent_id, model_id))
    return tuple(edges)


def build_dbt_tasks(
    project: LoadedDbtProject | str | Path,
    *,
    config: DbtBuildConfig,
    load_options: DbtArtifactLoadOptions | None = None,
    dag: Any | None = None,  # noqa: ANN401
) -> DbtTaskGraph:
    """Compile a validated dbt project into native AirSQL operators and Airflow edges."""
    loaded = (
        load_dbt_project(project, options=load_options)
        if isinstance(project, (str, Path))
        else project
    )
    _validate_operator_kwargs(config.operator_kwargs)
    _validate_cross_engine_models(loaded, config)
    task_ids = _derive_task_ids(loaded, config)
    expected_bundle_version, bundle_manifest = _resolve_bundle_defaults(loaded, config)
    dialect = loaded.graph.metadata.dialect

    tasks: dict[str, DbtModelTask] = {}
    tasks_by_id: dict[str, DbtModelTask] = {}
    built_targets: dict[str, Table] = {}

    for model_id in loaded.graph.topological_order:
        compiled = loaded.compiled_models[model_id]
        cross_cfg = config.cross_engine_models.get(model_id)
        target_conn_id, target_table = _resolve_target_table(
            compiled, dialect=dialect, config=config, cross_cfg=cross_cfg
        )
        resolved_sources, id_to_sql_key = _resolve_upstream_sources(
            loaded,
            model_id,
            target_conn_id=target_conn_id,
            config=config,
            cross_cfg=cross_cfg,
            built_targets=built_targets,
        )
        resolved_schemas = (
            _resolve_source_schemas(cross_cfg.source_schemas, id_to_sql_key)
            if cross_cfg is not None
            else None
        )
        resolved_stats = (
            _resolve_source_stats(cross_cfg.source_stats, id_to_sql_key)
            if cross_cfg is not None
            else None
        )
        upstream_tables = tuple(resolved_sources.values())
        if cross_cfg is None:
            _assert_same_connection(
                model_id,
                target_conn_id=target_conn_id,
                upstream_tables=upstream_tables,
            )
        metadata = _build_metadata(
            loaded,
            compiled,
            config=config,
            expected_bundle_version=expected_bundle_version,
            bundle_manifest=bundle_manifest,
        )
        task_id = task_ids[model_id]
        ctx = _ModelOperatorBuildContext(
            task_id=task_id,
            target_conn_id=target_conn_id,
            target_table=target_table,
            resolved_sources=resolved_sources,
            resolved_schemas=resolved_schemas,
            resolved_stats=resolved_stats,
            dialect=dialect,
            config=config,
            cross_cfg=cross_cfg,
            metadata=metadata,
            dag=dag,
        )
        operator: DbtTableModelOperator | DbtViewModelOperator = (
            _instantiate_table_operator(compiled, ctx)
            if compiled.node.materialized == 'table'
            else _instantiate_view_operator(compiled, ctx)
        )
        inlet_uris = tuple(
            dict.fromkeys(tbl.get_asset_uri() for tbl in upstream_tables)
        )
        model_task = DbtModelTask(
            unique_id=model_id,
            task_id=task_id,
            materialized=compiled.node.materialized,
            target_table=target_table,
            asset_uri=target_table.get_asset_uri(),
            inlet_uris=inlet_uris,
            upstream_unique_ids=loaded.graph.parent_map[model_id],
            operator=operator,
            is_cross_engine=cross_cfg is not None,
        )
        tasks[model_id] = model_task
        tasks_by_id[task_id] = model_task
        built_targets[model_id] = target_table

    edges = _wire_dependencies(loaded, tasks)
    return DbtTaskGraph(
        project=loaded,
        tasks=MappingProxyType(tasks),
        tasks_by_id=MappingProxyType(tasks_by_id),
        topological_order=loaded.graph.topological_order,
        edges=edges,
    )
