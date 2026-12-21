"""Native Airflow DAG task builder and operator for versioned SQLMesh contracts."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final

from airsql.bundles import BundleVersionMismatchError, resolve_active_bundle
from airsql.file import render_sql_template
from airsql.operators import SQLReplaceOperator
from airsql.sqlmesh.contract import (
    SQLMeshBundleMismatchError,
    SQLMeshContractArtifact,
    SQLMeshContractError,
    SQLMeshIntervalSpec,
    SQLMeshModelSpec,
    SQLMeshOwnershipViolationError,
    SQLMeshRelationRef,
    compute_interval_variables,
    normalize_physical_table_name,
    parse_utc_timestamp,
    sha256_text,
    validate_artifact_freshness,
    validate_contract_artifact,
    validate_not_managed_or_internal_target,
    validate_rendered_sql_safety,
)
from airsql.sqlmesh.loader import (
    LoadedSQLMeshContract,
    SQLMeshLoadOptions,
    load_sqlmesh_contract,
)
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from airflow.sdk import DAG, Asset, Context, TaskGroup

    from airsql import modes

_FORBIDDEN_OPERATOR_KWARGS: Final[frozenset[str]] = frozenset({
    'sql',
    'sql_file',
    'output_table',
    'ddl_output_table',
    'mode',
    'source_conn',
    'source_table',
    'sources',
    'inlets',
    'outlets',
    'task_id',
    'dag',
    'task_group',
})
_INVALID_TASK_ID_CHARS_RE = re.compile(r'[^A-Za-z0-9_.-]+')
_VALID_TASK_ID_RE = re.compile(r'^[A-Za-z0-9_.-]+$')
_IN_MEMORY_CONTRACT_PATH: Final[Path] = Path('<in-memory>')


def _format_utc_iso(value: datetime) -> str:
    """Format a timezone-aware datetime as an ISO-8601 UTC string ending in 'Z'."""
    return value.astimezone(UTC).isoformat().replace('+00:00', 'Z')


def _interval_spec_from_dict(
    raw: Mapping[str, Any] | None,
) -> SQLMeshIntervalSpec | None:
    """Reconstruct a ``SQLMeshIntervalSpec`` from its JSON-safe dictionary form."""
    if raw is None:
        return None
    params = raw.get('sql_interval_params', ())
    return SQLMeshIntervalSpec(
        unit=raw.get('unit'),
        cron=raw.get('cron'),
        start_date=raw.get('start_date'),
        end_date=raw.get('end_date'),
        boundary_mode=raw.get('boundary_mode', 'half_open'),
        sql_interval_params=tuple(params),
    )


def _validate_bundle_pin(
    declared_version: str | None,
    *,
    expected_version: str | None,
    require_version: bool,
    label: str,
) -> None:
    if require_version and declared_version is None:
        raise SQLMeshBundleMismatchError(
            f"{label} is missing required 'bundle_version'."
        )
    if expected_version is not None and declared_version != expected_version:
        raise SQLMeshBundleMismatchError(
            f'{label} declares bundle_version {declared_version!r}, '
            f'expected {expected_version!r}.'
        )


def _check_loaded_bundle_constraints(
    loaded: LoadedSQLMeshContract,
    *,
    expected_version: str | None,
    require_version: bool,
) -> None:
    _validate_bundle_pin(
        loaded.artifact.bundle_version,
        expected_version=expected_version,
        require_version=require_version,
        label=f"SQLMesh contract '{loaded.artifact.artifact_id}'",
    )
    if loaded.active_bundle is not None:
        if require_version and not loaded.active_bundle.is_versioned:
            raise SQLMeshBundleMismatchError(
                f"Active bundle '{loaded.active_bundle.name}' is not versioned, "
                'but require_bundle_version=True.'
            )
        if (
            expected_version is not None
            and loaded.active_bundle.version != expected_version
        ):
            raise SQLMeshBundleMismatchError(
                f"Active bundle '{loaded.active_bundle.name}' version "
                f'{loaded.active_bundle.version!r} does not match expected '
                f'{expected_version!r}.'
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class SQLMeshBuildOptions:
    """Options controlling Airflow task generation from a SQLMesh contract."""

    default_conn_id: str | None = None
    task_id_prefix: str = 'sqlmesh'
    replace_mode: modes.ReplaceMode | None = None
    require_bundle_version: bool = False
    expected_bundle_version: str | None = None
    max_artifact_age_seconds: int | None = None
    enforce_interval_boundaries: bool = True
    load_options: SQLMeshLoadOptions | None = None
    operator_kwargs: Mapping[str, Any] = field(
        default_factory=lambda: MappingProxyType({})
    )

    def __post_init__(self) -> None:
        if not isinstance(self.operator_kwargs, Mapping):
            raise SQLMeshContractError('operator_kwargs must be a mapping.')
        forbidden = sorted(
            _FORBIDDEN_OPERATOR_KWARGS.intersection(self.operator_kwargs)
        )
        if forbidden:
            joined = ', '.join(forbidden)
            raise SQLMeshContractError(f'Forbidden keys in operator_kwargs: {joined}.')
        if not isinstance(self.operator_kwargs, MappingProxyType):
            object.__setattr__(
                self,
                'operator_kwargs',
                MappingProxyType(dict(self.operator_kwargs)),
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class _SQLMeshOperatorSpec:
    """JSON-serializable SQLMesh contract metadata bound to a single operator."""

    model_name: str
    contract_version: str
    environment: str
    gateway: str
    contract_path: str | None
    rendered_sql_sha256: str
    interval_spec: dict[str, Any] | None
    managed_physical_tables: tuple[str, ...]
    enforce_interval_boundaries: bool
    max_artifact_age_seconds: int | None
    expected_bundle_version: str | None
    require_bundle_version: bool
    artifact_generated_at: str
    artifact_expires_at: str | None
    artifact_max_age_seconds: int | None
    raw_contract_sql: str
    base_template_vars: Mapping[str, Any] = field(
        default_factory=lambda: MappingProxyType({})
    )


class SQLMeshModelOperator(SQLReplaceOperator):
    """Airflow replace operator executing a verified SQLMesh contract model."""

    custom_operator_name = 'SQLMeshModelOperator'

    def __init__(
        self,
        *,
        sqlmesh_spec: _SQLMeshOperatorSpec,
        source_conn: str,
        output_table: Table,
        source_table: Sequence[Table] = (),
        replace_mode: modes.ReplaceMode | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        base_vars = dict(sqlmesh_spec.base_template_vars)
        super().__init__(
            sql=sqlmesh_spec.raw_contract_sql,
            output_table=output_table,
            source_conn=source_conn,
            source_table=tuple(source_table),
            template_vars=dict(base_vars),
            replace_mode=replace_mode,
            **kwargs,
        )
        self.sqlmesh_model_name: str = sqlmesh_spec.model_name
        self.sqlmesh_contract_version: str = sqlmesh_spec.contract_version
        self.sqlmesh_environment: str = sqlmesh_spec.environment
        self.sqlmesh_gateway: str = sqlmesh_spec.gateway
        self.sqlmesh_contract_path: str | None = sqlmesh_spec.contract_path
        self.sqlmesh_rendered_sql_sha256: str = sqlmesh_spec.rendered_sql_sha256.lower()
        self.sqlmesh_interval_spec: dict[str, Any] | None = (
            dict(sqlmesh_spec.interval_spec)
            if sqlmesh_spec.interval_spec is not None
            else None
        )
        self.sqlmesh_managed_physical_tables: tuple[str, ...] = tuple(
            normalize_physical_table_name(name)
            for name in sqlmesh_spec.managed_physical_tables
        )
        self.sqlmesh_enforce_interval_boundaries: bool = (
            sqlmesh_spec.enforce_interval_boundaries
        )
        self.sqlmesh_max_artifact_age_seconds: int | None = (
            sqlmesh_spec.max_artifact_age_seconds
        )
        self.sqlmesh_expected_bundle_version: str | None = (
            sqlmesh_spec.expected_bundle_version
        )
        self.sqlmesh_require_bundle_version: bool = sqlmesh_spec.require_bundle_version
        self.sqlmesh_artifact_generated_at: str = sqlmesh_spec.artifact_generated_at
        self.sqlmesh_artifact_expires_at: str | None = sqlmesh_spec.artifact_expires_at
        self.sqlmesh_artifact_max_age_seconds: int | None = (
            sqlmesh_spec.artifact_max_age_seconds
        )
        self._raw_contract_sql: str = sqlmesh_spec.raw_contract_sql
        self._base_template_vars: dict[str, Any] = base_vars

    def _reload_verified_contract(
        self,
        context: Mapping[str, Any],
        active_bundle: Any,  # noqa: ANN401
        output_table: Table,
    ) -> tuple[str, SQLMeshIntervalSpec | None]:
        contract_path = self.sqlmesh_contract_path
        if contract_path is None:
            raise SQLMeshContractError(
                f"Model '{self.sqlmesh_model_name}' has no bundle contract path."
            )
        loaded = load_sqlmesh_contract(
            contract_path,
            context=context,
            bundle=active_bundle,
            options=SQLMeshLoadOptions(
                expected_bundle_version=self.sqlmesh_expected_bundle_version,
                require_bundle_version=self.sqlmesh_require_bundle_version,
                max_age_seconds=self.sqlmesh_max_artifact_age_seconds,
            ),
        )
        model = loaded.artifact.model_map().get(self.sqlmesh_model_name)
        if model is None:
            raise SQLMeshContractError(
                f"Model '{self.sqlmesh_model_name}' is missing from reloaded bundle "
                f"contract '{contract_path}'."
            )
        if model.ownership != 'airsql_owned':
            raise SQLMeshOwnershipViolationError(
                f"Reloaded model '{self.sqlmesh_model_name}' ownership must be "
                f"'airsql_owned', got {model.ownership!r}."
            )
        actual_target = normalize_physical_table_name(output_table.table_name)
        expected_target = normalize_physical_table_name(model.physical_name)
        if actual_target != expected_target:
            raise SQLMeshOwnershipViolationError(
                f"Model '{self.sqlmesh_model_name}' target '{output_table.table_name}' "
                f"does not match reloaded contract target '{model.physical_name}'."
            )
        reloaded_managed = tuple(
            normalize_physical_table_name(rel.physical_name)
            for rel in loaded.artifact.sqlmesh_managed_relations()
        )
        validate_not_managed_or_internal_target(
            output_table.table_name,
            reloaded_managed,
            model_name=self.sqlmesh_model_name,
        )
        self.last_active_bundle = loaded.active_bundle
        return loaded.resolved_sql_by_model[self.sqlmesh_model_name], model.interval

    def _verify_inline_contract_state(
        self,
        active_bundle: Any | None,  # noqa: ANN401
    ) -> tuple[str, SQLMeshIntervalSpec | None]:
        if active_bundle is not None:
            self.last_active_bundle = active_bundle
        validate_artifact_freshness(
            generated_at=parse_utc_timestamp(
                self.sqlmesh_artifact_generated_at, 'sqlmesh_artifact_generated_at'
            ),
            expires_at=(
                parse_utc_timestamp(
                    self.sqlmesh_artifact_expires_at, 'sqlmesh_artifact_expires_at'
                )
                if self.sqlmesh_artifact_expires_at is not None
                else None
            ),
            artifact_max_age_seconds=self.sqlmesh_artifact_max_age_seconds,
            override_max_age_seconds=self.sqlmesh_max_artifact_age_seconds,
        )
        actual_sha256 = sha256_text(self._raw_contract_sql)
        expected_sha256 = self.sqlmesh_rendered_sql_sha256.lower()
        if actual_sha256 != expected_sha256:
            raise SQLMeshContractError(
                f"Model '{self.sqlmesh_model_name}' SQL SHA-256 mismatch: "
                f"expected '{expected_sha256}', got '{actual_sha256}'."
            )
        return self._raw_contract_sql, _interval_spec_from_dict(
            self.sqlmesh_interval_spec
        )

    def _prepare_execution_sql(self, context: Mapping[str, Any]) -> str:
        """Re-verify target, bundle, freshness, digest, and interval before rendering."""
        if self.output_table is None:
            raise SQLMeshContractError(
                f"Model '{self.sqlmesh_model_name}' is missing output_table."
            )
        validate_not_managed_or_internal_target(
            self.output_table.table_name,
            self.sqlmesh_managed_physical_tables,
            model_name=self.sqlmesh_model_name,
        )
        try:
            active_bundle = resolve_active_bundle(
                context,
                expected_version=self.sqlmesh_expected_bundle_version,
            )
        except BundleVersionMismatchError as exc:
            raise SQLMeshBundleMismatchError(str(exc)) from exc
        if active_bundle is not None and self.sqlmesh_contract_path is not None:
            raw_sql, interval_spec = self._reload_verified_contract(
                context, active_bundle, self.output_table
            )
        elif self.sqlmesh_require_bundle_version:
            raise SQLMeshBundleMismatchError(
                f"Model '{self.sqlmesh_model_name}' requires a versioned active bundle "
                'and bundle-backed contract path for execution.'
            )
        else:
            raw_sql, interval_spec = self._verify_inline_contract_state(active_bundle)
        allowed_params = interval_spec.sql_interval_params if interval_spec else ()
        validate_rendered_sql_safety(
            raw_sql,
            model_name=self.sqlmesh_model_name,
            allowed_params=allowed_params,
        )
        render_vars: dict[str, Any] = dict(self._base_template_vars)
        if interval_spec is not None and self.sqlmesh_enforce_interval_boundaries:
            interval_vars = compute_interval_variables(
                interval_spec,
                data_interval_start=context.get('data_interval_start'),
                data_interval_end=context.get('data_interval_end'),
                model_name=self.sqlmesh_model_name,
            )
            render_vars.update(interval_vars)
        rendered_sql = render_sql_template(raw_sql, render_vars)
        self.sql = rendered_sql
        return rendered_sql

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Prepare verified single-pass SQL when a non-empty Airflow context exists."""
        _ = jinja_env
        if not context:
            return
        self._prepare_execution_sql(context)

    def execute(self, context: Context) -> str:
        """Re-verify contract safety and execute the rendered SQL replacement."""
        self._prepare_execution_sql(context)
        return super().execute(context)


@dataclass(frozen=True, slots=True)
class SQLMeshTaskGraph:
    """Native Airflow task graph built from a verified SQLMesh contract."""

    artifact: SQLMeshContractArtifact
    tasks: Mapping[str, SQLMeshModelOperator]
    task_order: tuple[str, ...]
    edges: tuple[tuple[str, str], ...]
    model_tables: Mapping[str, Table]
    source_tables: Mapping[str, Table]
    managed_readonly_tables: Mapping[str, Table]
    model_assets: Mapping[str, Asset]
    source_assets: Mapping[str, Asset]
    managed_readonly_assets: Mapping[str, Asset]
    task_group: TaskGroup | None = None


def _effective_load_options(opts: SQLMeshBuildOptions) -> SQLMeshLoadOptions:
    base = opts.load_options or SQLMeshLoadOptions()
    return SQLMeshLoadOptions(
        expected_bundle_version=(
            opts.expected_bundle_version
            if opts.expected_bundle_version is not None
            else base.expected_bundle_version
        ),
        require_bundle_version=(
            opts.require_bundle_version or base.require_bundle_version
        ),
        max_age_seconds=(
            opts.max_artifact_age_seconds
            if opts.max_artifact_age_seconds is not None
            else base.max_age_seconds
        ),
        now=base.now,
        base_dir=base.base_dir,
        bundle_manager=base.bundle_manager,
    )


def _load_in_memory_artifact(
    artifact: SQLMeshContractArtifact,
    opts: SQLMeshBuildOptions,
) -> LoadedSQLMeshContract:
    load_opts = _effective_load_options(opts)
    validate_contract_artifact(artifact)
    _validate_bundle_pin(
        artifact.bundle_version,
        expected_version=load_opts.expected_bundle_version,
        require_version=load_opts.require_bundle_version,
        label=f"SQLMesh contract '{artifact.artifact_id}'",
    )
    artifact.validate_freshness(
        now=load_opts.now,
        max_age_seconds=load_opts.max_age_seconds,
    )
    resolved_sql: dict[str, str] = {}
    for model in artifact.models:
        if model.rendered_sql is None:
            raise SQLMeshContractError(
                f"In-memory model '{model.name}' must include inline 'rendered_sql'."
            )
        actual_sha256 = sha256_text(model.rendered_sql)
        expected_sha256 = model.rendered_sql_sha256.lower()
        if actual_sha256 != expected_sha256:
            raise SQLMeshContractError(
                f"Model '{model.name}' rendered SQL SHA-256 mismatch: "
                f"expected '{expected_sha256}', got '{actual_sha256}'."
            )
        allowed_params = model.interval.sql_interval_params if model.interval else ()
        validate_rendered_sql_safety(
            model.rendered_sql,
            model_name=model.name,
            allowed_params=allowed_params,
        )
        resolved_sql[model.name] = model.rendered_sql
    return LoadedSQLMeshContract(
        artifact=artifact,
        contract_path=_IN_MEMORY_CONTRACT_PATH,
        contract_sha256=sha256_text(artifact.to_json()),
        active_bundle=None,
        bundle_manifest=None,
        resolved_sql_by_model=MappingProxyType(resolved_sql),
        resolved_sql_paths=MappingProxyType({}),
    )


def _resolve_loaded_contract(
    contract: LoadedSQLMeshContract | SQLMeshContractArtifact | str | Path,
    opts: SQLMeshBuildOptions,
) -> tuple[LoadedSQLMeshContract, bool]:
    load_opts = _effective_load_options(opts)
    if isinstance(contract, (str, Path)):
        loaded = load_sqlmesh_contract(contract, options=load_opts)
        return loaded, False
    if isinstance(contract, SQLMeshContractArtifact):
        return _load_in_memory_artifact(contract, opts), True
    validate_contract_artifact(contract.artifact)
    if load_opts.max_age_seconds is not None or load_opts.now is not None:
        contract.artifact.validate_freshness(
            now=load_opts.now,
            max_age_seconds=load_opts.max_age_seconds,
        )
    _check_loaded_bundle_constraints(
        contract,
        expected_version=load_opts.expected_bundle_version,
        require_version=load_opts.require_bundle_version,
    )
    missing_sql = [
        model.name
        for model in contract.artifact.models
        if model.name not in contract.resolved_sql_by_model
    ]
    if missing_sql:
        raise SQLMeshContractError(
            f'Loaded SQLMesh contract is missing resolved SQL for: {missing_sql}.'
        )
    is_in_memory = contract.contract_path == _IN_MEMORY_CONTRACT_PATH
    return contract, is_in_memory


def _resolve_gateway_conn_id(
    gateway: str,
    *,
    artifact: SQLMeshContractArtifact,
    gateway_connections: Mapping[str, str],
    default_conn_id: str | None,
) -> str:
    if gateway_connections.get(gateway):
        return gateway_connections[gateway]
    if gateway == artifact.environment.gateway and artifact.environment.airflow_conn_id:
        return artifact.environment.airflow_conn_id
    if default_conn_id:
        return default_conn_id
    raise SQLMeshContractError(
        f"No Airflow connection configured for SQLMesh gateway '{gateway}'."
    )


def _derive_task_id(model: SQLMeshModelSpec, prefix: str) -> str:
    if model.task_id is not None:
        task_id = model.task_id.strip()
        if not task_id or _VALID_TASK_ID_RE.fullmatch(task_id) is None:
            raise SQLMeshContractError(
                f"Model '{model.name}' declares invalid task_id {model.task_id!r}."
            )
        return task_id
    sanitized_model = _INVALID_TASK_ID_CHARS_RE.sub(
        '_', model.name.replace('.', '__')
    ).strip('_')
    sanitized_prefix = _INVALID_TASK_ID_CHARS_RE.sub(
        '_', prefix.replace('.', '__')
    ).strip('_')
    task_id = (
        f'{sanitized_prefix}__{sanitized_model}'
        if sanitized_prefix
        else sanitized_model
    )
    if not task_id:
        raise SQLMeshContractError(
            f"Unable to derive a valid task_id for model '{model.name}'."
        )
    return task_id


def _build_relation_tables(
    artifact: SQLMeshContractArtifact,
    *,
    gateway_connections: Mapping[str, str],
    default_conn_id: str | None,
) -> tuple[
    dict[str, Table],
    dict[str, Table],
    dict[str, Asset],
    dict[str, Asset],
]:
    source_tables: dict[str, Table] = {}
    managed_tables: dict[str, Table] = {}
    source_assets: dict[str, Asset] = {}
    managed_assets: dict[str, Asset] = {}
    for rel in artifact.relations:
        table = _relation_to_table(
            rel,
            artifact=artifact,
            gateway_connections=gateway_connections,
            default_conn_id=default_conn_id,
        )
        asset = table.as_asset()
        if rel.ownership == 'sqlmesh_managed':
            managed_tables[rel.name] = table
            managed_assets[rel.name] = asset
        else:
            source_tables[rel.name] = table
            source_assets[rel.name] = asset
    return source_tables, managed_tables, source_assets, managed_assets


def _relation_to_table(
    rel: SQLMeshRelationRef,
    *,
    artifact: SQLMeshContractArtifact,
    gateway_connections: Mapping[str, str],
    default_conn_id: str | None,
) -> Table:
    gateway = rel.gateway or artifact.environment.gateway
    conn_id = _resolve_gateway_conn_id(
        gateway,
        artifact=artifact,
        gateway_connections=gateway_connections,
        default_conn_id=default_conn_id,
    )
    return Table(
        conn_id=conn_id,
        table_name=rel.physical_name,
        project=rel.project,
        location=rel.location,
        db_type=rel.dialect or artifact.environment.dialect,
    )


def _collect_model_inputs(
    model: SQLMeshModelSpec,
    *,
    source_tables: Mapping[str, Table],
    managed_tables: Mapping[str, Table],
    model_tables: Mapping[str, Table],
) -> tuple[Table, ...]:
    inputs: list[Table] = []
    seen_uris: set[str] = set()
    for source_name in dict.fromkeys(model.sources):
        table = source_tables.get(source_name) or managed_tables[source_name]
        uri = table.get_asset_uri()
        if uri not in seen_uris:
            seen_uris.add(uri)
            inputs.append(table)
    for upstream in dict.fromkeys(model.depends_on):
        table = model_tables[upstream]
        uri = table.get_asset_uri()
        if uri not in seen_uris:
            seen_uris.add(uri)
            inputs.append(table)
    return tuple(inputs)


def _resolve_stored_contract_path(
    loaded: LoadedSQLMeshContract,
    *,
    is_in_memory: bool,
) -> str | None:
    if is_in_memory:
        return None
    if loaded.active_bundle is not None:
        bundle_root = loaded.active_bundle.root.resolve()
        return loaded.contract_path.resolve().relative_to(bundle_root).as_posix()
    return str(loaded.contract_path)


def _prepare_operator_kwargs(
    operator_kwargs: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    op_kwargs = dict(operator_kwargs)
    raw_vars = op_kwargs.pop('template_vars', None)
    if raw_vars is None:
        return op_kwargs, {}
    if not isinstance(raw_vars, Mapping):
        raise SQLMeshContractError('operator_kwargs template_vars must be a mapping.')
    return op_kwargs, dict(raw_vars)


@dataclass(frozen=True, slots=True, kw_only=True)
class _BuildContext:
    loaded: LoadedSQLMeshContract
    contract_path: str | None
    managed_physical_tables: tuple[str, ...]
    gateway_connections: Mapping[str, str]
    options: SQLMeshBuildOptions
    load_options: SQLMeshLoadOptions
    op_kwargs: Mapping[str, Any]
    base_template_vars: Mapping[str, Any]
    dag: DAG | None
    task_group: TaskGroup | None


def _build_model_operator(
    model: SQLMeshModelSpec,
    *,
    ctx: _BuildContext,
    task_id: str,
    model_table: Table,
    input_tables: tuple[Table, ...],
) -> SQLMeshModelOperator:
    artifact = ctx.loaded.artifact
    gateway = model.gateway or artifact.environment.gateway
    spec = _SQLMeshOperatorSpec(
        model_name=model.name,
        contract_version=artifact.contract_version,
        environment=artifact.environment.name,
        gateway=gateway,
        contract_path=ctx.contract_path,
        rendered_sql_sha256=model.rendered_sql_sha256.lower(),
        interval_spec=model.interval.to_dict() if model.interval is not None else None,
        managed_physical_tables=ctx.managed_physical_tables,
        enforce_interval_boundaries=ctx.options.enforce_interval_boundaries,
        max_artifact_age_seconds=ctx.load_options.max_age_seconds,
        expected_bundle_version=ctx.load_options.expected_bundle_version,
        require_bundle_version=ctx.load_options.require_bundle_version,
        artifact_generated_at=_format_utc_iso(artifact.generated_at),
        artifact_expires_at=(
            _format_utc_iso(artifact.expires_at)
            if artifact.expires_at is not None
            else None
        ),
        artifact_max_age_seconds=artifact.max_age_seconds,
        raw_contract_sql=ctx.loaded.resolved_sql_by_model[model.name],
        base_template_vars=ctx.base_template_vars,
    )
    return SQLMeshModelOperator(
        sqlmesh_spec=spec,
        source_conn=model_table.conn_id,
        output_table=model_table,
        source_table=input_tables,
        replace_mode=ctx.options.replace_mode,
        task_id=task_id,
        dag=ctx.dag,
        task_group=ctx.task_group,
        **dict(ctx.op_kwargs),
    )


def build_sqlmesh_tasks(
    contract: LoadedSQLMeshContract | SQLMeshContractArtifact | str | Path,
    *,
    gateway_connections: Mapping[str, str] | None = None,
    dag: DAG | None = None,
    task_group: TaskGroup | None = None,
    options: SQLMeshBuildOptions | None = None,
) -> SQLMeshTaskGraph:
    """Build native AirSQL Airflow tasks and dependencies from a SQLMesh contract."""
    opts = options or SQLMeshBuildOptions()
    load_opts = _effective_load_options(opts)
    gw_conns: Mapping[str, str] = gateway_connections or {}
    loaded, is_in_memory = _resolve_loaded_contract(contract, opts)
    artifact = loaded.artifact
    ordered_models = artifact.topological_order()
    op_kwargs, base_template_vars = _prepare_operator_kwargs(opts.operator_kwargs)
    source_tables, managed_tables, source_assets, managed_assets = (
        _build_relation_tables(
            artifact,
            gateway_connections=gw_conns,
            default_conn_id=opts.default_conn_id,
        )
    )
    managed_physical = tuple(
        normalize_physical_table_name(rel.physical_name)
        for rel in artifact.sqlmesh_managed_relations()
    )
    build_ctx = _BuildContext(
        loaded=loaded,
        contract_path=_resolve_stored_contract_path(loaded, is_in_memory=is_in_memory),
        managed_physical_tables=managed_physical,
        gateway_connections=gw_conns,
        options=opts,
        load_options=load_opts,
        op_kwargs=op_kwargs,
        base_template_vars=base_template_vars,
        dag=dag,
        task_group=task_group,
    )
    model_tables: dict[str, Table] = {}
    model_assets: dict[str, Asset] = {}
    tasks: dict[str, SQLMeshModelOperator] = {}
    seen_task_ids: set[str] = set()
    edges: list[tuple[str, str]] = []
    for model in ordered_models:
        validate_not_managed_or_internal_target(
            model.physical_name, managed_physical, model_name=model.name
        )
        task_id = _derive_task_id(model, opts.task_id_prefix)
        if task_id in seen_task_ids:
            raise SQLMeshContractError(
                f"Duplicate derived Airflow task_id '{task_id}' for model '{model.name}'."
            )
        seen_task_ids.add(task_id)
        gateway = model.gateway or artifact.environment.gateway
        conn_id = _resolve_gateway_conn_id(
            gateway,
            artifact=artifact,
            gateway_connections=gw_conns,
            default_conn_id=opts.default_conn_id,
        )
        model_table = Table(
            conn_id=conn_id,
            table_name=model.physical_name,
            project=model.project,
            location=model.location,
            db_type=model.dialect or artifact.environment.dialect,
        )
        model_tables[model.name] = model_table
        model_assets[model.name] = model_table.as_asset()
        input_tables = _collect_model_inputs(
            model,
            source_tables=source_tables,
            managed_tables=managed_tables,
            model_tables=model_tables,
        )
        operator = _build_model_operator(
            model,
            ctx=build_ctx,
            task_id=task_id,
            model_table=model_table,
            input_tables=input_tables,
        )
        tasks[model.name] = operator
        for upstream in dict.fromkeys(model.depends_on):
            if not tasks[upstream].has_dag() or not operator.has_dag():
                raise SQLMeshContractError(
                    f"Cannot wire dependency '{upstream}' -> '{model.name}' without an "
                    'active Airflow DAG. Pass dag=<DAG> or call build_sqlmesh_tasks inside '
                    'a `with DAG(...):` context.'
                )
            tasks[upstream] >> operator
            edges.append((upstream, model.name))
    return SQLMeshTaskGraph(
        artifact=artifact,
        tasks=MappingProxyType(tasks),
        task_order=tuple(model.name for model in ordered_models),
        edges=tuple(edges),
        model_tables=MappingProxyType(model_tables),
        source_tables=MappingProxyType(source_tables),
        managed_readonly_tables=MappingProxyType(managed_tables),
        model_assets=MappingProxyType(model_assets),
        source_assets=MappingProxyType(source_assets),
        managed_readonly_assets=MappingProxyType(managed_assets),
        task_group=task_group,
    )
