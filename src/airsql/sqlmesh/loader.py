"""Strict loader and parser for versioned SQLMesh interoperability contracts."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, cast

from airsql.bundles import (
    ActiveBundle,
    BundleManifest,
    BundlePathTraversalError,
    BundleVersionMismatchError,
    load_bundle_manifest,
    resolve_active_bundle,
)
from airsql.sqlmesh.contract import (
    SUPPORTED_CONTRACT_VERSIONS,
    SQLMeshBundleMismatchError,
    SQLMeshContractArtifact,
    SQLMeshContractError,
    SQLMeshEnvironment,
    SQLMeshIntervalBoundaryError,
    SQLMeshIntervalSpec,
    SQLMeshModelSpec,
    SQLMeshOwnershipPolicy,
    SQLMeshRelationRef,
    SQLMeshSourceMetadata,
    SupportedDialect,
    normalize_dialect,
    parse_utc_timestamp,
    sha256_text,
    validate_contract_artifact,
    validate_rendered_sql_safety,
)

if TYPE_CHECKING:
    from datetime import datetime

_VALID_SCHEDULING = frozenset({'airsql', 'sqlmesh'})
_VALID_SNAPSHOTS = frozenset({'airsql', 'sqlmesh', 'none'})
_VALID_NAMING = frozenset({'airsql_logical', 'explicit_physical', 'sqlmesh_versioned'})
_VALID_PUBLICATION = frozenset({'airsql_owned', 'sqlmesh_managed'})
_VALID_RELATION_OWNERSHIP = frozenset({'external_source', 'sqlmesh_managed'})
_VALID_MODEL_OWNERSHIP = frozenset({'airsql_owned', 'sqlmesh_managed'})


@dataclass(frozen=True, slots=True, kw_only=True)
class SQLMeshLoadOptions:
    """Options controlling strict SQLMesh contract parsing and loading."""

    expected_bundle_version: str | None = None
    require_bundle_version: bool = False
    max_age_seconds: int | None = None
    now: datetime | None = None
    base_dir: Path | None = None
    bundle_manager: Any | None = None


@dataclass(frozen=True, slots=True)
class LoadedSQLMeshContract:
    """Verified SQLMesh contract paired with resolved SQL texts and bundle state."""

    artifact: SQLMeshContractArtifact
    contract_path: Path
    contract_sha256: str
    active_bundle: ActiveBundle | None
    bundle_manifest: BundleManifest | None
    resolved_sql_by_model: Mapping[str, str]
    resolved_sql_paths: Mapping[str, Path]


def _require_mapping(value: object, ctx: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise SQLMeshContractError(f'{ctx} must be a JSON object.')
    return value


def _require_str(raw: Mapping[str, Any], key: str, ctx: str) -> str:
    if key not in raw:
        raise SQLMeshContractError(f"{ctx} is missing required field '{key}'.")
    value = raw[key]
    if not isinstance(value, str) or not value.strip():
        raise SQLMeshContractError(f"{ctx} field '{key}' must be a non-empty string.")
    return value


def _optional_str(raw: Mapping[str, Any], key: str, ctx: str) -> str | None:
    if key not in raw or raw[key] is None:
        return None
    value = raw[key]
    if not isinstance(value, str) or not value.strip():
        raise SQLMeshContractError(f"{ctx} field '{key}' must be a non-empty string.")
    return value


def _optional_raw_str(raw: Mapping[str, Any], key: str, ctx: str) -> str | None:
    if key not in raw or raw[key] is None:
        return None
    value = raw[key]
    if not isinstance(value, str):
        raise SQLMeshContractError(f"{ctx} field '{key}' must be a string.")
    return value


def _optional_bool(
    raw: Mapping[str, Any],
    key: str,
    ctx: str,
    *,
    default: bool = False,
) -> bool:
    if key not in raw:
        return default
    value = raw[key]
    if not isinstance(value, bool):
        raise SQLMeshContractError(f"{ctx} field '{key}' must be a boolean.")
    return value


def _optional_int(raw: Mapping[str, Any], key: str, ctx: str) -> int | None:
    if key not in raw or raw[key] is None:
        return None
    value = raw[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise SQLMeshContractError(f"{ctx} field '{key}' must be an integer.")
    return value


def _optional_str_tuple(raw: Mapping[str, Any], key: str, ctx: str) -> tuple[str, ...]:
    if key not in raw or raw[key] is None:
        return ()
    value = raw[key]
    if not isinstance(value, list):
        raise SQLMeshContractError(f"{ctx} field '{key}' must be a list of strings.")
    result: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise SQLMeshContractError(
                f"{ctx} field '{key}' entries must be strings, got {type(item).__name__}."
            )
        result.append(item)
    return tuple(result)


def _optional_str_mapping(
    raw: Mapping[str, Any],
    key: str,
    ctx: str,
) -> Mapping[str, str]:
    if key not in raw or raw[key] is None:
        return MappingProxyType({})
    value = raw[key]
    if not isinstance(value, Mapping):
        raise SQLMeshContractError(f"{ctx} field '{key}' must be a JSON object.")
    parsed: dict[str, str] = {}
    for map_key, map_val in value.items():
        if not isinstance(map_key, str) or not isinstance(map_val, str):
            raise SQLMeshContractError(
                f"{ctx} field '{key}' keys and values must be strings."
            )
        parsed[map_key] = map_val
    return MappingProxyType(parsed)


def _optional_dialect(
    raw: Mapping[str, Any],
    key: str,
    ctx: str,
    *,
    model_name: str | None = None,
) -> SupportedDialect | None:
    dialect = _optional_str(raw, key, ctx)
    if dialect is None:
        return None
    return normalize_dialect(dialect, model_name=model_name)


def _parse_timestamp(raw: Mapping[str, Any], key: str, ctx: str) -> datetime:
    text = _require_str(raw, key, ctx)
    try:
        return parse_utc_timestamp(text, f'{ctx}.{key}')
    except SQLMeshIntervalBoundaryError as exc:
        raise SQLMeshContractError(str(exc)) from exc


def _parse_optional_timestamp(
    raw: Mapping[str, Any],
    key: str,
    ctx: str,
) -> datetime | None:
    text = _optional_str(raw, key, ctx)
    if text is None:
        return None
    try:
        return parse_utc_timestamp(text, f'{ctx}.{key}')
    except SQLMeshIntervalBoundaryError as exc:
        raise SQLMeshContractError(str(exc)) from exc


def _parse_choice(
    raw: Mapping[str, Any],
    key: str,
    ctx: str,
    valid: frozenset[str],
    *,
    default: str | None = None,
) -> str:
    if key not in raw or raw[key] is None:
        if default is not None:
            return default
        raise SQLMeshContractError(f"{ctx} is missing required field '{key}'.")
    value = raw[key]
    if not isinstance(value, str) or value not in valid:
        allowed = ', '.join(sorted(valid))
        raise SQLMeshContractError(
            f"{ctx} field '{key}' must be one of [{allowed}], got {value!r}."
        )
    return value


def _parse_source_metadata(raw: Mapping[str, Any]) -> SQLMeshSourceMetadata:
    ctx = 'source_metadata'
    return SQLMeshSourceMetadata(
        project_name=_require_str(raw, 'project_name', ctx),
        sqlmesh_version=_optional_str(raw, 'sqlmesh_version', ctx),
        sqlglot_version=_optional_str(raw, 'sqlglot_version', ctx),
        git_sha=_optional_str(raw, 'git_sha', ctx),
        migrated_from_dbt=_optional_bool(raw, 'migrated_from_dbt', ctx),
        dbt_project_name=_optional_str(raw, 'dbt_project_name', ctx),
    )


def _parse_environment(raw: Mapping[str, Any]) -> SQLMeshEnvironment:
    ctx = 'environment'
    return SQLMeshEnvironment(
        name=_require_str(raw, 'name', ctx),
        gateway=_require_str(raw, 'gateway', ctx),
        dialect=normalize_dialect(_require_str(raw, 'dialect', ctx)),
        default_catalog=_optional_str(raw, 'default_catalog', ctx),
        default_schema=_optional_str(raw, 'default_schema', ctx),
        airflow_conn_id=_optional_str(raw, 'airflow_conn_id', ctx),
    )


def _parse_ownership(raw: Mapping[str, Any]) -> SQLMeshOwnershipPolicy:
    ctx = 'ownership'
    scheduling = _parse_choice(
        raw, 'scheduling', ctx, _VALID_SCHEDULING, default='airsql'
    )
    snapshots = _parse_choice(raw, 'snapshots', ctx, _VALID_SNAPSHOTS, default='none')
    backfills = _parse_choice(
        raw, 'backfills', ctx, _VALID_SCHEDULING, default='airsql'
    )
    naming = _parse_choice(
        raw, 'physical_naming', ctx, _VALID_NAMING, default='explicit_physical'
    )
    publication = _parse_choice(
        raw, 'publication', ctx, _VALID_PUBLICATION, default='airsql_owned'
    )
    allow_mutation = _optional_bool(
        raw, 'allow_sqlmesh_state_mutation', ctx, default=False
    )
    return SQLMeshOwnershipPolicy(
        scheduling=cast("Literal['airsql', 'sqlmesh']", scheduling),
        snapshots=cast("Literal['airsql', 'sqlmesh', 'none']", snapshots),
        backfills=cast("Literal['airsql', 'sqlmesh']", backfills),
        physical_naming=cast(
            "Literal['airsql_logical', 'explicit_physical', 'sqlmesh_versioned']",
            naming,
        ),
        publication=cast("Literal['airsql_owned', 'sqlmesh_managed']", publication),
        allow_sqlmesh_state_mutation=allow_mutation,
    )


def _parse_relation(raw: object, index: int) -> SQLMeshRelationRef:
    ctx = f'relations[{index}]'
    data = _require_mapping(raw, ctx)
    ownership = _parse_choice(data, 'ownership', ctx, _VALID_RELATION_OWNERSHIP)
    access = _optional_str(data, 'access', ctx) or 'read_only'
    return SQLMeshRelationRef(
        name=_require_str(data, 'name', ctx),
        physical_name=_require_str(data, 'physical_name', ctx),
        ownership=cast("Literal['external_source', 'sqlmesh_managed']", ownership),
        access=cast("Literal['read_only']", access),
        gateway=_optional_str(data, 'gateway', ctx),
        dialect=_optional_dialect(data, 'dialect', ctx),
        project=_optional_str(data, 'project', ctx),
        location=_optional_str(data, 'location', ctx),
        snapshot_version=_optional_str(data, 'snapshot_version', ctx),
        managed_by_environment=_optional_str(data, 'managed_by_environment', ctx),
    )


def _parse_interval(raw: object, ctx: str) -> SQLMeshIntervalSpec:
    data = _require_mapping(raw, ctx)
    unit = _optional_str(data, 'unit', ctx)
    boundary_mode = _optional_str(data, 'boundary_mode', ctx) or 'half_open'
    return SQLMeshIntervalSpec(
        unit=cast("Literal['hour', 'day', 'month'] | None", unit),
        cron=_optional_str(data, 'cron', ctx),
        start_date=_optional_str(data, 'start_date', ctx),
        end_date=_optional_str(data, 'end_date', ctx),
        boundary_mode=cast("Literal['half_open']", boundary_mode),
        sql_interval_params=_optional_str_tuple(data, 'sql_interval_params', ctx),
    )


def _parse_model(raw: object, index: int) -> SQLMeshModelSpec:
    ctx = f'models[{index}]'
    data = _require_mapping(raw, ctx)
    name = _require_str(data, 'name', ctx)
    ownership = _parse_choice(
        data, 'ownership', ctx, _VALID_MODEL_OWNERSHIP, default='airsql_owned'
    )
    interval_raw = data.get('interval')
    interval = (
        _parse_interval(interval_raw, f'{ctx}.interval')
        if interval_raw is not None
        else None
    )
    sha256_raw = data.get('rendered_sql_sha256', '')
    if not isinstance(sha256_raw, str):
        raise SQLMeshContractError(
            f"{ctx} field 'rendered_sql_sha256' must be a string."
        )
    return SQLMeshModelSpec(
        name=name,
        physical_name=_require_str(data, 'physical_name', ctx),
        kind=_optional_str(data, 'kind', ctx) or 'FULL',
        language=_optional_str(data, 'language', ctx) or 'sql',
        ownership=cast("Literal['airsql_owned', 'sqlmesh_managed']", ownership),
        task_id=_optional_str(data, 'task_id', ctx),
        gateway=_optional_str(data, 'gateway', ctx),
        dialect=_optional_dialect(data, 'dialect', ctx, model_name=name),
        project=_optional_str(data, 'project', ctx),
        location=_optional_str(data, 'location', ctx),
        rendered_sql=_optional_raw_str(data, 'rendered_sql', ctx),
        rendered_sql_path=_optional_str(data, 'rendered_sql_path', ctx),
        rendered_sql_sha256=sha256_raw.lower(),
        depends_on=_optional_str_tuple(data, 'depends_on', ctx),
        sources=_optional_str_tuple(data, 'sources', ctx),
        interval=interval,
        audits=_optional_str_tuple(data, 'audits', ctx),
        macros=_optional_str_tuple(data, 'macros', ctx),
        pre_statements=_optional_str_tuple(data, 'pre_statements', ctx),
        post_statements=_optional_str_tuple(data, 'post_statements', ctx),
        python_env_keys=_optional_str_tuple(data, 'python_env_keys', ctx),
        description=_optional_str(data, 'description', ctx),
        columns=_optional_str_mapping(data, 'columns', ctx),
    )


def _validate_bundle_version_pin(
    declared: str | None,
    *,
    expected_version: str | None,
    require_version: bool,
    label: str,
) -> None:
    if require_version and declared is None:
        raise SQLMeshBundleMismatchError(
            f"{label} is missing required 'bundle_version'."
        )
    if expected_version is not None and declared != expected_version:
        raise SQLMeshBundleMismatchError(
            f'{label} declares bundle_version {declared!r}, '
            f'expected {expected_version!r}.'
        )


def parse_sqlmesh_contract(
    raw: Mapping[str, Any],
    *,
    options: SQLMeshLoadOptions | None = None,
) -> SQLMeshContractArtifact:
    """Strictly parse and validate a SQLMesh contract mapping."""
    opts = options or SQLMeshLoadOptions()
    root = _require_mapping(raw, 'contract')
    version = _require_str(root, 'contract_version', 'contract')
    if version not in SUPPORTED_CONTRACT_VERSIONS:
        raise SQLMeshContractError(f'Unsupported contract_version {version!r}.')
    if 'artifacts' in root and root['artifacts'] is not None:
        _require_mapping(root['artifacts'], 'contract.artifacts')
    relations_raw = root.get('relations', [])
    if not isinstance(relations_raw, list):
        raise SQLMeshContractError("contract field 'relations' must be a list.")
    models_raw = root.get('models', [])
    if not isinstance(models_raw, list):
        raise SQLMeshContractError("contract field 'models' must be a list.")
    artifact = SQLMeshContractArtifact(
        contract_version=version,
        artifact_id=_require_str(root, 'artifact_id', 'contract'),
        generated_at=_parse_timestamp(root, 'generated_at', 'contract'),
        expires_at=_parse_optional_timestamp(root, 'expires_at', 'contract'),
        max_age_seconds=_optional_int(root, 'max_age_seconds', 'contract'),
        bundle_name=_optional_str(root, 'bundle_name', 'contract'),
        bundle_version=_optional_str(root, 'bundle_version', 'contract'),
        source_metadata=_parse_source_metadata(
            _require_mapping(root.get('source_metadata'), 'source_metadata')
        ),
        environment=_parse_environment(
            _require_mapping(root.get('environment'), 'environment')
        ),
        ownership=_parse_ownership(
            _require_mapping(root.get('ownership'), 'ownership')
        ),
        relations=tuple(
            _parse_relation(item, idx) for idx, item in enumerate(relations_raw)
        ),
        models=tuple(_parse_model(item, idx) for idx, item in enumerate(models_raw)),
    )
    validate_contract_artifact(artifact)
    _validate_bundle_version_pin(
        artifact.bundle_version,
        expected_version=opts.expected_bundle_version,
        require_version=opts.require_bundle_version,
        label=f"SQLMesh contract '{artifact.artifact_id}'",
    )
    artifact.validate_freshness(
        now=opts.now,
        max_age_seconds=opts.max_age_seconds,
    )
    return artifact


def _read_local_contract_json(
    contract_path: str | Path,
) -> tuple[Path, str, Mapping[str, Any]]:
    resolved = Path(contract_path).resolve()
    try:
        raw_bytes = resolved.read_bytes()
    except OSError as exc:
        raise SQLMeshContractError(
            f"Unable to read SQLMesh contract '{resolved}': {exc}"
        ) from exc
    sha256 = hashlib.sha256(raw_bytes).hexdigest()
    try:
        parsed = json.loads(raw_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SQLMeshContractError(
            f"SQLMesh contract '{resolved}' is not valid UTF-8 JSON: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise SQLMeshContractError(
            f"SQLMesh contract '{resolved}' root must be a JSON object."
        )
    return resolved, sha256, parsed


def _resolve_model_sql_path(
    model_name: str,
    rendered_sql_path: str,
    *,
    sql_root: Path,
    bundle_root: Path | None,
) -> Path:
    rel = Path(rendered_sql_path)
    if rel.is_absolute() or '..' in rel.parts:
        error_cls: type[Exception] = (
            BundlePathTraversalError
            if bundle_root is not None
            else SQLMeshContractError
        )
        raise error_cls(
            f"Model '{model_name}' rendered_sql_path '{rendered_sql_path}' "
            'must be a relative path without parent traversal.'
        )
    candidate = (sql_root / rel).resolve()
    if bundle_root is not None and not candidate.is_relative_to(bundle_root):
        raise BundlePathTraversalError(
            f"Model '{model_name}' rendered_sql_path '{rendered_sql_path}' "
            f"escapes bundle root '{bundle_root}'."
        )
    if not candidate.is_relative_to(sql_root):
        raise SQLMeshContractError(
            f"Model '{model_name}' rendered_sql_path '{rendered_sql_path}' "
            f"escapes SQL root '{sql_root}'."
        )
    return candidate


def _resolve_and_verify_model_sql(
    model: SQLMeshModelSpec,
    *,
    sql_root: Path,
    bundle_root: Path | None,
) -> tuple[str, Path | None]:
    sql_path: Path | None = None
    if model.rendered_sql_path is not None:
        sql_path = _resolve_model_sql_path(
            model.name,
            model.rendered_sql_path,
            sql_root=sql_root,
            bundle_root=bundle_root,
        )
        try:
            sql_text = sql_path.read_text(encoding='utf-8')
        except (OSError, UnicodeDecodeError) as exc:
            raise SQLMeshContractError(
                f"Model '{model.name}' SQL file '{sql_path}' could not be read: {exc}"
            ) from exc
        if model.rendered_sql is not None and model.rendered_sql != sql_text:
            raise SQLMeshContractError(
                f"Model '{model.name}' inline rendered_sql disagrees with '{sql_path}'."
            )
    else:
        if model.rendered_sql is None:
            raise SQLMeshContractError(
                f"Model '{model.name}' is missing both rendered_sql and rendered_sql_path."
            )
        sql_text = model.rendered_sql
    actual_sha256 = sha256_text(sql_text)
    expected_sha256 = model.rendered_sql_sha256.lower()
    if actual_sha256 != expected_sha256:
        raise SQLMeshContractError(
            f"Model '{model.name}' rendered SQL SHA-256 mismatch: "
            f"expected '{expected_sha256}', got '{actual_sha256}'."
        )
    allowed_params = model.interval.sql_interval_params if model.interval else ()
    validate_rendered_sql_safety(
        sql_text,
        model_name=model.name,
        allowed_params=allowed_params,
    )
    return sql_text, sql_path


def load_sqlmesh_contract(
    contract_path: str | Path,
    *,
    context: Mapping[str, Any] | None = None,
    bundle: Any | None = None,  # noqa: ANN401
    options: SQLMeshLoadOptions | None = None,
) -> LoadedSQLMeshContract:
    """Load, verify digests/safety/freshness, and return a SQLMesh contract."""
    opts = options or SQLMeshLoadOptions()
    active_bundle: ActiveBundle | None = None
    if context is not None or bundle is not None:
        try:
            active_bundle = resolve_active_bundle(
                context,
                bundle=bundle,
                expected_version=opts.expected_bundle_version,
                bundle_manager=opts.bundle_manager,
            )
        except BundleVersionMismatchError as exc:
            raise SQLMeshBundleMismatchError(str(exc)) from exc

    bundle_manifest: BundleManifest | None = None
    if active_bundle is not None:
        try:
            bundle_manifest = load_bundle_manifest(
                contract_path,
                active_bundle,
                expected_version=opts.expected_bundle_version,
                require_version=opts.require_bundle_version,
            )
        except BundleVersionMismatchError as exc:
            raise SQLMeshBundleMismatchError(str(exc)) from exc
        resolved_contract_path = bundle_manifest.path.resolve()
        contract_sha256 = bundle_manifest.sha256
        raw_data: Mapping[str, Any] = bundle_manifest.data
    else:
        resolved_contract_path, contract_sha256, raw_data = _read_local_contract_json(
            contract_path
        )

    artifact = parse_sqlmesh_contract(raw_data, options=opts)
    sql_root = (opts.base_dir or resolved_contract_path.parent).resolve()
    bundle_root = active_bundle.root.resolve() if active_bundle is not None else None
    if bundle_root is not None and not sql_root.is_relative_to(bundle_root):
        raise BundlePathTraversalError(
            f"SQL base directory '{sql_root}' escapes bundle root '{bundle_root}'."
        )

    resolved_sql_by_model: dict[str, str] = {}
    resolved_sql_paths: dict[str, Path] = {}
    for model in artifact.models:
        sql_text, sql_path = _resolve_and_verify_model_sql(
            model,
            sql_root=sql_root,
            bundle_root=bundle_root,
        )
        resolved_sql_by_model[model.name] = sql_text
        if sql_path is not None:
            resolved_sql_paths[model.name] = sql_path

    artifact.validate_freshness(
        now=opts.now,
        max_age_seconds=opts.max_age_seconds,
    )
    return LoadedSQLMeshContract(
        artifact=artifact,
        contract_path=resolved_contract_path,
        contract_sha256=contract_sha256,
        active_bundle=active_bundle,
        bundle_manifest=bundle_manifest,
        resolved_sql_by_model=MappingProxyType(resolved_sql_by_model),
        resolved_sql_paths=MappingProxyType(resolved_sql_paths),
    )
