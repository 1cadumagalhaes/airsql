"""Strictly lazy, build/CI-only SQLMesh interoperability contract exporter."""

from __future__ import annotations

import argparse
import importlib
import inspect
import json
import re
import sys
import uuid
from collections.abc import Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as package_version
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from airsql.sqlmesh.contract import (
    CONTRACT_VERSION,
    SUPPORTED_SQL_INTERVAL_PARAMS,
    SQLMeshContractArtifact,
    SQLMeshContractError,
    SQLMeshEnvironment,
    SQLMeshInteropError,
    SQLMeshIntervalSpec,
    SQLMeshModelSpec,
    SQLMeshOwnershipPolicy,
    SQLMeshRelationRef,
    SQLMeshSourceMetadata,
    SQLMeshUnsupportedFeatureError,
    SupportedDialect,
    normalize_dialect,
    normalize_physical_table_name,
    sha256_text,
    validate_contract_artifact,
    validate_model_semantics,
    validate_not_managed_or_internal_target,
    validate_rendered_sql_safety,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

SENTINEL_START_TS: Final[str] = '1970-01-02T03:04:05Z'
SENTINEL_START_DS: Final[str] = '1970-01-02'
SENTINEL_END_TS: Final[str] = '1970-01-03T04:05:06Z'
SENTINEL_END_DS: Final[str] = '1970-01-03'
SENTINEL_EXEC_TS: Final[str] = '1970-01-04T05:06:07Z'
SENTINEL_EXEC_DS: Final[str] = '1970-01-04'

_SENTINEL_REPLACEMENTS: Final[tuple[tuple[str, str], ...]] = (
    ('1970-01-02T03:04:05+00:00', '{{ start_ts }}'),
    (SENTINEL_START_TS, '{{ start_ts }}'),
    ('1970-01-02 03:04:05+00:00', '{{ start_ts }}'),
    ('1970-01-02 03:04:05', '{{ start_ts }}'),
    ('1970-01-03T04:05:06+00:00', '{{ end_ts }}'),
    (SENTINEL_END_TS, '{{ end_ts }}'),
    ('1970-01-03 04:05:06+00:00', '{{ end_ts }}'),
    ('1970-01-03 04:05:06', '{{ end_ts }}'),
    ('1970-01-04T05:06:07+00:00', '{{ execution_ts }}'),
    (SENTINEL_EXEC_TS, '{{ execution_ts }}'),
    ('1970-01-04 05:06:07+00:00', '{{ execution_ts }}'),
    ('1970-01-04 05:06:07', '{{ execution_ts }}'),
    (SENTINEL_START_DS, '{{ start_ds }}'),
    (SENTINEL_END_DS, '{{ end_ds }}'),
    (SENTINEL_EXEC_DS, '{{ execution_ds }}'),
)

_CANONICAL_INTERVAL_PARAMS: Final[tuple[str, ...]] = (
    'start_ds',
    'end_ds',
    'end_ds_inclusive',
    'start_ts',
    'end_ts',
    'execution_ds',
    'execution_ts',
)

_JINJA_IDENT_RE = re.compile(r'\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}')
_UNSAFE_FILENAME_RE = re.compile(r'[^A-Za-z0-9._-]+')
_HASH_SUFFIX_LEN: Final[int] = 8
_ARTIFACT_ID_HASH_LEN: Final[int] = 12
_CLI_ERROR_EXIT_CODE: Final[int] = 2

_UNAVAILABLE_MESSAGE: Final[str] = (
    'sqlmesh is a build/CI-only optional dependency and must NOT be installed on '
    'Airflow scheduler or workers. SQLMesh 0.237.0 pins sqlglot~=30.8.0 whereas '
    'AirSQL [analysis] requires sqlglot>=30.40.0 (isolated dependency lock required). '
    'Run the exporter in an isolated environment, for example: '
    'uv run --no-project --with "sqlmesh==0.237.0" '
    'python -m airsql.sqlmesh.exporter --project <path> --output <dir>'
)


class SQLMeshExporterUnavailableError(SQLMeshInteropError, ImportError):
    """Raised when the build/CI-only SQLMesh dependency is not importable."""

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or _UNAVAILABLE_MESSAGE)


@dataclass(frozen=True, slots=True, kw_only=True)
class SQLMeshExportOptions:
    """Options controlling build/CI SQLMesh contract export."""

    environment: str = 'prod'
    gateway: str | None = None
    airflow_conn_id: str | None = None
    bundle_name: str | None = None
    bundle_version: str | None = None
    git_sha: str | None = None
    selected_models: tuple[str, ...] = ()
    readonly_managed_relations: tuple[str | SQLMeshRelationRef, ...] = ()
    max_age_seconds: int | None = None
    expires_at: datetime | None = None
    write_sql_files: bool = True
    inline_sql: bool = False
    contract_filename: str = 'sqlmesh_contract.json'
    migrated_from_dbt: bool = False
    dbt_project_name: str | None = None
    generated_at: datetime | None = None
    artifact_id: str | None = None
    project_name: str | None = None


@dataclass(frozen=True, slots=True)
class ExportedSQLMeshContract:
    """Result of exporting a SQLMesh context/project into an AirSQL contract."""

    artifact: SQLMeshContractArtifact
    contract_path: Path
    sql_paths: Mapping[str, Path]
    contract_sha256: str


@dataclass(frozen=True, slots=True)
class _ContextMetadata:
    project_name: str
    gateway: str
    dialect: SupportedDialect
    default_catalog: str | None
    default_schema: str | None


@dataclass(frozen=True, slots=True)
class _ModelPayload:
    spec: SQLMeshModelSpec
    rendered_sql: str


def _import_sqlmesh_context() -> Any:  # noqa: ANN401
    """Lazily import ``sqlmesh.core.context.Context`` at build/CI export time."""
    try:
        module = importlib.import_module('sqlmesh.core.context')
        context_cls = module.Context
    except (ImportError, AttributeError) as exc:
        raise SQLMeshExporterUnavailableError() from exc
    return context_cls


def _safe_package_version(distribution_name: str) -> str | None:
    try:
        return package_version(distribution_name)
    except PackageNotFoundError:
        return None


def _extract_name_or_value(value: Any) -> str:  # noqa: ANN401
    current = value
    if hasattr(current, 'name') and not hasattr(current, '_value_'):
        current = current.name
    if hasattr(current, 'value'):
        current = current.value
    return str(current)


def _optional_str_attr(obj: Any, *names: str) -> str | None:  # noqa: ANN401
    for attr_name in names:
        value = getattr(obj, attr_name, None)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _extract_sequence_items(value: Any) -> tuple[str, ...]:  # noqa: ANN401
    if value is None:
        return ()
    if isinstance(value, Mapping):
        return tuple(sorted(str(key) for key in value))
    if isinstance(value, (str, bytes)):
        return (str(value),) if str(value).strip() else ()
    if isinstance(value, Iterable):
        items: list[str] = []
        for item in value:
            if item is not None:
                text = _extract_name_or_value(item)
                if text.strip():
                    items.append(text)
        return tuple(items)
    return ()


def _format_interval_date(value: Any) -> str | None:  # noqa: ANN401
    if value is None:
        return None
    if isinstance(value, datetime):
        target = (
            value.astimezone(UTC)
            if value.tzinfo is not None and value.utcoffset() is not None
            else value
        )
        if (target.hour, target.minute, target.second, target.microsecond) != (
            0,
            0,
            0,
            0,
        ) and target.tzinfo is UTC:
            return target.isoformat().replace('+00:00', 'Z')
        return target.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value.strip() or None if isinstance(value, str) else str(value)


def _sanitize_filename(model_name: str, used_stems: set[str]) -> str:
    cleaned = _UNSAFE_FILENAME_RE.sub('_', model_name.strip())
    while '..' in cleaned:
        cleaned = cleaned.replace('..', '_')
    cleaned = cleaned.strip('._-') or 'model'
    if cleaned not in used_stems:
        used_stems.add(cleaned)
        return cleaned
    suffix = sha256_text(model_name)[:_HASH_SUFFIX_LEN]
    candidate = f'{cleaned}_{suffix}'
    used_stems.add(candidate)
    return candidate


def _validate_contract_filename(contract_filename: str) -> str:
    stripped = contract_filename.strip()
    if (
        not stripped
        or stripped in {'.', '..'}
        or '/' in stripped
        or '\\' in stripped
        or Path(stripped).name != stripped
    ):
        raise SQLMeshContractError(
            f'Invalid contract_filename {contract_filename!r}; '
            'must be a plain filename without path separators.'
        )
    return stripped


def _extract_context_metadata(
    sqlmesh_context: Any,  # noqa: ANN401
    opts: SQLMeshExportOptions,
) -> _ContextMetadata:
    config = getattr(sqlmesh_context, 'config', None)
    project_name = (
        opts.project_name
        or _optional_str_attr(sqlmesh_context, 'project_name', 'project')
        or _optional_str_attr(config, 'project', 'project_name')
        or 'sqlmesh_project'
    )
    gateway = (
        opts.gateway
        or _optional_str_attr(sqlmesh_context, 'gateway', 'default_gateway')
        or _optional_str_attr(config, 'default_gateway', 'gateway')
        or 'default'
    )
    raw_dialect = (
        _optional_str_attr(sqlmesh_context, 'default_dialect', 'dialect')
        or _optional_str_attr(config, 'dialect', 'default_dialect')
        or 'postgres'
    )
    dialect = normalize_dialect(raw_dialect)
    default_catalog = _optional_str_attr(
        sqlmesh_context, 'default_catalog'
    ) or _optional_str_attr(config, 'default_catalog')
    default_schema = _optional_str_attr(
        sqlmesh_context, 'default_schema'
    ) or _optional_str_attr(config, 'default_schema')
    return _ContextMetadata(
        project_name=project_name,
        gateway=gateway,
        dialect=dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )


def _select_models(
    sqlmesh_context: Any,  # noqa: ANN401
    selected_models: tuple[str, ...],
) -> tuple[list[tuple[str, Any]], set[str]]:
    models = getattr(sqlmesh_context, 'models', None)
    if not isinstance(models, Mapping):
        raise SQLMeshContractError(
            "SQLMesh context must expose a 'models' mapping of name to model."
        )
    if selected_models:
        ordered_keys = list(dict.fromkeys(selected_models))
        missing = [key for key in ordered_keys if key not in models]
        if missing:
            raise SQLMeshContractError(
                f'Selected SQLMesh models were not found in context: {missing}.'
            )
    else:
        ordered_keys = sorted(str(key) for key in models)
    pairs = [(key, models[key]) for key in ordered_keys]
    selected_names = {_optional_str_attr(model, 'name') or key for key, model in pairs}
    return pairs, selected_names


def _coerce_readonly_managed_relation(
    entry: str | SQLMeshRelationRef,
    opts: SQLMeshExportOptions,
    ctx_meta: _ContextMetadata,
) -> SQLMeshRelationRef:
    if isinstance(entry, SQLMeshRelationRef):
        if entry.access != 'read_only':
            raise SQLMeshContractError(
                f"Read-only managed relation '{entry.name}' must have access='read_only'."
            )
        return (
            entry
            if entry.ownership == 'sqlmesh_managed'
            else replace(entry, ownership='sqlmesh_managed')
        )
    clean_name = str(entry).strip()
    if not clean_name:
        raise SQLMeshContractError(
            'readonly_managed_relations entries must be non-empty strings.'
        )
    return SQLMeshRelationRef(
        name=clean_name,
        physical_name=clean_name,
        ownership='sqlmesh_managed',
        access='read_only',
        gateway=ctx_meta.gateway,
        dialect=ctx_meta.dialect,
        managed_by_environment=opts.environment,
    )


def _build_readonly_managed_index(
    opts: SQLMeshExportOptions,
    ctx_meta: _ContextMetadata,
) -> tuple[dict[str, SQLMeshRelationRef], dict[str, SQLMeshRelationRef]]:
    by_key: dict[str, SQLMeshRelationRef] = {}
    relations_by_name: dict[str, SQLMeshRelationRef] = {}
    for entry in opts.readonly_managed_relations:
        rel = _coerce_readonly_managed_relation(entry, opts, ctx_meta)
        if rel.name in relations_by_name:
            raise SQLMeshContractError(
                f"Duplicate readonly_managed_relations entry for '{rel.name}'."
            )
        for alias in dict.fromkeys((
            normalize_physical_table_name(rel.name),
            normalize_physical_table_name(rel.physical_name),
        )):
            if not alias:
                raise SQLMeshContractError(
                    f"Read-only managed relation '{rel.name}' has an empty normalized alias."
                )
            if alias in by_key:
                raise SQLMeshContractError(
                    f"Conflicting readonly_managed_relations alias '{alias}' "
                    f"between '{by_key[alias].name}' and '{rel.name}'."
                )
            by_key[alias] = rel
        relations_by_name[rel.name] = rel
    return by_key, relations_by_name


def _invoke_render_query(model: Any, model_name: str) -> Any:  # noqa: ANN401
    render_fn = getattr(model, 'render_query', None)
    if not callable(render_fn):
        query_attr = getattr(model, 'query', None)
        if query_attr is not None:
            return query_attr
        raise SQLMeshContractError(
            f"Model '{model_name}' does not provide render_query()."
        )
    sentinel_kwargs = {
        'start': SENTINEL_START_TS,
        'end': SENTINEL_END_TS,
        'execution_time': SENTINEL_EXEC_TS,
    }
    try:
        sig = inspect.signature(render_fn)
    except (ValueError, TypeError):
        try:
            return render_fn(**sentinel_kwargs)
        except TypeError:
            return render_fn()
    has_varkw = any(
        param.kind is inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values()
    )
    accepted = (
        sentinel_kwargs
        if has_varkw
        else {k: v for k, v in sentinel_kwargs.items() if k in sig.parameters}
    )
    return render_fn(**accepted)


def _render_model_sql(
    model: Any,  # noqa: ANN401
    *,
    model_name: str,
    dialect: SupportedDialect,
) -> tuple[str, tuple[str, ...]]:
    query_obj = _invoke_render_query(model, model_name)
    raw_sql: str | None = None
    if isinstance(query_obj, str):
        raw_sql = query_obj
    elif callable(getattr(query_obj, 'sql', None)):
        sql_fn = query_obj.sql
        try:
            candidate = sql_fn(dialect=dialect)
        except TypeError:
            candidate = sql_fn()
        if isinstance(candidate, str):
            raw_sql = candidate
    elif query_obj is not None:
        raw_sql = str(query_obj)

    if raw_sql is None:
        raise SQLMeshContractError(
            f"Model '{model_name}' render_query() produced no SQL string."
        )
    rendered = raw_sql
    for token, replacement in _SENTINEL_REPLACEMENTS:
        rendered = rendered.replace(token, replacement)
    found_params = {match.group(1) for match in _JINJA_IDENT_RE.finditer(rendered)}
    used_params = tuple(
        param
        for param in _CANONICAL_INTERVAL_PARAMS
        if param in found_params and param in SUPPORTED_SQL_INTERVAL_PARAMS
    )
    return rendered, used_params


def _extract_model_language_and_kind(
    model: Any,  # noqa: ANN401
    model_name: str,
) -> tuple[str, str]:
    is_python = bool(getattr(model, 'is_python', False))
    raw_language = getattr(model, 'language', None)
    language = (
        _extract_name_or_value(raw_language).strip().lower()
        if raw_language is not None
        else 'sql'
    )
    if is_python or language == 'python':
        raise SQLMeshUnsupportedFeatureError(
            'Python SQLMesh models are not supported in AirSQL execution.',
            feature_code='unsupported_language',
            model_name=model_name,
            remediation='Only SQL FULL models are supported.',
        )
    raw_kind = getattr(model, 'kind', None)
    kind = (
        _extract_name_or_value(raw_kind).strip().upper() if raw_kind is not None else ''
    )
    if kind != 'FULL':
        raise SQLMeshUnsupportedFeatureError(
            f'Unsupported model kind {kind!r}.',
            feature_code='unsupported_model_kind',
            model_name=model_name,
            remediation="Export models with kind 'FULL'.",
        )
    return language, kind


def _extract_model_columns(model: Any) -> Mapping[str, str]:  # noqa: ANN401
    cols = getattr(model, 'columns_to_types', None)
    if not isinstance(cols, Mapping):
        cols = getattr(model, 'columns', None)
    if isinstance(cols, Mapping):
        return MappingProxyType({str(k): str(v) for k, v in cols.items()})
    return MappingProxyType({})


def _extract_model_interval(
    model: Any,  # noqa: ANN401
    sql_interval_params: tuple[str, ...],
) -> SQLMeshIntervalSpec | None:
    raw_unit = getattr(model, 'interval_unit', None)
    unit = (
        _extract_name_or_value(raw_unit).strip().lower()
        if raw_unit is not None
        else None
    )
    raw_cron = getattr(model, 'cron', None)
    cron = str(raw_cron).strip() if raw_cron is not None else None
    cron = cron or None
    start_date = _format_interval_date(
        getattr(model, 'start', None) or getattr(model, 'start_date', None)
    )
    end_date = _format_interval_date(
        getattr(model, 'end', None) or getattr(model, 'end_date', None)
    )
    if any(
        item is not None and item != ()
        for item in (unit, cron, start_date, end_date, sql_interval_params)
    ):
        return SQLMeshIntervalSpec(
            unit=cast("Literal['hour', 'day', 'month'] | None", unit),
            cron=cron,
            start_date=start_date,
            end_date=end_date,
            sql_interval_params=sql_interval_params,
        )
    return None


def _partition_dependencies(
    model: Any,  # noqa: ANN401
    *,
    selected_names: set[str],
    managed_index: Mapping[str, SQLMeshRelationRef],
    relations_by_name: dict[str, SQLMeshRelationRef],
    gateway: str,
    dialect: SupportedDialect,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    raw_deps = _extract_sequence_items(getattr(model, 'depends_on', ()))
    internal_deps: list[str] = []
    sources: list[str] = []
    for dep in sorted(dict.fromkeys(raw_deps)):
        if dep in selected_names:
            internal_deps.append(dep)
            continue
        norm_dep = normalize_physical_table_name(dep)
        managed_ref = managed_index.get(norm_dep)
        if managed_ref is not None:
            sources.append(managed_ref.name)
            relations_by_name.setdefault(managed_ref.name, managed_ref)
            continue
        sources.append(dep)
        existing = relations_by_name.get(dep)
        if existing is not None and existing.ownership != 'external_source':
            raise SQLMeshContractError(
                f"Dependency '{dep}' conflicts with existing relation "
                f"ownership '{existing.ownership}'."
            )
        if existing is None:
            relations_by_name[dep] = SQLMeshRelationRef(
                name=dep,
                physical_name=dep,
                ownership='external_source',
                access='read_only',
                gateway=gateway,
                dialect=dialect,
            )
    return tuple(internal_deps), tuple(dict.fromkeys(sources))


def _build_model_payload(
    key: str,
    model: Any,  # noqa: ANN401
    *,
    ctx_meta: _ContextMetadata,
    opts: SQLMeshExportOptions,
    selected_names: set[str],
    managed_index: Mapping[str, SQLMeshRelationRef],
    relations_by_name: dict[str, SQLMeshRelationRef],
    used_stems: set[str],
) -> _ModelPayload:
    name = _optional_str_attr(model, 'name') or key
    physical_name = _optional_str_attr(model, 'physical_name', 'fqn') or name
    managed_tables = [
        rel.physical_name
        for rel in relations_by_name.values()
        if rel.ownership == 'sqlmesh_managed'
    ]
    validate_not_managed_or_internal_target(
        physical_name, managed_tables, model_name=name
    )
    language, kind = _extract_model_language_and_kind(model, name)
    raw_dialect = _optional_str_attr(model, 'dialect') or ctx_meta.dialect
    dialect = normalize_dialect(raw_dialect, model_name=name)
    rendered_sql, sql_interval_params = _render_model_sql(
        model, model_name=name, dialect=dialect
    )
    validate_rendered_sql_safety(
        rendered_sql, model_name=name, allowed_params=sql_interval_params
    )
    internal_deps, sources = _partition_dependencies(
        model,
        selected_names=selected_names,
        managed_index=managed_index,
        relations_by_name=relations_by_name,
        gateway=ctx_meta.gateway,
        dialect=dialect,
    )
    interval = _extract_model_interval(model, sql_interval_params)
    sql_path = (
        f'rendered/{_sanitize_filename(name, used_stems)}.sql'
        if opts.write_sql_files
        else None
    )
    inline_text = (
        rendered_sql if (opts.inline_sql or not opts.write_sql_files) else None
    )
    spec = SQLMeshModelSpec(
        name=name,
        physical_name=physical_name,
        kind=kind,
        language=language,
        ownership='airsql_owned',
        gateway=ctx_meta.gateway,
        dialect=dialect,
        project=_optional_str_attr(model, 'project'),
        location=_optional_str_attr(model, 'location'),
        rendered_sql=inline_text,
        rendered_sql_path=sql_path,
        rendered_sql_sha256=sha256_text(rendered_sql),
        depends_on=internal_deps,
        sources=sources,
        interval=interval,
        audits=_extract_sequence_items(getattr(model, 'audits', ())),
        macros=_extract_sequence_items(getattr(model, 'macros', ())),
        pre_statements=_extract_sequence_items(getattr(model, 'pre_statements', ())),
        post_statements=_extract_sequence_items(getattr(model, 'post_statements', ())),
        python_env_keys=_extract_sequence_items(getattr(model, 'python_env', None)),
        description=_optional_str_attr(model, 'description'),
        columns=_extract_model_columns(model),
    )
    validate_model_semantics(spec)
    return _ModelPayload(spec=spec, rendered_sql=rendered_sql)


def _ensure_dir_tracked(directory: Path, created_dirs: list[Path]) -> None:
    missing: list[Path] = []
    current = directory
    while not current.exists():
        missing.append(current)
        parent = current.parent
        if parent == current:
            break
        current = parent
    for path in reversed(missing):
        try:
            path.mkdir(exist_ok=False)
        except FileExistsError:
            if not path.is_dir():
                raise
        else:
            created_dirs.append(path)


def _cleanup_staged_files(
    staged_files: Sequence[tuple[Path, Path]],
    created_dirs: Sequence[Path],
) -> None:
    for tmp_path, _ in staged_files:
        with suppress(OSError):
            tmp_path.unlink(missing_ok=True)
    for dir_path in reversed(created_dirs):
        with suppress(OSError):
            dir_path.rmdir()


def _replace_with_backup(
    staged_files: Sequence[tuple[Path, Path]],
    applied: list[tuple[Path, Path | None]],
) -> None:
    for tmp_path, target_path in staged_files:
        if target_path.exists():
            backup_path = target_path.with_name(
                f'{target_path.name}.airsql-bak-{uuid.uuid4().hex}'
            )
            target_path.replace(backup_path)
            applied.append((target_path, backup_path))
        else:
            applied.append((target_path, None))
        tmp_path.replace(target_path)


def _rollback_replacements(applied: Sequence[tuple[Path, Path | None]]) -> None:
    for target_path, backup_path in reversed(applied):
        with suppress(OSError):
            if backup_path is not None and backup_path.exists():
                backup_path.replace(target_path)
            else:
                target_path.unlink(missing_ok=True)


def _cleanup_backups(applied: Sequence[tuple[Path, Path | None]]) -> None:
    for _, backup_path in applied:
        if backup_path is not None:
            with suppress(OSError):
                backup_path.unlink(missing_ok=True)


def _stage_export_files(
    write_items: Sequence[tuple[Path, str]],
    created_dirs: list[Path],
    staged_files: list[tuple[Path, Path]],
) -> None:
    for target_path, content in write_items:
        _ensure_dir_tracked(target_path.parent, created_dirs)
        tmp_path = target_path.with_name(
            f'{target_path.name}.airsql-tmp-{uuid.uuid4().hex}'
        )
        staged_files.append((tmp_path, target_path))
        tmp_path.write_text(content, encoding='utf-8')


def _write_exported_files(
    artifact: SQLMeshContractArtifact,
    payloads: list[_ModelPayload],
    output_dir: Path,
    contract_filename: str,
    *,
    write_sql_files: bool,
) -> tuple[Path, dict[str, Path], str]:
    resolved_output = output_dir.resolve()
    resolved_contract = (resolved_output / contract_filename).resolve()
    if not resolved_contract.is_relative_to(resolved_output):
        raise SQLMeshContractError(
            f"Contract path '{resolved_contract}' escapes output directory '{resolved_output}'."
        )
    sql_targets: list[tuple[str, Path, str]] = []
    if write_sql_files:
        for payload in payloads:
            rel_path = payload.spec.rendered_sql_path
            if rel_path is None:
                continue
            target_path = (resolved_output / rel_path).resolve()
            if not target_path.is_relative_to(resolved_output):
                raise SQLMeshContractError(
                    f"Model '{payload.spec.name}' SQL path '{target_path}' escapes output directory."
                )
            sql_targets.append((payload.spec.name, target_path, payload.rendered_sql))

    contract_text = artifact.to_json() + '\n'
    write_items: list[tuple[Path, str]] = [
        (target_path, sql_text) for _, target_path, sql_text in sql_targets
    ]
    write_items.append((resolved_contract, contract_text))

    created_dirs: list[Path] = []
    staged_files: list[tuple[Path, Path]] = []
    applied: list[tuple[Path, Path | None]] = []
    try:
        _ensure_dir_tracked(resolved_output, created_dirs)
        _stage_export_files(write_items, created_dirs, staged_files)
        _replace_with_backup(staged_files, applied)
    except BaseException:
        _rollback_replacements(applied)
        _cleanup_staged_files(staged_files, created_dirs)
        raise
    _cleanup_backups(applied)

    sql_paths = {model_name: target_path for model_name, target_path, _ in sql_targets}
    return resolved_contract, sql_paths, sha256_text(contract_text)


def export_sqlmesh_context(
    sqlmesh_context: Any,  # noqa: ANN401
    output_dir: str | Path,
    *,
    options: SQLMeshExportOptions | None = None,
) -> ExportedSQLMeshContract:
    """Export an already-loaded SQLMesh context into a validated AirSQL contract."""
    opts = options or SQLMeshExportOptions()
    contract_filename = _validate_contract_filename(opts.contract_filename)
    ctx_meta = _extract_context_metadata(sqlmesh_context, opts)
    selected_pairs, selected_names = _select_models(
        sqlmesh_context, opts.selected_models
    )
    managed_index, relations_by_name = _build_readonly_managed_index(opts, ctx_meta)
    used_stems: set[str] = set()
    payloads = [
        _build_model_payload(
            key,
            model,
            ctx_meta=ctx_meta,
            opts=opts,
            selected_names=selected_names,
            managed_index=managed_index,
            relations_by_name=relations_by_name,
            used_stems=used_stems,
        )
        for key, model in selected_pairs
    ]
    generated_at = opts.generated_at or datetime.now(UTC)
    artifact_id = (
        opts.artifact_id
        or f'{ctx_meta.project_name}-{opts.environment}-{uuid.uuid4().hex[:_ARTIFACT_ID_HASH_LEN]}'
    )
    artifact = SQLMeshContractArtifact(
        contract_version=CONTRACT_VERSION,
        artifact_id=artifact_id,
        generated_at=generated_at,
        source_metadata=SQLMeshSourceMetadata(
            project_name=ctx_meta.project_name,
            sqlmesh_version=_safe_package_version('sqlmesh'),
            sqlglot_version=_safe_package_version('sqlglot'),
            git_sha=opts.git_sha,
            migrated_from_dbt=opts.migrated_from_dbt,
            dbt_project_name=opts.dbt_project_name,
        ),
        environment=SQLMeshEnvironment(
            name=opts.environment,
            gateway=ctx_meta.gateway,
            dialect=ctx_meta.dialect,
            default_catalog=ctx_meta.default_catalog,
            default_schema=ctx_meta.default_schema,
            airflow_conn_id=opts.airflow_conn_id,
        ),
        ownership=SQLMeshOwnershipPolicy(),
        relations=tuple(relations_by_name[name] for name in sorted(relations_by_name)),
        models=tuple(payload.spec for payload in payloads),
        expires_at=opts.expires_at,
        max_age_seconds=opts.max_age_seconds,
        bundle_name=opts.bundle_name,
        bundle_version=opts.bundle_version,
    )
    validate_contract_artifact(artifact)
    contract_path, sql_paths, contract_sha256 = _write_exported_files(
        artifact,
        payloads,
        Path(output_dir),
        contract_filename,
        write_sql_files=opts.write_sql_files,
    )
    return ExportedSQLMeshContract(
        artifact=artifact,
        contract_path=contract_path,
        sql_paths=MappingProxyType(sql_paths),
        contract_sha256=contract_sha256,
    )


def export_sqlmesh_project(
    project_path: str | Path,
    output_dir: str | Path,
    *,
    options: SQLMeshExportOptions | None = None,
) -> ExportedSQLMeshContract:
    """Lazily import SQLMesh, load ``project_path``, and export its AirSQL contract."""
    opts = options or SQLMeshExportOptions()
    context_cls = _import_sqlmesh_context()
    context = context_cls(paths=str(project_path), gateway=opts.gateway)
    return export_sqlmesh_context(context, output_dir, options=opts)


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='python -m airsql.sqlmesh.exporter',
        description='Export a SQLMesh project to an AirSQL interoperability contract.',
    )
    parser.add_argument('--project', required=True, help='Path to the SQLMesh project.')
    parser.add_argument(
        '--output', required=True, help='Output directory for contract.'
    )
    parser.add_argument('--environment', default='prod', help='Target environment.')
    parser.add_argument('--gateway', default=None, help='SQLMesh gateway name.')
    parser.add_argument(
        '--airflow-conn-id', default=None, help='Airflow connection ID.'
    )
    parser.add_argument('--bundle-name', default=None, help='Bundle name metadata.')
    parser.add_argument('--bundle-version', default=None, help='Bundle version.')
    parser.add_argument('--git-sha', default=None, help='Source Git commit SHA.')
    parser.add_argument(
        '--model',
        action='append',
        default=[],
        help='Model name to export (repeatable).',
    )
    parser.add_argument(
        '--readonly-managed',
        action='append',
        default=[],
        help='SQLMesh-managed relation exposed as read-only (repeatable).',
    )
    parser.add_argument(
        '--max-age-seconds',
        type=int,
        default=None,
        help='Maximum contract age in seconds.',
    )
    parser.add_argument(
        '--inline-sql',
        action='store_true',
        help='Include rendered_sql inline inside the JSON contract.',
    )
    parser.add_argument(
        '--no-write-sql-files',
        action='store_true',
        help='Do not write rendered/*.sql files (implies inline SQL).',
    )
    parser.add_argument(
        '--contract-filename',
        default='sqlmesh_contract.json',
        help='Output JSON contract filename.',
    )
    parser.add_argument(
        '--migrated-from-dbt',
        action='store_true',
        help='Mark contract as migrated from dbt.',
    )
    parser.add_argument(
        '--dbt-project-name',
        default=None,
        help='Original dbt project name when migrated from dbt.',
    )
    return parser


def exporter_main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for exporting a SQLMesh project contract."""
    parser = _build_cli_parser()
    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
        options = SQLMeshExportOptions(
            environment=args.environment,
            gateway=args.gateway,
            airflow_conn_id=args.airflow_conn_id,
            bundle_name=args.bundle_name,
            bundle_version=args.bundle_version,
            git_sha=args.git_sha,
            selected_models=tuple(args.model),
            readonly_managed_relations=tuple(args.readonly_managed),
            max_age_seconds=args.max_age_seconds,
            write_sql_files=not args.no_write_sql_files,
            inline_sql=args.inline_sql,
            contract_filename=args.contract_filename,
            migrated_from_dbt=args.migrated_from_dbt,
            dbt_project_name=args.dbt_project_name,
        )
        exported = export_sqlmesh_project(args.project, args.output, options=options)
    except SystemExit as exc:
        code = exc.code
        return code if isinstance(code, int) else _CLI_ERROR_EXIT_CODE
    except (SQLMeshInteropError, OSError, ValueError) as exc:
        payload = {'error': type(exc).__name__, 'message': str(exc)}
        sys.stderr.write(json.dumps(payload) + '\n')
        return _CLI_ERROR_EXIT_CODE

    summary = {
        'contract_path': str(exported.contract_path),
        'contract_sha256': exported.contract_sha256,
        'artifact_id': exported.artifact.artifact_id,
        'model_count': len(exported.artifact.models),
        'relation_count': len(exported.artifact.relations),
        'sql_files': {k: str(v) for k, v in exported.sql_paths.items()},
    }
    sys.stdout.write(json.dumps(summary, indent=2) + '\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(exporter_main())
