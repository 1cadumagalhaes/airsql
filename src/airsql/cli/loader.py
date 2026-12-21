"""Pure offline static SQL, schema snapshot, and definition loader.

Never imports, executes, compiles, or evaluates user-supplied Python files.
Optional heavy modules (``yaml``, ``sqlglot``-adjacent planner modules) are
imported lazily only when explicitly needed.
"""

from __future__ import annotations

import json
import re
import sys
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol

from pydantic import ValidationError

from airsql.cli.exit_codes import CLIMissingExtraError, CLIUsageError
from airsql.planner.capabilities import (
    CapabilityState,
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    RelationKind,
    StagingRoute,
    TransferRouteKind,
    WriteModeKind,
    write_mode_kind,
)
from airsql.planner.fingerprint import compute_definition_identity
from airsql.planner.policies import BoundedLocalPolicy, MovementMode, PlannerPolicy
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Sequence

    from airsql.planner.dialect import DialectTranslationPolicy
    from airsql.planner.pushdown import PushdownOptions, TableStatistics

_FORBIDDEN_PYTHON_SUFFIXES: Final[frozenset[str]] = frozenset({'.py', '.pyc', '.pyo'})
_PYTHON_FORBIDDEN_HINT: Final[str] = (
    'Export static SQL (.sql) or static JSON/TOML/YAML definitions '
    'instead of Python DAG files.'
)
_YAML_MISSING_HINT: Final[str] = 'Install PyYAML or use JSON/TOML static files.'
_UNKNOWN_COL_TYPE: Final[str] = 'UNKNOWN'
_MAX_SCHEMA_NESTING_DEPTH: Final[int] = 2
_TOML_LOCATION_RE: Final[re.Pattern[str]] = re.compile(
    r'\(at line (\d+), column (\d+)\)'
)

_EXPORTED_DEF_KEYS: Final[frozenset[str]] = frozenset({
    'operation',
    'provider',
    'source_conn',
    'inputs',
    'output',
    'write_mode',
    'policy',
    'timestamp_column',
    'as_dict',
    'parameter_names',
    'named_sources',
    'execution_engine',
    'authored_dialect',
    'execution_dialect',
})

_SIMPLE_WRITE_MODE_TYPES: Final[dict[str, WriteModeKind]] = {
    'Append': WriteModeKind.APPEND,
    'LoadAppend': WriteModeKind.APPEND,
    'LoadReaderSafeReplace': WriteModeKind.READER_SAFE_REPLACE,
    'FailIfExists': WriteModeKind.FAIL_IF_EXISTS,
    'Merge': WriteModeKind.MERGE,
    'LoadUpsert': WriteModeKind.MERGE,
    'DeleteInsert': WriteModeKind.DELETE_INSERT,
    'LoadDeleteInsert': WriteModeKind.DELETE_INSERT,
    'LoadPartitionSwap': WriteModeKind.PARTITION_SWAP,
    'ExecuteDDL': WriteModeKind.EXECUTE_DDL,
}

_STATS_KEYS: Final[frozenset[str]] = frozenset({
    'row_count',
    'total_bytes',
    'column_bytes',
})
_TABLE_WRAPPER_KEYS: Final[frozenset[str]] = frozenset({'columns', 'stats'})
_LIST_TABLE_KEYS: Final[frozenset[str]] = frozenset({
    'table',
    'name',
    'columns',
    'stats',
})
_PLANNER_POLICY_BOOL_KEYS: Final[frozenset[str]] = frozenset({
    'allow_cross_region',
    'require_known_region',
    'allow_federation',
    'allow_direct_streaming',
    'allow_staging',
    'require_same_region_staging',
    'allow_movement_on_dry_run',
    'require_verified_provider',
})
_PLANNER_POLICY_KEYS: Final[frozenset[str]] = _PLANNER_POLICY_BOOL_KEYS | frozenset({
    'movement',
    'bounded_local',
    'preferred_routes',
})
_BOUNDED_LOCAL_KEYS: Final[frozenset[str]] = frozenset({
    'enabled',
    'max_rows',
    'max_bytes',
    'require_known_estimate',
})
_DIALECT_POLICY_KEYS: Final[frozenset[str]] = frozenset({
    'preserve_native',
    'allow_proven_translation',
    'require_explicit_null_ordering',
    'allow_text_equality',
})
_PUSHDOWN_OPTIONS_KEYS: Final[frozenset[str]] = frozenset({
    'enable_projection_pruning',
    'enable_predicate_pushdown',
    'dialect_policy',
    'default_catalog',
    'default_schema',
})
_CONNECTOR_CAPS_KEYS: Final[frozenset[str]] = frozenset({
    'conn_id',
    'engine',
    'connector_type',
    'relation_kind',
    'instance_key',
    'region',
    'provider_available',
    'read_only',
    'write_mode_overrides',
    'route_overrides',
    'feature_overrides',
    'staging_routes',
    'federation_mappings',
    'remote_facts_resolved',
    'remote_fact_source',
})
_STAGING_ROUTE_KEYS: Final[frozenset[str]] = frozenset({
    'bucket',
    'scheme',
    'region',
    'formats',
    'conn_id',
})
_FEDERATION_MAPPING_KEYS: Final[frozenset[str]] = frozenset({
    'source_conn_id',
    'target_conn_id',
    'federation_conn_id',
    'mechanism',
    'region',
    'approved',
    'read_only',
})
_STAGING_MAPPING_KEYS: Final[frozenset[str]] = frozenset({
    'staging_table',
    'source_table',
    'binding_name',
    'source_dialect',
    'extract_sql',
    'projected_columns',
    'column_mapping',
    'mode',
})
_STAGING_MAPPING_VALUE_KEYS: Final[frozenset[str]] = _STAGING_MAPPING_KEYS - {
    'staging_table'
}
_STAGED_SOURCE_IGNORED_KEYS: Final[frozenset[str]] = frozenset({
    'execution_dialect',
    'pushed_predicates',
    'pushed_at_extract',
    'selected_route',
    'selected_strategy',
    'staging_route',
    'rows_staged',
    'bytes_staged',
})
_STAGED_SOURCE_KEYS: Final[frozenset[str]] = (
    _STAGING_MAPPING_KEYS | _STAGED_SOURCE_IGNORED_KEYS
)


class _ItemParser[T](Protocol):
    def __call__(self, raw: object, *, label: str) -> T: ...


@dataclass(frozen=True, slots=True, kw_only=True)
class LoadedSchemaSnapshot:
    """Normalized offline schema snapshot loaded from static files."""

    schemas: dict[str, dict[str, str]] = field(default_factory=dict)
    dialect: str | None = None
    default_catalog: str | None = None
    default_schema: str | None = None
    source_stats: dict[str, TableStatistics] = field(default_factory=dict)
    table_keys: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class LoadedStagingMapping:
    """Normalized offline staging-to-logical table mapping."""

    staging_table: str | Table
    source_table: str | Table
    binding_name: str | None = None
    source_dialect: str | None = None
    extract_sql: str | None = None
    projected_columns: tuple[str, ...] = ()
    column_mapping: dict[str, str] | None = None
    mode: Literal['staged', 'federated', 'native'] = 'staged'


@dataclass(frozen=True, slots=True, kw_only=True)
class LoadedDefinition:
    """Normalized offline transformation or cross-engine definition."""

    sql: str | None = None
    sql_status: Literal['static', 'file', 'callable', 'missing'] = 'missing'
    unresolved_reason: str | None = None
    has_templates: bool = False
    sources: dict[str, Table] = field(default_factory=dict)
    destination: Table | None = None
    execution_engine: str | ConnectorCapabilities | None = None
    authored_dialect: str | None = None
    execution_dialect: str | None = None
    write_mode: WriteModeKind | None = None
    schemas: dict[str, dict[str, str]] = field(default_factory=dict)
    source_stats: dict[str, TableStatistics] = field(default_factory=dict)
    endpoint_capabilities: dict[str, ConnectorCapabilities] = field(
        default_factory=dict
    )
    staging_routes: tuple[StagingRoute, ...] = ()
    staging_mappings: tuple[LoadedStagingMapping, ...] = ()
    federation_mappings: tuple[FederationMapping, ...] = ()
    planner_policy: PlannerPolicy | None = None
    dialect_policy: DialectTranslationPolicy | None = None
    pushdown_options: PushdownOptions | None = None
    dry_run: bool = False
    strict_dialect: bool = False
    definition_digest: str | None = None
    has_cross_engine_spec: bool = False
    default_catalog: str | None = None
    default_schema: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class _CrossEngineExtras:
    schemas: dict[str, dict[str, str]]
    source_stats: dict[str, TableStatistics]
    endpoint_capabilities: dict[str, ConnectorCapabilities]
    staging_routes: tuple[StagingRoute, ...]
    staging_mappings: tuple[LoadedStagingMapping, ...]
    federation_mappings: tuple[FederationMapping, ...]
    planner_policy: PlannerPolicy | None
    dialect_policy: DialectTranslationPolicy | None
    pushdown_options: PushdownOptions | None
    strict_dialect: bool
    default_catalog: str | None
    default_schema: str | None


@dataclass(frozen=True, slots=True, kw_only=True)
class _ResolvedSQL:
    sql: str | None
    status: Literal['static', 'file', 'callable', 'missing']
    unresolved_reason: str | None = None
    has_templates: bool = False


def reject_python_path(path: Path) -> None:
    """Reject Python source or bytecode paths before reading them."""
    if path.suffix.lower() in _FORBIDDEN_PYTHON_SUFFIXES:
        raise CLIUsageError(
            f'Refusing to read Python file offline: {path}',
            code='python_execution_forbidden',
            hint=_PYTHON_FORBIDDEN_HINT,
        )


def _has_sql_templates(text: str) -> bool:
    return '{{' in text or '{%' in text


def _read_utf8_text(path: Path, *, label: str) -> str:
    reject_python_path(path)
    try:
        return path.read_text(encoding='utf-8')
    except OSError as exc:
        raise CLIUsageError(
            f'Could not read {label} {path}: {exc}',
            code='file_read_error',
        ) from exc
    except UnicodeDecodeError as exc:
        raise CLIUsageError(
            f'{label.capitalize()} {path} is not valid UTF-8: {exc}',
            code='invalid_encoding',
        ) from exc


def _parse_yaml_text(text: str, path: Path) -> object:
    try:
        import yaml  # noqa: PLC0415
    except ModuleNotFoundError as exc:
        if exc.name == 'yaml':
            raise CLIMissingExtraError(
                'PyYAML is required to load YAML files.',
                code='missing_yaml_dependency',
                hint=_YAML_MISSING_HINT,
            ) from exc
        raise
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as exc:
        mark = getattr(exc, 'problem_mark', None)
        line = getattr(mark, 'line', None)
        column = getattr(mark, 'column', None)
        location = (
            f' (line {line + 1}, column {column + 1})'
            if isinstance(line, int)
            and not isinstance(line, bool)
            and isinstance(column, int)
            and not isinstance(column, bool)
            else ''
        )
        raise CLIUsageError(
            f'Invalid YAML in {path}: {type(exc).__name__}{location}',
            code='parse_error',
        ) from exc


def _parse_structured_text(text: str, path: Path) -> object:
    suffix = path.suffix.lower()
    if suffix == '.json':
        try:
            return json.loads(text)
        except json.JSONDecodeError as exc:
            raise CLIUsageError(
                f'Invalid JSON in {path}: {exc.msg} (line {exc.lineno}, column {exc.colno})',
                code='parse_error',
            ) from exc
    if suffix == '.toml':
        try:
            return tomllib.loads(text)
        except tomllib.TOMLDecodeError as exc:
            match = _TOML_LOCATION_RE.search(str(exc))
            location = (
                f' (line {match.group(1)}, column {match.group(2)})'
                if match is not None
                else ''
            )
            raise CLIUsageError(
                f'Invalid TOML in {path}: {type(exc).__name__}{location}',
                code='parse_error',
            ) from exc
    if suffix in {'.yaml', '.yml'}:
        return _parse_yaml_text(text, path)
    raise CLIUsageError(
        f'Unsupported file format {suffix!r} for {path}; expected .json, .toml, .yaml, or .yml.',
        code='unsupported_file_format',
    )


def _load_structured_mapping(path: Path, *, label: str) -> dict[str, Any]:
    reject_python_path(path)
    suffix = path.suffix.lower()
    if suffix not in {'.json', '.toml', '.yaml', '.yml'}:
        raise CLIUsageError(
            f'Unsupported file format {suffix!r} for {path}; expected .json, .toml, .yaml, or .yml.',
            code='unsupported_file_format',
        )
    text = _read_utf8_text(path, label=label)
    parsed = _parse_structured_text(text, path)
    if not isinstance(parsed, Mapping):
        raise CLIUsageError(
            f'Root of {label} {path} must be a mapping.',
            code='invalid_structure',
        )
    return {str(key): value for key, value in parsed.items()}


def load_sql_text(
    *,
    sql: str | None,
    sql_file: Path | None,
    stdin_text: str | None = None,
) -> tuple[str | None, bool]:
    """Load static SQL from inline text, a file path, or stdin (``-``)."""
    if sql is not None and sql_file is not None:
        raise CLIUsageError(
            'Provide either --sql or --sql-file, not both.',
            code='conflicting_sql_inputs',
        )
    if sql is not None:
        return sql, _has_sql_templates(sql)
    if sql_file is None:
        return None, False
    if sql_file == Path('-'):
        text = sys.stdin.read() if stdin_text is None else stdin_text
        return text, _has_sql_templates(text)
    text = _read_utf8_text(sql_file, label='SQL file')
    return text, _has_sql_templates(text)


def _require_str(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CLIUsageError(
            f'{label} must be a non-empty string.',
            code='invalid_structure',
        )
    return value


def _require_opt_str(value: object, *, label: str) -> str | None:
    if value is None:
        return None
    return _require_str(value, label=label)


def _require_bool(value: object, *, label: str, default: bool) -> bool:
    if value is None:
        return default
    if not isinstance(value, bool):
        raise CLIUsageError(
            f'{label} must be a boolean.',
            code='invalid_structure',
        )
    return value


def _check_allowed_keys(
    raw: Mapping[str, Any],
    allowed: frozenset[str],
    *,
    label: str,
) -> None:
    unknown = sorted(set(raw) - allowed)
    if unknown:
        joined = ', '.join(unknown)
        raise CLIUsageError(
            f'Unknown key(s) in {label}: {joined}.',
            code='invalid_structure',
        )


def _parse_table_stats(raw: object, *, label: str) -> TableStatistics:
    from airsql.planner.pushdown import TableStatistics  # noqa: PLC0415

    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            f'{label} must be a mapping.',
            code='invalid_structure',
        )
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(normalized, _STATS_KEYS, label=label)
    column_bytes_raw = normalized.get('column_bytes', {})
    if not isinstance(column_bytes_raw, Mapping):
        raise CLIUsageError(
            f'{label}.column_bytes must be a mapping.',
            code='invalid_structure',
        )
    try:
        return TableStatistics(
            row_count=normalized.get('row_count'),
            total_bytes=normalized.get('total_bytes'),
            column_bytes=column_bytes_raw,
        )
    except (ValueError, TypeError) as exc:
        raise CLIUsageError(
            f'Invalid statistics in {label}: {exc}',
            code='invalid_structure',
        ) from exc


def _parse_stats_mapping(raw: object, *, label: str) -> dict[str, TableStatistics]:
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            f'{label} must be a mapping of table keys to stats.',
            code='invalid_structure',
        )
    out: dict[str, TableStatistics] = {}
    for key, value in raw.items():
        table_key = _require_str(key, label=f'{label} key')
        out[table_key] = _parse_table_stats(value, label=f'{label}.{table_key}')
    return out


def _parse_column_dict_entry(entry: object, *, label: str) -> tuple[str, str]:
    if isinstance(entry, str):
        return _require_str(entry, label=label), _UNKNOWN_COL_TYPE
    if not isinstance(entry, Mapping):
        raise CLIUsageError(
            f'{label} must be a column name string or mapping.',
            code='invalid_schema_column',
        )
    name = _require_str(entry.get('name'), label=f'{label}.name')
    col_type_raw = entry.get('type')
    if col_type_raw is None:
        col_type_raw = entry.get('raw_type')
    if col_type_raw is None:
        return name, _UNKNOWN_COL_TYPE
    if not isinstance(col_type_raw, str) or not col_type_raw.strip():
        raise CLIUsageError(
            f'{label} type for column {name!r} must be a non-empty string.',
            code='invalid_schema_column',
        )
    return name, col_type_raw


def _normalize_columns(raw: object, *, label: str) -> dict[str, str]:
    if isinstance(raw, list):
        cols: dict[str, str] = {}
        for idx, item in enumerate(raw):
            name, col_type = _parse_column_dict_entry(item, label=f'{label}[{idx}]')
            cols[name] = col_type
        return cols
    if isinstance(raw, Mapping):
        cols = {}
        for key, value in raw.items():
            name = _require_str(key, label=f'{label} column name')
            if not isinstance(value, str) or not value.strip():
                raise CLIUsageError(
                    f'Column type for {label}.{name} must be a non-empty string.',
                    code='invalid_schema_column',
                )
            cols[name] = value
        return cols
    raise CLIUsageError(
        f'Columns for {label} must be a mapping or list.',
        code='invalid_schema_column',
    )


def _is_table_wrapper(value: object) -> bool:
    if not isinstance(value, Mapping):
        return False
    keys = {str(key) for key in value}
    if 'columns' not in keys or not (keys <= _TABLE_WRAPPER_KEYS):
        return False
    if 'stats' in value and not isinstance(value['stats'], Mapping):
        return False
    columns = value['columns']
    if isinstance(columns, list):
        return True
    return isinstance(columns, Mapping) and all(
        isinstance(col_type, str) for col_type in columns.values()
    )


def _is_nested_namespace(value: Mapping[Any, Any]) -> bool:
    return bool(value) and all(
        isinstance(item, (Mapping, list)) for item in value.values()
    )


def _store_wrapped_table(
    table_key: str,
    wrapper: Mapping[Any, Any],
    schemas: dict[str, dict[str, str]],
    stats: dict[str, TableStatistics],
) -> None:
    schemas[table_key] = _normalize_columns(wrapper['columns'], label=table_key)
    if 'stats' in wrapper and wrapper['stats'] is not None:
        stats[table_key] = _parse_table_stats(
            wrapper['stats'], label=f'{table_key}.stats'
        )


def _collect_mapping_tables(
    mapping: Mapping[Any, Any],
    *,
    prefix: str,
    depth: int,
    schemas: dict[str, dict[str, str]],
    stats: dict[str, TableStatistics],
) -> None:
    if depth > _MAX_SCHEMA_NESTING_DEPTH:
        raise CLIUsageError(
            f'Schema nesting exceeds 3 levels at {prefix!r}.',
            code='invalid_schema_structure',
        )
    for raw_key, value in mapping.items():
        key = _require_str(raw_key, label='schema key')
        table_key = f'{prefix}.{key}' if prefix else key
        if isinstance(value, list):
            schemas[table_key] = _normalize_columns(value, label=table_key)
        elif _is_table_wrapper(value):
            _store_wrapped_table(table_key, value, schemas, stats)
        elif isinstance(value, Mapping):
            if _is_nested_namespace(value):
                _collect_mapping_tables(
                    value,
                    prefix=table_key,
                    depth=depth + 1,
                    schemas=schemas,
                    stats=stats,
                )
            else:
                schemas[table_key] = _normalize_columns(value, label=table_key)
        else:
            raise CLIUsageError(
                f'Invalid table specification at {table_key!r}.',
                code='invalid_schema_structure',
            )


def _parse_tables_list(
    entries: list[Any],
    schemas: dict[str, dict[str, str]],
    stats: dict[str, TableStatistics],
) -> None:
    for idx, entry in enumerate(entries):
        label = f'tables[{idx}]'
        if not isinstance(entry, Mapping):
            raise CLIUsageError(
                f'{label} must be a mapping.',
                code='invalid_schema_structure',
            )
        normalized = {str(key): value for key, value in entry.items()}
        _check_allowed_keys(normalized, _LIST_TABLE_KEYS, label=label)
        raw_name = normalized.get('table')
        if raw_name is None:
            raw_name = normalized.get('name')
        table_key = _require_str(raw_name, label=f'{label}.table')
        if 'columns' not in normalized:
            raise CLIUsageError(
                f'{label} is missing required key "columns".',
                code='invalid_schema_structure',
            )
        schemas[table_key] = _normalize_columns(normalized['columns'], label=table_key)
        if 'stats' in normalized and normalized['stats'] is not None:
            stats[table_key] = _parse_table_stats(
                normalized['stats'], label=f'{table_key}.stats'
            )


def _parse_schema_mapping(
    raw: Mapping[str, Any],
) -> tuple[
    dict[str, dict[str, str]],
    dict[str, TableStatistics],
    str | None,
    str | None,
    str | None,
]:
    schemas: dict[str, dict[str, str]] = {}
    stats: dict[str, TableStatistics] = {}
    if 'tables' not in raw:
        _collect_mapping_tables(raw, prefix='', depth=0, schemas=schemas, stats=stats)
        return schemas, stats, None, None, None

    version = raw.get('snapshot_version')
    if version is not None and (isinstance(version, bool) or version != 1):
        raise CLIUsageError(
            f'Unsupported schema snapshot_version: {version!r}; expected 1.',
            code='invalid_snapshot_version',
        )
    tables = raw['tables']
    if isinstance(tables, list):
        _parse_tables_list(tables, schemas, stats)
    elif isinstance(tables, Mapping):
        _collect_mapping_tables(
            tables, prefix='', depth=0, schemas=schemas, stats=stats
        )
    else:
        raise CLIUsageError(
            'Schema snapshot "tables" must be a mapping or list.',
            code='invalid_schema_structure',
        )
    stats.update(_parse_stats_mapping(raw.get('stats'), label='stats'))
    dialect = _require_opt_str(raw.get('dialect'), label='dialect')
    default_catalog = _require_opt_str(
        raw.get('default_catalog'), label='default_catalog'
    )
    default_schema = _require_opt_str(raw.get('default_schema'), label='default_schema')
    return schemas, stats, dialect, default_catalog, default_schema


def load_schema_snapshot(path: Path) -> LoadedSchemaSnapshot:
    """Load and normalize a static schema snapshot from JSON, TOML, or YAML."""
    raw = _load_structured_mapping(path, label='schema snapshot')
    schemas, stats, dialect, default_catalog, default_schema = _parse_schema_mapping(
        raw
    )
    return LoadedSchemaSnapshot(
        schemas=schemas,
        dialect=dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
        source_stats=stats,
        table_keys=tuple(sorted(schemas)),
    )


def merge_schema_snapshots(
    snapshots: Sequence[LoadedSchemaSnapshot],
) -> LoadedSchemaSnapshot:
    """Merge schema snapshots in order; later snapshots override earlier keys."""
    merged_schemas: dict[str, dict[str, str]] = {}
    merged_stats: dict[str, TableStatistics] = {}
    dialect: str | None = None
    default_catalog: str | None = None
    default_schema: str | None = None
    for snapshot in snapshots:
        for table_key, columns in snapshot.schemas.items():
            merged_schemas[table_key] = dict(columns)
        merged_stats.update(snapshot.source_stats)
        if snapshot.dialect is not None:
            dialect = snapshot.dialect
        if snapshot.default_catalog is not None:
            default_catalog = snapshot.default_catalog
        if snapshot.default_schema is not None:
            default_schema = snapshot.default_schema
    return LoadedSchemaSnapshot(
        schemas=merged_schemas,
        dialect=dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
        source_stats=merged_stats,
        table_keys=tuple(sorted(merged_schemas)),
    )


def _parse_table(raw: object, *, label: str) -> Table:
    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            f'{label} must be a mapping.',
            code='invalid_table_spec',
        )
    try:
        return Table.model_validate(dict(raw))
    except (ValidationError, ValueError) as exc:
        raise CLIUsageError(
            f'Invalid table specification for {label}.',
            code='invalid_table_spec',
            details={'field': label, 'error_type': type(exc).__name__},
        ) from exc


def _parse_named_table_list(raw: list[Any], *, label: str) -> dict[str, Table]:
    out: dict[str, Table] = {}
    for idx, item in enumerate(raw):
        item_label = f'{label}[{idx}]'
        if not isinstance(item, Mapping):
            raise CLIUsageError(
                f'{item_label} must be a mapping.',
                code='invalid_table_spec',
            )
        table_raw = item.get('table')
        table = _parse_table(table_raw, label=f'{item_label}.table')
        name_raw = item.get('name')
        name = (
            table.table_name
            if name_raw is None
            else _require_str(name_raw, label=f'{item_label}.name')
        )
        out[name] = table
    return out


def _parse_sources(raw: object, *, label: str) -> dict[str, Table]:
    if raw is None:
        return {}
    if isinstance(raw, list):
        return _parse_named_table_list(raw, label=label)
    if isinstance(raw, Mapping):
        out: dict[str, Table] = {}
        for key, value in raw.items():
            name = _require_str(key, label=f'{label} key')
            out[name] = _parse_table(value, label=f'{label}.{name}')
        return out
    raise CLIUsageError(
        f'{label} must be a mapping or list.',
        code='invalid_table_spec',
    )


def _parse_write_mode_mapping(raw: Mapping[Any, Any]) -> WriteModeKind:
    mode_type = _require_str(raw.get('type'), label='write_mode.type')
    if mode_type in {'Replace', 'LoadReplace'}:
        if raw.get('reader_safe'):
            return WriteModeKind.READER_SAFE_REPLACE
        return (
            WriteModeKind.REPLACE_TRUNCATE
            if raw.get('truncate')
            else WriteModeKind.REPLACE
        )
    resolved = _SIMPLE_WRITE_MODE_TYPES.get(mode_type)
    if resolved is None:
        raise CLIUsageError(
            f'Unknown write_mode type: {mode_type!r}.',
            code='invalid_write_mode',
        )
    return resolved


def _parse_write_mode(raw: object) -> WriteModeKind | None:
    if raw is None:
        return None
    if isinstance(raw, WriteModeKind):
        return raw
    if isinstance(raw, str):
        try:
            return write_mode_kind(raw)
        except ValueError as exc:
            raise CLIUsageError(
                f'Unknown write_mode: {raw!r}.',
                code='invalid_write_mode',
            ) from exc
    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            'write_mode must be a string or mapping.',
            code='invalid_write_mode',
        )
    return _parse_write_mode_mapping(raw)


def _parse_staging_route(raw: object, *, label: str) -> StagingRoute:
    if not isinstance(raw, Mapping):
        raise CLIUsageError(f'{label} must be a mapping.', code='invalid_structure')
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(normalized, _STAGING_ROUTE_KEYS, label=label)
    formats_raw = normalized.get('formats', ('parquet', 'csv', 'jsonl'))
    if not isinstance(formats_raw, (list, tuple)):
        raise CLIUsageError(
            f'{label}.formats must be a list of format strings.',
            code='invalid_structure',
        )
    try:
        return StagingRoute(
            bucket=_require_str(normalized.get('bucket'), label=f'{label}.bucket'),
            scheme=_require_str(
                normalized.get('scheme', 'gs'), label=f'{label}.scheme'
            ),
            region=_require_opt_str(normalized.get('region'), label=f'{label}.region'),
            formats=tuple(str(item) for item in formats_raw),
            conn_id=_require_opt_str(
                normalized.get('conn_id'), label=f'{label}.conn_id'
            ),
        )
    except (ValueError, TypeError) as exc:
        raise CLIUsageError(
            f'Invalid staging route in {label}: {exc}',
            code='invalid_structure',
        ) from exc


def _parse_table_ref(raw: object, *, label: str) -> str | Table:
    if isinstance(raw, str):
        return _require_str(raw, label=label)
    if isinstance(raw, Mapping):
        return _parse_table(raw, label=label)
    raise CLIUsageError(
        f'{label} must be a non-empty string or table mapping.',
        code='invalid_structure',
    )


def _parse_projected_columns(raw: object, *, label: str) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)):
        raise CLIUsageError(
            f'{label} must be a list of non-empty strings.',
            code='invalid_structure',
        )
    return tuple(
        _require_str(item, label=f'{label}[{idx}]') for idx, item in enumerate(raw)
    )


def _parse_column_mapping(raw: object, *, label: str) -> dict[str, str] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            f'{label} must be a mapping of non-empty strings.',
            code='invalid_structure',
        )
    out: dict[str, str] = {}
    for key, value in raw.items():
        src_col = _require_str(key, label=f'{label} key')
        dst_col = _require_str(value, label=f'{label}.{src_col}')
        out[src_col] = dst_col
    return out


def _parse_staging_mode(
    raw: object, *, label: str
) -> Literal['staged', 'federated', 'native']:
    if raw is None or raw == 'staged':
        return 'staged'
    if raw == 'federated':
        return 'federated'
    if raw == 'native':
        return 'native'
    raise CLIUsageError(
        f'{label} must be one of: federated, native, staged.',
        code='invalid_structure',
    )


def _build_staging_mapping(
    *,
    staging_table: str | Table,
    normalized: Mapping[str, Any],
    label: str,
) -> LoadedStagingMapping:
    return LoadedStagingMapping(
        staging_table=staging_table,
        source_table=_parse_table_ref(
            normalized.get('source_table'), label=f'{label}.source_table'
        ),
        binding_name=_require_opt_str(
            normalized.get('binding_name'), label=f'{label}.binding_name'
        ),
        source_dialect=_require_opt_str(
            normalized.get('source_dialect'), label=f'{label}.source_dialect'
        ),
        extract_sql=_require_opt_str(
            normalized.get('extract_sql'), label=f'{label}.extract_sql'
        ),
        projected_columns=_parse_projected_columns(
            normalized.get('projected_columns'),
            label=f'{label}.projected_columns',
        ),
        column_mapping=_parse_column_mapping(
            normalized.get('column_mapping'), label=f'{label}.column_mapping'
        ),
        mode=_parse_staging_mode(normalized.get('mode'), label=f'{label}.mode'),
    )


def _parse_staging_mapping_entry(
    raw: object,
    *,
    label: str,
    allow_execution_fields: bool,
) -> LoadedStagingMapping:
    if not isinstance(raw, Mapping):
        raise CLIUsageError(f'{label} must be a mapping.', code='invalid_structure')
    normalized = {str(key): value for key, value in raw.items()}
    allowed = _STAGED_SOURCE_KEYS if allow_execution_fields else _STAGING_MAPPING_KEYS
    _check_allowed_keys(normalized, allowed, label=label)
    staging_table = _parse_table_ref(
        normalized.get('staging_table'), label=f'{label}.staging_table'
    )
    return _build_staging_mapping(
        staging_table=staging_table, normalized=normalized, label=label
    )


def _parse_staging_mapping_envelope(
    raw: Mapping[str, Any],
) -> tuple[LoadedStagingMapping, ...] | None:
    has_mappings = raw.get('staging_mappings') is not None
    has_staged = raw.get('staged_sources') is not None
    if has_mappings and has_staged:
        raise CLIUsageError(
            'Provide either "staging_mappings" or "staged_sources", not both.',
            code='conflicting_staging_mappings',
        )
    if not has_mappings and not has_staged:
        return None
    key = 'staging_mappings' if has_mappings else 'staged_sources'
    entries = raw[key]
    if not isinstance(entries, (list, tuple)):
        raise CLIUsageError(f'{key} must be a list.', code='invalid_structure')
    return tuple(
        _parse_staging_mapping_entry(
            item,
            label=f'{key}[{idx}]',
            allow_execution_fields=has_staged,
        )
        for idx, item in enumerate(entries)
    )


def _parse_direct_staging_mappings(
    raw: Mapping[str, Any],
) -> tuple[LoadedStagingMapping, ...]:
    out: list[LoadedStagingMapping] = []
    for raw_key, value in raw.items():
        staging_table = _require_str(raw_key, label='staging map key')
        label = f'staging_map.{staging_table}'
        if isinstance(value, str):
            source_table = _require_str(value, label=label)
            out.append(
                LoadedStagingMapping(
                    staging_table=staging_table,
                    source_table=source_table,
                )
            )
            continue
        if not isinstance(value, Mapping):
            raise CLIUsageError(
                f'{label} must be a non-empty string or mapping.',
                code='invalid_structure',
            )
        normalized = {str(key): item for key, item in value.items()}
        _check_allowed_keys(normalized, _STAGING_MAPPING_VALUE_KEYS, label=label)
        out.append(
            _build_staging_mapping(
                staging_table=staging_table,
                normalized=normalized,
                label=label,
            )
        )
    return tuple(out)


def load_staging_mappings(path: Path) -> tuple[LoadedStagingMapping, ...]:
    """Load offline staging-to-logical table mappings from JSON, TOML, or YAML."""
    raw = _load_structured_mapping(path, label='staging map')
    if 'staging_mappings' in raw or 'staged_sources' in raw:
        envelope = _parse_staging_mapping_envelope(raw)
        return () if envelope is None else envelope
    return _parse_direct_staging_mappings(raw)


def _parse_federation_mapping(raw: object, *, label: str) -> FederationMapping:
    if not isinstance(raw, Mapping):
        raise CLIUsageError(f'{label} must be a mapping.', code='invalid_structure')
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(normalized, _FEDERATION_MAPPING_KEYS, label=label)
    try:
        return FederationMapping(
            source_conn_id=_require_str(
                normalized.get('source_conn_id'), label=f'{label}.source_conn_id'
            ),
            target_conn_id=_require_str(
                normalized.get('target_conn_id'), label=f'{label}.target_conn_id'
            ),
            federation_conn_id=_require_str(
                normalized.get('federation_conn_id'),
                label=f'{label}.federation_conn_id',
            ),
            mechanism=FederationMechanism(normalized.get('mechanism')),
            region=_require_opt_str(normalized.get('region'), label=f'{label}.region'),
            approved=_require_bool(
                normalized.get('approved'), label=f'{label}.approved', default=True
            ),
            read_only=_require_bool(
                normalized.get('read_only'), label=f'{label}.read_only', default=True
            ),
        )
    except (ValueError, TypeError) as exc:
        raise CLIUsageError(
            f'Invalid federation mapping in {label}: {exc}',
            code='invalid_structure',
        ) from exc


def _parse_enum_state_map(
    raw: object,
    key_cls: type[WriteModeKind] | type[TransferRouteKind] | None,
    *,
    label: str,
) -> dict[Any, CapabilityState]:
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise CLIUsageError(f'{label} must be a mapping.', code='invalid_structure')
    result: dict[Any, CapabilityState] = {}
    try:
        for key, value in raw.items():
            parsed_key = key_cls(key) if key_cls is not None else str(key)
            result[parsed_key] = CapabilityState(value)
    except (ValueError, TypeError) as exc:
        raise CLIUsageError(
            f'Invalid override entry in {label}: {exc}',
            code='invalid_structure',
        ) from exc
    return result


def _parse_sequence_of_items[T](
    raw: object,
    parser: _ItemParser[T],
    *,
    label: str,
) -> tuple[T, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)):
        raise CLIUsageError(f'{label} must be a list.', code='invalid_structure')
    return tuple(parser(item, label=f'{label}[{idx}]') for idx, item in enumerate(raw))


def _parse_connector_capabilities(
    raw: object,
    *,
    label: str,
    conn_id_default: str | None = None,
) -> ConnectorCapabilities:
    if not isinstance(raw, Mapping):
        raise CLIUsageError(f'{label} must be a mapping.', code='invalid_structure')
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(normalized, _CONNECTOR_CAPS_KEYS, label=label)
    if normalized.get('remote_facts_resolved'):
        raise CLIUsageError(
            f'{label} cannot assert remote_facts_resolved=true in offline mode.',
            code='remote_facts_forbidden',
            hint='Remove remote_facts_resolved or set it to false in static files.',
        )
    conn_id = _require_str(
        normalized.get('conn_id') or conn_id_default,
        label=f'{label}.conn_id',
    )
    staging = _parse_sequence_of_items(
        normalized.get('staging_routes'),
        _parse_staging_route,
        label=f'{label}.staging_routes',
    )
    federation = _parse_sequence_of_items(
        normalized.get('federation_mappings'),
        _parse_federation_mapping,
        label=f'{label}.federation_mappings',
    )
    try:
        return ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind(normalized.get('engine', EngineKind.UNKNOWN)),
            connector_type=_require_opt_str(
                normalized.get('connector_type'), label=f'{label}.connector_type'
            ),
            relation_kind=RelationKind(
                normalized.get('relation_kind', RelationKind.MANAGED_TABLE)
            ),
            instance_key=_require_opt_str(
                normalized.get('instance_key'), label=f'{label}.instance_key'
            ),
            region=_require_opt_str(normalized.get('region'), label=f'{label}.region'),
            provider_available=CapabilityState(
                normalized.get('provider_available', CapabilityState.UNKNOWN)
            ),
            read_only=_require_bool(
                normalized.get('read_only'), label=f'{label}.read_only', default=False
            ),
            write_mode_overrides=_parse_enum_state_map(
                normalized.get('write_mode_overrides'),
                WriteModeKind,
                label=f'{label}.write_mode_overrides',
            ),
            route_overrides=_parse_enum_state_map(
                normalized.get('route_overrides'),
                TransferRouteKind,
                label=f'{label}.route_overrides',
            ),
            feature_overrides=_parse_enum_state_map(
                normalized.get('feature_overrides'),
                None,
                label=f'{label}.feature_overrides',
            ),
            staging_routes=staging,
            federation_mappings=federation,
            remote_facts_resolved=False,
            remote_fact_source='static',
        )
    except (ValueError, TypeError) as exc:
        raise CLIUsageError(
            f'Invalid connector capabilities in {label}: {exc}',
            code='invalid_structure',
        ) from exc


def _parse_bounded_local_policy(raw: object) -> BoundedLocalPolicy:
    if raw is None:
        return BoundedLocalPolicy()
    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            'planner_policy.bounded_local must be a mapping.',
            code='invalid_structure',
        )
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(
        normalized, _BOUNDED_LOCAL_KEYS, label='planner_policy.bounded_local'
    )
    try:
        return BoundedLocalPolicy(
            enabled=_require_bool(
                normalized.get('enabled'),
                label='planner_policy.bounded_local.enabled',
                default=False,
            ),
            max_rows=normalized.get('max_rows'),
            max_bytes=normalized.get('max_bytes'),
            require_known_estimate=_require_bool(
                normalized.get('require_known_estimate'),
                label='planner_policy.bounded_local.require_known_estimate',
                default=False,
            ),
        )
    except (ValueError, TypeError) as exc:
        raise CLIUsageError(
            f'Invalid planner_policy.bounded_local: {exc}',
            code='invalid_structure',
        ) from exc


def _parse_planner_policy(raw: object) -> PlannerPolicy | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            'planner_policy must be a mapping.',
            code='invalid_structure',
        )
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(normalized, _PLANNER_POLICY_KEYS, label='planner_policy')
    kwargs: dict[str, Any] = {
        key: _require_bool(
            normalized.get(key),
            label=f'planner_policy.{key}',
            default=getattr(PlannerPolicy(), key),
        )
        for key in _PLANNER_POLICY_BOOL_KEYS
        if key in normalized
    }
    if 'bounded_local' in normalized:
        kwargs['bounded_local'] = _parse_bounded_local_policy(
            normalized['bounded_local']
        )
    try:
        if 'movement' in normalized:
            kwargs['movement'] = MovementMode(normalized['movement'])
        if 'preferred_routes' in normalized:
            routes_raw = normalized['preferred_routes']
            if not isinstance(routes_raw, (list, tuple)):
                raise CLIUsageError(
                    'planner_policy.preferred_routes must be a list.',
                    code='invalid_structure',
                )
            kwargs['preferred_routes'] = tuple(
                TransferRouteKind(route) for route in routes_raw
            )
        return PlannerPolicy(**kwargs)
    except (ValueError, TypeError) as exc:
        raise CLIUsageError(
            f'Invalid planner_policy: {exc}',
            code='invalid_structure',
        ) from exc


def _parse_dialect_policy(raw: object) -> DialectTranslationPolicy | None:
    if raw is None:
        return None
    from airsql.planner.dialect import DialectTranslationPolicy  # noqa: PLC0415

    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            'dialect_policy must be a mapping.',
            code='invalid_structure',
        )
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(normalized, _DIALECT_POLICY_KEYS, label='dialect_policy')
    defaults = DialectTranslationPolicy()
    kwargs = {
        key: _require_bool(
            normalized.get(key),
            label=f'dialect_policy.{key}',
            default=getattr(defaults, key),
        )
        for key in _DIALECT_POLICY_KEYS
        if key in normalized
    }
    return DialectTranslationPolicy(**kwargs)


def _parse_pushdown_options(raw: object) -> PushdownOptions | None:
    if raw is None:
        return None
    from airsql.planner.pushdown import PushdownOptions  # noqa: PLC0415

    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            'pushdown_options must be a mapping.',
            code='invalid_structure',
        )
    normalized = {str(key): value for key, value in raw.items()}
    _check_allowed_keys(normalized, _PUSHDOWN_OPTIONS_KEYS, label='pushdown_options')
    kwargs: dict[str, Any] = {
        'enable_projection_pruning': _require_bool(
            normalized.get('enable_projection_pruning'),
            label='pushdown_options.enable_projection_pruning',
            default=True,
        ),
        'enable_predicate_pushdown': _require_bool(
            normalized.get('enable_predicate_pushdown'),
            label='pushdown_options.enable_predicate_pushdown',
            default=True,
        ),
        'dialect_policy': _parse_dialect_policy(normalized.get('dialect_policy')),
        'default_catalog': _require_opt_str(
            normalized.get('default_catalog'),
            label='pushdown_options.default_catalog',
        ),
        'default_schema': _require_opt_str(
            normalized.get('default_schema'),
            label='pushdown_options.default_schema',
        ),
    }
    return PushdownOptions(**kwargs)


def _parse_endpoint_capabilities(raw: object) -> dict[str, ConnectorCapabilities]:
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise CLIUsageError(
            'endpoint_capabilities must be a mapping.',
            code='invalid_structure',
        )
    out: dict[str, ConnectorCapabilities] = {}
    for key, value in raw.items():
        conn_id = _require_str(key, label='endpoint_capabilities key')
        out[conn_id] = _parse_connector_capabilities(
            value,
            label=f'endpoint_capabilities.{conn_id}',
            conn_id_default=conn_id,
        )
    return out


def _parse_execution_engine(raw: object) -> str | ConnectorCapabilities | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        return _require_str(raw, label='execution_engine')
    if isinstance(raw, Mapping):
        return _parse_connector_capabilities(raw, label='execution_engine')
    raise CLIUsageError(
        'execution_engine must be a string or connector capabilities mapping.',
        code='invalid_structure',
    )


def _resolve_relative_sql_file(
    file_path_raw: str,
    *,
    def_dir: Path,
    base_path_raw: str | None = None,
) -> Path:
    file_path = Path(file_path_raw)
    if file_path.is_absolute():
        return file_path
    if base_path_raw is not None:
        base_dir = Path(base_path_raw)
        if not base_dir.is_absolute():
            base_dir = def_dir / base_dir
        return base_dir / file_path
    return def_dir / file_path


def _resolve_provider_sql(provider: object, *, def_dir: Path) -> _ResolvedSQL:
    if not isinstance(provider, Mapping):
        raise CLIUsageError(
            'Definition "provider" must be a mapping.',
            code='invalid_structure',
        )
    kind = provider.get('kind')
    if kind == 'static':
        sql_text = provider.get('sql')
        if not isinstance(sql_text, str):
            raise CLIUsageError(
                'Static provider "sql" must be a string.',
                code='invalid_structure',
            )
        return _ResolvedSQL(
            sql=sql_text,
            status='static',
            has_templates=_has_sql_templates(sql_text),
        )
    if kind == 'file':
        file_path_raw = _require_str(
            provider.get('file_path'), label='provider.file_path'
        )
        base_path_raw = _require_opt_str(
            provider.get('base_path'), label='provider.base_path'
        )
        resolved = _resolve_relative_sql_file(
            file_path_raw, def_dir=def_dir, base_path_raw=base_path_raw
        )
        sql_text = _read_utf8_text(resolved, label='SQL file')
        return _ResolvedSQL(
            sql=sql_text,
            status='file',
            has_templates=_has_sql_templates(sql_text),
        )
    if kind == 'callable':
        name = str(provider.get('callable_name') or provider.get('name') or 'unknown')
        reason = (
            f"Dynamic SQL callable '{name}' cannot be executed offline; "
            'pass --sql or --sql-file to supply static SQL.'
        )
        return _ResolvedSQL(sql=None, status='callable', unresolved_reason=reason)
    raise CLIUsageError(
        f'Unsupported provider kind: {kind!r}.',
        code='unsupported_provider_kind',
    )


def _resolve_cross_engine_sql(raw: Mapping[str, Any], *, def_dir: Path) -> _ResolvedSQL:
    sql_raw = raw.get('sql')
    sql_file_raw = raw.get('sql_file')
    if sql_raw is not None and sql_file_raw is not None:
        raise CLIUsageError(
            'Definition must specify either "sql" or "sql_file", not both.',
            code='conflicting_sql_inputs',
        )
    if sql_raw is not None:
        if not isinstance(sql_raw, str):
            raise CLIUsageError(
                'Definition "sql" must be a string.',
                code='invalid_structure',
            )
        return _ResolvedSQL(
            sql=sql_raw,
            status='static',
            has_templates=_has_sql_templates(sql_raw),
        )
    if sql_file_raw is not None:
        file_path_raw = _require_str(sql_file_raw, label='sql_file')
        resolved = _resolve_relative_sql_file(file_path_raw, def_dir=def_dir)
        sql_text = _read_utf8_text(resolved, label='SQL file')
        return _ResolvedSQL(
            sql=sql_text,
            status='file',
            has_templates=_has_sql_templates(sql_text),
        )
    return _ResolvedSQL(sql=None, status='missing')


def _parse_cross_engine_extras(raw: Mapping[str, Any]) -> _CrossEngineExtras:
    schemas_raw = raw.get('schemas')
    if schemas_raw is None:
        schemas_raw = raw.get('source_schemas')
    schemas: dict[str, dict[str, str]] = {}
    stats: dict[str, TableStatistics] = {}
    default_catalog: str | None = _require_opt_str(
        raw.get('default_catalog'), label='default_catalog'
    )
    default_schema: str | None = _require_opt_str(
        raw.get('default_schema'), label='default_schema'
    )
    if schemas_raw is not None:
        if not isinstance(schemas_raw, Mapping):
            raise CLIUsageError(
                'schemas must be a mapping.',
                code='invalid_schema_structure',
            )
        normalized_schemas = {str(key): value for key, value in schemas_raw.items()}
        parsed_schemas, parsed_stats, _, snap_catalog, snap_schema = (
            _parse_schema_mapping(normalized_schemas)
        )
        schemas = parsed_schemas
        stats.update(parsed_stats)
        if default_catalog is None:
            default_catalog = snap_catalog
        if default_schema is None:
            default_schema = snap_schema
    stats.update(_parse_stats_mapping(raw.get('source_stats'), label='source_stats'))
    stats.update(_parse_stats_mapping(raw.get('stats'), label='stats'))
    return _CrossEngineExtras(
        schemas=schemas,
        source_stats=stats,
        endpoint_capabilities=_parse_endpoint_capabilities(
            raw.get('endpoint_capabilities')
        ),
        staging_routes=_parse_sequence_of_items(
            raw.get('staging_routes'),
            _parse_staging_route,
            label='staging_routes',
        ),
        staging_mappings=_parse_staging_mapping_envelope(raw) or (),
        federation_mappings=_parse_sequence_of_items(
            raw.get('federation_mappings'),
            _parse_federation_mapping,
            label='federation_mappings',
        ),
        planner_policy=_parse_planner_policy(raw.get('planner_policy')),
        dialect_policy=_parse_dialect_policy(raw.get('dialect_policy')),
        pushdown_options=_parse_pushdown_options(raw.get('pushdown_options')),
        strict_dialect=_require_bool(
            raw.get('strict_dialect'), label='strict_dialect', default=False
        ),
        default_catalog=default_catalog,
        default_schema=default_schema,
    )


def _extract_dry_run(raw: Mapping[str, Any]) -> bool:
    if raw.get('dry_run') is not None:
        return _require_bool(raw.get('dry_run'), label='dry_run', default=False)
    policy = raw.get('policy')
    if isinstance(policy, Mapping) and policy.get('dry_run') is not None:
        return _require_bool(
            policy.get('dry_run'), label='policy.dry_run', default=False
        )
    return False


def _load_exported_definition(raw: Mapping[str, Any], path: Path) -> LoadedDefinition:
    resolved_sql = _resolve_provider_sql(raw['provider'], def_dir=path.parent)
    named_sources_raw = raw.get('named_sources')
    has_named_sources = bool(named_sources_raw)
    sources = (
        _parse_sources(named_sources_raw, label='named_sources')
        if has_named_sources
        else _parse_sources(raw.get('inputs'), label='inputs')
    )
    dest_raw = raw.get('output')
    if dest_raw is None:
        dest_raw = raw.get('destination')
    destination = None if dest_raw is None else _parse_table(dest_raw, label='output')
    execution_engine = _parse_execution_engine(raw.get('execution_engine'))
    extras = _parse_cross_engine_extras(raw)
    explicit_digest = _require_opt_str(
        raw.get('definition_digest'), label='definition_digest'
    )
    if explicit_digest is not None:
        definition_digest = explicit_digest
    else:
        def_only = {key: raw[key] for key in raw if key in _EXPORTED_DEF_KEYS}
        definition_digest = compute_definition_identity(def_only).digest
    has_cross_engine_spec = bool(
        has_named_sources
        or execution_engine is not None
        or extras.endpoint_capabilities
        or extras.staging_routes
        or extras.federation_mappings
        or extras.planner_policy is not None
        or extras.dialect_policy is not None
        or extras.pushdown_options is not None
        or (destination is not None and sources)
    )
    return LoadedDefinition(
        sql=resolved_sql.sql,
        sql_status=resolved_sql.status,
        unresolved_reason=resolved_sql.unresolved_reason,
        has_templates=resolved_sql.has_templates,
        sources=sources,
        destination=destination,
        execution_engine=execution_engine,
        authored_dialect=_require_opt_str(
            raw.get('authored_dialect'), label='authored_dialect'
        ),
        execution_dialect=_require_opt_str(
            raw.get('execution_dialect'), label='execution_dialect'
        ),
        write_mode=_parse_write_mode(raw.get('write_mode')),
        schemas=extras.schemas,
        source_stats=extras.source_stats,
        endpoint_capabilities=extras.endpoint_capabilities,
        staging_routes=extras.staging_routes,
        staging_mappings=extras.staging_mappings,
        federation_mappings=extras.federation_mappings,
        planner_policy=extras.planner_policy,
        dialect_policy=extras.dialect_policy,
        pushdown_options=extras.pushdown_options,
        dry_run=_extract_dry_run(raw),
        strict_dialect=extras.strict_dialect,
        definition_digest=definition_digest,
        has_cross_engine_spec=has_cross_engine_spec,
        default_catalog=extras.default_catalog,
        default_schema=extras.default_schema,
    )


def _load_cross_engine_definition(
    raw: Mapping[str, Any], path: Path
) -> LoadedDefinition:
    resolved_sql = _resolve_cross_engine_sql(raw, def_dir=path.parent)
    sources = _parse_sources(raw.get('sources'), label='sources')
    dest_raw = raw.get('destination')
    if dest_raw is None:
        dest_raw = raw.get('output')
    destination = (
        None if dest_raw is None else _parse_table(dest_raw, label='destination')
    )
    extras = _parse_cross_engine_extras(raw)
    return LoadedDefinition(
        sql=resolved_sql.sql,
        sql_status=resolved_sql.status,
        unresolved_reason=resolved_sql.unresolved_reason,
        has_templates=resolved_sql.has_templates,
        sources=sources,
        destination=destination,
        execution_engine=_parse_execution_engine(raw.get('execution_engine')),
        authored_dialect=_require_opt_str(
            raw.get('authored_dialect'), label='authored_dialect'
        ),
        execution_dialect=_require_opt_str(
            raw.get('execution_dialect'), label='execution_dialect'
        ),
        write_mode=_parse_write_mode(raw.get('write_mode')),
        schemas=extras.schemas,
        source_stats=extras.source_stats,
        endpoint_capabilities=extras.endpoint_capabilities,
        staging_routes=extras.staging_routes,
        staging_mappings=extras.staging_mappings,
        federation_mappings=extras.federation_mappings,
        planner_policy=extras.planner_policy,
        dialect_policy=extras.dialect_policy,
        pushdown_options=extras.pushdown_options,
        dry_run=_extract_dry_run(raw),
        strict_dialect=extras.strict_dialect,
        definition_digest=_require_opt_str(
            raw.get('definition_digest'), label='definition_digest'
        ),
        has_cross_engine_spec=True,
        default_catalog=extras.default_catalog,
        default_schema=extras.default_schema,
    )


def load_definition(path: Path) -> LoadedDefinition:
    """Load an exported SQLTransformationDefinition or static cross-engine spec."""
    raw = _load_structured_mapping(path, label='definition')
    if 'operation' in raw and 'provider' in raw:
        return _load_exported_definition(raw, path)
    return _load_cross_engine_definition(raw, path)


__all__ = [
    'LoadedDefinition',
    'LoadedSchemaSnapshot',
    'LoadedStagingMapping',
    'load_definition',
    'load_schema_snapshot',
    'load_sql_text',
    'load_staging_mappings',
    'merge_schema_snapshots',
    'reject_python_path',
]
