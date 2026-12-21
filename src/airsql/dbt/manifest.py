"""Parser and fail-closed validator for compiled dbt manifest artifacts."""

from __future__ import annotations

import heapq
import re
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from airsql.table import Table

Dialect = Literal['postgres', 'bigquery', 'duckdb', 'trino']
Materialization = Literal['table', 'view']
TaskIdStrategy = Literal['unique_id', 'model_name']

SUPPORTED_MANIFEST_SCHEMA_VERSIONS: frozenset[int] = frozenset({10, 11, 12})
SUPPORTED_MATERIALIZATIONS: frozenset[str] = frozenset({'table', 'view'})
SUPPORTED_ADAPTER_DIALECTS: Mapping[str, Dialect] = MappingProxyType({
    'postgres': 'postgres',
    'postgresql': 'postgres',
    'bigquery': 'bigquery',
    'duckdb': 'duckdb',
    'trino': 'trino',
})
SAFE_BUILTIN_MATERIALIZATION_MACROS: frozenset[str] = frozenset({
    'macro.dbt.materialization_table_default',
    'macro.dbt.materialization_view_default',
    'macro.dbt.create_table_as',
    'macro.dbt.create_view_as',
    'macro.dbt.default__create_table_as',
    'macro.dbt.default__create_view_as',
    'macro.dbt_postgres.postgres__create_table_as',
    'macro.dbt_postgres.postgres__create_view_as',
    'macro.dbt_bigquery.materialization_table_bigquery',
    'macro.dbt_bigquery.materialization_view_bigquery',
    'macro.dbt_bigquery.bigquery__create_table_as',
    'macro.dbt_bigquery.bigquery__create_view_as',
    'macro.dbt_duckdb.duckdb__create_table_as',
    'macro.dbt_duckdb.duckdb__create_view_as',
    'macro.dbt_trino.trino__create_table_as',
    'macro.dbt_trino.trino__create_view_as',
})

_SCHEMA_VERSION_RE = re.compile(
    r'^https://schemas\.getdbt\.com/dbt/manifest/v(?P<version>[1-9][0-9]*)\.json$'
)
_TASK_ID_SANITIZE_RE = re.compile(r'[^A-Za-z0-9._-]')
_MAX_TASK_ID_LENGTH = 250

_FORBIDDEN_CONFIG_KEYS: tuple[str, ...] = (
    'pre-hook',
    'post-hook',
    'pre_hook',
    'post_hook',
    'grants',
    'sql_header',
    'incremental_strategy',
    'unique_key',
    'merge_update_columns',
    'on_schema_change',
)

_FORBIDDEN_MACRO_NAMES: frozenset[str] = frozenset({
    'is_incremental',
    'should_full_refresh',
    'run_query',
    'get_column_values',
    'get_relations_by_prefix',
    'get_relations_by_pattern',
})

_FORBIDDEN_MACRO_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ('is_incremental', re.compile(r'\bis_incremental\b', re.IGNORECASE)),
    ('should_full_refresh', re.compile(r'\bshould_full_refresh\b', re.IGNORECASE)),
    ('this (expression)', re.compile(r'\{\{[^}]*\bthis\b', re.IGNORECASE)),
    ('this (statement)', re.compile(r'\{%[^%]*\bthis\b', re.IGNORECASE)),
    ('run_query', re.compile(r'\brun_query\b', re.IGNORECASE)),
    ('statement(', re.compile(r'\bstatement\s*\(', re.IGNORECASE)),
    ('adapter.execute', re.compile(r'\badapter\.execute\b', re.IGNORECASE)),
    ('adapter.get_relation', re.compile(r'\badapter\.get_relation\b', re.IGNORECASE)),
    (
        'adapter.get_columns_in_relation',
        re.compile(r'\badapter\.get_columns_in_relation\b', re.IGNORECASE),
    ),
    (
        'adapter.list_relations_without_caching',
        re.compile(r'\badapter\.list_relations_without_caching\b', re.IGNORECASE),
    ),
    ('adapter.drop_relation', re.compile(r'\badapter\.drop_relation\b', re.IGNORECASE)),
    (
        'adapter.rename_relation',
        re.compile(r'\badapter\.rename_relation\b', re.IGNORECASE),
    ),
    (
        'adapter.create_schema',
        re.compile(r'\badapter\.create_schema\b', re.IGNORECASE),
    ),
    ('load_relation', re.compile(r'\bload_relation\b', re.IGNORECASE)),
    ('get_column_values', re.compile(r'\bget_column_values\b', re.IGNORECASE)),
    (
        'get_relations_by_prefix',
        re.compile(r'\bget_relations_by_prefix\b', re.IGNORECASE),
    ),
    (
        'get_relations_by_pattern',
        re.compile(r'\bget_relations_by_pattern\b', re.IGNORECASE),
    ),
    ('dbt_utils.star', re.compile(r'\bdbt_utils\.star\b', re.IGNORECASE)),
    ('run_started_at', re.compile(r'\brun_started_at\b', re.IGNORECASE)),
    ('invocation_id', re.compile(r'\binvocation_id\b', re.IGNORECASE)),
)


class DbtInteropError(RuntimeError):
    """Base error for dbt manifest parsing, validation, and artifact loading."""


class DbtManifestError(DbtInteropError, ValueError):
    """Raised when a dbt manifest is structurally invalid or inconsistent."""


class UnsupportedDbtArtifactVersionError(DbtInteropError, ValueError):
    """Raised when a dbt manifest schema version is unsupported or malformed."""


class UnsupportedDbtFeatureError(DbtInteropError, ValueError):
    """Raised when a dbt project uses features outside the supported subset."""


class StaleDbtArtifactError(DbtInteropError, ValueError):
    """Raised when dbt artifacts are missing, stale, uncompiled, or mismatched."""


class DbtSecurityBoundaryError(DbtInteropError, ValueError):
    """Raised when a path traversal, symlink escape, or unsafe SQL is detected."""


def _freeze_mapping(raw: Mapping[str, Any] | None) -> Mapping[str, Any]:
    """Return a shallow immutable copy of a mapping."""
    if raw is None:
        return MappingProxyType({})
    return MappingProxyType(dict(raw))


def _is_non_empty_value(value: object) -> bool:
    """Return True when a config value represents a non-empty setting."""
    if value is None or value is False:
        return False
    if isinstance(value, (str, list, tuple, set, frozenset, Mapping)):
        return bool(value)
    return True


def _is_node_enabled(node: Mapping[str, Any]) -> bool:
    """Return True when a dbt node's config does not disable it."""
    config = node.get('config')
    if isinstance(config, Mapping):
        return config.get('enabled', True) is not False
    return True


def _require_nonempty_str(mapping: Mapping[str, Any], key: str, label: str) -> str:
    """Read a required non-empty string field from a mapping."""
    raw = mapping.get(key)
    if not isinstance(raw, str) or not raw.strip():
        raise DbtManifestError(f"{label} field '{key}' must be a non-empty string.")
    return raw


def _optional_str(mapping: Mapping[str, Any], key: str, label: str) -> str | None:
    """Read an optional string field from a mapping."""
    raw = mapping.get(key)
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise DbtManifestError(f"{label} field '{key}' must be a string or null.")
    return raw


def _optional_str_tuple(
    mapping: Mapping[str, Any],
    key: str,
    label: str,
) -> tuple[str, ...]:
    """Read an optional sequence of strings into a tuple."""
    raw = mapping.get(key)
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)) or any(
        not isinstance(item, str) for item in raw
    ):
        raise DbtManifestError(f"{label} field '{key}' must be a list of strings.")
    return tuple(raw)


def _optional_mapping(
    raw: object,
    label: str,
) -> Mapping[str, Any]:
    """Validate that an optional manifest section is a mapping."""
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise DbtManifestError(f'{label} must be a JSON object.')
    return raw


def _unquote_segment(segment: str, quote_char: str) -> str:
    """Strip matching outer identifier quotes and unescape doubled quotes."""
    stripped = segment.strip()
    min_quoted_len = 2
    if (
        len(stripped) >= min_quoted_len
        and stripped.startswith(quote_char)
        and stripped.endswith(quote_char)
    ):
        inner = stripped[1:-1]
        if quote_char == '"':
            return inner.replace('""', '"')
        return inner
    return stripped


def _split_quoted_relation(relation_name: str, dialect: Dialect) -> list[str]:
    """Split a dotted relation name while respecting dialect identifier quotes."""
    quote_char = '`' if dialect == 'bigquery' else '"'
    parts: list[str] = []
    current: list[str] = []
    in_quote = False
    idx = 0
    length = len(relation_name)
    while idx < length:
        ch = relation_name[idx]
        if ch == quote_char:
            if (
                in_quote
                and quote_char == '"'
                and idx + 1 < length
                and relation_name[idx + 1] == '"'
            ):
                current.append('""')
                idx += 2
                continue
            in_quote = not in_quote
            current.append(ch)
        elif ch == '.' and not in_quote:
            parts.append(_unquote_segment(''.join(current), quote_char))
            current = []
        else:
            current.append(ch)
        idx += 1
    parts.append(_unquote_segment(''.join(current), quote_char))
    if dialect == 'bigquery' and len(parts) == 1 and '.' in parts[0]:
        return [segment.strip() for segment in parts[0].split('.')]
    return parts


def _format_sql_relation_key(
    relation_name: str | None,
    *,
    database: str | None,
    schema: str,
    name: str,
    dialect: Dialect,
) -> str:
    """Build an unquoted dot-separated relation key for SQL comparison."""
    if relation_name:
        return '.'.join(_split_quoted_relation(relation_name, dialect))
    if dialect in {'bigquery', 'trino'} and database:
        return f'{database}.{schema}.{name}'
    return f'{schema}.{name}'


def _build_table(
    *,
    conn_id: str,
    dialect: Dialect,
    database: str | None,
    schema: str,
    name: str,
    project: str | None,
    location: str | None,
) -> Table:
    """Construct an AirSQL Table with explicit db_type so no hook I/O occurs."""
    from airsql.table import Table  # noqa: PLC0415

    if dialect == 'bigquery':
        return Table(
            conn_id=conn_id,
            table_name=f'{schema}.{name}',
            project=project or database,
            location=location,
            db_type='bigquery',
        )
    if dialect == 'trino':
        table_name = f'{database}.{schema}.{name}' if database else f'{schema}.{name}'
        return Table(conn_id=conn_id, table_name=table_name, db_type='trino')
    return Table(conn_id=conn_id, table_name=f'{schema}.{name}', db_type=dialect)


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtManifestMetadata:
    """Validated metadata extracted from a dbt manifest."""

    dbt_schema_version: str
    schema_version: int
    adapter_type: str
    dialect: Dialect
    dbt_version: str | None = None
    generated_at: datetime | None = None
    invocation_id: str | None = None
    project_name: str | None = None
    project_id: str | None = None
    bundle_version: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtSourceNode:
    """Immutable representation of a referenced dbt source."""

    unique_id: str
    package_name: str
    source_name: str
    name: str
    identifier: str
    database: str | None = None
    schema: str
    relation_name: str | None = None
    meta: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))

    def sql_relation_key(self, dialect: Dialect) -> str:
        """Return the unquoted dot-separated relation key for this source."""
        return _format_sql_relation_key(
            self.relation_name,
            database=self.database,
            schema=self.schema,
            name=self.identifier,
            dialect=dialect,
        )

    def to_table(
        self,
        conn_id: str,
        *,
        dialect: Dialect,
        project: str | None = None,
        location: str | None = None,
    ) -> Table:
        """Convert this source into an AirSQL ``Table`` with explicit dialect."""
        return _build_table(
            conn_id=conn_id,
            dialect=dialect,
            database=self.database,
            schema=self.schema,
            name=self.identifier,
            project=project,
            location=location,
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtModelNode:
    """Immutable representation of a validated dbt table/view model."""

    unique_id: str
    package_name: str
    name: str
    alias: str
    database: str | None = None
    schema: str
    relation_name: str | None = None
    materialized: Materialization
    original_file_path: str
    compiled_path: str | None = None
    compiled: bool = False
    compiled_code: str | None = None
    raw_code: str | None = None
    checksum_algorithm: str | None = None
    checksum_value: str | None = None
    depends_on_nodes: tuple[str, ...] = ()
    depends_on_macros: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    meta: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))

    def sql_relation_key(self, dialect: Dialect) -> str:
        """Return the unquoted dot-separated relation key for this model."""
        return _format_sql_relation_key(
            self.relation_name,
            database=self.database,
            schema=self.schema,
            name=self.alias,
            dialect=dialect,
        )

    def to_table(
        self,
        conn_id: str,
        *,
        dialect: Dialect,
        project: str | None = None,
        location: str | None = None,
    ) -> Table:
        """Convert this model into an AirSQL ``Table`` with explicit dialect."""
        return _build_table(
            conn_id=conn_id,
            dialect=dialect,
            database=self.database,
            schema=self.schema,
            name=self.alias,
            project=project,
            location=location,
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtParseOptions:
    """Options controlling selection and fail-closed validation during parsing."""

    select: frozenset[str] | None = None
    include_upstream: bool = True
    allowed_macros: frozenset[str] = frozenset()
    ignore_dbt_tests: bool = False
    allow_project_operations: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtManifestGraph:
    """Validated, topologically ordered subset of a dbt manifest."""

    metadata: DbtManifestMetadata
    models: Mapping[str, DbtModelNode]
    sources: Mapping[str, DbtSourceNode]
    parent_map: Mapping[str, tuple[str, ...]]
    topological_order: tuple[str, ...]
    skipped_tests: tuple[str, ...] = ()


def parse_manifest_schema_version(raw_version: object) -> int:
    """Validate a dbt manifest JSON schema URI and return its major version."""
    if not isinstance(raw_version, str):
        raise UnsupportedDbtArtifactVersionError(
            f'Manifest dbt_schema_version must be a string, got {type(raw_version).__name__}.'
        )
    match = _SCHEMA_VERSION_RE.fullmatch(raw_version)
    if match is None:
        raise UnsupportedDbtArtifactVersionError(
            f"Malformed dbt_schema_version URI: '{raw_version}'."
        )
    version = int(match.group('version'))
    if version not in SUPPORTED_MANIFEST_SCHEMA_VERSIONS:
        supported = ', '.join(
            str(v) for v in sorted(SUPPORTED_MANIFEST_SCHEMA_VERSIONS)
        )
        raise UnsupportedDbtArtifactVersionError(
            f'Unsupported dbt manifest schema version v{version}. '
            f'Supported versions: {supported}.'
        )
    return version


def derive_task_id(
    unique_id: str,
    *,
    prefix: str | None = None,
    strategy: TaskIdStrategy = 'unique_id',
) -> str:
    """Derive a deterministic Airflow-safe task ID from a dbt ``unique_id``."""
    if not isinstance(unique_id, str) or not unique_id.strip():
        raise DbtManifestError('dbt unique_id must be a non-empty string.')
    raw_base = unique_id.rsplit('.', 1)[-1] if strategy == 'model_name' else unique_id
    sanitized_base = _TASK_ID_SANITIZE_RE.sub('_', raw_base)
    if not sanitized_base:
        raise DbtManifestError(f"Cannot derive a non-empty task ID from '{unique_id}'.")
    if prefix:
        sanitized_prefix = _TASK_ID_SANITIZE_RE.sub('_', prefix)
        separator = '' if sanitized_prefix.endswith(('.', '_', '-')) else '.'
        task_id = f'{sanitized_prefix}{separator}{sanitized_base}'
    else:
        task_id = sanitized_base
    if len(task_id) > _MAX_TASK_ID_LENGTH:
        raise DbtManifestError(
            f"Derived task ID '{task_id}' exceeds {_MAX_TASK_ID_LENGTH} characters."
        )
    return task_id


def _parse_generated_at(raw_value: object) -> datetime | None:
    """Parse an optional ISO 8601 timestamp normalized to UTC."""
    if raw_value is None:
        return None
    if not isinstance(raw_value, str) or not raw_value.strip():
        raise DbtManifestError(
            "Manifest metadata field 'generated_at' must be an ISO 8601 string."
        )
    try:
        parsed = datetime.fromisoformat(raw_value)
    except ValueError as exc:
        raise DbtManifestError(
            f"Manifest metadata field 'generated_at' is not valid ISO 8601: '{raw_value}'."
        ) from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _extract_bundle_version(
    raw: Mapping[str, Any],
    meta: Mapping[str, Any],
) -> str | None:
    """Read optional ``bundle_version`` from manifest root or metadata."""
    if 'bundle_version' in raw and raw['bundle_version'] is not None:
        return _require_nonempty_str(raw, 'bundle_version', 'Manifest')
    if 'bundle_version' in meta and meta['bundle_version'] is not None:
        return _require_nonempty_str(meta, 'bundle_version', 'Manifest metadata')
    return None


def _parse_metadata(raw: Mapping[str, Any]) -> DbtManifestMetadata:
    """Validate and extract top-level dbt manifest metadata."""
    meta = _optional_mapping(raw.get('metadata'), "Manifest field 'metadata'")
    if not meta:
        raise DbtManifestError("Manifest is missing required 'metadata' object.")
    raw_schema_version = meta.get('dbt_schema_version')
    schema_version = parse_manifest_schema_version(raw_schema_version)
    adapter_raw = meta.get('adapter_type')
    if not isinstance(adapter_raw, str) or not adapter_raw.strip():
        raise UnsupportedDbtFeatureError(
            "Manifest metadata is missing a valid 'adapter_type'."
        )
    adapter_key = adapter_raw.lower()
    dialect = SUPPORTED_ADAPTER_DIALECTS.get(adapter_key)
    if dialect is None:
        supported = ', '.join(sorted(SUPPORTED_ADAPTER_DIALECTS))
        raise UnsupportedDbtFeatureError(
            f"Unsupported dbt adapter_type '{adapter_raw}'. Supported: {supported}."
        )
    return DbtManifestMetadata(
        dbt_schema_version=str(raw_schema_version),
        schema_version=schema_version,
        adapter_type=adapter_raw,
        dialect=dialect,
        dbt_version=_optional_str(meta, 'dbt_version', 'Manifest metadata'),
        generated_at=_parse_generated_at(meta.get('generated_at')),
        invocation_id=_optional_str(meta, 'invocation_id', 'Manifest metadata'),
        project_name=_optional_str(meta, 'project_name', 'Manifest metadata'),
        project_id=_optional_str(meta, 'project_id', 'Manifest metadata'),
        bundle_version=_extract_bundle_version(raw, meta),
    )


def _node_depends_on(node: Mapping[str, Any], node_id: str) -> tuple[str, ...]:
    """Extract declared ``depends_on.nodes`` from a manifest node."""
    depends_on = node.get('depends_on')
    if depends_on is None:
        return ()
    if not isinstance(depends_on, Mapping):
        raise DbtManifestError(
            f"Node '{node_id}' field 'depends_on' must be an object."
        )
    return _optional_str_tuple(depends_on, 'nodes', f"Node '{node_id}' depends_on")


def _node_depends_on_macros(node: Mapping[str, Any], node_id: str) -> tuple[str, ...]:
    """Extract declared ``depends_on.macros`` from a manifest node."""
    depends_on = node.get('depends_on')
    if depends_on is None:
        return ()
    if not isinstance(depends_on, Mapping):
        raise DbtManifestError(
            f"Node '{node_id}' field 'depends_on' must be an object."
        )
    return _optional_str_tuple(depends_on, 'macros', f"Node '{node_id}' depends_on")


def _node_parents(
    node_id: str,
    node: Mapping[str, Any],
    parent_map: Mapping[str, Any],
) -> tuple[str, ...]:
    """Return merged, deduplicated parent IDs from ``depends_on.nodes`` and ``parent_map``."""
    declared = _node_depends_on(node, node_id)
    mapped_raw = parent_map.get(node_id)
    mapped = (
        _optional_str_tuple(parent_map, node_id, 'Manifest parent_map')
        if mapped_raw is not None
        else ()
    )
    return tuple(dict.fromkeys((*declared, *mapped)))


def _check_project_operations(
    nodes: Mapping[str, Any],
    *,
    allow_project_operations: bool,
) -> None:
    """Reject enabled on-run-start/on-run-end operation nodes unless allowed."""
    if allow_project_operations:
        return
    ops = sorted(
        node_id
        for node_id, node in nodes.items()
        if isinstance(node, Mapping)
        and node.get('resource_type') == 'operation'
        and _is_node_enabled(node)
    )
    if ops:
        raise UnsupportedDbtFeatureError(
            'Enabled dbt operation nodes (on-run-start/on-run-end) are unsupported: '
            f'{", ".join(ops)}. Pass allow_project_operations=True to opt in.'
        )


def _index_models_by_name(nodes: Mapping[str, Any]) -> dict[str, list[str]]:
    """Index model node unique IDs by their short model name."""
    index: dict[str, list[str]] = {}
    for node_id, node in nodes.items():
        if not isinstance(node, Mapping) or node.get('resource_type') != 'model':
            continue
        name = node.get('name')
        if isinstance(name, str) and name:
            index.setdefault(name, []).append(node_id)
    return index


def _resolve_single_selector(
    selector: str,
    *,
    nodes: Mapping[str, Any],
    sources: Mapping[str, Any],
    models_by_name: Mapping[str, list[str]],
) -> str:
    """Resolve one model selector (unique_id or model name) failing closed."""
    if selector in nodes:
        node = nodes[selector]
        if not isinstance(node, Mapping):
            raise DbtManifestError(f"Manifest node '{selector}' must be an object.")
        resource_type = node.get('resource_type')
        if resource_type != 'model':
            raise UnsupportedDbtFeatureError(
                f"Selected resource '{selector}' has unsupported type '{resource_type}'."
            )
        if not _is_node_enabled(node):
            raise DbtManifestError(f"Selected model '{selector}' is disabled.")
        return selector
    if selector in sources:
        raise UnsupportedDbtFeatureError(
            f"Selected resource '{selector}' is a dbt source, not a model."
        )
    matches = sorted(models_by_name.get(selector, ()))
    if not matches:
        raise DbtManifestError(f"Unknown dbt model selector '{selector}'.")
    if len(matches) > 1:
        raise DbtManifestError(
            f"Ambiguous dbt model selector '{selector}' matches: {', '.join(matches)}."
        )
    match_id = matches[0]
    match_node = nodes[match_id]
    if not isinstance(match_node, Mapping) or not _is_node_enabled(match_node):
        raise DbtManifestError(f"Selected model '{match_id}' is disabled.")
    return match_id


def _expand_upstream_models(
    initial_ids: list[str],
    *,
    nodes: Mapping[str, Any],
    sources: Mapping[str, Any],
    parent_map: Mapping[str, Any],
) -> set[str]:
    """Transitively expand upstream model dependencies, failing closed."""
    selected: set[str] = set(initial_ids)
    queue: deque[str] = deque(initial_ids)
    while queue:
        current_id = queue.popleft()
        current_node = nodes[current_id]
        for parent_id in _node_parents(current_id, current_node, parent_map):
            if parent_id in sources or parent_id in selected:
                continue
            parent_node = nodes.get(parent_id)
            if parent_node is None:
                raise DbtManifestError(
                    f"Model '{current_id}' references unknown parent '{parent_id}'."
                )
            if not isinstance(parent_node, Mapping):
                raise DbtManifestError(
                    f"Manifest node '{parent_id}' must be an object."
                )
            resource_type = parent_node.get('resource_type')
            if resource_type != 'model':
                raise UnsupportedDbtFeatureError(
                    f"Model '{current_id}' depends on unsupported resource "
                    f"'{parent_id}' (type '{resource_type}')."
                )
            if not _is_node_enabled(parent_node):
                raise DbtManifestError(
                    f"Model '{current_id}' depends on disabled model '{parent_id}'."
                )
            selected.add(parent_id)
            queue.append(parent_id)
    return selected


def _resolve_selected_model_ids(
    *,
    nodes: Mapping[str, Any],
    sources: Mapping[str, Any],
    parent_map: Mapping[str, Any],
    opts: DbtParseOptions,
) -> set[str]:
    """Determine the set of model unique IDs to validate and include."""
    if opts.select is None:
        return {
            node_id
            for node_id, node in nodes.items()
            if isinstance(node, Mapping)
            and node.get('resource_type') == 'model'
            and _is_node_enabled(node)
        }
    models_by_name = _index_models_by_name(nodes)
    initial = [
        _resolve_single_selector(
            selector,
            nodes=nodes,
            sources=sources,
            models_by_name=models_by_name,
        )
        for selector in sorted(opts.select)
    ]
    if not opts.include_upstream:
        return set(initial)
    return _expand_upstream_models(
        initial, nodes=nodes, sources=sources, parent_map=parent_map
    )


def _check_forbidden_macro_name(model_id: str, macro_id: str) -> None:
    """Reject inherently forbidden macro identifiers even if allowlisted."""
    lowered = macro_id.lower()
    tail = lowered.rsplit('.', 1)[-1]
    if tail in _FORBIDDEN_MACRO_NAMES:
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' depends on forbidden macro '{macro_id}'."
        )
    if 'dbt_utils.star' in lowered:
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' depends on forbidden macro '{macro_id}'."
        )


def _check_forbidden_patterns(model_id: str, source_label: str, text: str) -> None:
    """Reject stateful, incremental, or metadata-querying macro/SQL constructs."""
    for label, pattern in _FORBIDDEN_MACRO_PATTERNS:
        if pattern.search(text) is not None:
            raise UnsupportedDbtFeatureError(
                f"Model '{model_id}' uses forbidden construct '{label}' in {source_label}."
            )


def _validate_model_macros(
    model_id: str,
    *,
    depends_on_macros: tuple[str, ...],
    raw_code: str | None,
    macros: Mapping[str, Any],
    allowed_macros: frozenset[str],
) -> None:
    """Validate model raw SQL and macro dependencies against security/purity rules."""
    if raw_code is not None:
        _check_forbidden_patterns(model_id, 'raw_code', raw_code)
    allowed = SAFE_BUILTIN_MATERIALIZATION_MACROS | allowed_macros
    for macro_id in depends_on_macros:
        _check_forbidden_macro_name(model_id, macro_id)
        macro_obj = macros.get(macro_id)
        if isinstance(macro_obj, Mapping):
            macro_sql = macro_obj.get('macro_sql')
            if isinstance(macro_sql, str) and macro_sql:
                _check_forbidden_patterns(model_id, f"macro '{macro_id}'", macro_sql)
        if macro_id not in allowed:
            raise UnsupportedDbtFeatureError(
                f"Model '{model_id}' depends on disallowed macro '{macro_id}'. "
                'Add it to allowed_macros only if it is pure and side-effect free.'
            )


def _validate_model_config(model_id: str, node: Mapping[str, Any]) -> Materialization:
    """Validate model language, materialization, hooks, contracts, and options."""
    language = node.get('language', 'sql')
    if language != 'sql':
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' uses unsupported language '{language}'; only 'sql' is supported."
        )
    config = _optional_mapping(node.get('config'), f"Model '{model_id}' config")
    materialized = config.get('materialized', 'view')
    if (
        not isinstance(materialized, str)
        or materialized not in SUPPORTED_MATERIALIZATIONS
    ):
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' uses unsupported materialization '{materialized}'. "
            'Only table and view are supported.'
        )
    for key in _FORBIDDEN_CONFIG_KEYS:
        if key in config and _is_non_empty_value(config[key]):
            raise UnsupportedDbtFeatureError(
                f"Model '{model_id}' sets unsupported config '{key}'."
            )
    contract = config.get('contract')
    if isinstance(contract, Mapping) and contract.get('enforced') is True:
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' enables unsupported contract enforcement."
        )
    return 'table' if materialized == 'table' else 'view'


def _parse_checksum(
    node: Mapping[str, Any],
    model_id: str,
) -> tuple[str | None, str | None]:
    """Extract optional source checksum algorithm and value from a model node."""
    checksum = node.get('checksum')
    if checksum is None:
        return None, None
    if not isinstance(checksum, Mapping):
        raise DbtManifestError(
            f"Model '{model_id}' field 'checksum' must be an object."
        )
    algo = _optional_str(checksum, 'name', f"Model '{model_id}' checksum")
    value = _optional_str(checksum, 'checksum', f"Model '{model_id}' checksum")
    return algo, value


def _parse_code_field(
    node: Mapping[str, Any],
    *,
    primary: str,
    fallback: str,
    model_id: str,
) -> str | None:
    """Read v11/v12 code field falling back to v10 SQL field when absent."""
    if node.get(primary) is not None:
        return _optional_str(node, primary, f"Model '{model_id}'")
    return _optional_str(node, fallback, f"Model '{model_id}'")


def _parse_model_node(
    model_id: str,
    node: Mapping[str, Any],
    *,
    macros: Mapping[str, Any],
    allowed_macros: frozenset[str],
) -> DbtModelNode:
    """Validate and convert a raw manifest model dictionary into ``DbtModelNode``."""
    materialized = _validate_model_config(model_id, node)
    raw_code = _parse_code_field(
        node, primary='raw_code', fallback='raw_sql', model_id=model_id
    )
    compiled_code = _parse_code_field(
        node, primary='compiled_code', fallback='compiled_sql', model_id=model_id
    )
    depends_on_nodes = _node_depends_on(node, model_id)
    depends_on_macros = _node_depends_on_macros(node, model_id)
    _validate_model_macros(
        model_id,
        depends_on_macros=depends_on_macros,
        raw_code=raw_code,
        macros=macros,
        allowed_macros=allowed_macros,
    )
    label = f"Model '{model_id}'"
    name = _require_nonempty_str(node, 'name', label)
    alias = _optional_str(node, 'alias', label) or name
    checksum_algorithm, checksum_value = _parse_checksum(node, model_id)
    raw_meta = _optional_mapping(node.get('meta'), f'{label} meta')
    return DbtModelNode(
        unique_id=_optional_str(node, 'unique_id', label) or model_id,
        package_name=_require_nonempty_str(node, 'package_name', label),
        name=name,
        alias=alias,
        database=_optional_str(node, 'database', label),
        schema=_require_nonempty_str(node, 'schema', label),
        relation_name=_optional_str(node, 'relation_name', label),
        materialized=materialized,
        original_file_path=_require_nonempty_str(node, 'original_file_path', label),
        compiled_path=_optional_str(node, 'compiled_path', label),
        compiled=node.get('compiled') is True,
        compiled_code=compiled_code,
        raw_code=raw_code,
        checksum_algorithm=checksum_algorithm,
        checksum_value=checksum_value,
        depends_on_nodes=depends_on_nodes,
        depends_on_macros=depends_on_macros,
        tags=_optional_str_tuple(node, 'tags', label),
        meta=_freeze_mapping(raw_meta),
    )


def _parse_source_node(source_id: str, node: Mapping[str, Any]) -> DbtSourceNode:
    """Validate and convert a raw manifest source dictionary into ``DbtSourceNode``."""
    label = f"Source '{source_id}'"
    name = _require_nonempty_str(node, 'name', label)
    identifier = _optional_str(node, 'identifier', label) or name
    raw_meta = _optional_mapping(node.get('meta'), f'{label} meta')
    return DbtSourceNode(
        unique_id=_optional_str(node, 'unique_id', label) or source_id,
        package_name=_require_nonempty_str(node, 'package_name', label),
        source_name=_require_nonempty_str(node, 'source_name', label),
        name=name,
        identifier=identifier,
        database=_optional_str(node, 'database', label),
        schema=_require_nonempty_str(node, 'schema', label),
        relation_name=_optional_str(node, 'relation_name', label),
        meta=_freeze_mapping(raw_meta),
    )


def _validate_unselected_parent(model_id: str, parent_id: str, node: object) -> None:
    """Fail closed when an unselected parent model is unsupported or disabled."""
    if not isinstance(node, Mapping):
        raise DbtManifestError(f"Manifest node '{parent_id}' must be an object.")
    resource_type = node.get('resource_type')
    if resource_type != 'model':
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' depends on unsupported resource "
            f"'{parent_id}' (type '{resource_type}')."
        )
    if not _is_node_enabled(node):
        raise DbtManifestError(
            f"Model '{model_id}' depends on disabled model '{parent_id}'."
        )
    config = _optional_mapping(node.get('config'), f"Model '{parent_id}' config")
    materialized = config.get('materialized', 'view')
    if (
        not isinstance(materialized, str)
        or materialized not in SUPPORTED_MATERIALIZATIONS
    ):
        raise UnsupportedDbtFeatureError(
            f"Model '{model_id}' depends on unsupported parent materialization "
            f"'{materialized}' on '{parent_id}'."
        )


def _collect_dependencies(
    selected_ids: set[str],
    *,
    nodes: Mapping[str, Any],
    raw_sources: Mapping[str, Any],
    raw_parent_map: Mapping[str, Any],
) -> tuple[dict[str, DbtSourceNode], dict[str, tuple[str, ...]]]:
    """Validate parents of selected models and collect referenced sources."""
    used_sources: dict[str, DbtSourceNode] = {}
    graph_parent_map: dict[str, tuple[str, ...]] = {}
    for model_id in sorted(selected_ids):
        parents = _node_parents(model_id, nodes[model_id], raw_parent_map)
        for parent_id in parents:
            if parent_id in raw_sources:
                raw_source = raw_sources[parent_id]
                if not isinstance(raw_source, Mapping):
                    raise DbtManifestError(
                        f"Manifest source '{parent_id}' must be an object."
                    )
                used_sources.setdefault(
                    parent_id, _parse_source_node(parent_id, raw_source)
                )
            elif parent_id in selected_ids:
                continue
            elif parent_id in nodes:
                _validate_unselected_parent(model_id, parent_id, nodes[parent_id])
            else:
                raise DbtManifestError(
                    f"Model '{model_id}' references unknown parent '{parent_id}'."
                )
        graph_parent_map[model_id] = tuple(sorted(set(parents)))
    return used_sources, graph_parent_map


def _topological_sort(
    selected_ids: set[str],
    parent_map: Mapping[str, tuple[str, ...]],
) -> tuple[str, ...]:
    """Return a deterministic Kahn topological order with lexicographic ties."""
    in_degree: dict[str, int] = dict.fromkeys(selected_ids, 0)
    children: dict[str, list[str]] = {mid: [] for mid in selected_ids}
    for model_id in sorted(selected_ids):
        for parent_id in parent_map[model_id]:
            if parent_id in selected_ids:
                children[parent_id].append(model_id)
                in_degree[model_id] += 1
    heap: list[str] = [mid for mid, deg in in_degree.items() if deg == 0]
    heapq.heapify(heap)
    order: list[str] = []
    while heap:
        current = heapq.heappop(heap)
        order.append(current)
        for child_id in children[current]:
            in_degree[child_id] -= 1
            if in_degree[child_id] == 0:
                heapq.heappush(heap, child_id)
    if len(order) != len(selected_ids):
        remaining = sorted(selected_ids.difference(order))
        raise DbtManifestError(
            f'Cycle detected in dbt model dependency graph: {", ".join(remaining)}.'
        )
    return tuple(order)


def _check_dbt_tests(
    selected_ids: set[str],
    *,
    nodes: Mapping[str, Any],
    raw_parent_map: Mapping[str, Any],
    ignore_dbt_tests: bool,
) -> tuple[str, ...]:
    """Reject or record enabled dbt tests attached to any selected model."""
    blocking: list[str] = []
    for node_id, node in nodes.items():
        if not isinstance(node, Mapping) or node.get('resource_type') != 'test':
            continue
        if not _is_node_enabled(node):
            continue
        parents = _node_parents(node_id, node, raw_parent_map)
        if any(parent_id in selected_ids for parent_id in parents):
            blocking.append(node_id)
    blocking.sort()
    if blocking and not ignore_dbt_tests:
        raise UnsupportedDbtFeatureError(
            'Selected dbt models have enabled dbt tests that AirSQL does not execute: '
            f'{", ".join(blocking)}. Replace them with @sql.check / staged_validation, '
            'or pass ignore_dbt_tests=True to skip them explicitly.'
        )
    return tuple(blocking)


def parse_dbt_manifest(
    raw: Mapping[str, Any],
    *,
    options: DbtParseOptions | None = None,
) -> DbtManifestGraph:
    """Parse and fail-closed validate a dbt manifest dictionary.

    Args:
        raw: Decoded JSON object from ``target/manifest.json``.
        options: Optional selection and validation policy options.

    Returns:
        A frozen, topologically ordered ``DbtManifestGraph``.

    Raises:
        DbtManifestError: On malformed structure, unknown/disabled refs, or cycles.
        UnsupportedDbtArtifactVersionError: On unsupported or malformed schema version.
        UnsupportedDbtFeatureError: On unsupported adapters, features, macros, or tests.
    """
    if not isinstance(raw, Mapping):
        raise DbtManifestError(
            f'Manifest root must be a mapping, got {type(raw).__name__}.'
        )
    opts = options or DbtParseOptions()
    metadata = _parse_metadata(raw)
    nodes = _optional_mapping(raw.get('nodes'), "Manifest field 'nodes'")
    if 'nodes' not in raw:
        raise DbtManifestError("Manifest is missing required 'nodes' object.")
    raw_sources = _optional_mapping(raw.get('sources'), "Manifest field 'sources'")
    macros = _optional_mapping(raw.get('macros'), "Manifest field 'macros'")
    raw_parent_map = _optional_mapping(
        raw.get('parent_map'), "Manifest field 'parent_map'"
    )
    _check_project_operations(
        nodes, allow_project_operations=opts.allow_project_operations
    )
    selected_ids = _resolve_selected_model_ids(
        nodes=nodes, sources=raw_sources, parent_map=raw_parent_map, opts=opts
    )
    parsed_models = {
        model_id: _parse_model_node(
            model_id,
            nodes[model_id],
            macros=macros,
            allowed_macros=opts.allowed_macros,
        )
        for model_id in sorted(selected_ids)
    }
    used_sources, graph_parent_map = _collect_dependencies(
        selected_ids,
        nodes=nodes,
        raw_sources=raw_sources,
        raw_parent_map=raw_parent_map,
    )
    topo_order = _topological_sort(selected_ids, graph_parent_map)
    skipped_tests = _check_dbt_tests(
        selected_ids,
        nodes=nodes,
        raw_parent_map=raw_parent_map,
        ignore_dbt_tests=opts.ignore_dbt_tests,
    )
    return DbtManifestGraph(
        metadata=metadata,
        models=MappingProxyType({mid: parsed_models[mid] for mid in topo_order}),
        sources=MappingProxyType({
            sid: used_sources[sid] for sid in sorted(used_sources)
        }),
        parent_map=MappingProxyType({mid: graph_parent_map[mid] for mid in topo_order}),
        topological_order=topo_order,
        skipped_tests=skipped_tests,
    )
