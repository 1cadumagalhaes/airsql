"""Immutable logical SQL definitions and static inspection helpers."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

from airsql import modes
from airsql.bundles import (
    ActiveBundle,
    BundleLookupOptions,
    PairedBundleArtifact,
    resolve_active_bundle,
    resolve_paired_bundle_artifacts,
)
from airsql.file import File, resolve_sql_path
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Callable

_logger = logging.getLogger(__name__)

type OperationKind = Literal[
    'write', 'ddl', 'dataframe', 'records', 'scalar', 'check', 'export', 'load'
]
type SQLProvider = StaticSQL | SQLFileSource | CallableSQL

_VALID_OPERATIONS: frozenset[str] = frozenset({
    'write',
    'ddl',
    'dataframe',
    'records',
    'scalar',
    'check',
    'export',
    'load',
})
_MODE_TYPES = (
    modes.Append,
    modes.Replace,
    modes.FailIfExists,
    modes.Merge,
    modes.DeleteInsert,
    modes.ExecuteDDL,
    modes.SCD2,
)
_NON_INPUT_KEYS: frozenset[str] = frozenset({
    'source_table',
    'output_table',
    'ddl_output_table',
    'outlets',
    'inlets',
    'mode',
    'sql',
    'sql_file',
    'sql_search_dirs',
    'sql_caller_dir',
    'sql_base_path',
    'bundle_manifest',
    'require_manifest_version',
    'prefer_compiled_sql',
    '_sql_provider',
    'query_params',
    'parameters',
    'template_vars',
    'dynamic_params',
    'op_kwargs',
    'op_args',
    'task_id',
    'retries',
    'pool',
    'params',
    'map_index_template',
    'dag',
    'task_group',
    'default_args',
    'path',
    'storage_conn_id',
    'batch_size',
    'max_rows_per_file',
    'shard_size_mb',
    'compression',
    'if_exists',
    'create_if_missing',
    'create_if_empty',
    'evolve_schema',
    'sources',
    'execution_engine',
    'authored_dialect',
    'execution_dialect',
    'source_schemas',
    'source_stats',
    'endpoint_capabilities',
    'federation_mappings',
    'planner_policy',
    'staging_routes',
    'staging_path',
    'source_capabilities',
    'target_capabilities',
    'schema_contract',
})


@dataclass(frozen=True, slots=True)
class TableInput:
    """Table reference used as an input to a SQL transformation."""

    table: Table
    name: str | None = None


@dataclass(frozen=True, slots=True)
class StaticSQL:
    """Inline SQL string provider."""

    sql: str


@dataclass(frozen=True, slots=True)
class SQLFileSource:
    """SQL file provider resolved lazily at runtime."""

    file_path: str
    base_path: str | None = None
    caller_dir: str | None = None
    search_dirs: tuple[str, ...] = ()
    append_sql_suffix: bool = False
    manifest_path: str | None = None
    require_manifest_version: bool = False
    prefer_compiled: bool = False


@dataclass(frozen=True, slots=True)
class CallableSQL:
    """Reference to a callable that produces SQL only at runtime."""

    callable_name: str
    module: str | None = None
    qualname: str | None = None

    @classmethod
    def from_callable(cls, fn: Callable[..., Any]) -> CallableSQL:
        """Build a static callable reference without invoking ``fn``."""
        name = getattr(fn, '__name__', None) or type(fn).__name__
        return cls(
            callable_name=str(name),
            module=getattr(fn, '__module__', None),
            qualname=getattr(fn, '__qualname__', None),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecutionPolicy:
    """Execution-time options that affect how SQL runs."""

    dry_run: bool = False
    location: str | None = None
    lock_timeout: int | str | None = None
    statement_timeout: int | str | None = None
    job_timeout_ms: int | None = None
    priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None
    maximum_bytes_billed: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class StaticSQLInspection:
    """Static inspection result for a SQL transformation definition."""

    operation: OperationKind
    provider_kind: Literal['static', 'file', 'callable']
    sql_status: Literal['static', 'file', 'unresolved']
    sql: str | None = None
    sql_file: str | None = None
    callable_name: str | None = None
    unresolved_reason: str | None = None
    has_templates: bool | None = None

    @property
    def is_resolved(self) -> bool:
        """Return True when SQL text is statically known."""
        return self.sql_status == 'static'

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'operation': self.operation,
            'provider_kind': self.provider_kind,
            'sql_status': self.sql_status,
            'sql': self.sql,
            'sql_file': self.sql_file,
            'callable_name': self.callable_name,
            'unresolved_reason': self.unresolved_reason,
            'has_templates': self.has_templates,
            'is_resolved': self.is_resolved,
        }


def _table_key(table: Table) -> tuple[object, ...]:
    return (
        table.conn_id,
        table.table_name,
        table.project,
        table.location,
        table.db_type,
        table.temporary,
        table.temp_schema,
        table.temporary_mode,
    )


def _table_payload(table: Table) -> dict[str, Any]:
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


_PAIR_LEN: int = 2


def _named_sources_from_value(
    raw: object,
) -> tuple[tuple[str, Table], ...]:
    """Normalize a named-source declaration into insertion-ordered pairs."""
    if isinstance(raw, Mapping):
        return tuple(
            (str(key), value) for key, value in raw.items() if isinstance(value, Table)
        )
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        return tuple(
            (str(item[0]), item[1])
            for item in raw
            if isinstance(item, tuple)
            and len(item) == _PAIR_LEN
            and isinstance(item[1], Table)
        )
    return ()


def _engine_name(raw: object) -> str | None:
    """Return the connection/engine name for a string, capability, or table."""
    if isinstance(raw, str):
        return raw.strip() or None
    conn_id = getattr(raw, 'conn_id', None)
    return conn_id if isinstance(conn_id, str) and conn_id else None


def _json_safe(value: object) -> Any:  # noqa: ANN401
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_json_safe(item) for item in value]
    return str(value)


def _is_xcom_like(value: object) -> bool:
    if isinstance(value, os.PathLike):
        return False
    # ObjectStoragePath (ProxyUPath) exposes pathlib-style .resolve(strict=False)
    # and does not implement os.PathLike, so exclude it without importing airflow.
    if callable(getattr(value, 'as_uri', None)) and hasattr(value, 'protocol'):
        return False
    return callable(getattr(value, 'resolve', None))


def _append_table_input(
    entries: list[TableInput],
    seen: dict[tuple[object, ...], int],
    table: Table,
    name: str | None,
) -> None:
    key = _table_key(table)
    index = seen.get(key)
    if index is None:
        seen[key] = len(entries)
        entries.append(TableInput(table=table, name=name))
    elif entries[index].name is None and name is not None:
        entries[index] = TableInput(table=entries[index].table, name=name)


def _collect_tables(
    value: object,
    entries: list[TableInput],
    seen: dict[tuple[object, ...], int],
) -> None:
    if _is_xcom_like(value):
        return
    if isinstance(value, Table):
        _append_table_input(entries, seen, value, None)
        return
    if isinstance(value, Mapping):
        for key, item in value.items():
            if key == 'output_table':
                continue
            if isinstance(item, Table):
                name = key if isinstance(key, str) else None
                _append_table_input(entries, seen, item, name)
            else:
                _collect_tables(item, entries, seen)
        return
    if isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            _collect_tables(item, entries, seen)


def collect_table_inputs(
    source_table: Table | Sequence[Table] | None = None,
    *containers: object,
) -> tuple[TableInput, ...]:
    """Collect and deduplicate literal ``Table`` inputs from declaration values."""
    entries: list[TableInput] = []
    seen: dict[tuple[object, ...], int] = {}
    if source_table is not None:
        if isinstance(source_table, Table):
            _append_table_input(entries, seen, source_table, 'source_table')
        else:
            _collect_tables(source_table, entries, seen)
    for container in containers:
        _collect_tables(container, entries, seen)
    return tuple(entries)


def extract_parameter_names(
    query_params: Mapping[str, Any] | None,
    parameters: object = None,
) -> tuple[str, ...]:
    """Return sorted unique parameter names without retaining any values."""
    names: set[str] = set()
    for mapping in (query_params, parameters):
        if isinstance(mapping, Mapping):
            names.update(str(k) for k in mapping if isinstance(k, str))
    return tuple(sorted(names))


def resolve_file_artifact(
    source: SQLFileSource,
    *,
    render_fn: Callable[[str], str] | None = None,
    context: Mapping[str, Any] | None = None,
    bundle: Any | None = None,  # noqa: ANN401
) -> tuple[str, ActiveBundle | None, PairedBundleArtifact | None]:
    """Resolve a ``SQLFileSource`` along with optional bundle and manifest metadata."""
    raw_path = (
        render_fn(source.file_path) if render_fn is not None else source.file_path
    )
    if source.append_sql_suffix and not raw_path.endswith('.sql'):
        raw_path = f'{raw_path}.sql'
    manifest_path = (
        render_fn(source.manifest_path)
        if source.manifest_path is not None and render_fn is not None
        else source.manifest_path
    )
    base_path = Path(source.base_path) if source.base_path else None
    caller_dir = Path(source.caller_dir) if source.caller_dir else None
    if manifest_path is not None:
        paired = resolve_paired_bundle_artifacts(
            raw_path,
            context=context,
            bundle=bundle,
            manifest_path=manifest_path,
            options=BundleLookupOptions(
                base_path=base_path,
                caller_dir=caller_dir,
                extra_search_dirs=source.search_dirs,
                append_sql_suffix=False,
                require_manifest_version=source.require_manifest_version,
                prefer_compiled=source.prefer_compiled,
            ),
        )
        return (
            paired.select_sql(prefer_compiled=source.prefer_compiled),
            paired.bundle,
            paired,
        )
    active = (
        resolve_active_bundle(context, bundle=bundle)
        if context is not None or bundle is not None
        else None
    )
    resolved = resolve_sql_path(
        raw_path,
        base_path=base_path,
        caller_dir=caller_dir,
        extra_search_dirs=source.search_dirs,
        context=context if active is not None else None,
        bundle=active,
    )
    return resolved.read_text(encoding='utf-8'), active, None


def resolve_file_sql(
    source: SQLFileSource,
    *,
    render_fn: Callable[[str], str] | None = None,
    context: Mapping[str, Any] | None = None,
    bundle: Any | None = None,  # noqa: ANN401
) -> str:
    """Resolve and read a ``SQLFileSource`` at runtime."""
    return resolve_file_artifact(
        source,
        render_fn=render_fn,
        context=context,
        bundle=bundle,
    )[0]


def materialize_callable_sql(
    fn: Callable[..., Any],
    args: Sequence[Any],
    kwargs: Mapping[str, Any],
    *,
    context: Mapping[str, Any] | None = None,
    bundle: Any | None = None,  # noqa: ANN401
) -> tuple[str, dict[str, Any]]:
    """Invoke a SQL-producing callable exactly once and normalize its result."""
    result = fn(*args, **kwargs)
    if isinstance(result, str):
        return result, {}
    if isinstance(result, File):
        return result.read_content(context=context, bundle=bundle), dict(
            result.variables
        )
    raise ValueError(
        f'Decorated function {getattr(fn, "__name__", "unknown")} '
        'must return a SQL string or airsql.File.'
    )


def _provider_payload(provider: SQLProvider) -> dict[str, Any]:
    if isinstance(provider, StaticSQL):
        return {'kind': 'static', 'sql': provider.sql}
    if isinstance(provider, SQLFileSource):
        payload: dict[str, Any] = {
            'kind': 'file',
            'file_path': provider.file_path,
            'base_path': provider.base_path,
        }
        if provider.manifest_path is not None:
            payload['manifest_path'] = provider.manifest_path
        return payload
    return {
        'kind': 'callable',
        'callable_name': provider.qualname or provider.callable_name,
        'module': provider.module,
    }


@dataclass(frozen=True, slots=True, kw_only=True)
class SQLTransformationDefinition:
    """Immutable, connection-free description of a SQL transformation."""

    operation: OperationKind
    provider: SQLProvider
    source_conn: str | None = None
    inputs: tuple[TableInput, ...] = ()
    output: Table | None = None
    write_mode: modes.WriteMode | None = None
    policy: ExecutionPolicy = field(default_factory=ExecutionPolicy)
    timestamp_column: str | None = None
    as_dict: bool = True
    parameter_names: tuple[str, ...] = ()
    named_sources: tuple[tuple[str, Table], ...] = ()
    execution_engine: str | None = None
    authored_dialect: str | None = None
    execution_dialect: str | None = None

    @property
    def input_tables(self) -> tuple[Table, ...]:
        """Return unique input tables in declaration order without I/O."""
        seen: set[tuple[object, ...]] = set()
        tables: list[Table] = []
        for table_input in self.inputs:
            key = _table_key(table_input.table)
            if key not in seen:
                seen.add(key)
                tables.append(table_input.table)
        return tuple(tables)

    def effective_location(self) -> str | None:
        """Resolve execution location from policy, DDL output, or inputs."""
        if self.policy.location is not None:
            return self.policy.location
        if (
            self.operation == 'ddl'
            and self.output is not None
            and self.output.location is not None
        ):
            return self.output.location
        locations = {
            table.location for table in self.input_tables if table.location is not None
        }
        if len(locations) > 1:
            _logger.warning(
                'Conflicting source_table locations %s; falling back to connection/default location',
                sorted(locations),
            )
            return None
        return next(iter(locations)) if len(locations) == 1 else None

    def inspect_static(self) -> StaticSQLInspection:
        """Inspect static SQL metadata without loading files or connections."""
        provider = self.provider
        if isinstance(provider, StaticSQL):
            return StaticSQLInspection(
                operation=self.operation,
                provider_kind='static',
                sql_status='static',
                sql=provider.sql,
                has_templates=('{{' in provider.sql or '{%' in provider.sql),
            )
        if isinstance(provider, SQLFileSource):
            return StaticSQLInspection(
                operation=self.operation,
                provider_kind='file',
                sql_status='file',
                sql_file=provider.file_path,
                unresolved_reason=f"SQL file '{provider.file_path}' is loaded at runtime",
            )
        callable_name = provider.qualname or provider.callable_name
        return StaticSQLInspection(
            operation=self.operation,
            provider_kind='callable',
            sql_status='unresolved',
            callable_name=callable_name,
            unresolved_reason=(
                f"Dynamic SQL callable '{callable_name}' is evaluated only at runtime"
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary with no runtime or secret values."""
        write_mode = (
            None
            if self.write_mode is None
            else _json_safe({
                'type': type(self.write_mode).__name__,
                **asdict(self.write_mode),
            })
        )
        payload: dict[str, Any] = {
            'operation': self.operation,
            'provider': _provider_payload(self.provider),
            'source_conn': self.source_conn,
            'inputs': [
                {'name': item.name, 'table': _table_payload(item.table)}
                for item in self.inputs
            ],
            'output': None if self.output is None else _table_payload(self.output),
            'write_mode': write_mode,
            'policy': _json_safe(asdict(self.policy)),
            'timestamp_column': self.timestamp_column,
            'as_dict': self.as_dict,
            'parameter_names': list(self.parameter_names),
        }
        # Emitted only when declared so existing definitions stay byte-identical.
        if self.named_sources:
            payload['named_sources'] = [
                {'name': name, 'table': _table_payload(table)}
                for name, table in self.named_sources
            ]
        if self.execution_engine is not None:
            payload['execution_engine'] = self.execution_engine
        if self.authored_dialect is not None:
            payload['authored_dialect'] = self.authored_dialect
        if self.execution_dialect is not None:
            payload['execution_dialect'] = self.execution_dialect
        return payload


def _is_provider(value: object) -> bool:
    return isinstance(value, (StaticSQL, SQLFileSource, CallableSQL))


def _file_source(file: File) -> SQLFileSource:
    base_path = str(file.base_path) if file.base_path is not None else None
    caller_dir = str(file._caller_dir) if file._caller_dir is not None else None
    manifest_path = str(file.manifest_path) if file.manifest_path is not None else None
    return SQLFileSource(
        file_path=str(file.file_path),
        base_path=base_path,
        caller_dir=caller_dir,
        manifest_path=manifest_path,
        require_manifest_version=file.require_manifest_version,
        prefer_compiled=file.prefer_compiled,
    )


def _opt_str(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _opt_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    return value if isinstance(value, int) else None


def _opt_int_or_str(value: object) -> int | str | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, str)):
        return value
    return None


def _str_tuple(value: object) -> tuple[str, ...]:
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return tuple(str(item) for item in value)
    return ()


def _provider_from_values(
    values: Mapping[str, Any], fn: Callable[..., Any] | None
) -> SQLProvider:
    provider = values.get('_sql_provider')
    if _is_provider(provider):
        return cast('SQLProvider', provider)
    sql_value = values.get('sql')
    sql_file = values.get('sql_file')
    if sql_value is not None and sql_file is not None:
        raise ValueError('Provide either sql or sql_file, not both.')
    if sql_file is not None:
        raw_manifest = values.get('bundle_manifest')
        return SQLFileSource(
            file_path=str(sql_file),
            base_path=_opt_str(values.get('sql_base_path')),
            caller_dir=_opt_str(values.get('sql_caller_dir')),
            search_dirs=_str_tuple(values.get('sql_search_dirs')),
            append_sql_suffix=True,
            manifest_path=str(raw_manifest) if raw_manifest is not None else None,
            require_manifest_version=bool(
                values.get('require_manifest_version', False)
            ),
            prefer_compiled=bool(values.get('prefer_compiled_sql', False)),
        )
    if isinstance(sql_value, File):
        return _file_source(sql_value)
    if isinstance(sql_value, str):
        return StaticSQL(sql=sql_value)
    if fn is not None and callable(fn):
        return CallableSQL.from_callable(fn)
    return CallableSQL(callable_name='unknown')


def _operation_kind(operator_class: object) -> OperationKind:
    kind = getattr(operator_class, '_operation_kind', None)
    if isinstance(kind, str) and kind in _VALID_OPERATIONS:
        return cast('OperationKind', kind)
    raise TypeError(
        f'Unsupported operator class for SQL definition: {operator_class!r}'
    )


def _operation_and_output(
    operator_class: object, values: Mapping[str, Any]
) -> tuple[OperationKind, Table | None]:
    base_kind = _operation_kind(operator_class)
    mode = values.get('mode')
    raw_output = values.get('output_table')
    output_table = raw_output if isinstance(raw_output, Table) else None
    raw_ddl = values.get('ddl_output_table')
    ddl_output = raw_ddl if isinstance(raw_ddl, Table) else None
    if isinstance(mode, modes.ExecuteDDL):
        return 'ddl', ddl_output or output_table
    return base_kind, output_table


_LOAD_IF_EXISTS_MODES: dict[str, modes.WriteMode] = {
    'append': modes.Append(),
    'replace': modes.Replace(truncate=False),
    'truncate': modes.Replace(truncate=True),
    'fail': modes.FailIfExists(),
}


def _resolve_write_mode(
    operator_class: object, values: Mapping[str, Any]
) -> modes.WriteMode | None:
    mode = values.get('mode')
    if isinstance(mode, _MODE_TYPES):
        return mode
    conflicts = values.get('conflict_columns')
    if isinstance(conflicts, Sequence) and not isinstance(conflicts, (str, bytes)):
        updates = values.get('update_columns')
        update_tuple = (
            tuple(str(item) for item in updates)
            if isinstance(updates, Sequence) and not isinstance(updates, (str, bytes))
            else None
        )
        return modes.Merge(
            tuple(str(item) for item in conflicts),
            update_tuple,
            bool(values.get('pre_truncate', False)),
            _opt_str(values.get('update_where')),
        )
    delete_where = values.get('delete_where')
    if isinstance(delete_where, str):
        return modes.DeleteInsert(delete_where)
    default_mode = getattr(operator_class, '_default_mode', None)
    if isinstance(default_mode, _MODE_TYPES):
        return default_mode
    kind = getattr(operator_class, '_operation_kind', None)
    if kind == 'write':
        mode = (
            modes.Replace(truncate=True)
            if values.get('pre_truncate')
            else modes.Append()
        )
    elif kind == 'load':
        raw_if_exists = values.get('if_exists')
        key = raw_if_exists if isinstance(raw_if_exists, str) else 'append'
        mode = _LOAD_IF_EXISTS_MODES.get(key, modes.Append())
    else:
        mode = None
    return mode


def _build_policy(values: Mapping[str, Any]) -> ExecutionPolicy:
    return ExecutionPolicy(
        dry_run=bool(values.get('dry_run_flag', False))
        or bool(values.get('dry_run', False)),
        location=_opt_str(values.get('location')),
        lock_timeout=_opt_int_or_str(values.get('lock_timeout')),
        statement_timeout=_opt_int_or_str(values.get('statement_timeout')),
        job_timeout_ms=_opt_int(values.get('job_timeout_ms')),
        priority=_opt_str(values.get('priority')),
        maximum_bytes_billed=_opt_int(values.get('maximum_bytes_billed')),
    )


def _as_source_tables(value: object) -> Table | Sequence[Table] | None:
    if isinstance(value, Table):
        return value
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return cast('Sequence[Table]', value)
    return None


def _collect_definition_inputs(
    values: Mapping[str, Any], extra_containers: tuple[object, ...]
) -> tuple[TableInput, ...]:
    loose = {key: value for key, value in values.items() if key not in _NON_INPUT_KEYS}
    return collect_table_inputs(
        _as_source_tables(values.get('source_table')),
        values.get('sources'),
        values.get('template_vars'),
        values.get('dynamic_params'),
        values.get('op_kwargs'),
        values.get('op_args'),
        loose,
        *extra_containers,
    )


def _definition_from_spec(
    operator_class: object,
    values: Mapping[str, Any],
    fn: Callable[..., Any] | None,
    *,
    extra_containers: tuple[object, ...] = (),
) -> SQLTransformationDefinition:
    operation, output = _operation_and_output(operator_class, values)
    query_params = values.get('query_params')
    mapping_params = query_params if isinstance(query_params, Mapping) else None
    return SQLTransformationDefinition(
        operation=operation,
        provider=_provider_from_values(values, fn),
        source_conn=_opt_str(values.get('source_conn'))
        or _opt_str(values.get('conn_id'))
        or (output.conn_id if operation == 'load' and output is not None else None),
        inputs=_collect_definition_inputs(values, extra_containers),
        output=output,
        write_mode=_resolve_write_mode(operator_class, values),
        policy=_build_policy(values),
        timestamp_column=_opt_str(values.get('timestamp_column')),
        as_dict=bool(values.get('as_dict', True)),
        parameter_names=extract_parameter_names(
            mapping_params, values.get('parameters')
        ),
        named_sources=_named_sources_from_value(values.get('sources')),
        execution_engine=_engine_name(values.get('execution_engine')),
        authored_dialect=_opt_str(values.get('authored_dialect')),
        execution_dialect=_opt_str(values.get('execution_dialect')),
    )


def _is_mapped_decorated(target: object) -> bool:
    return (
        hasattr(target, 'operator_class')
        and hasattr(target, 'partial_kwargs')
        and hasattr(target, 'python_callable')
    )


def _is_task_decorator(target: object) -> bool:
    return (
        bool(getattr(target, '_airflow_is_task_decorator', False))
        and hasattr(target, 'operator_class')
        and hasattr(target, 'kwargs')
        and hasattr(target, 'function')
    )


def _mapped_extra_containers(target: object) -> tuple[object, ...]:
    expand_input = getattr(target, 'op_kwargs_expand_input', None)
    if expand_input is None:
        return ()
    value = getattr(expand_input, 'value', expand_input)
    return (value,)


def get_sql_definition(target: object) -> SQLTransformationDefinition:
    """Resolve a SQL transformation definition from a supported target."""
    if isinstance(target, SQLTransformationDefinition):
        return target
    operator = getattr(target, 'operator', None)
    if operator is not None and operator is not target:
        return get_sql_definition(operator)
    definition = getattr(target, 'definition', None)
    if isinstance(definition, SQLTransformationDefinition):
        return definition
    if _is_mapped_decorated(target):
        return _definition_from_spec(
            getattr(target, 'operator_class', None),
            cast('Mapping[str, Any]', getattr(target, 'partial_kwargs', None)),
            cast(
                'Callable[..., Any] | None',
                getattr(target, 'python_callable', None),
            ),
            extra_containers=_mapped_extra_containers(target),
        )
    if _is_task_decorator(target):
        return _definition_from_spec(
            getattr(target, 'operator_class', None),
            cast('Mapping[str, Any]', getattr(target, 'kwargs', None)),
            cast('Callable[..., Any] | None', getattr(target, 'function', None)),
        )
    raise TypeError(f'Unsupported SQL definition target: {type(target).__name__}')


def inspect_static(target: object) -> StaticSQLInspection:
    """Return static SQL inspection metadata for a supported target."""
    return get_sql_definition(target).inspect_static()
