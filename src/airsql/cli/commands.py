"""Offline ``validate``, ``explain``, and ``lineage`` CLI command handlers.

Optional and heavy dependencies (``sqlglot``, :mod:`airsql.analysis`,
:mod:`airsql.planner.cross_engine`, :mod:`airsql.planner.dialect`,
:mod:`airsql.planner.pushdown`, provider SDKs, and ``yaml``) are imported lazily
inside helper functions so importing this module stays fast and lightweight.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal

from airsql.cli.exit_codes import (
    CLIUsageError,
    CLIValidationError,
    ExitCode,
    offline_runtime_facts,
)
from airsql.planner.capabilities import EngineKind, redact_secrets, write_mode_kind

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from airsql.analysis import (
        LogicalDatasetRef,
        StagedColumnLineageResult,
        StagingSourceMapping,
    )
    from airsql.analysis.types import (
        AnalysisDialect,
        BoundSource,
        SchemaCatalogInput,
        SQLAnalysisError,
        SQLAnalysisResult,
        TableColumnsInput,
        TableIdentifier,
    )
    from airsql.cli.loader import (
        LoadedDefinition,
        LoadedSchemaSnapshot,
        LoadedStagingMapping,
    )
    from airsql.planner.capabilities import WriteModeKind
    from airsql.planner.cross_engine import (
        CrossEnginePlanRequest,
        RemoteCostEstimator,
        SQLExecutionPlan,
    )
    from airsql.planner.dialect import DialectGuardResult
    from airsql.planner.policies import PlannerPolicy
    from airsql.planner.pushdown import PushdownOptions, TableStatistics
    from airsql.table import Table

__all__ = ['CLICommandInput', 'run_explain', 'run_lineage', 'run_validate']

_SCHEMA_VERSION = 1
_DIALECT_ALIASES: dict[str, AnalysisDialect] = {
    'postgres': 'postgres',
    'postgresql': 'postgres',
    'bigquery': 'bigquery',
}
_DIALECT_QUOTE_CHARS: dict[AnalysisDialect, str] = {
    'postgres': '"',
    'bigquery': '`',
}
_ONLINE_ESTIMATORS = frozenset({'bigquery-dry-run', 'postgres-explain'})
_SINGLE_MATCH = 1


@dataclass(frozen=True, slots=True, kw_only=True)
class CLICommandInput:
    """Normalized input envelope for offline CLI command handlers."""

    sql: str | None = None
    sql_status: Literal['static', 'file', 'callable', 'missing'] = 'missing'
    unresolved_reason: str | None = None
    has_templates: bool = False
    definition: LoadedDefinition | None = None
    schema_snapshot: LoadedSchemaSnapshot | None = None
    staging_mappings: tuple[LoadedStagingMapping, ...] = ()
    dialect: str | None = None
    authored_dialect: str | None = None
    execution_dialect: str | None = None
    execution_engine: str | None = None
    default_catalog: str | None = None
    default_schema: str | None = None
    write_mode: str | None = None
    movement: str | None = None
    allow_cross_region: bool | None = None
    enable_projection_pruning: bool | None = None
    enable_predicate_pushdown: bool | None = None
    dry_run: bool | None = None
    strict_dialect: bool | None = None
    strict_columns: bool = False
    strict_stars: bool = False
    estimate_cost: bool = False
    cost_estimator: str | None = None
    remote_cost_estimator: RemoteCostEstimator | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class _ResolvedInput:
    sql: str | None
    sql_status: Literal['static', 'file', 'callable', 'missing']
    unresolved_reason: str | None
    has_templates: bool
    definition: LoadedDefinition | None
    schemas: dict[str, dict[str, str]]
    source_stats: dict[str, TableStatistics]
    authored_dialect: str
    execution_dialect: str
    def_authored_dialect: str | None
    def_execution_dialect: str | None
    default_catalog: str | None
    default_schema: str | None


@dataclass(frozen=True, slots=True, kw_only=True)
class _SchemaPrep:
    analysis_schema: SchemaCatalogInput | None
    all_keys: set[tuple[str | None, str | None, str]]
    by_unqualified_name: dict[str, list[str]]
    warnings: tuple[str, ...]


# ---------------------------------------------------------------------------
# Input & dialect resolution helpers
# ---------------------------------------------------------------------------


def _infer_engine_dialect(
    definition: LoadedDefinition | None,
    cli_engine: str | None,
) -> AnalysisDialect | None:
    engine_value: object = (
        cli_engine
        if cli_engine is not None
        else (definition.execution_engine if definition is not None else None)
    )
    if isinstance(engine_value, str):
        lowered = engine_value.strip().lower()
        if lowered == EngineKind.BIGQUERY.value:
            return 'bigquery'
        if lowered in {EngineKind.POSTGRES.value, 'postgresql', 'alloydb'}:
            return 'postgres'
    elif engine_value is not None and getattr(engine_value, 'engine', None) is (
        EngineKind.BIGQUERY
    ):
        return 'bigquery'
    if definition is None:
        return None
    is_bq_dst = definition.destination is not None and (
        definition.destination.db_type == 'bigquery' or definition.destination.project
    )
    is_bq_sources = bool(definition.sources) and all(
        tbl.db_type == 'bigquery' or tbl.project for tbl in definition.sources.values()
    )
    return 'bigquery' if (is_bq_dst or is_bq_sources) else None


def _merge_schemas(
    definition: LoadedDefinition | None,
    snapshot: LoadedSchemaSnapshot | None,
) -> dict[str, dict[str, str]]:
    merged: dict[str, dict[str, str]] = {}
    if definition is not None:
        for key, cols in definition.schemas.items():
            merged[key] = dict(cols)
    if snapshot is not None:
        for key, cols in snapshot.schemas.items():
            merged[key] = dict(cols)
    return merged


def _merge_stats(
    definition: LoadedDefinition | None,
    snapshot: LoadedSchemaSnapshot | None,
) -> dict[str, TableStatistics]:
    merged: dict[str, TableStatistics] = {}
    if definition is not None:
        merged.update(definition.source_stats)
    if snapshot is not None:
        merged.update(snapshot.source_stats)
    return merged


def _first_present(*values: str | None) -> str | None:
    for value in values:
        if value is not None:
            return value
    return None


def _resolve_sql_fields(
    inp: CLICommandInput,
    definition: LoadedDefinition | None,
) -> tuple[
    str | None, Literal['static', 'file', 'callable', 'missing'], str | None, bool
]:
    if inp.sql is not None:
        status = inp.sql_status if inp.sql_status != 'missing' else 'static'
        return inp.sql, status, inp.unresolved_reason, inp.has_templates
    if definition is not None:
        reason = inp.unresolved_reason or definition.unresolved_reason
        return (
            definition.sql,
            definition.sql_status,
            reason,
            inp.has_templates or definition.has_templates,
        )
    return None, inp.sql_status, inp.unresolved_reason, inp.has_templates


def _resolve_input(inp: CLICommandInput) -> _ResolvedInput:
    definition = inp.definition
    snapshot = inp.schema_snapshot
    sql, sql_status, unresolved_reason, has_templates = _resolve_sql_fields(
        inp, definition
    )
    inferred = _infer_engine_dialect(definition, inp.execution_engine)
    def_authored = _first_present(
        inp.authored_dialect,
        inp.dialect,
        definition.authored_dialect if definition is not None else None,
        snapshot.dialect if snapshot is not None else None,
    )
    def_execution = _first_present(
        inp.execution_dialect,
        inp.dialect,
        definition.execution_dialect if definition is not None else None,
    )
    authored = (
        _first_present(
            inp.authored_dialect,
            inp.dialect,
            definition.authored_dialect if definition is not None else None,
            definition.execution_dialect if definition is not None else None,
            snapshot.dialect if snapshot is not None else None,
            inferred,
        )
        or 'postgres'
    )
    execution = _first_present(def_execution, authored) or authored
    default_catalog = _first_present(
        inp.default_catalog,
        snapshot.default_catalog if snapshot is not None else None,
        definition.default_catalog if definition is not None else None,
    )
    default_schema = _first_present(
        inp.default_schema,
        snapshot.default_schema if snapshot is not None else None,
        definition.default_schema if definition is not None else None,
    )
    return _ResolvedInput(
        sql=sql,
        sql_status=sql_status,
        unresolved_reason=unresolved_reason,
        has_templates=has_templates,
        definition=definition,
        schemas=_merge_schemas(definition, snapshot),
        source_stats=_merge_stats(definition, snapshot),
        authored_dialect=authored,
        execution_dialect=execution,
        def_authored_dialect=def_authored,
        def_execution_dialect=def_execution,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )


def _normalize_dialect_name(raw: str) -> AnalysisDialect:
    from airsql.analysis.types import UnsupportedDialectError  # noqa: PLC0415

    normalized = _DIALECT_ALIASES.get(raw.strip().lower())
    if normalized is None:
        raise UnsupportedDialectError(
            f'Unsupported SQL dialect: {raw!r}',
            dialect=raw,
        )
    return normalized


# ---------------------------------------------------------------------------
# Diagnostics & missing SQL helpers
# ---------------------------------------------------------------------------


def _diagnostic(
    *,
    code: str,
    severity: str,
    message: str,
    source: str | None = None,
    column: str | None = None,
    scope_path: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    return {
        'code': redact_secrets(code),
        'severity': severity,
        'message': redact_secrets(message),
        'source': redact_secrets(source) if source is not None else None,
        'column': redact_secrets(column) if column is not None else None,
        'scope_path': list(scope_path),
    }


def _sort_diagnostics(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    unique: dict[tuple[str, str, str, str, str, tuple[str, ...]], dict[str, Any]] = {}
    for item in items:
        key = (
            item['severity'],
            item['code'],
            item.get('source') or '',
            item.get('column') or '',
            item['message'],
            tuple(item.get('scope_path') or ()),
        )
        unique.setdefault(key, item)
    return sorted(
        unique.values(),
        key=lambda d: (
            d['severity'],
            d['code'],
            d.get('source') or '',
            d.get('column') or '',
            d['message'],
        ),
    )


def _error_from_analysis(exc: SQLAnalysisError) -> tuple[dict[str, Any], ExitCode]:
    from airsql.planner.dialect import (  # noqa: PLC0415
        UnprovenDialectTranslationError,
    )

    source_raw = getattr(exc, 'source_name', None)
    column_raw = getattr(exc, 'column', None)
    diag = _diagnostic(
        code=exc.code,
        severity='error',
        message=str(exc),
        source=source_raw if isinstance(source_raw, str) else None,
        column=column_raw if isinstance(column_raw, str) else None,
    )
    exit_code = (
        ExitCode.PLAN_DENIED
        if isinstance(exc, UnprovenDialectTranslationError)
        else ExitCode.VALIDATION_ERROR
    )
    return diag, exit_code


def _has_blocking_diagnostics(
    diagnostics: list[dict[str, Any]],
    *,
    strict_columns: bool,
    strict_stars: bool,
) -> bool:
    for item in diagnostics:
        if item['severity'] == 'error':
            return True
        if strict_stars and item['code'] == 'unresolved_star':
            return True
        if strict_columns and item['code'] in {
            'unresolved_column',
            'ambiguous_column',
        }:
            return True
    return False


def _missing_sql_diagnostic(resolved: _ResolvedInput) -> dict[str, Any]:
    if resolved.sql_status == 'callable':
        code = 'unresolved_dynamic_sql'
        message = (
            resolved.unresolved_reason
            or 'SQL is produced dynamically at runtime and cannot be analyzed offline.'
        )
    else:
        code = 'missing_sql'
        message = resolved.unresolved_reason or 'No SQL text was provided.'
    return _diagnostic(code=code, severity='error', message=message)


def _offline_cost_payload() -> dict[str, Any]:
    return {
        'mode': 'offline',
        'remote_cost_estimated': False,
        'remote_cost': 'unknown',
        'estimate': None,
    }


def _missing_sql_facts(resolved: _ResolvedInput) -> dict[str, str]:
    facts = offline_runtime_facts(has_templates=resolved.has_templates)
    facts['sql_text'] = 'unknown'
    return facts


def _format_destination(definition: LoadedDefinition | None) -> dict[str, Any] | None:
    if definition is None or definition.destination is None:
        return None
    dst = definition.destination
    return {
        'table_name': dst.table_name,
        'conn_id': dst.conn_id,
        'engine': dst.db_type or 'unknown',
    }


def _merge_staging_mappings(
    inp: CLICommandInput,
    definition: LoadedDefinition | None,
) -> tuple[LoadedStagingMapping, ...]:
    if definition is None or not definition.staging_mappings:
        return inp.staging_mappings
    if not inp.staging_mappings:
        return definition.staging_mappings
    return (*definition.staging_mappings, *inp.staging_mappings)


def _to_analysis_staging_mappings(
    items: Sequence[LoadedStagingMapping],
    *,
    dialect: AnalysisDialect,
) -> tuple[StagingSourceMapping, ...]:
    if not items:
        return ()
    from airsql.analysis import StagingSourceMapping  # noqa: PLC0415

    return tuple(
        StagingSourceMapping(
            staging_table=item.staging_table,
            source_table=item.source_table,
            binding_name=item.binding_name,
            source_dialect=(
                _normalize_dialect_name(item.source_dialect)
                if item.source_dialect is not None
                else dialect
            ),
            extract_sql=item.extract_sql,
            projected_columns=item.projected_columns,
            column_mapping=item.column_mapping,
            mode=item.mode,
        )
        for item in items
    )


def _missing_sql_response(
    command: Literal['validate', 'explain', 'lineage'],
    resolved: _ResolvedInput,
    *,
    staging_mappings: Sequence[LoadedStagingMapping] = (),
) -> tuple[dict[str, Any], ExitCode]:
    diag = _missing_sql_diagnostic(resolved)
    error = {'code': diag['code'], 'message': diag['message']}
    facts = _missing_sql_facts(resolved)
    if command == 'validate':
        return (
            {
                'schema_version': _SCHEMA_VERSION,
                'command': 'validate',
                'ok': False,
                'valid': False,
                'status': 'invalid',
                'exit_code': int(ExitCode.VALIDATION_ERROR),
                'offline': True,
                'dialect': resolved.authored_dialect,
                'authored_dialect': resolved.authored_dialect,
                'execution_dialect': resolved.execution_dialect,
                'sources': [],
                'ctes': [],
                'output_columns': [],
                'parameters': [],
                'diagnostics': [diag],
                'runtime_facts': facts,
                'error': error,
            },
            ExitCode.VALIDATION_ERROR,
        )
    if command == 'explain':
        return (
            {
                'schema_version': _SCHEMA_VERSION,
                'command': 'explain',
                'ok': False,
                'status': 'invalid',
                'exit_code': int(ExitCode.VALIDATION_ERROR),
                'offline': True,
                'plan': None,
                'lineage': None,
                'cost_estimation': _offline_cost_payload(),
                'diagnostics': [diag],
                'runtime_facts': facts,
                'error': error,
            },
            ExitCode.VALIDATION_ERROR,
        )
    return (
        {
            'schema_version': _SCHEMA_VERSION,
            'command': 'lineage',
            'ok': False,
            'status': 'unknown',
            'lineage_status': 'unknown',
            'lineage_level': 'dataset_only',
            'plan_mode': 'unknown',
            'exit_code': int(ExitCode.VALIDATION_ERROR),
            'offline': True,
            'dialect': resolved.authored_dialect,
            'destination': _format_destination(resolved.definition),
            'logical_sources': _declared_logical_sources(
                resolved, staging_mappings=staging_mappings
            ),
            'staging_steps': [],
            'sources': [],
            'unique_sources': [],
            'ctes': [],
            'output_columns': [],
            'edges': [],
            'diagnostics': [diag],
            'runtime_facts': facts,
            'error': error,
        },
        ExitCode.VALIDATION_ERROR,
    )


# ---------------------------------------------------------------------------
# Schema alias expansion & relation coverage checks
# ---------------------------------------------------------------------------


def _safe_parse_identifier(raw: str, *, dialect: AnalysisDialect) -> TableIdentifier:
    from airsql.analysis.types import TableIdentifier  # noqa: PLC0415

    fallback: AnalysisDialect = 'bigquery' if dialect == 'postgres' else 'postgres'
    try:
        return TableIdentifier.parse(raw, dialect=dialect)
    except ValueError:
        return TableIdentifier.parse(raw, dialect=fallback)


def _safe_table_identifier(
    table: Table, *, dialect: AnalysisDialect
) -> TableIdentifier | None:
    from airsql.analysis.types import TableIdentifier  # noqa: PLC0415

    table_dialect: AnalysisDialect | None = (
        _DIALECT_ALIASES.get(table.db_type) if table.db_type is not None else None
    )
    try:
        return TableIdentifier.from_table(table, dialect=table_dialect or dialect)
    except ValueError:
        try:
            return TableIdentifier.from_table(table, dialect=dialect)
        except ValueError:
            return None


def _index_definition_bindings(
    definition: LoadedDefinition | None,
    *,
    dialect: AnalysisDialect,
) -> tuple[
    dict[tuple[str | None, str | None, str], str],
    dict[tuple[str | None, str | None, str], list[str]],
    dict[str, TableIdentifier],
]:
    if definition is None or not definition.sources:
        return {}, {}, {}
    logical_by_key: dict[tuple[str | None, str | None, str], str] = {}
    physical_by_key: dict[tuple[str | None, str | None, str], list[str]] = {}
    binding_physical: dict[str, TableIdentifier] = {}
    for name, table in definition.sources.items():
        logical_id = _safe_parse_identifier(name, dialect=dialect)
        logical_by_key[logical_id.normalized_key(dialect)] = name
        phys = _safe_table_identifier(table, dialect=dialect)
        if phys is not None:
            binding_physical[name] = phys
            physical_by_key.setdefault(phys.normalized_key(dialect), []).append(name)
    return logical_by_key, physical_by_key, binding_physical


def _prepare_schema(
    schemas: Mapping[str, dict[str, str]],
    definition: LoadedDefinition | None,
    raw_sources: tuple[BoundSource, ...],
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
    staging_mappings: Sequence[LoadedStagingMapping] = (),
) -> _SchemaPrep:
    if not schemas:
        return _SchemaPrep(
            analysis_schema=None,
            all_keys=set(),
            by_unqualified_name={},
            warnings=(),
        )
    logical_by_key, physical_by_key, binding_physical = _index_definition_bindings(
        definition, dialect=dialect
    )
    expanded: dict[TableIdentifier, dict[str, str]] = {}
    by_key: dict[tuple[str | None, str | None, str], dict[str, str]] = {}
    by_unqualified: dict[str, list[str]] = {}
    for raw_key, cols in schemas.items():
        ident = _safe_parse_identifier(raw_key, dialect=dialect)
        norm_key = ident.normalized_key(dialect)
        expanded[ident] = dict(cols)
        by_key[norm_key] = expanded[ident]
        by_unqualified.setdefault(norm_key[2], []).append(raw_key)
        _register_binding_aliases(
            norm_key=norm_key,
            cols=expanded[ident],
            logical_by_key=logical_by_key,
            physical_by_key=physical_by_key,
            binding_physical=binding_physical,
            expanded=expanded,
            by_key=by_key,
            dialect=dialect,
        )
    if staging_mappings:
        _register_staging_mapping_schemas(
            staging_mappings,
            expanded=expanded,
            by_key=by_key,
            by_unqualified=by_unqualified,
            dialect=dialect,
            default_catalog=default_catalog,
            default_schema=default_schema,
        )
    referenced, warnings = _select_referenced_schema(
        by_key,
        raw_sources,
        dialect=dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
    )
    return _SchemaPrep(
        analysis_schema=referenced,
        all_keys=set(by_key),
        by_unqualified_name=by_unqualified,
        warnings=warnings,
    )


def _ref_to_identifier(
    ref: str | Table,
    *,
    dialect: AnalysisDialect,
) -> TableIdentifier | None:
    if isinstance(ref, str):
        try:
            return _safe_parse_identifier(ref, dialect=dialect)
        except ValueError:
            return None
    return _safe_table_identifier(ref, dialect=dialect)


def _lookup_mapping_source_cols(
    item: LoadedStagingMapping,
    by_key: Mapping[tuple[str | None, str | None, str], dict[str, str]],
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> dict[str, str] | None:
    src_dialect = _DIALECT_ALIASES.get(
        (item.source_dialect or '').strip().lower(), dialect
    )
    source_id = _ref_to_identifier(item.source_table, dialect=src_dialect)
    if source_id is not None:
        cols = by_key.get(source_id.normalized_key(dialect))
        if cols is not None:
            return cols
        resolved_id = source_id.with_defaults(
            default_catalog=default_catalog,
            default_schema=default_schema,
        )
        cols = by_key.get(resolved_id.normalized_key(dialect))
        if cols is not None:
            return cols
    if item.binding_name:
        binding_id = _ref_to_identifier(item.binding_name, dialect=dialect)
        if binding_id is not None:
            return by_key.get(binding_id.normalized_key(dialect))
    return None


def _derive_cli_staging_cols(
    item: LoadedStagingMapping,
    src_cols: Mapping[str, str] | None,
) -> dict[str, str] | None:
    if item.column_mapping:
        return {
            out_col: (src_cols.get(in_col, 'UNKNOWN') if src_cols else 'UNKNOWN')
            for out_col, in_col in item.column_mapping.items()
        }
    if item.projected_columns:
        return {
            col: (src_cols.get(col, 'UNKNOWN') if src_cols else 'UNKNOWN')
            for col in item.projected_columns
        }
    if src_cols:
        return dict(src_cols)
    return None


def _register_staging_mapping_schemas(
    staging_mappings: Sequence[LoadedStagingMapping],
    *,
    expanded: dict[TableIdentifier, dict[str, str]],
    by_key: dict[tuple[str | None, str | None, str], dict[str, str]],
    by_unqualified: dict[str, list[str]],
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> None:
    for _ in range(max(1, len(staging_mappings))):
        changed = False
        for item in staging_mappings:
            staging_id = _ref_to_identifier(item.staging_table, dialect=dialect)
            if staging_id is None:
                continue
            staging_key = staging_id.normalized_key(dialect)
            if staging_key in by_key:
                continue
            src_cols = _lookup_mapping_source_cols(
                item,
                by_key,
                dialect=dialect,
                default_catalog=default_catalog,
                default_schema=default_schema,
            )
            derived = _derive_cli_staging_cols(item, src_cols)
            if not derived:
                continue
            expanded[staging_id] = derived
            by_key[staging_key] = derived
            by_unqualified.setdefault(staging_key[2], []).append(
                staging_id.qualified_name
            )
            changed = True
        if not changed:
            break


def _register_binding_aliases(
    *,
    norm_key: tuple[str | None, str | None, str],
    cols: dict[str, str],
    logical_by_key: Mapping[tuple[str | None, str | None, str], str],
    physical_by_key: Mapping[tuple[str | None, str | None, str], list[str]],
    binding_physical: Mapping[str, TableIdentifier],
    expanded: dict[TableIdentifier, dict[str, str]],
    by_key: dict[tuple[str | None, str | None, str], dict[str, str]],
    dialect: AnalysisDialect,
) -> None:
    logical_name = logical_by_key.get(norm_key)
    if logical_name is not None:
        phys_id = binding_physical.get(logical_name)
        if phys_id is not None:
            expanded.setdefault(phys_id, cols)
            by_key.setdefault(phys_id.normalized_key(dialect), cols)
    phys_matches = physical_by_key.get(norm_key, ())
    if len(phys_matches) == _SINGLE_MATCH:
        logical_id = _safe_parse_identifier(phys_matches[0], dialect=dialect)
        expanded.setdefault(logical_id, cols)
        by_key.setdefault(logical_id.normalized_key(dialect), cols)


def _as_schema_catalog(
    schemas: Mapping[str, dict[str, str]],
) -> SchemaCatalogInput | None:
    if not schemas:
        return None
    catalog: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {
        key: dict(cols) for key, cols in schemas.items()
    }
    return catalog


def _select_referenced_schema(
    by_key: Mapping[tuple[str | None, str | None, str], dict[str, str]],
    raw_sources: tuple[BoundSource, ...],
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> tuple[SchemaCatalogInput | None, tuple[str, ...]]:
    referenced: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {}
    depths: set[int] = set()
    for bound in raw_sources:
        raw_key = bound.raw_identifier.normalized_key(dialect)
        cols = by_key.get(raw_key)
        if cols is None:
            resolved = bound.raw_identifier.with_defaults(
                default_catalog=default_catalog,
                default_schema=default_schema,
            )
            cols = by_key.get(resolved.normalized_key(dialect))
        if cols is not None:
            referenced[bound.raw_identifier] = cols
            depths.add(len(bound.raw_identifier.parts))
    if not referenced:
        return None, ()
    if len(depths) > _SINGLE_MATCH:
        return (
            None,
            (
                'Referenced tables use mixed identifier nesting depths; '
                'SQLGlot schema qualification skipped for analyze_sql',
            ),
        )
    return referenced, ()


def _check_schema_relations(
    analysis: SQLAnalysisResult,
    prep: _SchemaPrep,
    *,
    dialect: AnalysisDialect,
    default_catalog: str | None,
    default_schema: str | None,
) -> list[dict[str, Any]]:
    if not prep.all_keys:
        return []
    diags: list[dict[str, Any]] = []
    for source in analysis.sources:
        if source.is_schema_known:
            continue
        raw_key = source.raw_identifier.normalized_key(dialect)
        ident_key = source.identifier.normalized_key(dialect)
        default_key = source.raw_identifier.with_defaults(
            default_catalog=default_catalog,
            default_schema=default_schema,
        ).normalized_key(dialect)
        if (
            raw_key in prep.all_keys
            or ident_key in prep.all_keys
            or default_key in prep.all_keys
        ):
            continue
        diags.append(_relation_diagnostic(source, prep, dialect=dialect))
    return diags


def _relation_diagnostic(
    source: BoundSource,
    prep: _SchemaPrep,
    *,
    dialect: AnalysisDialect,
) -> dict[str, Any]:
    raw = source.raw_identifier.qualified_name
    name_key = source.raw_identifier.normalized_key(dialect)[2]
    matches = prep.by_unqualified_name.get(name_key, [])
    if len(matches) > _SINGLE_MATCH and source.raw_identifier.schema is None:
        listed = ', '.join(sorted(matches))
        return _diagnostic(
            code='ambiguous_relation',
            severity='error',
            message=(
                f"Relation '{raw}' is ambiguous across schema snapshot tables: {listed}"
            ),
            source=raw,
            scope_path=source.scope_path,
        )
    return _diagnostic(
        code='missing_relation',
        severity='error',
        message=f"Relation '{raw}' was not found in schema snapshot",
        source=raw,
        scope_path=source.scope_path,
    )


def _run_analysis(
    resolved: _ResolvedInput,
    sql: str,
    *,
    dialect: AnalysisDialect,
    staging_mappings: Sequence[LoadedStagingMapping] = (),
) -> tuple[SQLAnalysisResult, _SchemaPrep, list[dict[str, Any]]]:
    from airsql.analysis import analyze_sql, bind_sql_sources  # noqa: PLC0415

    table_bindings = (
        resolved.definition.sources
        if resolved.definition is not None and resolved.definition.sources
        else None
    )
    raw_sources = (
        bind_sql_sources(
            sql,
            dialect=dialect,
            default_catalog=resolved.default_catalog,
            default_schema=resolved.default_schema,
        )
        if resolved.schemas
        else ()
    )
    prep = _prepare_schema(
        resolved.schemas,
        resolved.definition,
        raw_sources,
        dialect=dialect,
        default_catalog=resolved.default_catalog,
        default_schema=resolved.default_schema,
        staging_mappings=staging_mappings,
    )
    analysis = analyze_sql(
        sql,
        dialect=dialect,
        schema=prep.analysis_schema,
        default_catalog=resolved.default_catalog,
        default_schema=resolved.default_schema,
        table_bindings=table_bindings,
        strict_columns=False,
        strict_stars=False,
    )
    diags = [d.to_dict() for d in analysis.diagnostics]
    diags.extend(
        _check_schema_relations(
            analysis,
            prep,
            dialect=dialect,
            default_catalog=resolved.default_catalog,
            default_schema=resolved.default_schema,
        )
    )
    return analysis, prep, diags


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------


def _serialize_sources(analysis: SQLAnalysisResult) -> list[dict[str, Any]]:
    items = [
        {
            'identifier': source.identifier.to_dict(),
            'name': source.identifier.qualified_name,
            'raw_name': source.raw_identifier.qualified_name,
            'alias': source.alias,
            'has_explicit_alias': source.has_explicit_alias,
            'scope_path': list(source.scope_path),
            'scope_kind': source.scope_kind.value,
            'binding_name': source.binding_name,
            'is_schema_known': source.is_schema_known,
            'schema_status': 'known' if source.is_schema_known else 'unknown',
            'table_existence': 'unknown',
        }
        for source in analysis.sources
    ]
    return sorted(items, key=lambda item: (item['name'], item['alias']))


def _serialize_unique_sources(analysis: SQLAnalysisResult) -> list[dict[str, Any]]:
    ordered = sorted(analysis.unique_sources, key=lambda ident: ident.qualified_name)
    return [ident.to_dict() for ident in ordered]


def _serialize_ctes(analysis: SQLAnalysisResult) -> list[dict[str, Any]]:
    ordered = sorted(analysis.ctes, key=lambda cte: cte.name)
    return [cte.to_dict() for cte in ordered]


def _serialize_output_columns(analysis: SQLAnalysisResult) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for col in analysis.output_columns:
        entry = col.to_dict()
        entry['lineage_status'] = 'complete' if col.lineage_complete else 'unknown'
        out.append(entry)
    return out


def _serialize_edges(analysis: SQLAnalysisResult) -> list[dict[str, Any]]:
    ordered = sorted(
        analysis.lineage_edges,
        key=lambda edge: (
            edge.output_column,
            edge.source.qualified_name,
            edge.source_column,
            edge.source_alias or '',
            edge.transformation,
            tuple(edge.via_ctes),
        ),
    )
    return [edge.to_dict() for edge in ordered]


def _summarize_lineage(analysis: SQLAnalysisResult) -> dict[str, Any]:
    sources = _serialize_sources(analysis)
    ctes = _serialize_ctes(analysis)
    output_columns = _serialize_output_columns(analysis)
    edges = _serialize_edges(analysis)
    return {
        'sources': sources,
        'ctes': ctes,
        'output_columns': output_columns,
        'edges': edges,
        'source_count': len(sources),
        'cte_count': len(ctes),
        'output_column_count': len(output_columns),
        'edge_count': len(edges),
    }


def _compute_lineage_status(
    analysis: SQLAnalysisResult,
    *,
    has_errors: bool,
) -> Literal['complete', 'partial', 'unknown']:
    incomplete = any(not col.lineage_complete for col in analysis.output_columns)
    if (
        analysis.output_columns
        and not incomplete
        and not analysis.has_unresolved_stars
        and not has_errors
    ):
        return 'complete'
    if not analysis.lineage_edges and (analysis.has_unresolved_stars or incomplete):
        return 'unknown'
    return 'partial'


# ---------------------------------------------------------------------------
# Planner request & policy builders
# ---------------------------------------------------------------------------


def _resolve_planner_policy(
    inp: CLICommandInput,
    definition: LoadedDefinition | None,
) -> PlannerPolicy | None:
    if inp.movement is None and inp.allow_cross_region is None:
        return definition.planner_policy if definition is not None else None
    from airsql.planner.cross_engine import (  # noqa: PLC0415
        default_cross_engine_policy,
    )
    from airsql.planner.policies import MovementMode  # noqa: PLC0415

    base = (
        definition.planner_policy
        if definition is not None and definition.planner_policy is not None
        else default_cross_engine_policy()
    )
    overrides: dict[str, Any] = {}
    if inp.movement is not None:
        try:
            overrides['movement'] = MovementMode(inp.movement)
        except ValueError as exc:
            raise CLIUsageError(
                f'Unknown movement mode: {inp.movement!r}.',
                code='invalid_movement_mode',
                hint='Expected one of: deny, federated_only, allow.',
            ) from exc
    if inp.allow_cross_region is not None:
        overrides['allow_cross_region'] = inp.allow_cross_region
    return replace(base, **overrides)


def _resolve_pushdown_options(
    inp: CLICommandInput,
    definition: LoadedDefinition | None,
) -> PushdownOptions | None:
    if inp.enable_projection_pruning is None and inp.enable_predicate_pushdown is None:
        return definition.pushdown_options if definition is not None else None
    from airsql.planner.pushdown import PushdownOptions  # noqa: PLC0415

    base = (
        definition.pushdown_options
        if definition is not None and definition.pushdown_options is not None
        else PushdownOptions()
    )
    overrides: dict[str, Any] = {}
    if inp.enable_projection_pruning is not None:
        overrides['enable_projection_pruning'] = inp.enable_projection_pruning
    if inp.enable_predicate_pushdown is not None:
        overrides['enable_predicate_pushdown'] = inp.enable_predicate_pushdown
    return replace(base, **overrides)


def _resolve_write_mode(
    inp: CLICommandInput,
    definition: LoadedDefinition | None,
) -> WriteModeKind | None:
    if inp.write_mode is None:
        return definition.write_mode if definition is not None else None
    try:
        return write_mode_kind(inp.write_mode)
    except ValueError as exc:
        raise CLIUsageError(
            f'Unknown write_mode: {inp.write_mode!r}.',
            code='invalid_write_mode',
        ) from exc


def _build_definition_plan_request(
    inp: CLICommandInput,
    resolved: _ResolvedInput,
    sql: str,
) -> CrossEnginePlanRequest:
    from airsql.planner.cross_engine import CrossEnginePlanRequest  # noqa: PLC0415

    definition = resolved.definition
    if definition is None:
        raise CLIUsageError(
            'Definition is required for cross-engine planning.',
            code='missing_definition',
        )
    exec_engine = (
        inp.execution_engine
        or definition.execution_engine
        or definition.destination
        or resolved.execution_dialect
    )
    return CrossEnginePlanRequest(
        sql=sql,
        sources=definition.sources,
        execution_engine=exec_engine,
        destination=definition.destination,
        authored_dialect=resolved.def_authored_dialect,
        execution_dialect=resolved.def_execution_dialect,
        write_mode=_resolve_write_mode(inp, definition),
        planner_policy=_resolve_planner_policy(inp, definition),
        dialect_policy=definition.dialect_policy,
        pushdown_options=_resolve_pushdown_options(inp, definition),
        schemas=_as_schema_catalog(resolved.schemas),
        source_stats=resolved.source_stats or None,
        endpoint_capabilities=definition.endpoint_capabilities,
        staging_routes=definition.staging_routes,
        federation_mappings=definition.federation_mappings,
        dry_run=inp.dry_run if inp.dry_run is not None else definition.dry_run,
        strict_dialect=(
            inp.strict_dialect
            if inp.strict_dialect is not None
            else definition.strict_dialect
        ),
        definition_digest=definition.definition_digest,
    )


def _build_standalone_plan_request(
    inp: CLICommandInput,
    resolved: _ResolvedInput,
    sql: str,
    *,
    authored: AnalysisDialect,
    execution: AnalysisDialect,
    raw_sources: tuple[BoundSource, ...],
) -> CrossEnginePlanRequest:
    from airsql.planner.cross_engine import CrossEnginePlanRequest  # noqa: PLC0415
    from airsql.table import Table  # noqa: PLC0415

    unique_by_key: dict[tuple[str | None, str | None, str], TableIdentifier] = {}
    for bound in raw_sources:
        key = bound.identifier.normalized_key(authored)
        unique_by_key.setdefault(key, bound.identifier)
    if not unique_by_key:
        raise CLIValidationError(
            'Query references no physical tables to plan; '
            'add a FROM clause or use validate.',
            code='no_physical_sources',
        )
    ordered_idents = sorted(unique_by_key.values(), key=lambda i: i.qualified_name)
    sources = {
        ident.qualified_name: Table(
            conn_id=f'static_{authored}',
            table_name=ident.qualified_name,
            db_type=authored,
        )
        for ident in ordered_idents
    }
    return CrossEnginePlanRequest(
        sql=sql,
        sources=sources,
        execution_engine=inp.execution_engine or execution,
        authored_dialect=authored,
        execution_dialect=execution,
        write_mode=_resolve_write_mode(inp, None),
        planner_policy=_resolve_planner_policy(inp, None),
        pushdown_options=_resolve_pushdown_options(inp, None),
        schemas=_as_schema_catalog(resolved.schemas),
        source_stats=resolved.source_stats or None,
        dry_run=bool(inp.dry_run),
        strict_dialect=bool(inp.strict_dialect),
    )


# ---------------------------------------------------------------------------
# Dialect guard & opt-in cost estimation helpers
# ---------------------------------------------------------------------------


def _guard_divergences_to_diagnostics(
    guard: DialectGuardResult,
) -> list[dict[str, Any]]:
    if not guard.divergences:
        return [
            _diagnostic(
                code='unproven_dialect_translation',
                severity='error',
                message=guard.reason,
            )
        ]
    return [
        _diagnostic(
            code=div.code,
            severity='error',
            message=div.message,
        )
        for div in guard.divergences
    ]


def _maybe_run_validate_plan(
    inp: CLICommandInput,
    resolved: _ResolvedInput,
    sql: str,
    *,
    authored: AnalysisDialect,
    execution: AnalysisDialect,
) -> tuple[
    bool | None,
    dict[str, Any] | None,
    dict[str, Any] | None,
    list[dict[str, Any]],
    bool,
]:
    definition = resolved.definition
    if (
        definition is not None
        and definition.sources
        and (definition.has_cross_engine_spec or inp.execution_engine is not None)
    ):
        from airsql.analysis.types import SQLAnalysisError  # noqa: PLC0415
        from airsql.planner.cross_engine import plan_cross_engine_sql  # noqa: PLC0415

        request = _build_definition_plan_request(inp, resolved, sql)
        try:
            plan = plan_cross_engine_sql(request)
        except SQLAnalysisError as exc:
            diag, exit_code = _error_from_analysis(exc)
            if exit_code is ExitCode.PLAN_DENIED:
                return False, None, None, [diag], False
            return None, None, None, [diag], True
        diags = (
            [
                _diagnostic(code='plan_denied', severity='error', message=reason)
                for reason in plan.reasons
            ]
            if not plan.is_allowed
            else []
        )
        return (
            plan.is_allowed,
            plan.fingerprint.to_dict(),
            plan.dialect_guard.to_dict(),
            diags,
            False,
        )
    if authored != execution:
        plan_allowed, plan_fp, guard_dict, guard_diags = _run_standalone_dialect_guard(
            inp, resolved, sql, authored=authored, execution=execution
        )
        return plan_allowed, plan_fp, guard_dict, guard_diags, False
    return None, None, None, [], False


def _run_standalone_dialect_guard(
    inp: CLICommandInput,
    resolved: _ResolvedInput,
    sql: str,
    *,
    authored: AnalysisDialect,
    execution: AnalysisDialect,
) -> tuple[
    bool | None, dict[str, Any] | None, dict[str, Any] | None, list[dict[str, Any]]
]:
    from airsql.planner.dialect import (  # noqa: PLC0415
        UnprovenDialectTranslationError,
        guard_dialect_translation,
    )

    strict = (
        inp.strict_dialect
        if inp.strict_dialect is not None
        else (resolved.definition.strict_dialect if resolved.definition else False)
    )
    policy = resolved.definition.dialect_policy if resolved.definition else None
    try:
        guard = guard_dialect_translation(
            sql,
            authored_dialect=authored,
            execution_dialect=execution,
            policy=policy,
            schema=_as_schema_catalog(resolved.schemas),
            strict=strict,
        )
    except UnprovenDialectTranslationError as exc:
        guard = exc.result
    if guard.is_safe:
        return None, None, guard.to_dict(), []
    return (
        False,
        None,
        guard.to_dict(),
        _guard_divergences_to_diagnostics(guard),
    )


def _run_opt_in_cost_estimation(
    plan: SQLExecutionPlan,
    *,
    estimator_name: str | None,
    estimator: RemoteCostEstimator | None,
) -> dict[str, Any]:
    from airsql._extras import require_module  # noqa: PLC0415
    from airsql.planner.cross_engine import estimate_plan_cost  # noqa: PLC0415

    if estimator is not None:
        estimate = estimate_plan_cost(plan, estimator=estimator)
        return {
            'mode': 'online',
            'remote_cost_estimated': True,
            'remote_cost': 'estimated',
            'estimate': estimate.to_dict(),
        }
    if estimator_name not in _ONLINE_ESTIMATORS:
        raise CLIUsageError(
            f'Unsupported or missing cost estimator: {estimator_name!r}.',
            code='invalid_cost_estimator',
            hint='Pass --cost-estimator bigquery-dry-run or postgres-explain.',
        )
    if estimator_name == 'bigquery-dry-run':
        require_module(
            'google.cloud.bigquery',
            extra='bigquery',
            feature='BigQuery dry-run cost estimation',
        )
    else:
        require_module(
            'psycopg',
            extra='postgres',
            feature='PostgreSQL EXPLAIN cost estimation',
        )
    if plan.execution_conn_id is None:
        raise CLIUsageError(
            'Online cost estimation requires an execution_conn_id on the plan.',
            code='missing_execution_conn_id',
        )
    raise CLIUsageError(
        'Online cost estimation via CLI requires a configured Airflow connection '
        'and explicit runtime estimator; none is executed offline.',
        code='online_estimator_unavailable',
    )


# ---------------------------------------------------------------------------
# Public command handlers
# ---------------------------------------------------------------------------


def run_validate(inp: CLICommandInput) -> tuple[dict[str, Any], ExitCode]:
    """Validate SQL syntax, schema coverage, and optional cross-engine policy."""
    resolved = _resolve_input(inp)
    if resolved.sql is None:
        return _missing_sql_response('validate', resolved)

    from airsql.analysis.types import SQLAnalysisError  # noqa: PLC0415

    sql = resolved.sql
    try:
        authored = _normalize_dialect_name(resolved.authored_dialect)
        execution = _normalize_dialect_name(resolved.execution_dialect)
        analysis, _prep, diags = _run_analysis(resolved, sql, dialect=authored)
    except SQLAnalysisError as exc:
        diag, exit_code = _error_from_analysis(exc)
        status = 'plan_denied' if exit_code is ExitCode.PLAN_DENIED else 'invalid'
        return _validate_error_payload(
            resolved, diag, status=status, exit_code=exit_code
        )

    (
        plan_allowed,
        plan_fp,
        guard_dict,
        plan_diags,
        has_plan_validation_error,
    ) = _maybe_run_validate_plan(
        inp, resolved, sql, authored=authored, execution=execution
    )
    has_validation_errors = has_plan_validation_error or _has_blocking_diagnostics(
        diags,
        strict_columns=inp.strict_columns,
        strict_stars=inp.strict_stars,
    )
    all_diags = _sort_diagnostics([*diags, *plan_diags])
    exit_code, status = _validate_outcome(
        has_validation_errors=has_validation_errors,
        plan_allowed=plan_allowed,
    )
    payload: dict[str, Any] = {
        'schema_version': _SCHEMA_VERSION,
        'command': 'validate',
        'ok': exit_code is ExitCode.OK,
        'valid': exit_code is ExitCode.OK,
        'status': status,
        'exit_code': int(exit_code),
        'offline': True,
        'dialect': authored,
        'authored_dialect': authored,
        'execution_dialect': execution,
        'sources': _serialize_sources(analysis),
        'ctes': _serialize_ctes(analysis),
        'output_columns': _serialize_output_columns(analysis),
        'parameters': [param.to_dict() for param in analysis.parameters],
        'diagnostics': all_diags,
        'runtime_facts': offline_runtime_facts(has_templates=resolved.has_templates),
        'error': _summarize_error(
            all_diags, status=status, ok=exit_code is ExitCode.OK
        ),
    }
    if plan_allowed is not None:
        payload['plan_allowed'] = plan_allowed
    if plan_fp is not None:
        payload['plan_fingerprint'] = plan_fp
    if guard_dict is not None:
        payload['dialect_guard'] = guard_dict
    return payload, exit_code


def _validate_outcome(
    *,
    has_validation_errors: bool,
    plan_allowed: bool | None,
) -> tuple[ExitCode, str]:
    if has_validation_errors:
        return ExitCode.VALIDATION_ERROR, 'invalid'
    if plan_allowed is False:
        return ExitCode.PLAN_DENIED, 'plan_denied'
    return ExitCode.OK, 'valid'


def _validate_error_payload(
    resolved: _ResolvedInput,
    diag: dict[str, Any],
    *,
    status: str,
    exit_code: ExitCode,
) -> tuple[dict[str, Any], ExitCode]:
    return (
        {
            'schema_version': _SCHEMA_VERSION,
            'command': 'validate',
            'ok': False,
            'valid': False,
            'status': status,
            'exit_code': int(exit_code),
            'offline': True,
            'dialect': resolved.authored_dialect,
            'authored_dialect': resolved.authored_dialect,
            'execution_dialect': resolved.execution_dialect,
            'sources': [],
            'ctes': [],
            'output_columns': [],
            'parameters': [],
            'diagnostics': [diag],
            'runtime_facts': offline_runtime_facts(
                has_templates=resolved.has_templates
            ),
            'error': {'code': diag['code'], 'message': diag['message']},
        },
        exit_code,
    )


def _summarize_error(
    diagnostics: list[dict[str, Any]],
    *,
    status: str,
    ok: bool,
) -> dict[str, str] | None:
    if ok:
        return None
    for item in diagnostics:
        if item['severity'] == 'error':
            return {'code': item['code'], 'message': item['message']}
    if diagnostics:
        return {'code': diagnostics[0]['code'], 'message': diagnostics[0]['message']}
    return {'code': status, 'message': f'Validation failed ({status}).'}


def run_explain(inp: CLICommandInput) -> tuple[dict[str, Any], ExitCode]:
    """Build an offline cross-engine execution plan with optional cost hook."""
    if inp.cost_estimator is not None and not inp.estimate_cost:
        raise CLIUsageError(
            '--cost-estimator requires --estimate-cost',
            code='invalid_cost_options',
        )
    resolved = _resolve_input(inp)
    if resolved.sql is None:
        return _missing_sql_response('explain', resolved)

    from airsql.analysis.types import SQLAnalysisError  # noqa: PLC0415
    from airsql.planner.cross_engine import plan_cross_engine_sql  # noqa: PLC0415

    sql = resolved.sql
    try:
        request, analysis, diags = _prepare_explain_inputs(inp, resolved, sql)
    except SQLAnalysisError as exc:
        diag, exit_code = _error_from_analysis(exc)
        return _explain_error_payload(resolved, [diag], exit_code=exit_code)

    if _has_blocking_diagnostics(
        diags,
        strict_columns=inp.strict_columns,
        strict_stars=inp.strict_stars,
    ):
        sorted_diags = _sort_diagnostics(diags)
        return _explain_error_payload(
            resolved, sorted_diags, exit_code=ExitCode.VALIDATION_ERROR
        )

    try:
        plan = plan_cross_engine_sql(request)
    except SQLAnalysisError as exc:
        diag, exit_code = _error_from_analysis(exc)
        return _explain_error_payload(resolved, [diag], exit_code=exit_code)

    cost_estimation = (
        _run_opt_in_cost_estimation(
            plan,
            estimator_name=inp.cost_estimator,
            estimator=inp.remote_cost_estimator,
        )
        if inp.estimate_cost
        else _offline_cost_payload()
    )
    exit_code = ExitCode.OK if plan.is_allowed else ExitCode.PLAN_DENIED
    sorted_diags = _sort_diagnostics(diags)
    error = (
        None
        if plan.is_allowed
        else {
            'code': 'plan_denied',
            'message': '; '.join(plan.reasons) or 'Execution plan denied by policy',
        }
    )
    payload: dict[str, Any] = {
        'schema_version': _SCHEMA_VERSION,
        'command': 'explain',
        'ok': plan.is_allowed,
        'status': 'allowed' if plan.is_allowed else 'denied',
        'exit_code': int(exit_code),
        'offline': not inp.estimate_cost,
        'plan': plan.to_dict(),
        'lineage': _summarize_lineage(analysis),
        'cost_estimation': cost_estimation,
        'diagnostics': sorted_diags,
        'runtime_facts': offline_runtime_facts(
            has_templates=resolved.has_templates,
            remote_cost_estimated=bool(cost_estimation['remote_cost_estimated']),
        ),
        'error': error,
    }
    return payload, exit_code


def _prepare_explain_inputs(
    inp: CLICommandInput,
    resolved: _ResolvedInput,
    sql: str,
) -> tuple[CrossEnginePlanRequest, SQLAnalysisResult, list[dict[str, Any]]]:
    authored = _normalize_dialect_name(resolved.authored_dialect)
    execution = _normalize_dialect_name(resolved.execution_dialect)
    analysis, _prep, diags = _run_analysis(resolved, sql, dialect=authored)
    if resolved.definition is not None and resolved.definition.sources:
        request = _build_definition_plan_request(inp, resolved, sql)
    else:
        request = _build_standalone_plan_request(
            inp,
            resolved,
            sql,
            authored=authored,
            execution=execution,
            raw_sources=analysis.sources,
        )
    return request, analysis, diags


def _explain_error_payload(
    resolved: _ResolvedInput,
    diagnostics: list[dict[str, Any]],
    *,
    exit_code: ExitCode,
) -> tuple[dict[str, Any], ExitCode]:
    first = diagnostics[0] if diagnostics else None
    error = (
        {'code': first['code'], 'message': first['message']}
        if first is not None
        else {'code': 'explain_error', 'message': 'Explain failed.'}
    )
    status = 'plan_denied' if exit_code is ExitCode.PLAN_DENIED else 'invalid'
    return (
        {
            'schema_version': _SCHEMA_VERSION,
            'command': 'explain',
            'ok': False,
            'status': status,
            'exit_code': int(exit_code),
            'offline': True,
            'plan': None,
            'lineage': None,
            'cost_estimation': _offline_cost_payload(),
            'diagnostics': diagnostics,
            'runtime_facts': offline_runtime_facts(
                has_templates=resolved.has_templates
            ),
            'error': error,
        },
        exit_code,
    )


def _serialize_traced_output_columns(
    analysis: SQLAnalysisResult,
    traced: StagedColumnLineageResult,
) -> list[dict[str, Any]]:
    traced_by_ordinal = {col.ordinal: col for col in traced.output_columns}
    out: list[dict[str, Any]] = []
    for col in analysis.output_columns:
        traced_col = traced_by_ordinal.get(col.ordinal)
        if traced_col is not None:
            traced_dict = traced_col.to_dict()
            entry: dict[str, Any] = {
                'name': traced_dict['name'],
                'ordinal': traced_dict['ordinal'],
                'is_star': traced_dict['is_star'],
                'is_computed': traced_dict['is_computed'],
                'lineage_complete': traced_dict['lineage_complete'],
                'lineage_status': traced_dict['lineage_status'],
                'source_columns': traced_dict['source_columns'],
                'via_staging_tables': traced_dict['via_staging_tables'],
            }
        else:
            entry = {
                'name': col.name,
                'ordinal': col.ordinal,
                'is_star': col.is_star,
                'is_computed': col.is_computed,
                'lineage_complete': col.lineage_complete,
                'lineage_status': 'complete' if col.lineage_complete else 'unknown',
                'source_columns': [ref.to_dict() for ref in col.source_columns],
                'via_staging_tables': [],
            }
        if (
            col.expression_sql
            and redact_secrets(col.expression_sql) != col.expression_sql
        ):
            entry['expression_sql'] = '[REDACTED]'
        out.append(entry)
    return out


def _combine_lineage_status(
    analysis: SQLAnalysisResult,
    traced: StagedColumnLineageResult,
    *,
    has_errors: bool,
) -> tuple[
    Literal['complete', 'partial', 'unknown'],
    Literal['column', 'partial_column', 'dataset_only'],
]:
    base_status = _compute_lineage_status(analysis, has_errors=has_errors)
    if traced.lineage_status == 'unknown':
        status: Literal['complete', 'partial', 'unknown'] = 'unknown'
    elif traced.lineage_status == 'partial' or has_errors or base_status != 'complete':
        if not traced.edges and (
            analysis.has_unresolved_stars
            or any(not col.lineage_complete for col in traced.output_columns)
        ):
            status = 'unknown'
        else:
            status = 'partial'
    else:
        status = 'complete'
    if status == 'complete':
        level: Literal['column', 'partial_column', 'dataset_only'] = 'column'
    elif traced.edges:
        level = 'partial_column'
    else:
        level = 'dataset_only'
    return status, level


def _declared_ref_from_mapping(
    item: LoadedStagingMapping,
    *,
    dialect: AnalysisDialect,
) -> LogicalDatasetRef | None:
    from airsql.analysis import (  # noqa: PLC0415
        LogicalDatasetRef,
        is_transient_staging_table,
    )

    if is_transient_staging_table(item.source_table):
        return None
    src_dialect = _DIALECT_ALIASES.get(
        (item.source_dialect or '').strip().lower(), dialect
    )
    ident = _ref_to_identifier(item.source_table, dialect=src_dialect)
    if ident is None or is_transient_staging_table(ident):
        return None
    stg_ident = _ref_to_identifier(item.staging_table, dialect=dialect)
    stg_label = (
        stg_ident.qualified_name
        if stg_ident is not None
        else (
            item.staging_table
            if isinstance(item.staging_table, str)
            else item.staging_table.table_name
        )
    )
    is_str = isinstance(item.source_table, str)
    return LogicalDatasetRef(
        identifier=ident,
        conn_id=None if is_str else item.source_table.conn_id,
        asset_uri=None if is_str else item.source_table.get_asset_uri(),
        binding_name=item.binding_name,
        engine=None if is_str else item.source_table.db_type,
        staged=item.mode == 'staged',
        via_staging_tables=(stg_label,),
    )


def _declared_logical_sources(
    resolved: _ResolvedInput,
    *,
    staging_mappings: Sequence[LoadedStagingMapping] = (),
) -> list[dict[str, Any]]:
    has_def_sources = resolved.definition is not None and bool(
        resolved.definition.sources
    )
    if not has_def_sources and not staging_mappings:
        return []
    from airsql.analysis import (  # noqa: PLC0415
        LogicalDatasetRef,
        is_transient_staging_table,
    )

    dialect = _DIALECT_ALIASES.get(
        resolved.authored_dialect.strip().lower(), 'postgres'
    )
    refs: list[LogicalDatasetRef] = []
    if resolved.definition is not None:
        for binding_name, table in resolved.definition.sources.items():
            if is_transient_staging_table(table):
                continue
            ident = _safe_table_identifier(table, dialect=dialect)
            if ident is None or is_transient_staging_table(ident):
                continue
            refs.append(
                LogicalDatasetRef(
                    identifier=ident,
                    conn_id=table.conn_id,
                    asset_uri=table.get_asset_uri(),
                    binding_name=binding_name,
                    engine=table.db_type,
                    staged=False,
                )
            )
    for item in staging_mappings:
        ref = _declared_ref_from_mapping(item, dialect=dialect)
        if ref is not None:
            refs.append(ref)
    merged: dict[
        tuple[tuple[str | None, str | None, str], str, str], LogicalDatasetRef
    ] = {}
    for ref in refs:
        key = (
            ref.identifier.normalized_key(dialect),
            ref.conn_id or '',
            ref.binding_name or '',
        )
        existing = merged.get(key)
        if existing is None:
            merged[key] = ref
            continue
        via = tuple(
            dict.fromkeys((*existing.via_staging_tables, *ref.via_staging_tables))
        )
        merged[key] = LogicalDatasetRef(
            identifier=existing.identifier,
            conn_id=existing.conn_id or ref.conn_id,
            asset_uri=existing.asset_uri or ref.asset_uri,
            binding_name=existing.binding_name or ref.binding_name,
            engine=existing.engine or ref.engine,
            staged=existing.staged or ref.staged,
            via_staging_tables=via,
        )
    ordered = sorted(
        merged.values(),
        key=lambda r: (
            r.identifier.qualified_name,
            r.conn_id or '',
            r.binding_name or '',
        ),
    )
    return [ref.to_dict() for ref in ordered]


def _optional_cross_engine_plan(
    inp: CLICommandInput,
    resolved: _ResolvedInput,
    sql: str,
) -> SQLExecutionPlan | None:
    definition = resolved.definition
    if (
        definition is None
        or not definition.has_cross_engine_spec
        or not definition.sources
    ):
        return None
    from airsql.analysis.types import SQLAnalysisError  # noqa: PLC0415
    from airsql.planner.cross_engine import (  # noqa: PLC0415
        CrossEnginePlanError,
        plan_cross_engine_sql,
    )

    try:
        request = _build_definition_plan_request(inp, resolved, sql)
        return plan_cross_engine_sql(request)
    except (SQLAnalysisError, CrossEnginePlanError, CLIUsageError, ValueError):
        return None


def run_lineage(inp: CLICommandInput) -> tuple[dict[str, Any], ExitCode]:
    """Extract deterministic offline source, CTE, and column lineage."""
    resolved = _resolve_input(inp)
    loaded_mappings = _merge_staging_mappings(inp, resolved.definition)
    if resolved.sql is None:
        return _missing_sql_response(
            'lineage', resolved, staging_mappings=loaded_mappings
        )

    from airsql.analysis import trace_staged_column_lineage  # noqa: PLC0415
    from airsql.analysis.types import SQLAnalysisError  # noqa: PLC0415

    try:
        authored = _normalize_dialect_name(resolved.authored_dialect)
        analysis, prep, diags = _run_analysis(
            resolved,
            resolved.sql,
            dialect=authored,
            staging_mappings=loaded_mappings,
        )
        analysis_mappings = _to_analysis_staging_mappings(
            loaded_mappings, dialect=authored
        )
    except SQLAnalysisError as exc:
        diag, exit_code = _error_from_analysis(exc)
        return _lineage_error_payload(
            resolved,
            diag,
            exit_code=exit_code,
            staging_mappings=loaded_mappings,
        )

    optional_plan = _optional_cross_engine_plan(inp, resolved, resolved.sql)
    table_bindings = (
        resolved.definition.sources
        if resolved.definition is not None and resolved.definition.sources
        else None
    )
    traced = trace_staged_column_lineage(
        resolved.sql,
        dialect=authored,
        schema=prep.analysis_schema or _as_schema_catalog(resolved.schemas),
        default_catalog=resolved.default_catalog,
        default_schema=resolved.default_schema,
        table_bindings=table_bindings,
        staging_mappings=analysis_mappings,
        destination=(
            resolved.definition.destination if resolved.definition is not None else None
        ),
        plan=optional_plan,
        strict=False,
    )
    diags.extend(
        _diagnostic(
            code=diag.code.value,
            severity=diag.severity.value,
            message=diag.message,
            source=diag.source,
            column=diag.column,
            scope_path=diag.scope_path,
        )
        for diag in traced.diagnostics
    )
    sorted_diags = _sort_diagnostics(diags)
    has_errors = _has_blocking_diagnostics(
        sorted_diags,
        strict_columns=inp.strict_columns,
        strict_stars=inp.strict_stars,
    )
    exit_code = ExitCode.VALIDATION_ERROR if has_errors else ExitCode.OK
    lineage_status, lineage_level = _combine_lineage_status(
        analysis, traced, has_errors=has_errors
    )
    payload: dict[str, Any] = {
        'schema_version': _SCHEMA_VERSION,
        'command': 'lineage',
        'ok': not has_errors,
        'status': lineage_status,
        'lineage_status': lineage_status,
        'lineage_level': lineage_level,
        'plan_mode': traced.plan_mode,
        'exit_code': int(exit_code),
        'offline': True,
        'dialect': authored,
        'destination': _format_destination(resolved.definition),
        'logical_sources': [src.to_dict() for src in traced.logical_sources],
        'staging_steps': [step.to_dict() for step in traced.staging_steps],
        'sources': _serialize_sources(analysis),
        'unique_sources': _serialize_unique_sources(analysis),
        'ctes': _serialize_ctes(analysis),
        'output_columns': _serialize_traced_output_columns(analysis, traced),
        'edges': [edge.to_dict() for edge in traced.edges],
        'diagnostics': sorted_diags,
        'runtime_facts': offline_runtime_facts(has_templates=resolved.has_templates),
        'error': _summarize_error(
            sorted_diags, status=lineage_status, ok=not has_errors
        ),
    }
    return payload, exit_code


def _lineage_error_payload(
    resolved: _ResolvedInput,
    diag: dict[str, Any],
    *,
    exit_code: ExitCode,
    staging_mappings: Sequence[LoadedStagingMapping] = (),
) -> tuple[dict[str, Any], ExitCode]:
    return (
        {
            'schema_version': _SCHEMA_VERSION,
            'command': 'lineage',
            'ok': False,
            'status': 'unknown',
            'lineage_status': 'unknown',
            'lineage_level': 'dataset_only',
            'plan_mode': 'unknown',
            'exit_code': int(exit_code),
            'offline': True,
            'dialect': resolved.authored_dialect,
            'destination': _format_destination(resolved.definition),
            'logical_sources': _declared_logical_sources(
                resolved, staging_mappings=staging_mappings
            ),
            'staging_steps': [],
            'sources': [],
            'unique_sources': [],
            'ctes': [],
            'output_columns': [],
            'edges': [],
            'diagnostics': [diag],
            'runtime_facts': offline_runtime_facts(
                has_templates=resolved.has_templates
            ),
            'error': {'code': diag['code'], 'message': diag['message']},
        },
        exit_code,
    )
