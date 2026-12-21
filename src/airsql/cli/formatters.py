"""Render CLI payloads as redacted JSON or human-readable text.

Both renderers run every string, mapping key and diagnostic through
:func:`airsql.planner.capabilities.redact_secrets`, so credentials embedded in
SQL, URIs, headers or messages never reach stdout. Nothing here imports
``sqlglot`` or any optional planner dependency.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from typing import Any

from airsql.cli.exit_codes import offline_runtime_facts
from airsql.planner.capabilities import redact_secrets

__all__ = ['redact_payload', 'render_json', 'render_text']

UNKNOWN = 'unknown'

_RUNTIME_FACTS_HEADER = 'Runtime facts (offline):'
_STRUCTURED_COMMANDS = ('validate', 'explain', 'lineage')
_EXPLAIN_PLAN_CARRYOVER = (
    'command',
    'cost_estimation',
    'lineage',
    'diagnostics',
    'error',
    'runtime_facts',
)

_PLACEMENT_FACTS = (
    ('placement', ('placement', 'location')),
    ('route', ('selected_route', 'route')),
    ('strategy', ('selected_strategy', 'strategy', 'load_strategy')),
    ('movement_required', ('movement_required', 'movement')),
)

_DESTINATION_FACTS = (('write_mode', ('write_mode', 'mode')), *_PLACEMENT_FACTS)

_OPTIMIZATION_FACTS = (
    ('pruned', ('total_pruned_columns', 'pruned_columns', 'columns_pruned', 'pruned')),
    ('pushed', ('predicates_pushed', 'pushed_filters', 'pushed')),
    ('retained', ('predicates_retained', 'retained_predicates', 'retained')),
    (
        'bytes avoided',
        ('estimated_bytes_avoided', 'bytes_avoided', 'bytes_avoided_estimate'),
    ),
)
_OPTIMIZATION_KEYS = tuple(
    dict.fromkeys(key for _, keys in _OPTIMIZATION_FACTS for key in keys)
)

Renderer = Callable[[Mapping[str, Any]], list[str]]


def redact_payload(value: object) -> object:
    """Recursively redact secrets from strings, mapping keys and containers."""
    if isinstance(value, str):
        return redact_secrets(value)
    if isinstance(value, Mapping):
        return {
            redact_secrets(str(key)): redact_payload(item)
            for key, item in value.items()
        }
    if isinstance(value, list | tuple):
        return [redact_payload(item) for item in value]
    if value is None or isinstance(value, bool | int | float):
        return value
    return redact_secrets(str(value))


def render_json(payload: Mapping[str, Any]) -> str:
    """Serialize a payload as deterministic, fully redacted JSON."""
    return json.dumps(redact_payload(payload), indent=2, sort_keys=True) + '\n'


def render_text(payload: Mapping[str, Any]) -> str:
    """Render a payload as human-readable text with redacted runtime facts.

    ``explain`` payloads that nest the plan under ``plan`` are flattened first so
    the renderer always sees ``SQLExecutionPlan.to_dict()`` field names, while
    top-level ``cost_estimation``, ``lineage``, ``diagnostics``, ``error`` and
    ``runtime_facts`` entries are preserved. Outer envelope entries always win
    over a colliding ``plan`` key, because the CLI envelope is authoritative for
    dispatch and for its own payload.
    """
    data = _explain_view(_as_mapping(redact_payload(payload)))
    lines = _render_body(data)
    if _needs_runtime_facts(data):
        lines.extend(_render_runtime_facts(data))
    return redact_secrets('\n'.join(lines) + '\n')


# --------------------------------------------------------------------------- #
# small value helpers
# --------------------------------------------------------------------------- #


def _explain_view(data: Mapping[str, Any]) -> dict[str, Any]:
    """Lift a nested ``plan`` mapping into the payload view for ``explain``."""
    plan = data.get('plan')
    if _text(data.get('command')) != 'explain' or not isinstance(plan, Mapping):
        return dict(data)
    view = {str(key): item for key, item in plan.items()}
    for key in _EXPLAIN_PLAN_CARRYOVER:
        if key in data:
            view[key] = data[key]
    return view


def _as_mapping(value: object) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return {str(key): item for key, item in value.items()}
    return {'message': str(value)}


def _as_list(value: object) -> list[object]:
    if value is None:
        return []
    if isinstance(value, list | tuple):
        return list(value)
    return [value]


def _first(data: Mapping[str, Any], *keys: str) -> object:
    for key in keys:
        value = data.get(key)
        if value is not None:
            return value
    return None


def _yes_no(value: object) -> str:
    return 'yes' if bool(value) else 'no'


def _truthy(value: object) -> bool:
    return bool(value)


def _optional_yes_no(value: object) -> str | None:
    return None if value is None else _yes_no(value)


def _completeness(value: object) -> str:
    return 'complete' if _truthy(value) else UNKNOWN


def _describe_mapping(value: Mapping[object, object]) -> str:
    parts = [
        f'{key}={text}'
        for key, item in value.items()
        if (text := _text(item)) is not None
    ]
    return ', '.join(parts)


def _text(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return _yes_no(value)
    if isinstance(value, str):
        return value or None
    if isinstance(value, Mapping):
        return _describe_mapping(value) or None
    if isinstance(value, list | tuple):
        items = [text for item in value if (text := _text(item)) is not None]
        return ', '.join(items) if items else None
    return str(value)


def _text_list(value: object) -> list[str]:
    return [text for item in _as_list(value) if (text := _text(item)) is not None]


def _metric_text(value: object) -> str:
    return _text(value) or UNKNOWN


def _labelled(label: str, value: object) -> str | None:
    text = _text(value)
    return f'{label}={text}' if text is not None else None


def _header_line(name: str | None, *details: str | None) -> str:
    parts = [part for part in details if part is not None]
    label = name or UNKNOWN
    return f'{label} ({", ".join(parts)})' if parts else label


def _format_table_identifier(value: object) -> str | None:
    """Render a ``TableIdentifier``-shaped mapping, string or scalar as text."""
    if isinstance(value, str):
        return value or None
    if isinstance(value, Mapping) and 'name' in value:
        segments = (value.get('catalog'), value.get('schema'), value.get('name'))
        joined = '.'.join(str(item) for item in segments if item)
        if joined:
            return joined
    return _text(value)


def _staging_text(value: object) -> str | None:
    if isinstance(value, Mapping):
        scheme = _text(value.get('scheme'))
        bucket = _text(value.get('bucket'))
        if scheme is not None and bucket is not None:
            return f'{scheme}://{bucket}'
        return _text(_first(value, 'uri', 'path', 'url', 'bucket'))
    return _text(value)


def _federation_id(item: object) -> str | None:
    if isinstance(item, Mapping):
        return _text(_first(item, 'federation_conn_id', 'conn_id', 'name', 'id'))
    return _text(item)


def _federation_text(value: object) -> str | None:
    ids = [
        text for item in _as_list(value) if (text := _federation_id(item)) is not None
    ]
    return ', '.join(ids) if ids else None


def _has_metric(source: Mapping[str, Any]) -> bool:
    return any(source.get(key) is not None for key in _OPTIMIZATION_KEYS)


# --------------------------------------------------------------------------- #
# dispatch
# --------------------------------------------------------------------------- #


def _render_body(data: Mapping[str, Any]) -> list[str]:
    renderers: dict[str, Renderer] = {
        'validate': _render_validate,
        'explain': _render_explain,
        'lineage': _render_lineage,
    }
    command = _text(data.get('command'))
    return renderers.get(command or '', _render_error)(data)


def _render_error(data: Mapping[str, Any]) -> list[str]:
    code = _text(_first(data, 'code', 'error_code')) or 'cli_error'
    message = _text(_first(data, 'message', 'error_message')) or UNKNOWN
    lines = [f'Error [{code}]: {message}']
    hint = _text(data.get('hint'))
    if hint is not None:
        lines.append(f'Hint: {hint}')
    return lines


# --------------------------------------------------------------------------- #
# validate
# --------------------------------------------------------------------------- #


def _render_validate(data: Mapping[str, Any]) -> list[str]:
    lines = [f'Status: {_validate_status(data)}']
    dialects = _text_list(_first(data, 'dialects', 'dialect'))
    if dialects:
        lines.append(f'Dialects: {", ".join(dialects)}')
    allowed = _first(data, 'plan_allowed', 'is_plan_allowed')
    if allowed is not None:
        lines.append(f'Plan allowed: {_yes_no(allowed)}')
    fingerprint = _fingerprint(data)
    if fingerprint is not None:
        lines.append(f'Plan fingerprint: {fingerprint}')
    lines.extend(_render_diagnostics(data.get('diagnostics')))
    lines.extend(_render_error_summary(data))
    return lines


def _validate_status(data: Mapping[str, Any]) -> str:
    declared = _text(_first(data, 'status', 'validation_status'))
    if declared is not None and declared.lower() in {'plan_denied', 'denied'}:
        return 'PLAN DENIED'
    outcome = _first(data, 'ok', 'valid', 'is_valid')
    if outcome is None:
        return declared or UNKNOWN
    return 'VALID' if _truthy(outcome) else 'INVALID'


def _fingerprint(data: Mapping[str, Any]) -> str | None:
    direct = _text(_first(data, 'versioned_digest', 'digest'))
    if direct is not None:
        return direct
    nested = _first(data, 'fingerprint', 'plan_fingerprint')
    if isinstance(nested, Mapping):
        return _nested_fingerprint(nested)
    return _text(nested)


def _nested_fingerprint(fingerprint: Mapping[Any, Any]) -> str | None:
    versioned = _text(fingerprint.get('versioned_digest'))
    if versioned is not None:
        return versioned
    digest = _text(fingerprint.get('digest'))
    version = _text(fingerprint.get('fingerprint_version'))
    if digest is None:
        return None
    return f'v{version}:{digest}' if version is not None else digest


def _render_error_summary(data: Mapping[str, Any]) -> list[str]:
    error = data.get('error')
    if isinstance(error, Mapping):
        message = _text(_first(error, 'message', 'detail'))
        if message is None:
            return []
        code = _text(error.get('code'))
        prefix = f'Error [{code}]: ' if code is not None else 'Error: '
        return [prefix + message]
    text = _text(error)
    return [f'Error: {text}'] if text is not None else []


def _render_diagnostics(items: object) -> list[str]:
    lines = [
        text for item in _as_list(items) if (text := _diagnostic_line(item)) is not None
    ]
    if not lines:
        return []
    return ['Diagnostics:', *(f'  {line}' for line in sorted(lines))]


def _diagnostic_line(item: object) -> str | None:
    if not isinstance(item, Mapping):
        text = _text(item)
        return f'[INFO] {text}' if text is not None else None
    severity = (_text(item.get('severity')) or 'INFO').upper()
    code = _text(item.get('code')) or UNKNOWN
    message = _text(item.get('message')) or ''
    return f'[{severity}] {code}: {message}'.rstrip()


# --------------------------------------------------------------------------- #
# explain
# --------------------------------------------------------------------------- #


def _render_explain(data: Mapping[str, Any]) -> list[str]:
    lines = [f'Status: {_explain_status(data)}']
    lines.extend(_render_explain_context(data))
    lines.extend(_render_sources(data))
    lines.extend(_render_destination(data))
    lines.extend(_render_dialect_guard(data))
    lines.extend(_render_optimization(data))
    lines.extend(_render_cost(data))
    lines.extend(_render_lineage_summary(data))
    lines.extend(_render_messages(data))
    lines.extend(_render_error_summary(data))
    lines.extend(_render_sql(data))
    return lines


def _explain_status(data: Mapping[str, Any]) -> str:
    allowed = _first(data, 'is_allowed', 'plan_allowed', 'allowed')
    if allowed is not None:
        return 'ALLOWED' if _truthy(allowed) else 'DENIED'
    declared = _text(_first(data, 'status', 'decision'))
    return declared.upper() if declared is not None else UNKNOWN


def _render_explain_context(data: Mapping[str, Any]) -> list[str]:
    facts = (
        ('Execution engine', _text(_first(data, 'execution_engine', 'engine'))),
        (
            'Connection',
            _text(
                _first(
                    data,
                    'execution_conn_id',
                    'connection',
                    'conn',
                    'connection_id',
                )
            ),
        ),
        ('Authored dialect', _text(_first(data, 'authored_dialect', 'dialect'))),
        (
            'Execution dialect',
            _text(_first(data, 'execution_dialect', 'target_dialect')),
        ),
        ('SQL status', _text(_sql_status(data))),
        ('Fingerprint', _fingerprint(data)),
        (
            'Movement required',
            _optional_yes_no(_first(data, 'requires_movement', 'movement_required')),
        ),
    )
    return [f'{label}: {value}' for label, value in facts if value is not None]


def _sql_status(data: Mapping[str, Any]) -> object:
    status = data.get('sql_status')
    if status is not None:
        return status
    sql = data.get('sql')
    if isinstance(sql, Mapping):
        return _first(sql, 'status', 'sql_status')
    return None


def _render_sources(data: Mapping[str, Any]) -> list[str]:
    sources = _as_list(_first(data, 'source_bindings', 'sources', 'source_legs'))
    if not sources:
        return []
    lines = ['Sources:']
    for index, source in enumerate(sources, start=1):
        lines.extend(_render_source(index, source))
    return lines


def _render_source(index: int, source: object) -> list[str]:
    if not isinstance(source, Mapping):
        return [f'  [{index}] {_text(source) or UNKNOWN}']
    header = _header_line(
        _text(_first(source, 'binding_name', 'name', 'id')),
        _text(_first(source, 'table_name', 'table', 'relation')),
        _labelled('conn', _first(source, 'conn_id', 'connection', 'conn')),
        _labelled('engine', source.get('engine')),
    )
    rows = [(_label, _text(_first(source, *keys))) for _label, keys in _PLACEMENT_FACTS]
    rows.append(('staging', _staging_text(_first(source, 'staging_route', 'staging'))))
    rows.append((
        'federation',
        _federation_text(
            _first(source, 'federation_mappings', 'federation', 'federated')
        ),
    ))
    lines = [f'  [{index}] {header}']
    lines.extend(f'    {label}: {value}' for label, value in rows if value is not None)
    reasons = _text_list(_first(source, 'reasons', 'reason'))
    if reasons:
        lines.append(f'    reasons: {", ".join(reasons)}')
    return lines


def _render_destination(data: Mapping[str, Any]) -> list[str]:
    destination = _first(data, 'destination', 'target_table', 'target')
    if isinstance(destination, list | tuple):
        destination = destination[0] if destination else None
    if destination is None:
        return []
    if not isinstance(destination, Mapping):
        return [f'Destination: {_text(destination) or UNKNOWN}']
    header = _header_line(
        _text(_first(destination, 'table_name', 'name', 'id', 'table', 'relation')),
        _labelled('conn', _first(destination, 'conn_id', 'connection', 'conn')),
        _labelled('engine', destination.get('engine')),
    )
    rows = [
        (label, _text(_first(destination, *keys))) for label, keys in _DESTINATION_FACTS
    ]
    rows.append((
        'staging',
        _staging_text(_first(destination, 'staging_route', 'staging')),
    ))
    lines = [f'Destination: {header}']
    lines.extend(f'  {label}: {value}' for label, value in rows if value is not None)
    reasons = _text_list(_first(destination, 'reasons', 'reason'))
    if reasons:
        lines.append(f'  reasons: {", ".join(reasons)}')
    return lines


def _render_dialect_guard(data: Mapping[str, Any]) -> list[str]:
    guard = _first(data, 'dialect_guard', 'guard')
    if guard is None:
        return []
    if not isinstance(guard, Mapping):
        text = _text(guard)
        return [f'Dialect guard: {text}'] if text is not None else []
    status = _text(_first(guard, 'status', 'guard_status', 'verdict'))
    status = status or _guard_fallback_status(guard)
    notes = _guard_notes(guard, status)
    suffix = f' ({", ".join(notes)})' if notes else ''
    return [f'Dialect guard: {status}{suffix}']


def _guard_fallback_status(guard: Mapping[str, Any]) -> str:
    safe = _first(guard, 'safe', 'is_safe', 'ok', 'allowed')
    if safe is None:
        return UNKNOWN
    return 'allowed' if _truthy(safe) else 'refused'


def _guard_notes(guard: Mapping[str, Any], status: str) -> list[str]:
    safe = _first(guard, 'safe', 'is_safe')
    refused = safe is False or 'refus' in status.lower()
    if not refused:
        return []
    notes = [f'safe: {_yes_no(safe)}'] if safe is not None else []
    divergences = len(_as_list(_first(guard, 'divergences', 'differences')))
    if divergences:
        notes.append(f'divergences: {divergences}')
    return notes


def _render_optimization(data: Mapping[str, Any]) -> list[str]:
    metrics = _optimization_metrics(data)
    if not metrics:
        return []
    return [
        'Optimization:',
        *(
            f'  {label}: {_metric_text(_first(metrics, *keys))}'
            for label, keys in _OPTIMIZATION_FACTS
        ),
    ]


def _optimization_metrics(data: Mapping[str, Any]) -> Mapping[str, Any]:
    optimization = data.get('optimization')
    if isinstance(optimization, Mapping):
        nested = optimization.get('metrics')
        if isinstance(nested, Mapping):
            return nested
        if _has_metric(optimization):
            return optimization
    for key in ('optimization_metrics', 'query_optimization', 'static_cost'):
        candidate = data.get(key)
        if isinstance(candidate, Mapping) and _has_metric(candidate):
            return candidate
    return {}


def _render_cost(data: Mapping[str, Any]) -> list[str]:
    cost = _first(data, 'cost_estimation', 'cost')
    static_cost = data.get('static_cost')
    if (
        cost is None
        and not isinstance(static_cost, Mapping)
        and data.get('remote_cost_estimated') is None
    ):
        return []
    if isinstance(cost, Mapping):
        mode = _metric_text(_first(cost, 'mode', 'estimation_mode'))
        remote = _first(cost, 'remote_cost', 'estimate', 'scanned_bytes')
        declared = _first(cost, 'remote_cost_estimated', 'estimated')
    else:
        mode = UNKNOWN
        remote = cost
        declared = None
    if declared is None and isinstance(static_cost, Mapping):
        declared = static_cost.get('remote_cost_estimated')
    if declared is None:
        declared = data.get('remote_cost_estimated')
    remote_text = _text(remote)
    if declared is False or remote_text is None:
        remote_text = UNKNOWN
    return ['Cost estimation:', f'  mode: {mode}', f'  remote_cost: {remote_text}']


def _render_lineage_summary(data: Mapping[str, Any]) -> list[str]:
    lineage = data.get('lineage')
    if not isinstance(lineage, Mapping):
        return []
    rows = (
        (
            'sources',
            _counted(lineage, ('source_count', 'source_total'), ('sources',)),
        ),
        ('ctes', _counted(lineage, ('cte_count', 'cte_total'), ('ctes', 'cte'))),
        (
            'edges',
            _counted(
                lineage,
                ('edge_count', 'edge_total'),
                ('edges', 'lineage_edges', 'column_lineage'),
            ),
        ),
        (
            'output columns',
            _counted(
                lineage,
                ('output_column_count', 'column_count'),
                ('output_columns', 'outputs', 'columns'),
            ),
        ),
    )
    lines = ['Lineage:']
    lines.extend(f'  {label}: {count}' for label, count in rows if count is not None)
    columns = [
        name
        for item in _lineage_items(lineage, 'output_columns', 'outputs', 'columns')
        if (name := _column_name(item)) is not None
    ]
    if columns:
        lines.append(f'  columns: {", ".join(columns)}')
    return lines


def _counted(
    source: Mapping[str, Any], count_keys: tuple[str, ...], list_keys: tuple[str, ...]
) -> str | None:
    declared = _first(source, *count_keys)
    if declared is not None:
        return _metric_text(declared)
    items = _first(source, *list_keys)
    if items is None:
        return None
    return str(len(_as_list(items)))


def _render_messages(data: Mapping[str, Any]) -> list[str]:
    lines: list[str] = []
    sections = (
        ('Warnings', ('warnings', 'warning')),
        ('Reasons', ('reasons', 'reason')),
    )
    for label, keys in sections:
        items = _text_list(_first(data, *keys))
        if items:
            lines.append(f'{label}:')
            lines.extend(f'  - {item}' for item in items)
    return lines


def _render_sql(data: Mapping[str, Any]) -> list[str]:
    text = _sql_text(data.get('sql'))
    if text is None:
        text = _text(_first(data, 'executable_sql', 'sql_text', 'query'))
    if text is None:
        return []
    return ['', 'SQL:', *(f'  {line}' for line in text.splitlines())]


def _sql_text(value: object) -> str | None:
    if isinstance(value, Mapping):
        return _text(_first(value, 'executable', 'text', 'query', 'sql'))
    if isinstance(value, str):
        return value or None
    return None


# --------------------------------------------------------------------------- #
# lineage
# --------------------------------------------------------------------------- #


def _render_lineage(data: Mapping[str, Any]) -> list[str]:
    lines = [f'Status: {_lineage_status(data)}']
    dialect = _text(_first(data, 'dialect', 'authored_dialect'))
    if dialect is not None:
        lines.append(f'Dialect: {dialect}')
    plan_mode = _text(data.get('plan_mode'))
    if plan_mode is not None and plan_mode != UNKNOWN:
        lines.append(f'Plan mode: {plan_mode}')
    lineage_level = _text(data.get('lineage_level'))
    if lineage_level is not None:
        lines.append(f'Lineage level: {lineage_level}')
    lines.extend(_render_destination(data))
    lines.extend(_render_logical_sources(data))
    lines.extend(_render_staging_steps(data))
    lines.extend(_render_lineage_sources(data))
    lines.extend(_render_ctes(data))
    lines.extend(_render_output_columns(data))
    lines.extend(_render_edges(data))
    lines.extend(_render_diagnostics(data.get('diagnostics')))
    return lines


def _render_logical_sources(data: Mapping[str, Any]) -> list[str]:
    sources = _lineage_items(data, 'logical_sources')
    if not sources:
        return []
    lines = ['Logical sources:']
    for index, source in enumerate(sources, start=1):
        lines.extend(_render_logical_source(index, source))
    return lines


def _render_logical_source(index: int, source: object) -> list[str]:
    if not isinstance(source, Mapping):
        return [f'  [{index}] {_text(source) or UNKNOWN}']
    name = (
        _format_table_identifier(source.get('identifier'))
        or _text(_first(source, 'name', 'table_name'))
        or UNKNOWN
    )
    header = _header_line(
        name,
        _labelled('conn', source.get('conn_id')),
        _labelled('uri', source.get('asset_uri')),
    )
    lines = [
        f'  [{index}] {header}',
        f'    staged: {_yes_no(source.get("staged"))}',
    ]
    via_staging = _text_list(source.get('via_staging_tables'))
    if via_staging:
        lines.append(f'    via_staging: {", ".join(via_staging)}')
    return lines


def _render_staging_steps(data: Mapping[str, Any]) -> list[str]:
    steps = _lineage_items(data, 'staging_steps')
    if not steps:
        return []
    return [
        'Staging resolution:',
        *(f'  - {_staging_step_line(step)}' for step in steps),
    ]


def _staging_step_line(step: object) -> str:
    if not isinstance(step, Mapping):
        return _text(step) or UNKNOWN
    staging_table = _text(step.get('staging_table')) or UNKNOWN
    logical_source = _text(step.get('logical_source'))
    resolved = step.get('resolved')
    target = (
        logical_source
        if logical_source is not None and (resolved is None or _truthy(resolved))
        else 'unresolved'
    )
    mode = _text(step.get('mode')) or UNKNOWN
    return f'{staging_table} -> {target} ({mode})'


def _lineage_status(data: Mapping[str, Any]) -> str:
    declared = _text(_first(data, 'lineage_status', 'status'))
    if declared is not None:
        return declared
    complete = data.get('lineage_complete')
    return UNKNOWN if complete is None else _completeness(complete)


def _lineage_items(data: Mapping[str, Any], *keys: str) -> list[object]:
    """Return the first non-empty item list, falling back to nested ``lineage``."""
    items = _as_list(_first(data, *keys))
    if items:
        return items
    lineage = data.get('lineage')
    if isinstance(lineage, Mapping):
        return _as_list(_first(lineage, *keys))
    return []


def _render_lineage_sources(data: Mapping[str, Any]) -> list[str]:
    sources = _lineage_items(data, 'sources', 'lineage_sources')
    if not sources:
        return []
    lines = ['Sources:']
    for index, source in enumerate(sources, start=1):
        lines.extend(_render_lineage_source(index, source))
    return lines


def _render_lineage_source(index: int, source: object) -> list[str]:
    if not isinstance(source, Mapping):
        return [f'  [{index}] {_text(source) or UNKNOWN}']
    lines = [
        f'  [{index}] {_lineage_source_name(source) or UNKNOWN}',
        f'    schema_status: {_schema_status(source)}',
        f'    table_existence: {_table_existence(source)}',
    ]
    alias = _text(_first(source, 'alias', 'as'))
    if alias is not None:
        lines.append(f'    alias: {alias}')
    return lines


def _lineage_source_name(source: Mapping[str, Any]) -> str | None:
    return (
        _text(source.get('name'))
        or _format_table_identifier(source.get('identifier'))
        or _text(_first(source, 'table_name', 'id', 'table', 'relation'))
    )


def _schema_status(source: Mapping[str, Any]) -> str:
    declared = _text(_first(source, 'schema_status', 'schema_knownness'))
    if declared is not None:
        return declared
    known = source.get('is_schema_known')
    if known is None:
        return UNKNOWN
    return 'known' if _truthy(known) else UNKNOWN


def _table_existence(source: Mapping[str, Any]) -> str:
    declared = _text(_first(source, 'table_existence', 'existence'))
    if declared is not None:
        return declared
    exists = _first(source, 'exists', 'table_exists')
    if exists is None:
        return UNKNOWN
    return 'exists' if _truthy(exists) else 'missing'


def _render_ctes(data: Mapping[str, Any]) -> list[str]:
    names = [
        name
        for item in _lineage_items(data, 'ctes', 'cte_names')
        if (name := _cte_name(item)) is not None
    ]
    if not names:
        return []
    return ['CTEs:', *(f'  - {name}' for name in names)]


def _cte_name(item: object) -> str | None:
    if isinstance(item, Mapping):
        return _text(_first(item, 'name', 'cte')) or _format_table_identifier(
            item.get('identifier')
        )
    return _text(item)


def _render_output_columns(data: Mapping[str, Any]) -> list[str]:
    columns = _lineage_items(data, 'output_columns', 'outputs', 'columns')
    if not columns:
        return []
    return ['Output columns:', *(f'  - {_column_line(column)}' for column in columns)]


def _column_line(column: object) -> str:
    if not isinstance(column, Mapping):
        return _text(column) or UNKNOWN
    parts = [
        _column_name(column) or UNKNOWN,
        f'lineage_status: {_column_lineage_status(column)}',
    ]
    expression = _text(_first(column, 'expression_sql', 'expression', 'transformation'))
    if expression is not None:
        parts.append(f'expression: {expression}')
    return ', '.join(parts)


def _column_name(column: object) -> str | None:
    if isinstance(column, Mapping):
        return _text(_first(column, 'name', 'output_column', 'output', 'column'))
    return _text(column)


def _column_lineage_status(column: Mapping[str, Any]) -> str:
    declared = _text(_first(column, 'lineage_status', 'status'))
    if declared is not None:
        return declared
    complete = column.get('lineage_complete')
    return UNKNOWN if complete is None else _completeness(complete)


def _render_edges(data: Mapping[str, Any]) -> list[str]:
    edges = _lineage_items(data, 'lineage_edges', 'edges', 'column_lineage')
    rendered = [text for edge in edges if (text := _edge_line(edge)) is not None]
    if not rendered:
        return []
    return ['Lineage edges:', *(f'  - {line}' for line in rendered)]


def _edge_line(edge: object) -> str | None:
    if not isinstance(edge, Mapping):
        return _text(edge)
    output = _text(_first(edge, 'output_column', 'output', 'target', 'to')) or UNKNOWN
    source = _format_table_identifier(_first(edge, 'source', 'from')) or UNKNOWN
    column = _text(_first(edge, 'source_column', 'column'))
    if column is not None:
        source = f'{source}.{column}'
    line = f'{output} <- {source}'
    transformation = _text(_first(edge, 'transformation', 'expression', 'kind'))
    if transformation is not None:
        line += f' ({transformation})'
    via_ctes = _text_list(_first(edge, 'via_ctes', 'ctes'))
    if via_ctes:
        line += f' via {", ".join(via_ctes)}'
    via_staging = _text_list(edge.get('via_staging_tables'))
    if via_staging:
        line += f' through {", ".join(via_staging)}'
    return line


# --------------------------------------------------------------------------- #
# runtime facts
# --------------------------------------------------------------------------- #


def _needs_runtime_facts(data: Mapping[str, Any]) -> bool:
    if isinstance(data.get('runtime_facts'), Mapping):
        return True
    return _text(data.get('command')) in _STRUCTURED_COMMANDS


def _render_runtime_facts(data: Mapping[str, Any]) -> list[str]:
    raw = data.get('runtime_facts')
    if isinstance(raw, Mapping):
        facts = {str(key): _metric_text(value) for key, value in raw.items()}
    else:
        facts = dict(offline_runtime_facts())
    return [
        '',
        _RUNTIME_FACTS_HEADER,
        *(f'  {key}: {value}' for key, value in sorted(facts.items())),
    ]
