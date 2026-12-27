"""Offline public API inventory and contract auditor for AirSQL.

Introspects ``pyproject.toml``, ``airsql.__all__``, ``airsql.sql`` decorators,
public module exports and signatures, exception hierarchy, retry semantics, and
deprecation status without eagerly importing optional third-party extras.
"""

from __future__ import annotations

import argparse
import importlib
import inspect
import json
import pkgutil
import sys
import tomllib
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

DEFAULT_REPO_ROOT = Path(__file__).resolve().parent.parent

PUBLIC_MODULES: tuple[str, ...] = (
    'airsql',
    'airsql.decorators',
    'airsql.operators',
    'airsql.sensors',
    'airsql.transfers',
    'airsql.modes',
    'airsql.checks',
    'airsql.approvals',
    'airsql.async_metadata',
    'airsql.dbt',
    'airsql.sqlmesh',
    'airsql.bundles',
    'airsql.partitions',
    'airsql.staging',
    'airsql.scd2',
    'airsql.cursors',
    'airsql.schema',
    'airsql.storage',
    'airsql.definition',
    'airsql.enums',
    'airsql.table',
    'airsql.file',
    'airsql.analysis',
    'airsql.planner',
    'airsql.cli',
)

FORBIDDEN_OPTIONAL_MODULES: tuple[str, ...] = (
    'dlt',
    'datafusion',
    'polars',
    'duckdb',
    'sqlglot',
    'airflow.providers.standard.operators.hitl',
    'sqlmesh',
    'dbt',
)

OPERATOR_RETURN_DECORATORS: dict[str, str] = {
    'load_dataframe': 'DataFrameLoadOperator',
    'merge_dataframe': 'DataFrameMergeOperator',
}

_CHECK_RULE_METHODS: tuple[str, ...] = ('freshness', 'not_null', 'unique')


def _format_annotation(annotation: object) -> str | None:
    if annotation is inspect.Parameter.empty:
        return None
    if isinstance(annotation, type):
        return annotation.__qualname__
    return str(annotation)


def _format_default(default: object) -> str | None:
    if default is inspect.Parameter.empty:
        return None
    return repr(default)


def _inspect_signature(obj: object) -> dict[str, Any] | None:
    try:
        sig = inspect.signature(cast('Any', obj))
    except (TypeError, ValueError):
        return None
    parameters = [
        {
            'name': name,
            'kind': param.kind.name,
            'default': _format_default(param.default),
            'annotation': _format_annotation(param.annotation),
        }
        for name, param in sig.parameters.items()
    ]
    return {
        'parameters': parameters,
        'return_annotation': _format_annotation(sig.return_annotation),
    }


def _describe_symbol(obj: object) -> dict[str, Any]:
    if inspect.isclass(obj):
        kind = 'exception' if issubclass(obj, BaseException) else 'class'
        bases = [f'{base.__module__}.{base.__qualname__}' for base in obj.__bases__]
        return {
            'kind': kind,
            'module': obj.__module__,
            'bases': bases,
            'signature': _inspect_signature(obj),
        }
    if inspect.isroutine(obj):
        return {
            'kind': 'callable',
            'module': getattr(obj, '__module__', None),
            'signature': _inspect_signature(obj),
        }
    return {
        'kind': 'value',
        'type': type(obj).__qualname__,
    }


def _collect_pyproject(repo_root: Path) -> dict[str, Any]:
    pyproject_path = repo_root / 'pyproject.toml'
    with pyproject_path.open('rb') as handle:
        raw = tomllib.load(handle)
    project = raw.get('project', {})
    optional = project.get('optional-dependencies', {})
    return {
        'name': project.get('name'),
        'version': project.get('version'),
        'requires_python': project.get('requires-python'),
        'dependencies': list(project.get('dependencies', ())),
        'optional_dependencies': {key: list(optional[key]) for key in sorted(optional)},
        'scripts': dict(sorted(project.get('scripts', {}).items())),
    }


def _collect_top_level(airsql_mod: Any) -> dict[str, Any]:  # noqa: ANN401
    all_names = sorted(airsql_mod.__all__)
    symbols = {name: _describe_symbol(getattr(airsql_mod, name)) for name in all_names}
    return {
        'version': getattr(airsql_mod, '__version__', None),
        'all': all_names,
        'all_count': len(all_names),
        'symbols': symbols,
        'main': _describe_symbol(airsql_mod.main),
    }


def _collect_sql_decorators(airsql_mod: Any) -> dict[str, Any]:  # noqa: ANN401
    sql_ns = airsql_mod.sql
    decorator_names = sorted(
        name
        for name in dir(sql_ns)
        if not name.startswith('_') and name != 'sql_files_path'
    )
    decorators: dict[str, Any] = {}
    for name in decorator_names:
        target = getattr(sql_ns, name)
        callable_obj = getattr(target, '__wrapped__', target)
        sig = _inspect_signature(callable_obj)
        runtime_return = OPERATOR_RETURN_DECORATORS.get(name, 'XComArg')
        decorators[name] = {
            'signature': sig,
            'return_annotation': (
                sig['return_annotation'] if sig is not None else None
            ),
            'runtime_return_contract': runtime_return,
        }

    check_rules = {
        rule_name: {
            'signature': _inspect_signature(getattr(sql_ns.check, rule_name)),
            'runtime_return_contract': 'XComArg',
        }
        for rule_name in _CHECK_RULE_METHODS
    }
    return {
        'sql_files_path': repr(sql_ns.sql_files_path),
        'decorator_count': len(decorators),
        'decorators': decorators,
        'check_rules': check_rules,
        'has_scd2_decorator': hasattr(sql_ns, 'scd2'),
    }


def _module_export_names(module: Any) -> tuple[list[str], bool]:  # noqa: ANN401
    raw_all = getattr(module, '__all__', None)
    if raw_all is not None:
        return sorted(raw_all), True
    names = sorted(
        name
        for name, obj in inspect.getmembers(module)
        if not name.startswith('_')
        and getattr(obj, '__module__', None) == module.__name__
    )
    return names, False


def _collect_module_inventories() -> dict[str, Any]:
    modules: dict[str, Any] = {}
    for module_name in PUBLIC_MODULES:
        module = importlib.import_module(module_name)
        export_names, has_all = _module_export_names(module)
        symbols = {
            name: _describe_symbol(getattr(module, name))
            for name in export_names
            if hasattr(module, name)
        }
        modules[module_name] = {
            'has_dunder_all': has_all,
            'export_count': len(export_names),
            'exports': export_names,
            'symbols': symbols,
        }
    return modules


def _collect_exceptions(airsql_mod: Any) -> list[dict[str, Any]]:  # noqa: ANN401
    exceptions: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for info in pkgutil.walk_packages(airsql_mod.__path__, prefix='airsql.'):
        module = importlib.import_module(info.name)
        for name, obj in inspect.getmembers(module, inspect.isclass):
            if name.startswith('_') or not issubclass(obj, BaseException):
                continue
            if obj.__module__ != info.name:
                continue
            key = (info.name, name)
            if key in seen:
                continue
            seen.add(key)
            exceptions.append({
                'module': info.name,
                'name': name,
                'bases': [
                    f'{base.__module__}.{base.__qualname__}' for base in obj.__bases__
                ],
            })
    exceptions.sort(key=lambda item: (item['module'], item['name']))
    return exceptions


def _collect_retry_contracts() -> list[dict[str, str]]:
    return [
        {
            'surface': 'SQLCheckOperator',
            'contract': 'Defaults to retries=1 via kwargs.setdefault("retries", retries).',
            'source': 'src/airsql/operators.py',
        },
        {
            'surface': 'RetryingSqlSensor',
            'contract': (
                'Bounded retry-before-skip via poke_retries '
                '(defaults to retries or 1) across Postgres and BigQuery sensors.'
            ),
            'source': 'src/airsql/sensors/__init__.py',
        },
        {
            'surface': 'BigQuery durable=True',
            'contract': (
                'Uses deterministic job IDs and TaskStateCheckpointStore '
                'for idempotent resume/recovery across task retries.'
            ),
            'source': 'src/airsql/backends/bigquery.py',
        },
        {
            'surface': 'MultiTransferOperator',
            'contract': (
                'Checkpoints per-item state; raises AmbiguousNonIdempotentRetryError '
                'when non_idempotent_retry_policy="fail" sees an ambiguous prior attempt.'
            ),
            'source': 'src/airsql/transfers/multi.py',
        },
        {
            'surface': 'IncrementalCursor.duplicate_retry_policy',
            'contract': (
                'Controls replay/skip/fail handling on retried incremental windows '
                '(default: "replay_window").'
            ),
            'source': 'src/airsql/cursors.py',
        },
        {
            'surface': 'Cross-engine retry guard',
            'contract': (
                'Fails closed with CrossEnginePlanError on submitted non-idempotent '
                'publications to prevent duplicate writes during automatic retry.'
            ),
            'source': 'src/airsql/planner/cross_engine_exec.py',
        },
        {
            'surface': 'dbt / SQLMesh artifact re-verification',
            'contract': (
                'Re-verifies manifest/compiled SQL checksums and contract freshness '
                'on retry via verify_dbt_runtime_artifacts (DbtRuntimeVerificationSpec) '
                'and load_sqlmesh_contract / validate_artifact_freshness.'
            ),
            'source': 'src/airsql/dbt/loader.py; src/airsql/sqlmesh/builder.py',
        },
        {
            'surface': 'HITL RunFreshnessIdentity binding',
            'contract': (
                'Binds ApprovalToken verification to RunFreshnessIdentity so stale '
                'approvals cannot be replayed across retries or different DAG runs.'
            ),
            'source': 'src/airsql/approvals.py; src/airsql/planner/fingerprint.py',
        },
    ]


def _scan_deprecation_warnings(repo_root: Path) -> list[str]:
    src_dir = repo_root / 'src' / 'airsql'
    matches: list[str] = []
    if not src_dir.is_dir():
        return matches
    for py_file in sorted(src_dir.rglob('*.py')):
        text = py_file.read_text(encoding='utf-8')
        if 'DeprecationWarning' in text:
            matches.append(py_file.relative_to(repo_root).as_posix())
    return matches


def _collect_deprecations(repo_root: Path) -> dict[str, Any]:
    warning_files = _scan_deprecation_warnings(repo_root)
    return {
        'active_deprecation_warning_count': len(warning_files),
        'active_deprecation_warning_files': warning_files,
        'scheduled_changes': [
            {
                'area': 'bare_airsql_dependencies',
                'status': 'scheduled_for_1_0_0',
                'detail': (
                    '0.20.x compatibility defaults (postgres, google, pandas, pyarrow, '
                    'sqlalchemy, psycopg, db-dtypes) move behind optional extras in '
                    '1.0.0 so bare airsql stays minimal core.'
                ),
            },
            {
                'area': 'asset_uri_scheme',
                'status': 'superseded',
                'detail': (
                    'Legacy airsql://<dialect>/... URIs are superseded by canonical '
                    'airsql://database/<conn_id>/<fq_table> URIs.'
                ),
            },
            {
                'area': 'decorator_return_values',
                'status': 'superseded',
                'detail': (
                    'Pre-0.20 eager decorator returns are replaced by Airflow '
                    'XComArg values (except load_dataframe and merge_dataframe, which '
                    'return DataFrameLoadOperator / DataFrameMergeOperator).'
                ),
            },
            {
                'area': 'scd2_invocation_surface',
                'status': 'explicit_contract',
                'detail': (
                    'modes.SCD2 has no @sql.scd2 decorator; invoke it via '
                    '@sql.query(output_table=..., mode=modes.SCD2(...)), '
                    'SQLQueryOperator(..., mode=modes.SCD2(...)), '
                    'SQLToTableOperator(..., mode=modes.SCD2(...)), or '
                    'backend.execute_sql_to_table(...).'
                ),
            },
        ],
    }


def _collect_loaded_forbidden_modules() -> list[str]:
    loaded: list[str] = []
    for target in FORBIDDEN_OPTIONAL_MODULES:
        prefix = f'{target}.'
        if target in sys.modules or any(
            name.startswith(prefix) for name in sys.modules
        ):
            loaded.append(target)
    return sorted(loaded)


def collect_public_api_inventory(
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Collect the complete offline public API inventory for AirSQL."""
    root = (repo_root or DEFAULT_REPO_ROOT).resolve()
    airsql_mod = importlib.import_module('airsql')
    top_level = _collect_top_level(airsql_mod)
    sql_surface = _collect_sql_decorators(airsql_mod)
    modules = _collect_module_inventories()
    exceptions = _collect_exceptions(airsql_mod)
    return {
        'package': _collect_pyproject(root),
        'top_level': top_level,
        'sql_decorators': sql_surface,
        'modules': modules,
        'exception_count': len(exceptions),
        'exceptions': exceptions,
        'retries': _collect_retry_contracts(),
        'deprecations': _collect_deprecations(root),
        'eager_optional_imports': _collect_loaded_forbidden_modules(),
    }


def render_summary(inventory: Mapping[str, Any]) -> str:
    """Render a deterministic human-readable summary of an API inventory."""
    pkg = inventory['package']
    top = inventory['top_level']
    sql_info = inventory['sql_decorators']
    deprecations = inventory['deprecations']
    extras = sorted(pkg['optional_dependencies'])
    lines = [
        f'AirSQL Public API Audit: {pkg["name"]} {pkg["version"]} '
        f'(python {pkg["requires_python"]})',
        f'Top-level __all__: {top["all_count"]} symbols + airsql.main',
        (
            f'sql decorators: {sql_info["decorator_count"]} methods, '
            f'{len(sql_info["check_rules"])} check rules '
            f'(has_scd2_decorator={sql_info["has_scd2_decorator"]})'
        ),
        f'Public modules audited: {len(inventory["modules"])}',
        f'Optional extras ({len(extras)}): {", ".join(extras)}',
        f'Public exception classes: {inventory["exception_count"]}',
        f'Retry contract entries: {len(inventory["retries"])}',
        (
            'Active DeprecationWarning files: '
            f'{deprecations["active_deprecation_warning_count"]}'
        ),
        f'Eager optional imports detected: {inventory["eager_optional_imports"]}',
    ]
    return '\n'.join(lines) + '\n'


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Audit the offline AirSQL public API surface.'
    )
    parser.add_argument(
        '--format',
        choices=('json', 'summary'),
        default='json',
        dest='output_format',
        help='Output format (default: json).',
    )
    parser.add_argument(
        '--output',
        type=Path,
        default=None,
        help='Optional path to write the rendered output.',
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the public API audit CLI and return exit code 0 on success."""
    args = _build_parser().parse_args(argv)
    inventory = collect_public_api_inventory()
    if args.output_format == 'summary':
        rendered = render_summary(inventory)
    else:
        rendered = json.dumps(inventory, indent=2, sort_keys=True) + '\n'
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered, encoding='utf-8')
    else:
        sys.stdout.write(rendered)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
