"""Argparse entrypoint for the offline AirSQL CLI.

Heavy and optional modules (``sqlglot``, ``yaml``, :mod:`airsql.analysis`,
:mod:`airsql.planner.cross_engine`, :mod:`airsql.planner.dialect`,
:mod:`airsql.planner.pushdown`, :mod:`airsql.cli.commands`, and
:mod:`airsql.cli.loader`) are imported lazily inside runtime helpers so
``import airsql.cli`` and ``airsql --version`` stay fast and dependency-light.
"""

from __future__ import annotations

import argparse
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn, TextIO

from airsql._extras import MissingExtraError
from airsql.cli.exit_codes import CLIError, CLIUsageError, ExitCode
from airsql.cli.formatters import render_json, render_text

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import Literal

    from airsql.cli.commands import CLICommandInput
    from airsql.cli.loader import (
        LoadedDefinition,
        LoadedSchemaSnapshot,
        LoadedStagingMapping,
    )

__all__ = ['build_parser', 'main']

_SCHEMA_VERSION = 1
_COMMANDS = frozenset({'validate', 'explain', 'lineage'})
_DEFINITION_SUFFIXES = frozenset({'.json', '.toml', '.yaml', '.yml'})
_OPTIONS_WITH_VALUE = frozenset({
    '--format',
    '--sql',
    '--sql-file',
    '--definition',
    '--schema',
    '--staging-map',
    '--dialect',
    '--default-catalog',
    '--default-schema',
    '--execution-engine',
    '--authored-dialect',
    '--execution-dialect',
    '--write-mode',
    '--movement',
    '--cost-estimator',
})


class _CLIArgumentParser(argparse.ArgumentParser):
    """ArgumentParser subclass converting parse errors into CLIUsageError."""

    def error(self, message: str) -> NoReturn:
        raise CLIUsageError(message, code='invalid_arguments')


def _package_version() -> str:
    try:
        return version('airsql')
    except PackageNotFoundError:
        return 'unknown'


def _build_shared_parser() -> _CLIArgumentParser:
    shared = _CLIArgumentParser(add_help=False)
    shared.add_argument(
        'input',
        nargs='?',
        default=None,
        help=(
            "Static .sql or definition .json/.toml/.yaml file; use '-' for SQL stdin."
        ),
    )
    shared.add_argument('--sql', default=None, help='Inline SQL string.')
    shared.add_argument(
        '--sql-file',
        type=Path,
        default=None,
        help="Path to a static SQL file, or '-' for stdin.",
    )
    shared.add_argument(
        '--definition',
        type=Path,
        default=None,
        help='Static exported definition or cross-engine spec JSON/TOML/YAML.',
    )
    shared.add_argument(
        '--schema',
        type=Path,
        action='append',
        default=[],
        help='Static schema snapshot JSON/TOML/YAML (repeatable).',
    )
    shared.add_argument('--dialect', type=str, default=None, help='SQL dialect.')
    shared.add_argument(
        '--default-catalog',
        type=str,
        default=None,
        help='Default catalog/project for unqualified tables.',
    )
    shared.add_argument(
        '--default-schema',
        type=str,
        default=None,
        help='Default schema/dataset for unqualified tables.',
    )
    shared.add_argument(
        '--format',
        choices=('text', 'json'),
        default=argparse.SUPPRESS,
        help='Output format (default: text).',
    )
    shared.add_argument(
        '--strict',
        action='store_true',
        help='Enable both --strict-columns and --strict-stars.',
    )
    shared.add_argument(
        '--strict-columns',
        action='store_true',
        help='Treat unresolved or ambiguous columns as errors.',
    )
    shared.add_argument(
        '--strict-stars',
        action='store_true',
        help='Treat unresolved SELECT * expansions as errors.',
    )
    return shared


def _build_planning_parser() -> _CLIArgumentParser:
    planning = _CLIArgumentParser(add_help=False)
    planning.add_argument(
        '--execution-engine', type=str, default=None, help='Target execution engine.'
    )
    planning.add_argument(
        '--authored-dialect', type=str, default=None, help='Authored SQL dialect.'
    )
    planning.add_argument(
        '--execution-dialect', type=str, default=None, help='Execution SQL dialect.'
    )
    planning.add_argument(
        '--write-mode', type=str, default=None, help='Destination write mode.'
    )
    planning.add_argument(
        '--movement',
        choices=('deny', 'federated_only', 'allow'),
        default=None,
        help='Cross-engine data movement policy.',
    )
    planning.add_argument(
        '--allow-cross-region',
        action=argparse.BooleanOptionalAction,
        default=None,
        help='Allow or forbid cross-region execution.',
    )
    planning.add_argument(
        '--pushdown',
        dest='enable_predicate_pushdown',
        action=argparse.BooleanOptionalAction,
        default=None,
        help='Enable or disable predicate pushdown.',
    )
    planning.add_argument(
        '--pruning',
        dest='enable_projection_pruning',
        action=argparse.BooleanOptionalAction,
        default=None,
        help='Enable or disable projection pruning.',
    )
    planning.add_argument(
        '--dry-run',
        action=argparse.BooleanOptionalAction,
        default=None,
        help='Toggle dry-run planning mode.',
    )
    planning.add_argument(
        '--strict-dialect',
        action=argparse.BooleanOptionalAction,
        default=None,
        help='Toggle strict dialect translation guard.',
    )
    return planning


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level AirSQL CLI argument parser."""
    parser = _CLIArgumentParser(
        prog='airsql',
        description=(
            'Offline SQL validation, explain planning, and column lineage '
            'inspection for AirSQL.'
        ),
    )
    parser.add_argument(
        '-V',
        '--version',
        action='store_true',
        help='Show the AirSQL version and exit.',
    )
    parser.add_argument(
        '--format',
        choices=('text', 'json'),
        default=None,
        help='Output format (default: text).',
    )

    shared = _build_shared_parser()
    planning = _build_planning_parser()
    subparsers = parser.add_subparsers(
        dest='command',
        parser_class=_CLIArgumentParser,
    )
    subparsers.add_parser(
        'validate',
        parents=[shared, planning],
        help='Validate SQL syntax, schema coverage, and cross-engine policy.',
    )
    explain_parser = subparsers.add_parser(
        'explain',
        parents=[shared, planning],
        help='Build an offline cross-engine execution plan.',
    )
    explain_parser.add_argument(
        '--estimate-cost',
        action='store_true',
        help='Opt in to online cost estimation when a hook is configured.',
    )
    explain_parser.add_argument(
        '--cost-estimator',
        type=str,
        default=None,
        help='Online cost estimator name (requires --estimate-cost).',
    )
    lineage_parser = subparsers.add_parser(
        'lineage',
        parents=[shared],
        help='Extract offline source, CTE, and column lineage.',
    )
    lineage_parser.add_argument(
        '--staging-map',
        type=Path,
        action='append',
        default=[],
        help='Static staging-to-logical table mapping JSON/TOML/YAML (repeatable).',
    )
    return parser


def _detect_output_format(raw_argv: Sequence[str]) -> str:
    fmt = 'text'
    idx = 0
    total = len(raw_argv)
    while idx < total:
        arg = raw_argv[idx]
        if arg == '--':
            break
        if arg == '--format' and idx + 1 < total:
            candidate = raw_argv[idx + 1]
            if candidate in {'text', 'json'}:
                fmt = candidate
            idx += 2
            continue
        if arg.startswith('--format='):
            candidate = arg.split('=', 1)[1]
            if candidate in {'text', 'json'}:
                fmt = candidate
        idx += 1
    return fmt


def _detect_command(raw_argv: Sequence[str]) -> str | None:
    idx = 0
    total = len(raw_argv)
    while idx < total:
        arg = raw_argv[idx]
        if arg == '--':
            break
        if arg in _OPTIONS_WITH_VALUE:
            idx += 2
            continue
        if not arg.startswith('-'):
            return arg if arg in _COMMANDS else None
        idx += 1
    return None


def _resolve_input_paths(
    args: argparse.Namespace,
) -> tuple[Path | None, Path | None]:
    from airsql.cli.loader import reject_python_path  # noqa: PLC0415

    sql_file: Path | None = args.sql_file
    definition_path: Path | None = args.definition
    raw_input: str | None = args.input
    if raw_input is None:
        return sql_file, definition_path

    if raw_input != '-':
        reject_python_path(Path(raw_input))

    input_path = Path(raw_input)
    suffix = input_path.suffix.lower()
    if raw_input == '-' or suffix == '.sql':
        if args.sql is not None or sql_file is not None:
            raise CLIUsageError(
                'Provide SQL via positional input, --sql, or --sql-file, not multiple.',
                code='conflicting_sql_inputs',
            )
        return input_path, definition_path

    if suffix in _DEFINITION_SUFFIXES:
        if definition_path is not None:
            raise CLIUsageError(
                'Provide definition via positional input or --definition, not both.',
                code='conflicting_definition_inputs',
            )
        return sql_file, input_path

    raise CLIUsageError(
        f'Unsupported input file format {suffix!r} for {raw_input}; '
        'expected .sql, .json, .toml, .yaml, or .yml.',
        code='unsupported_file_format',
    )


def _resolve_sql_fields(
    cli_sql: str | None,
    *,
    cli_has_templates: bool,
    definition: LoadedDefinition | None,
) -> tuple[
    str | None,
    Literal['static', 'file', 'callable', 'missing'],
    str | None,
    bool,
]:
    if cli_sql is not None:
        return cli_sql, 'static', None, cli_has_templates
    if definition is not None:
        return (
            definition.sql,
            definition.sql_status,
            definition.unresolved_reason,
            definition.has_templates,
        )
    return None, 'missing', None, False


def _load_command_input(
    args: argparse.Namespace,
    *,
    remote_cost_estimator: Any = None,  # noqa: ANN401
) -> CLICommandInput:
    from airsql.cli.commands import CLICommandInput  # noqa: PLC0415
    from airsql.cli.loader import (  # noqa: PLC0415
        load_definition,
        load_schema_snapshot,
        load_sql_text,
        load_staging_mappings,
        merge_schema_snapshots,
    )

    if (
        args.command == 'explain'
        and args.cost_estimator is not None
        and not args.estimate_cost
    ):
        raise CLIUsageError(
            '--cost-estimator requires --estimate-cost.',
            code='invalid_cost_options',
        )

    sql_file, definition_path = _resolve_input_paths(args)
    definition = (
        load_definition(definition_path) if definition_path is not None else None
    )
    schema_snapshot: LoadedSchemaSnapshot | None = (
        merge_schema_snapshots([load_schema_snapshot(path) for path in args.schema])
        if args.schema
        else None
    )
    staging_map_paths = getattr(args, 'staging_map', None) or ()
    staging_mappings: tuple[LoadedStagingMapping, ...] = tuple(
        item for path in staging_map_paths for item in load_staging_mappings(path)
    )
    cli_sql, cli_has_templates = load_sql_text(sql=args.sql, sql_file=sql_file)
    sql, sql_status, unresolved_reason, has_templates = _resolve_sql_fields(
        cli_sql,
        cli_has_templates=cli_has_templates,
        definition=definition,
    )
    strict = bool(args.strict)
    return CLICommandInput(
        sql=sql,
        sql_status=sql_status,
        unresolved_reason=unresolved_reason,
        has_templates=has_templates,
        definition=definition,
        schema_snapshot=schema_snapshot,
        staging_mappings=staging_mappings,
        dialect=args.dialect,
        authored_dialect=getattr(args, 'authored_dialect', None),
        execution_dialect=getattr(args, 'execution_dialect', None),
        execution_engine=getattr(args, 'execution_engine', None),
        default_catalog=args.default_catalog,
        default_schema=args.default_schema,
        write_mode=getattr(args, 'write_mode', None),
        movement=getattr(args, 'movement', None),
        allow_cross_region=getattr(args, 'allow_cross_region', None),
        enable_projection_pruning=getattr(args, 'enable_projection_pruning', None),
        enable_predicate_pushdown=getattr(args, 'enable_predicate_pushdown', None),
        dry_run=getattr(args, 'dry_run', None),
        strict_dialect=getattr(args, 'strict_dialect', None),
        strict_columns=bool(strict or args.strict_columns),
        strict_stars=bool(strict or args.strict_stars),
        estimate_cost=bool(getattr(args, 'estimate_cost', False)),
        cost_estimator=getattr(args, 'cost_estimator', None),
        remote_cost_estimator=remote_cost_estimator,
    )


def _dispatch_command(
    command: str,
    command_input: CLICommandInput,
) -> tuple[dict[str, Any], ExitCode]:
    from airsql.cli.commands import (  # noqa: PLC0415
        run_explain,
        run_lineage,
        run_validate,
    )

    if command == 'validate':
        return run_validate(command_input)
    if command == 'explain':
        return run_explain(command_input)
    if command == 'lineage':
        return run_lineage(command_input)
    raise CLIUsageError(f'Unknown command: {command!r}', code='unknown_command')


def _classify_analysis_error(exc: Exception) -> tuple[ExitCode, dict[str, Any]] | None:
    analysis_mod = sys.modules.get('airsql.analysis.types')
    analysis_cls = (
        getattr(analysis_mod, 'SQLAnalysisError', None)
        if analysis_mod is not None
        else None
    )
    if not (isinstance(analysis_cls, type) and isinstance(exc, analysis_cls)):
        return None
    dialect_mod = sys.modules.get('airsql.planner.dialect')
    unproven_cls = (
        getattr(dialect_mod, 'UnprovenDialectTranslationError', None)
        if dialect_mod is not None
        else None
    )
    is_unproven = isinstance(unproven_cls, type) and isinstance(exc, unproven_cls)
    exit_code = ExitCode.PLAN_DENIED if is_unproven else ExitCode.VALIDATION_ERROR
    return exit_code, {
        'code': str(getattr(exc, 'code', 'sql_analysis_error')),
        'message': str(exc),
        'hint': None,
        'details': None,
    }


def _classify_planner_error(exc: Exception) -> tuple[ExitCode, dict[str, Any]] | None:
    ce_mod = sys.modules.get('airsql.planner.cross_engine')
    ce_cls = (
        getattr(ce_mod, 'CrossEnginePlanError', None) if ce_mod is not None else None
    )
    if not (isinstance(ce_cls, type) and isinstance(exc, ce_cls)):
        return None
    exit_code = (
        ExitCode.PLAN_DENIED
        if getattr(exc, 'plan', None) is not None
        else ExitCode.VALIDATION_ERROR
    )
    return exit_code, {
        'code': 'cross_engine_plan_error',
        'message': str(exc),
        'hint': None,
        'details': None,
    }


def _classify_exception(exc: Exception) -> tuple[ExitCode, dict[str, Any]]:
    if isinstance(exc, CLIError):
        return exc.exit_code, exc.to_dict()
    if isinstance(exc, MissingExtraError):
        hint = (
            f'Install the AirSQL {exc.extra!r} extra: '
            f'uv add "airsql[{exc.extra}]" or pip install "airsql[{exc.extra}]"'
        )
        return ExitCode.MISSING_EXTRA, {
            'code': 'missing_extra',
            'message': str(exc),
            'hint': hint,
            'details': {'package': exc.package, 'extra': exc.extra},
        }
    classified = _classify_analysis_error(exc) or _classify_planner_error(exc)
    if classified is not None:
        return classified
    return ExitCode.INTERNAL_ERROR, {
        'code': 'internal_error',
        'message': f'{type(exc).__name__}: {exc}',
        'hint': None,
        'details': {'error_type': type(exc).__name__},
    }


def _emit_error(
    *,
    fmt: str,
    command: str | None,
    exit_code: ExitCode,
    error_dict: dict[str, Any],
    out: TextIO,
    err: TextIO,
) -> int:
    if fmt == 'json':
        envelope = {
            'schema_version': _SCHEMA_VERSION,
            'command': command,
            'ok': False,
            'exit_code': int(exit_code),
            'error': error_dict,
        }
        out.write(render_json(envelope))
    else:
        err.write(render_text(error_dict))
    return int(exit_code)


def main(
    argv: Sequence[str] | None = None,
    *,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    remote_cost_estimator: Any = None,  # noqa: ANN401
) -> int:
    """Run the offline AirSQL CLI and return a process exit code."""
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    fmt = _detect_output_format(raw_argv)
    command: str | None = _detect_command(raw_argv)

    try:
        parser = build_parser()
        args = parser.parse_args(raw_argv)
        fmt = getattr(args, 'format', None) or fmt
        if args.version:
            out.write(f'airsql {_package_version()}\n')
            return int(ExitCode.OK)
        if args.command is None:
            usage_err = CLIUsageError(
                'A subcommand is required: validate, explain, or lineage.',
                code='missing_command',
                hint='Run "airsql --help" to see available commands.',
            )
            return _emit_error(
                fmt=fmt,
                command=None,
                exit_code=usage_err.exit_code,
                error_dict=usage_err.to_dict(),
                out=out,
                err=err,
            )
        command = args.command
        command_input = _load_command_input(
            args,
            remote_cost_estimator=remote_cost_estimator,
        )
        payload, exit_code = _dispatch_command(args.command, command_input)
    except SystemExit as exc:
        if isinstance(exc.code, int):
            return exc.code
        return 0 if exc.code is None else 1
    except Exception as exc:  # noqa: BLE001
        exit_code, error_dict = _classify_exception(exc)
        return _emit_error(
            fmt=fmt,
            command=command,
            exit_code=exit_code,
            error_dict=error_dict,
            out=out,
            err=err,
        )

    renderer = render_json if fmt == 'json' else render_text
    out.write(renderer(payload))
    return int(exit_code)
