"""Tests for the offline AirSQL CLI (validate, explain, lineage)."""

from __future__ import annotations

import io
import json
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from airflow.sdk.bases.hook import BaseHook

import airsql
from airsql import cli
from airsql.cli.exit_codes import ExitCode
from airsql.planner import cross_engine
from airsql.planner.cross_engine import RemoteCostEstimate, SourceCostEstimate

FIXTURES = Path(__file__).parent / 'fixtures' / 'cli'

ORDERS_SQL = FIXTURES / 'orders_pg.sql'
EVENTS_BQ_SQL = FIXTURES / 'events_bq.sql'
MULTI_STMT_SQL = FIXTURES / 'multi_statement.sql'
SECRET_SQL = FIXTURES / 'secret_query.sql'

SCHEMA_JSON = FIXTURES / 'schema_pg.json'
SCHEMA_TOML = FIXTURES / 'schema_pg.toml'
SCHEMA_YAML = FIXTURES / 'schema_pg.yaml'
SCHEMA_AMBIGUOUS = FIXTURES / 'schema_ambiguous.json'

CROSS_ENGINE_SPEC = FIXTURES / 'cross_engine_spec.json'
CROSS_ENGINE_DENIED = FIXTURES / 'cross_engine_denied.json'

DEF_STATIC = FIXTURES / 'exported_def_static.json'
DEF_FILE = FIXTURES / 'exported_def_file.json'
DEF_CALLABLE = FIXTURES / 'exported_def_callable.json'

RUNTIME_UNKNOWN_KEYS = (
    'table_existence',
    'remote_row_counts',
    'remote_table_bytes',
    'permissions',
    'connection_credentials',
    'live_schema_drift',
    'remote_compilation',
    'remote_cost',
)


@pytest.fixture(autouse=True)
def _strict_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Block Airflow connections and sockets for every test in this module."""

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            f'offline CLI must not contact infrastructure (args={args!r}, kwargs={kwargs!r})'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)


def _run_cli(
    argv: list[str],
    *,
    remote_cost_estimator: Any = None,
) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    code = cli.main(
        argv,
        stdout=out,
        stderr=err,
        remote_cost_estimator=remote_cost_estimator,
    )
    return code, out.getvalue(), err.getvalue()


def _run_json(
    argv: list[str],
    *,
    remote_cost_estimator: Any = None,
) -> tuple[int, dict[str, Any], str]:
    code, stdout, stderr = _run_cli(
        argv,
        remote_cost_estimator=remote_cost_estimator,
    )
    payload = json.loads(stdout)
    assert isinstance(payload, dict)
    return code, payload, stderr


def _assert_envelope(
    payload: dict[str, Any],
    *,
    command: str,
    ok: bool,
    exit_code: ExitCode,
    offline: bool = True,
) -> None:
    assert payload['schema_version'] == 1
    assert payload['command'] == command
    assert payload['ok'] is ok
    assert payload['exit_code'] == int(exit_code)
    assert payload['offline'] is offline
    assert isinstance(payload['runtime_facts'], dict)


def _assert_runtime_facts_unknown(payload: dict[str, Any]) -> None:
    facts = payload['runtime_facts']
    for key in RUNTIME_UNKNOWN_KEYS:
        assert facts[key] == 'unknown', (
            f'{key} expected unknown, got {facts.get(key)!r}'
        )


# ---------------------------------------------------------------------------
# Version & lazy import hygiene
# ---------------------------------------------------------------------------


class TestVersionAndImports:
    """Version flags and dependency-light import behavior."""

    def test_airsql_main_version(self, capsys: pytest.CaptureFixture[str]) -> None:
        exit_code = airsql.main(['--version'])
        captured = capsys.readouterr()

        assert exit_code == ExitCode.OK
        assert captured.out == f'airsql {airsql.__version__}\n'
        assert captured.err == ''

    def test_cli_main_short_version(self) -> None:
        code, stdout, stderr = _run_cli(['-V'])

        assert code == ExitCode.OK
        assert stdout == f'airsql {airsql.__version__}\n'
        assert stderr == ''

    def test_version_and_import_do_not_load_sqlglot(self) -> None:
        script = (
            'import io, sys, airsql, airsql.cli; '
            'assert "sqlglot" not in sys.modules; '
            'buf = io.StringIO(); '
            'code = airsql.cli.main(["--version"], stdout=buf); '
            'assert code == 0; '
            'assert buf.getvalue() == f"airsql {airsql.__version__}\\n"; '
            'assert "sqlglot" not in sys.modules'
        )
        completed = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            capture_output=True,
            text=True,
            check=False,
        )

        assert completed.returncode == 0, completed.stderr

    def test_subprocess_uv_run_airsql_version(self) -> None:
        completed = subprocess.run(
            ['uv', 'run', 'airsql', '--version'],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
        )

        assert completed.returncode == 0, completed.stderr
        assert completed.stdout.strip() == f'airsql {airsql.__version__}'


# ---------------------------------------------------------------------------
# Valid validate / explain / lineage flows
# ---------------------------------------------------------------------------


class TestValidCommands:
    """Valid offline validate, explain, and lineage invocations."""

    @pytest.mark.parametrize(
        'schema_path',
        [SCHEMA_JSON, SCHEMA_TOML, SCHEMA_YAML],
        ids=['json', 'toml', 'yaml'],
    )
    def test_validate_explain_lineage_across_schema_formats(
        self,
        schema_path: Path,
    ) -> None:
        for command in ('validate', 'explain', 'lineage'):
            code, payload, stderr = _run_json([
                command,
                str(ORDERS_SQL),
                '--schema',
                str(schema_path),
                '--format',
                'json',
            ])
            assert code == ExitCode.OK, f'{command} ({schema_path.suffix}): {payload}'
            assert stderr == ''
            _assert_envelope(payload, command=command, ok=True, exit_code=ExitCode.OK)
            _assert_runtime_facts_unknown(payload)

            text_code, text_out, text_err = _run_cli([
                command,
                str(ORDERS_SQL),
                '--schema',
                str(schema_path),
                '--format',
                'text',
            ])
            assert text_code == ExitCode.OK
            assert text_err == ''
            assert 'unknown' in text_out.lower()

    @pytest.mark.parametrize(
        'fmt_args',
        [
            ['--format', 'json'],
            ['--format=json'],
        ],
    )
    def test_format_flag_variants_subcommand(self, fmt_args: list[str]) -> None:
        code, payload, stderr = _run_json([
            'validate',
            str(ORDERS_SQL),
            '--schema',
            str(SCHEMA_JSON),
            *fmt_args,
        ])

        assert code == ExitCode.OK
        assert stderr == ''
        _assert_envelope(payload, command='validate', ok=True, exit_code=ExitCode.OK)

    def test_top_level_format_json(self) -> None:
        code, payload, stderr = _run_json([
            '--format',
            'json',
            'validate',
            str(ORDERS_SQL),
            '--schema',
            str(SCHEMA_JSON),
        ])

        assert code == ExitCode.OK
        assert stderr == ''
        _assert_envelope(payload, command='validate', ok=True, exit_code=ExitCode.OK)

    @pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
    def test_deterministic_json_output(self, command: str) -> None:
        argv = [command, str(ORDERS_SQL), '--schema', str(SCHEMA_JSON), '--format=json']
        code_a, out_a, _ = _run_cli(argv)
        code_b, out_b, _ = _run_cli(argv)

        assert code_a == code_b == ExitCode.OK
        assert out_a == out_b

    def test_positional_sql_json_and_stdin_routing(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        code_sql, payload_sql, _ = _run_json([
            'validate',
            str(ORDERS_SQL),
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])
        assert code_sql == ExitCode.OK
        _assert_envelope(
            payload_sql, command='validate', ok=True, exit_code=ExitCode.OK
        )

        code_spec, payload_spec, _ = _run_json([
            'explain',
            str(CROSS_ENGINE_SPEC),
            '--format',
            'json',
        ])
        assert code_spec == ExitCode.OK, payload_spec
        _assert_envelope(
            payload_spec, command='explain', ok=True, exit_code=ExitCode.OK
        )
        assert payload_spec['plan']['is_allowed'] is True

        sql_text = ORDERS_SQL.read_text(encoding='utf-8')
        monkeypatch.setattr(sys, 'stdin', io.StringIO(sql_text))
        code_pos_stdin, payload_pos_stdin, _ = _run_json([
            'validate',
            '-',
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])
        assert code_pos_stdin == ExitCode.OK
        _assert_envelope(
            payload_pos_stdin, command='validate', ok=True, exit_code=ExitCode.OK
        )

        monkeypatch.setattr(sys, 'stdin', io.StringIO(sql_text))
        code_opt_stdin, payload_opt_stdin, _ = _run_json([
            'validate',
            '--sql-file',
            '-',
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])
        assert code_opt_stdin == ExitCode.OK
        _assert_envelope(
            payload_opt_stdin, command='validate', ok=True, exit_code=ExitCode.OK
        )

    def test_bigquery_events_fixture(self) -> None:
        code, payload, stderr = _run_json([
            'lineage',
            str(EVENTS_BQ_SQL),
            '--dialect',
            'bigquery',
            '--format',
            'json',
        ])

        assert code == ExitCode.OK
        assert stderr == ''
        _assert_envelope(payload, command='lineage', ok=True, exit_code=ExitCode.OK)
        assert payload['dialect'] == 'bigquery'
        assert any(s['name'] == 'proj.ds.events' for s in payload['sources'])

    def test_explain_text_unwraps_nested_plan_fields(self) -> None:
        code, text, stderr = _run_cli([
            'explain',
            str(CROSS_ENGINE_SPEC),
            '--format',
            'text',
        ])

        assert code == ExitCode.OK
        assert stderr == ''
        for expected in (
            'Status: ALLOWED',
            'Fingerprint:',
            'Sources:',
            'Optimization:',
            'Cost estimation:',
            'Runtime facts (offline):',
        ):
            assert expected in text, f'missing {expected!r} in:\n{text}'
        assert 'unknown' in text.lower()

    def test_lineage_text_prints_qualified_names_without_catalog_repr(self) -> None:
        code, text, stderr = _run_cli([
            'lineage',
            str(ORDERS_SQL),
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'text',
        ])

        assert code == ExitCode.OK
        assert stderr == ''
        assert 'id <- public.orders.id' in text
        assert 'country <- public.users.country' in text
        assert 'catalog=' not in text
        assert 'Runtime facts (offline):' in text


# ---------------------------------------------------------------------------
# Exported SQLTransformationDefinition fixtures
# ---------------------------------------------------------------------------


class TestExportedDefinitions:
    """Offline loading of exported SQLTransformationDefinition JSON shapes."""

    @pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
    def test_static_provider_works_offline(self, command: str) -> None:
        code, payload, stderr = _run_json([
            command,
            '--definition',
            str(DEF_STATIC),
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])

        assert code == ExitCode.OK, payload
        assert stderr == ''
        _assert_envelope(payload, command=command, ok=True, exit_code=ExitCode.OK)

    @pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
    def test_file_provider_resolves_relative_to_definition_dir(
        self,
        command: str,
    ) -> None:
        code, payload, stderr = _run_json([
            command,
            '--definition',
            str(DEF_FILE),
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])

        assert code == ExitCode.OK, payload
        assert stderr == ''
        _assert_envelope(payload, command=command, ok=True, exit_code=ExitCode.OK)

    @pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
    def test_callable_provider_never_executes_and_reports_unknown(
        self,
        command: str,
    ) -> None:
        code, payload, stderr = _run_json([
            command,
            '--definition',
            str(DEF_CALLABLE),
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert stderr == ''
        _assert_envelope(
            payload,
            command=command,
            ok=False,
            exit_code=ExitCode.VALIDATION_ERROR,
        )
        assert payload['error']['code'] == 'unresolved_dynamic_sql'
        assert payload['runtime_facts']['sql_text'] == 'unknown'

    def test_callable_provider_with_sql_override_succeeds(self, tmp_path: Path) -> None:
        code_inline, payload_inline, _ = _run_json([
            'validate',
            '--definition',
            str(DEF_CALLABLE),
            '--sql',
            'SELECT id FROM public.orders',
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])
        assert code_inline == ExitCode.OK, payload_inline
        _assert_envelope(
            payload_inline, command='validate', ok=True, exit_code=ExitCode.OK
        )

        override_sql = tmp_path / 'override.sql'
        override_sql.write_text('SELECT id FROM public.orders\n', encoding='utf-8')
        code_file, payload_file, _ = _run_json([
            'explain',
            '--definition',
            str(DEF_CALLABLE),
            '--sql-file',
            str(override_sql),
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])
        assert code_file == ExitCode.OK, payload_file
        _assert_envelope(
            payload_file, command='explain', ok=True, exit_code=ExitCode.OK
        )


# ---------------------------------------------------------------------------
# Error & edge cases
# ---------------------------------------------------------------------------


class TestErrorsAndEdgeCases:
    """Exact exit codes and structured diagnostics for invalid or denied inputs."""

    @pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
    def test_missing_relation_in_schema_snapshot(self, command: str) -> None:
        code, payload, _ = _run_json([
            command,
            '--sql',
            'SELECT id FROM public.ghost_table',
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert any(d['code'] == 'missing_relation' for d in payload['diagnostics'])

    @pytest.mark.parametrize('command', ['validate', 'explain'])
    def test_unbound_source_in_definition(
        self,
        command: str,
        tmp_path: Path,
    ) -> None:
        spec = tmp_path / 'unbound.json'
        spec.write_text(
            json.dumps({
                'sql': 'SELECT o.id FROM public.orders AS o JOIN public.other AS x ON o.id = x.id',
                'sources': {
                    'public.orders': {
                        'conn_id': 'pg',
                        'table_name': 'public.orders',
                        'db_type': 'postgres',
                    }
                },
                'execution_engine': 'postgres',
                'authored_dialect': 'postgres',
                'execution_dialect': 'postgres',
            }),
            encoding='utf-8',
        )

        code, payload, _ = _run_json([
            command,
            '--definition',
            str(spec),
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['ok'] is False
        assert payload['status'] == 'invalid'
        if command == 'validate':
            assert 'plan_allowed' not in payload
        assert any(d['code'] == 'unbound_source' for d in payload['diagnostics'])

    def test_ambiguous_relation_in_schema_snapshot(self) -> None:
        code, payload, _ = _run_json([
            'validate',
            '--sql',
            'SELECT id FROM orders',
            '--schema',
            str(SCHEMA_AMBIGUOUS),
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert any(d['code'] == 'ambiguous_relation' for d in payload['diagnostics'])

    @pytest.mark.parametrize('command', ['validate', 'explain'])
    def test_colliding_source_bindings_in_definition(
        self,
        command: str,
        tmp_path: Path,
    ) -> None:
        spec = tmp_path / 'colliding.json'
        spec.write_text(
            json.dumps({
                'sql': 'SELECT id FROM orders',
                'sources': {
                    'orders': {
                        'conn_id': 'pg',
                        'table_name': 'analytics.orders',
                        'db_type': 'postgres',
                    },
                    'public.orders': {
                        'conn_id': 'pg',
                        'table_name': 'raw.orders',
                        'db_type': 'postgres',
                    },
                },
                'execution_engine': 'postgres',
                'authored_dialect': 'postgres',
                'execution_dialect': 'postgres',
                'default_schema': 'public',
            }),
            encoding='utf-8',
        )

        code, payload, _ = _run_json([
            command,
            '--definition',
            str(spec),
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['ok'] is False
        assert payload['status'] == 'invalid'
        assert 'plan_allowed' not in payload
        assert any(
            d['code'] == 'ambiguous_source_binding' for d in payload['diagnostics']
        )

    def test_ambiguous_column_and_unresolved_column(self) -> None:
        code_amb, payload_amb, _ = _run_json([
            'validate',
            '--sql',
            'SELECT id FROM public.orders JOIN public.users ON public.orders.user_id = public.users.id',
            '--schema',
            str(SCHEMA_JSON),
            '--strict-columns',
            '--format',
            'json',
        ])
        assert code_amb == ExitCode.VALIDATION_ERROR
        assert any(d['code'] == 'ambiguous_column' for d in payload_amb['diagnostics'])

        code_unres, payload_unres, _ = _run_json([
            'validate',
            '--sql',
            'SELECT does_not_exist FROM public.orders',
            '--schema',
            str(SCHEMA_JSON),
            '--strict-columns',
            '--format',
            'json',
        ])
        assert code_unres == ExitCode.VALIDATION_ERROR
        assert any(
            d['code'] == 'unresolved_column' for d in payload_unres['diagnostics']
        )

    def test_unresolved_star_non_strict_and_strict(self) -> None:
        code_ok, payload_ok, _ = _run_json([
            'lineage',
            '--sql',
            'SELECT * FROM public.orders',
            '--format',
            'json',
        ])
        assert code_ok == ExitCode.OK
        assert any(d['code'] == 'unresolved_star' for d in payload_ok['diagnostics'])
        assert payload_ok['lineage_status'] in {'unknown', 'partial'}
        assert any(
            col['lineage_status'] == 'unknown' for col in payload_ok['output_columns']
        )

        for flag in ('--strict', '--strict-stars'):
            code_fail, payload_fail, _ = _run_json([
                'validate',
                '--sql',
                'SELECT * FROM public.orders',
                flag,
                '--format',
                'json',
            ])
            assert code_fail == ExitCode.VALIDATION_ERROR
            assert any(
                d['code'] == 'unresolved_star' for d in payload_fail['diagnostics']
            )

    @pytest.mark.parametrize('dialect', ['snowflake', 'mysql'])
    def test_unsupported_dialect(self, dialect: str) -> None:
        code, payload, _ = _run_json([
            'validate',
            '--sql',
            'SELECT 1',
            '--dialect',
            dialect,
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['error']['code'] == 'unsupported_dialect'

    def test_multi_statement_sql(self) -> None:
        code, payload, _ = _run_json([
            'validate',
            str(MULTI_STMT_SQL),
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['error']['code'] == 'multi_statement_sql'

    def test_unsupported_statement(self) -> None:
        code, payload, _ = _run_json([
            'validate',
            '--sql',
            'DELETE FROM public.orders',
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['error']['code'] == 'unsupported_statement'

    def test_denied_cross_engine_policy_returns_exit_4_with_plan(self) -> None:
        code, payload, stderr = _run_json([
            'explain',
            str(CROSS_ENGINE_DENIED),
            '--format',
            'json',
        ])

        assert code == ExitCode.PLAN_DENIED
        assert stderr == ''
        _assert_envelope(
            payload,
            command='explain',
            ok=False,
            exit_code=ExitCode.PLAN_DENIED,
        )
        assert isinstance(payload['plan'], dict)
        assert payload['plan']['is_allowed'] is False
        assert payload['plan']['reasons']

        text_code, text_out, text_err = _run_cli([
            'explain',
            str(CROSS_ENGINE_DENIED),
            '--format',
            'text',
        ])
        assert text_code == ExitCode.PLAN_DENIED
        assert text_err == ''
        assert 'Status: DENIED' in text_out
        assert 'Reasons:' in text_out

    def test_cross_dialect_integer_division_refused_with_exit_4(self) -> None:
        code, payload, _ = _run_json([
            'validate',
            '--sql',
            'SELECT a / b FROM public.orders',
            '--authored-dialect',
            'postgres',
            '--execution-dialect',
            'bigquery',
            '--format',
            'json',
        ])

        assert code == ExitCode.PLAN_DENIED
        assert payload['status'] == 'plan_denied'
        assert payload['dialect_guard']['status'] == 'refused'

    def test_validate_error_precedence_over_plan_denied(self) -> None:
        code, payload, _ = _run_json([
            'validate',
            '--definition',
            str(CROSS_ENGINE_DENIED),
            '--sql',
            'SELECT o.id, u.country, o.missing_col '
            'FROM pg_orders AS o '
            'INNER JOIN bq_users AS u ON o.user_id = u.id '
            'WHERE o.amount > 0',
            '--strict-columns',
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['ok'] is False
        assert payload['status'] == 'invalid'
        assert payload['plan_allowed'] is False
        codes = {d['code'] for d in payload['diagnostics']}
        assert 'unresolved_column' in codes
        assert 'plan_denied' in codes

    def test_validate_plan_validation_error_coexists_with_analysis_error(
        self,
        tmp_path: Path,
    ) -> None:
        spec = tmp_path / 'unbound_and_missing_col.json'
        spec.write_text(
            json.dumps({
                'sql': (
                    'SELECT o.id, o.missing_col '
                    'FROM public.orders AS o '
                    'JOIN public.other AS x ON o.id = x.id'
                ),
                'sources': {
                    'public.orders': {
                        'conn_id': 'pg',
                        'table_name': 'public.orders',
                        'db_type': 'postgres',
                    }
                },
                'execution_engine': 'postgres',
                'authored_dialect': 'postgres',
                'execution_dialect': 'postgres',
            }),
            encoding='utf-8',
        )

        code, payload, _ = _run_json([
            'validate',
            '--definition',
            str(spec),
            '--schema',
            str(SCHEMA_JSON),
            '--strict-columns',
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['ok'] is False
        assert payload['status'] == 'invalid'
        assert 'plan_allowed' not in payload
        codes = {d['code'] for d in payload['diagnostics']}
        assert 'unbound_source' in codes
        assert 'missing_relation' in codes
        assert 'unresolved_column' in codes

    def test_standalone_explain_without_physical_sources(self) -> None:
        code, payload, _ = _run_json([
            'explain',
            '--sql',
            'SELECT 1',
            '--format',
            'json',
        ])

        assert code == ExitCode.VALIDATION_ERROR
        assert payload['error']['code'] == 'no_physical_sources'

    def test_usage_errors_exit_2(self, tmp_path: Path) -> None:
        # Bare command: text stderr
        code_bare_txt, out_bare_txt, err_bare_txt = _run_cli([])
        assert code_bare_txt == ExitCode.USAGE_ERROR
        assert out_bare_txt == ''
        assert 'subcommand' in err_bare_txt.lower()

        # Bare command: JSON stdout
        code_bare_json, payload_bare_json, err_bare_json = _run_json([
            '--format',
            'json',
        ])
        assert code_bare_json == ExitCode.USAGE_ERROR
        assert err_bare_json == ''
        assert payload_bare_json['error']['code'] == 'missing_command'

        # Missing file
        code_missing, _, _ = _run_cli([
            'validate',
            str(tmp_path / 'does_not_exist.sql'),
        ])
        assert code_missing == ExitCode.USAGE_ERROR

        # Unsupported suffix
        bad_suffix = tmp_path / 'query.txt'
        bad_suffix.write_text('SELECT 1', encoding='utf-8')
        code_suffix, _, _ = _run_cli(['validate', str(bad_suffix)])
        assert code_suffix == ExitCode.USAGE_ERROR

        # Conflicting --sql and --sql-file
        code_conflict, _, _ = _run_cli([
            'validate',
            '--sql',
            'SELECT 1',
            '--sql-file',
            str(ORDERS_SQL),
        ])
        assert code_conflict == ExitCode.USAGE_ERROR

        # Malformed JSON / TOML / YAML
        for name, content in (
            ('bad.json', '{invalid'),
            ('bad.toml', 'tables = [unclosed'),
            ('bad.yaml', 'tables: [unclosed'),
        ):
            bad_file = tmp_path / name
            bad_file.write_text(content, encoding='utf-8')
            code_bad, _, _ = _run_cli([
                'validate',
                str(ORDERS_SQL),
                '--schema',
                str(bad_file),
            ])
            assert code_bad == ExitCode.USAGE_ERROR, name

        # Invalid --movement choice
        code_movement, _, _ = _run_cli([
            'explain',
            str(CROSS_ENGINE_SPEC),
            '--movement',
            'teleport',
        ])
        assert code_movement == ExitCode.USAGE_ERROR


# ---------------------------------------------------------------------------
# Strict online cost separation
# ---------------------------------------------------------------------------


class _MockEstimator:
    def __init__(
        self,
        *,
        override_digest: str | None = None,
        raw_explain: str | None = None,
        notes: tuple[str, ...] = (),
    ) -> None:
        self.calls = 0
        self._override_digest = override_digest
        self._raw_explain = raw_explain
        self._notes = notes

    def estimate(self, plan: Any) -> RemoteCostEstimate:
        self.calls += 1
        return RemoteCostEstimate(
            plan_digest=self._override_digest or plan.fingerprint.digest,
            provider='mock-bq-dry-run',
            total_estimated_bytes=4096,
            total_estimated_rows=42,
            total_estimated_cost_usd=0.01,
            sources=(
                SourceCostEstimate(
                    binding_name='pg_orders',
                    conn_id='pg',
                    estimated_bytes_scanned=2048,
                    estimated_rows=21,
                ),
            ),
            notes=self._notes,
            raw_explain=self._raw_explain,
        )


class TestOnlineCostSeparation:
    """Offline explain never calls remote cost estimators unless opted in."""

    def test_default_explain_never_calls_estimate_plan_cost(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def _fail(*args: object, **kwargs: object) -> None:
            raise AssertionError('estimate_plan_cost must not run by default')

        monkeypatch.setattr(cross_engine, 'estimate_plan_cost', _fail)

        code, payload, _ = _run_json([
            'explain',
            str(CROSS_ENGINE_SPEC),
            '--format',
            'json',
        ])

        assert code == ExitCode.OK
        assert payload['offline'] is True
        assert payload['cost_estimation']['mode'] == 'offline'
        assert payload['cost_estimation']['remote_cost_estimated'] is False
        assert payload['runtime_facts']['remote_cost'] == 'unknown'

    def test_cost_estimator_without_estimate_cost_exits_2(self) -> None:
        code, payload, _ = _run_json([
            'explain',
            str(CROSS_ENGINE_SPEC),
            '--cost-estimator',
            'bigquery-dry-run',
            '--format',
            'json',
        ])

        assert code == ExitCode.USAGE_ERROR
        assert payload['error']['code'] == 'invalid_cost_options'

    def test_estimate_cost_with_injected_estimator_and_redaction(self) -> None:
        estimator = _MockEstimator(
            notes=('DSN postgresql://bob:s3cr3t_note@host/db',),
            raw_explain='api_key=sk_live_cli_12345 scanned 4096 bytes',
        )

        code, payload, stderr = _run_json(
            [
                'explain',
                str(CROSS_ENGINE_SPEC),
                '--estimate-cost',
                '--format',
                'json',
            ],
            remote_cost_estimator=estimator,
        )

        assert code == ExitCode.OK
        assert stderr == ''
        assert estimator.calls == 1
        _assert_envelope(
            payload,
            command='explain',
            ok=True,
            exit_code=ExitCode.OK,
            offline=False,
        )
        cost = payload['cost_estimation']
        assert cost['mode'] == 'online'
        assert cost['remote_cost_estimated'] is True
        assert payload['runtime_facts']['remote_cost'] == 'estimated'
        dumped = json.dumps(payload)
        assert 's3cr3t_note' not in dumped
        assert 'sk_live_cli_12345' not in dumped

    def test_estimate_cost_wrong_digest_fails_cleanly_without_secret_leak(self) -> None:
        estimator = _MockEstimator(override_digest='postgresql://u:s3cr3t_dig@h/db')

        code, payload, stderr = _run_json(
            [
                'explain',
                str(CROSS_ENGINE_SPEC),
                '--estimate-cost',
                '--format',
                'json',
            ],
            remote_cost_estimator=estimator,
        )

        assert code != ExitCode.OK
        assert estimator.calls == 1
        combined = json.dumps(payload) + stderr
        assert 's3cr3t_dig' not in combined

    def test_estimate_cost_invalid_estimator_name_exits_2(self) -> None:
        code, payload, _ = _run_json([
            'explain',
            str(CROSS_ENGINE_SPEC),
            '--estimate-cost',
            '--cost-estimator',
            'unknown-estimator',
            '--format',
            'json',
        ])

        assert code == ExitCode.USAGE_ERROR
        assert payload['error']['code'] == 'invalid_cost_estimator'


# ---------------------------------------------------------------------------
# Secret redaction
# ---------------------------------------------------------------------------


class TestSecretRedaction:
    """Fake credentials in SQL must never appear in stdout or stderr."""

    @pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
    @pytest.mark.parametrize('fmt', ['json', 'text'])
    def test_secret_query_redacted(self, command: str, fmt: str) -> None:
        _code, stdout, stderr = _run_cli([
            command,
            str(SECRET_SQL),
            '--schema',
            str(SCHEMA_JSON),
            '--format',
            fmt,
        ])
        combined = stdout + stderr
        assert 's3cr3t' not in combined
        assert 'sk_live_cli_12345' not in combined


# ---------------------------------------------------------------------------
# Staging-aware column lineage CLI
# ---------------------------------------------------------------------------


class TestStagingAwareLineageCLI:
    """Offline staging-aware column lineage CLI output and safety tests."""

    def test_cross_engine_spec_lineage_json_and_text(self) -> None:
        code, payload, stderr = _run_json([
            'lineage',
            str(CROSS_ENGINE_SPEC),
            '--format',
            'json',
        ])
        assert code == ExitCode.OK
        assert stderr == ''
        _assert_envelope(payload, command='lineage', ok=True, exit_code=ExitCode.OK)
        assert payload['lineage_level'] == 'column'
        assert payload['lineage_status'] == 'complete'
        assert payload['plan_mode'] == 'mixed'

        logical_sources = payload['logical_sources']
        assert len(logical_sources) == 2
        by_uri = {src['asset_uri']: src for src in logical_sources}
        assert set(by_uri) == {
            'airsql://database/pg/public.orders',
            'airsql://database/bq/proj.ds.users',
        }
        assert by_uri['airsql://database/pg/public.orders']['staged'] is True
        assert by_uri['airsql://database/bq/proj.ds.users']['staged'] is False

        edges_by_col = {edge['output_column']: edge for edge in payload['edges']}
        for col in ('id', 'amount'):
            assert edges_by_col[col]['source']['schema'] == 'public'
            assert edges_by_col[col]['source']['name'] == 'orders'
            assert (
                edges_by_col[col]['source_uri'] == 'airsql://database/pg/public.orders'
            )
            assert edges_by_col[col]['binding_name'] == 'pg_orders'
            assert edges_by_col[col]['staged'] is True

        assert edges_by_col['country']['source']['catalog'] == 'proj'
        assert edges_by_col['country']['source']['schema'] == 'ds'
        assert edges_by_col['country']['source']['name'] == 'users'
        assert (
            edges_by_col['country']['source_uri']
            == 'airsql://database/bq/proj.ds.users'
        )
        assert edges_by_col['country']['binding_name'] == 'bq_users'
        assert edges_by_col['country']['staged'] is False

        text_code, text_out, text_err = _run_cli([
            'lineage',
            str(CROSS_ENGINE_SPEC),
            '--format',
            'text',
        ])
        assert text_code == ExitCode.OK
        assert text_err == ''
        for expected in (
            'Plan mode: mixed',
            'Lineage level: column',
            'Logical sources:',
            'id <- public.orders.id',
            'country <- proj.ds.users.country',
        ):
            assert expected in text_out, f'missing {expected!r} in:\n{text_out}'
        assert 'catalog=' not in text_out

    @pytest.mark.parametrize(
        ('fmt_ext', 'shape'),
        [
            ('.json', 'staging_mappings'),
            ('.toml', 'staging_mappings'),
            ('.yaml', 'staging_mappings'),
            ('.json', 'staged_sources'),
            ('.json', 'direct_str'),
            ('.json', 'direct_obj'),
        ],
    )
    def test_staging_map_formats_and_shapes_trace_joins_ctes_computed(
        self, tmp_path: Path, fmt_ext: str, shape: str
    ) -> None:
        schema_path = tmp_path / 'schema.json'
        schema_path.write_text(
            json.dumps({
                'public.orders': {'id': 'INTEGER', 'amount': 'NUMERIC'},
                'public.items': {'order_id': 'INTEGER', 'sku': 'TEXT'},
            }),
            encoding='utf-8',
        )
        sql_text = (
            'WITH joined AS (\n'
            '  SELECT o.id, o.amount, i.sku\n'
            '  FROM ds._airsql_xjoin_orders AS o\n'
            '  JOIN ds._airsql_xstg_items AS i ON o.id = i.order_id\n'
            ')\n'
            'SELECT id, amount * 1.15 AS total_amount, sku FROM joined\n'
        )
        sql_path = tmp_path / 'query.sql'
        sql_path.write_text(sql_text, encoding='utf-8')

        map_path = tmp_path / f'staging_map{fmt_ext}'
        if fmt_ext == '.toml':
            map_path.write_text(
                '[[staging_mappings]]\n'
                'staging_table = "ds._airsql_xjoin_orders"\n'
                'source_table = "public.orders"\n'
                'binding_name = "pg_orders"\n'
                'source_dialect = "postgres"\n'
                'mode = "staged"\n\n'
                '[[staging_mappings]]\n'
                'staging_table = "ds._airsql_xstg_items"\n'
                'source_table = "public.items"\n'
                'binding_name = "pg_items"\n'
                'source_dialect = "postgres"\n'
                'mode = "staged"\n',
                encoding='utf-8',
            )
        elif fmt_ext == '.yaml':
            map_path.write_text(
                'staging_mappings:\n'
                '  - staging_table: ds._airsql_xjoin_orders\n'
                '    source_table: public.orders\n'
                '    binding_name: pg_orders\n'
                '    source_dialect: postgres\n'
                '    mode: staged\n'
                '  - staging_table: ds._airsql_xstg_items\n'
                '    source_table: public.items\n'
                '    binding_name: pg_items\n'
                '    source_dialect: postgres\n'
                '    mode: staged\n',
                encoding='utf-8',
            )
        elif shape == 'staging_mappings':
            map_path.write_text(
                json.dumps({
                    'staging_mappings': [
                        {
                            'staging_table': 'ds._airsql_xjoin_orders',
                            'source_table': 'public.orders',
                            'binding_name': 'pg_orders',
                            'source_dialect': 'postgres',
                            'mode': 'staged',
                        },
                        {
                            'staging_table': 'ds._airsql_xstg_items',
                            'source_table': 'public.items',
                            'binding_name': 'pg_items',
                            'source_dialect': 'postgres',
                            'mode': 'staged',
                        },
                    ]
                }),
                encoding='utf-8',
            )
        elif shape == 'staged_sources':
            map_path.write_text(
                json.dumps({
                    'staged_sources': [
                        {
                            'staging_table': 'ds._airsql_xjoin_orders',
                            'source_table': 'public.orders',
                            'binding_name': 'pg_orders',
                            'source_dialect': 'postgres',
                            'execution_dialect': 'bigquery',
                            'pushed_predicates': ['amount > 0'],
                            'pushed_at_extract': True,
                            'selected_route': 'gcs_parquet',
                            'selected_strategy': 'staged_move',
                            'staging_route': 'gs://bucket',
                            'rows_staged': 100,
                            'bytes_staged': 4096,
                        },
                        {
                            'staging_table': 'ds._airsql_xstg_items',
                            'source_table': 'public.items',
                            'binding_name': 'pg_items',
                            'source_dialect': 'postgres',
                            'rows_staged': 50,
                        },
                    ]
                }),
                encoding='utf-8',
            )
        elif shape == 'direct_str':
            map_path.write_text(
                json.dumps({
                    'ds._airsql_xjoin_orders': 'public.orders',
                    'ds._airsql_xstg_items': 'public.items',
                }),
                encoding='utf-8',
            )
        else:
            map_path.write_text(
                json.dumps({
                    'ds._airsql_xjoin_orders': {
                        'source_table': 'public.orders',
                        'binding_name': 'pg_orders',
                        'source_dialect': 'postgres',
                        'mode': 'staged',
                    },
                    'ds._airsql_xstg_items': {
                        'source_table': 'public.items',
                        'binding_name': 'pg_items',
                        'source_dialect': 'postgres',
                        'mode': 'staged',
                    },
                }),
                encoding='utf-8',
            )

        code, payload, stderr = _run_json([
            'lineage',
            str(sql_path),
            '--dialect',
            'bigquery',
            '--schema',
            str(schema_path),
            '--staging-map',
            str(map_path),
            '--format',
            'json',
        ])
        assert code == ExitCode.OK, payload
        assert stderr == ''
        assert payload['ok'] is True
        assert payload['lineage_level'] == 'column'
        assert payload['lineage_status'] == 'complete'

        edges = {edge['output_column']: edge for edge in payload['edges']}
        assert edges['id']['source']['name'] == 'orders'
        assert edges['id']['staged'] is True
        assert edges['id']['via_staging_tables'] == ['ds._airsql_xjoin_orders']
        assert edges['total_amount']['source']['name'] == 'orders'
        assert edges['total_amount']['source_column'] == 'amount'
        assert edges['total_amount']['transformation'] == 'computed'
        assert edges['total_amount']['staged'] is True
        assert edges['total_amount']['via_staging_tables'] == [
            'ds._airsql_xjoin_orders'
        ]
        assert edges['sku']['source']['name'] == 'items'
        assert edges['sku']['staged'] is True
        assert edges['sku']['via_staging_tables'] == ['ds._airsql_xstg_items']
        assert len(payload['staging_steps']) >= 2
        assert all(step['resolved'] is True for step in payload['staging_steps'])

        text_code, text_out, text_err = _run_cli([
            'lineage',
            str(sql_path),
            '--dialect',
            'bigquery',
            '--schema',
            str(schema_path),
            '--staging-map',
            str(map_path),
            '--format',
            'text',
        ])
        assert text_code == ExitCode.OK
        assert text_err == ''
        assert 'Staging resolution:' in text_out
        assert 'through ds._airsql_xjoin_orders' in text_out
        assert 'through ds._airsql_xstg_items' in text_out

    def test_inline_staging_mappings_in_cross_engine_spec(self, tmp_path: Path) -> None:
        spec_path = tmp_path / 'spec_with_inline_staging.json'
        spec_path.write_text(
            json.dumps({
                'sql': (
                    'SELECT o.id, o.amount * 2 AS doubled, u.country '
                    'FROM ds._airsql_xjoin_orders AS o '
                    'JOIN proj.ds.users AS u ON o.user_id = u.id'
                ),
                'sources': {
                    'pg_orders': {
                        'conn_id': 'pg',
                        'table_name': 'public.orders',
                        'db_type': 'postgres',
                    },
                    'bq_users': {
                        'conn_id': 'bq',
                        'table_name': 'ds.users',
                        'project': 'proj',
                        'db_type': 'bigquery',
                    },
                },
                'staging_mappings': [
                    {
                        'staging_table': 'ds._airsql_xjoin_orders',
                        'source_table': {
                            'conn_id': 'pg',
                            'table_name': 'public.orders',
                            'db_type': 'postgres',
                        },
                        'binding_name': 'pg_orders',
                        'source_dialect': 'postgres',
                        'mode': 'staged',
                    }
                ],
                'execution_engine': 'bigquery',
                'authored_dialect': 'bigquery',
                'execution_dialect': 'bigquery',
                'schemas': {
                    'public.orders': {
                        'id': 'INTEGER',
                        'user_id': 'INTEGER',
                        'amount': 'NUMERIC',
                    },
                    'proj.ds.users': {'id': 'INT64', 'country': 'STRING'},
                },
            }),
            encoding='utf-8',
        )
        code, payload, stderr = _run_json([
            'lineage',
            str(spec_path),
            '--format',
            'json',
        ])
        assert code == ExitCode.OK, payload
        assert stderr == ''
        assert payload['plan_mode'] == 'mixed'
        edges = {edge['output_column']: edge for edge in payload['edges']}
        assert edges['id']['source']['name'] == 'orders'
        assert edges['id']['staged'] is True
        assert edges['id']['via_staging_tables'] == ['ds._airsql_xjoin_orders']
        assert edges['doubled']['transformation'] == 'computed'
        assert edges['doubled']['staged'] is True
        assert edges['country']['source']['name'] == 'users'
        assert edges['country']['staged'] is False

    def test_conflicting_staging_mappings_and_staged_sources_exits_2(
        self, tmp_path: Path
    ) -> None:
        conflict_path = tmp_path / 'conflict.json'
        conflict_path.write_text(
            json.dumps({
                'staging_mappings': [
                    {
                        'staging_table': 'ds._airsql_xjoin_a',
                        'source_table': 'public.a',
                    }
                ],
                'staged_sources': [
                    {
                        'staging_table': 'ds._airsql_xjoin_b',
                        'source_table': 'public.b',
                    }
                ],
            }),
            encoding='utf-8',
        )
        code, payload, _ = _run_json([
            'lineage',
            '--sql',
            'SELECT id FROM ds._airsql_xjoin_a',
            '--staging-map',
            str(conflict_path),
            '--format',
            'json',
        ])
        assert code == ExitCode.USAGE_ERROR
        assert payload['error']['code'] == 'conflicting_staging_mappings'

    def test_staging_map_python_file_rejected_offline(self, tmp_path: Path) -> None:
        bad_py = tmp_path / 'bad.py'
        bad_py.write_text(
            "raise AssertionError('staging map python file must not execute')\n",
            encoding='utf-8',
        )
        code, payload, _ = _run_json([
            'lineage',
            '--sql',
            'SELECT id FROM public.orders',
            '--staging-map',
            str(bad_py),
            '--format',
            'json',
        ])
        assert code == ExitCode.USAGE_ERROR
        assert payload['error']['code'] == 'python_execution_forbidden'

    @pytest.mark.parametrize(
        ('transient_table', 'sql_text'),
        [
            (
                'ds._airsql_xjoin_orders',
                'SELECT u.country, x.amount '
                'FROM public.users AS u '
                'JOIN ds._airsql_xjoin_orders AS x ON u.id = x.user_id',
            ),
            (
                'ds._airsql_xstg_orders',
                'SELECT u.country, x.amount '
                'FROM public.users AS u '
                'JOIN ds._airsql_xstg_orders AS x ON u.id = x.user_id',
            ),
        ],
    )
    def test_unmapped_transient_staging_table_degrades_gracefully(
        self, tmp_path: Path, transient_table: str, sql_text: str
    ) -> None:
        schema_path = tmp_path / 'schema.json'
        schema_path.write_text(
            json.dumps({
                'public.users': {'id': 'INT64', 'country': 'STRING'},
                transient_table: {'user_id': 'INT64', 'amount': 'NUMERIC'},
            }),
            encoding='utf-8',
        )
        code, payload, stderr = _run_json([
            'lineage',
            '--sql',
            sql_text,
            '--dialect',
            'bigquery',
            '--schema',
            str(schema_path),
            '--format',
            'json',
        ])
        assert code == ExitCode.OK, payload
        assert stderr == ''
        assert payload['lineage_status'] in {'partial', 'unknown'}
        assert payload['lineage_level'] in {'partial_column', 'dataset_only'}
        assert any(d['code'] == 'partial_lineage' for d in payload['diagnostics'])

        edges_dump = json.dumps(payload['edges'])
        assert '_airsql_xjoin_' not in edges_dump
        assert '_airsql_xstg_' not in edges_dump

        logical_names = {
            src['identifier']['name'] for src in payload['logical_sources']
        }
        assert 'users' in logical_names
        logical_dump = json.dumps(payload['logical_sources'])
        assert '_airsql_xjoin_' not in logical_dump
        assert '_airsql_xstg_' not in logical_dump

        cols_by_name = {col['name']: col for col in payload['output_columns']}
        assert cols_by_name['country']['lineage_complete'] is True
        assert cols_by_name['amount']['lineage_complete'] is False

    def test_lineage_non_disclosure_of_sql_and_extract_secrets(
        self, tmp_path: Path
    ) -> None:
        schema_path = tmp_path / 'schema.json'
        schema_path.write_text(
            json.dumps({
                'public.orders': {'id': 'INTEGER', 'amount': 'NUMERIC'},
            }),
            encoding='utf-8',
        )
        sql_text = (
            "SELECT id, amount * 1.1 AS gross, 'UNPATTERNED_CLI_SECRET_777' AS tag "
            'FROM public.orders'
        )
        for fmt in ('json', 'text'):
            code, stdout, stderr = _run_cli([
                'lineage',
                '--sql',
                sql_text,
                '--dialect',
                'postgres',
                '--schema',
                str(schema_path),
                '--format',
                fmt,
            ])
            assert code == ExitCode.OK, stdout + stderr
            combined = stdout + stderr
            assert '1.1' not in combined
            assert 'UNPATTERNED_CLI_SECRET_777' not in combined
            if fmt == 'json':
                payload = json.loads(stdout)
                for col in payload['output_columns']:
                    assert 'expression_sql' not in col

        map_path = tmp_path / 'secret_extract_map.json'
        map_path.write_text(
            json.dumps({
                'staging_mappings': [
                    {
                        'staging_table': 'ds._airsql_xjoin_orders',
                        'source_table': 'public.orders',
                        'binding_name': 'pg_orders',
                        'source_dialect': 'postgres',
                        'extract_sql': (
                            'SELECT id, amount FROM public.orders '
                            "WHERE dsn = 'postgresql://alice:s3cr3t@host/db' "
                            "AND api_key = 'sk_live_stg_999' "
                            "AND tag = 'UNPATTERNED_EXTRACT_SECRET_888'"
                        ),
                    }
                ]
            }),
            encoding='utf-8',
        )
        staged_sql = 'SELECT id, amount FROM ds._airsql_xjoin_orders'
        for fmt in ('json', 'text'):
            code, stdout, stderr = _run_cli([
                'lineage',
                '--sql',
                staged_sql,
                '--dialect',
                'bigquery',
                '--schema',
                str(schema_path),
                '--staging-map',
                str(map_path),
                '--format',
                fmt,
            ])
            assert code == ExitCode.OK, stdout + stderr
            combined = stdout + stderr
            for secret_frag in (
                'extract_sql',
                'alice:s3cr3t',
                's3cr3t',
                'sk_live_stg_999',
                'UNPATTERNED_EXTRACT_SECRET_888',
            ):
                assert secret_frag not in combined, (
                    f'leaked {secret_frag!r} in {fmt}:\n{combined}'
                )
