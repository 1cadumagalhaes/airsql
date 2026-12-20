"""Isolation, redaction, runtime-plan parity, and lazy-import tests for the offline CLI."""

from __future__ import annotations

import io
import json
import socket
import subprocess
import sys
from datetime import UTC, datetime
from typing import Any, NoReturn, cast

import pytest
from airflow.sdk import DAG
from airflow.sdk.bases.hook import BaseHook

import airsql
from airsql import Table, sql
from airsql.analysis import extract_column_lineage
from airsql.cli import main
from airsql.cli.exit_codes import CLIError, ExitCode
from airsql.planner.capabilities import StagingRoute
from airsql.planner.cross_engine import (
    CrossEnginePlanRequest,
    RemoteCostEstimate,
    SourceCostEstimate,
    explain,
    plan_cross_engine_sql,
)
from airsql.planner.policies import MovementMode, PlannerPolicy
from airsql.planner.pushdown import TableStatistics

_PG_URI = 'postgresql://alice:s3cr3t@host/db'
_BEARER_TOKEN = 'eyJhbGciOiJIUzI1NiJ9.supersecret'  # noqa: S105
_BEARER = f'Bearer {_BEARER_TOKEN}'
_API_KEY_VAL = 'sk_live_12345'
_API_KEY = f'api_key={_API_KEY_VAL}'
_PASSWORD_VAL = 'hunter2'  # noqa: S105
_PASSWORD = f'password={_PASSWORD_VAL}'
_PEM_BODY = 'MIIEvAIBADANBgkqhkiG9w0...'
_PEM = f'-----BEGIN PRIVATE KEY-----\n{_PEM_BODY}\n-----END PRIVATE KEY-----'
_UNPATTERNED_SECRET = 'ULTRA_UNPATTERNED_ZZ99_SECRET'  # noqa: S105

_PATTERNED_SECRETS = (
    ('pg_uri', _PG_URI, ('alice:s3cr3t', 's3cr3t')),
    ('bearer', _BEARER, (_BEARER_TOKEN, 'supersecret')),
    ('api_key', _API_KEY, (_API_KEY_VAL,)),
    ('password', _PASSWORD, (_PASSWORD_VAL,)),
    ('pem', _PEM, (_PEM_BODY, 'BEGIN PRIVATE KEY')),
)
_ALL_RAW_SECRET_FRAGMENTS = (
    'alice:s3cr3t',
    's3cr3t',
    _BEARER_TOKEN,
    'supersecret',
    _API_KEY_VAL,
    _PASSWORD_VAL,
    _PEM_BODY,
    'BEGIN PRIVATE KEY',
)


@pytest.fixture(autouse=True)
def _forbid_network_and_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    message = 'network/connection call forbidden in offline CLI tests'

    def _boom(*_args: object, **_kwargs: object) -> NoReturn:
        raise AssertionError(message)

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)
    monkeypatch.setattr(socket.socket, 'connect', _boom)


def _run_cli(
    argv: list[str],
    *,
    remote_cost_estimator: Any = None,
) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    code = main(
        argv,
        stdout=out,
        stderr=err,
        remote_cost_estimator=remote_cost_estimator,
    )
    return code, out.getvalue(), err.getvalue()


def _assert_no_raw_secrets(combined: str, *, extra: tuple[str, ...] = ()) -> None:
    for fragment in (*_ALL_RAW_SECRET_FRAGMENTS, *extra):
        assert fragment not in combined, f'Secret fragment leaked: {fragment!r}'


def _binding_parity_slice(bindings: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return [
        (
            item['binding_name'],
            item['placement'],
            item['selected_route'],
            item['selected_strategy'],
            item['movement_required'],
        )
        for item in bindings
    ]


def _sorted_lineage_edges(
    sql_text: str,
    *,
    dialect: str,
    schema: dict[str, dict[str, str]],
) -> list[dict[str, Any]]:
    edges = extract_column_lineage(
        sql_text,
        dialect=dialect,
        schema=cast('Any', schema),
    )
    ordered = sorted(
        edges,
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


def _secret_sql(secret: str) -> str:
    escaped = secret.replace("'", "''")
    return f"SELECT id, '{escaped}' AS token_col FROM public.orders"  # noqa: S608


def _build_malformed_file_content(suffix: str, secret: str) -> str:
    if suffix == '.json':
        return f'{{"bad": "{secret}", "{_UNPATTERNED_SECRET}": [}}'
    if suffix == '.yaml':
        return f'bad: "{secret}"\nunpatterned: "{_UNPATTERNED_SECRET}"\nbroken: [1, 2\n'
    return (
        f'bad = """{secret}"""\nunpatterned = "{_UNPATTERNED_SECRET}"\nbroken = [1, 2\n'
    )


def _edge_comparison_key(edge: dict[str, Any]) -> dict[str, Any]:
    return {
        'output_column': edge['output_column'],
        'source': edge['source'],
        'source_column': edge['source_column'],
        'source_alias': edge['source_alias'],
        'transformation': edge['transformation'],
        'via_ctes': edge['via_ctes'],
    }


# ---------------------------------------------------------------------------
# 1. Secret redaction everywhere (json/text, stdout/stderr)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
@pytest.mark.parametrize('fmt', ['json', 'text'])
@pytest.mark.parametrize(('label', 'secret', 'fragments'), _PATTERNED_SECRETS)
def test_secret_redaction_in_sql_literals(
    command: str,
    fmt: str,
    label: str,
    secret: str,
    fragments: tuple[str, ...],
) -> None:
    sql_text = _secret_sql(secret)
    code, stdout, stderr = _run_cli([
        command,
        '--sql',
        sql_text,
        '--dialect',
        'postgres',
        '--format',
        fmt,
    ])
    combined = stdout + stderr
    assert code == ExitCode.OK, f'{command}/{fmt}/{label}: {combined}'
    for fragment in fragments:
        assert fragment not in combined, (
            f'{command}/{fmt}/{label} leaked {fragment!r}: {combined}'
        )
    if command in {'explain', 'lineage'}:
        assert '[REDACTED]' in combined
    if fmt == 'json':
        payload = json.loads(stdout)
        assert payload['ok'] is True


@pytest.mark.parametrize('suffix', ['.yaml', '.json', '.toml'])
@pytest.mark.parametrize('fmt', ['json', 'text'])
def test_secret_redaction_in_malformed_files(
    tmp_path: Any,
    suffix: str,
    fmt: str,
) -> None:
    joined_secrets = ' '.join(item[1] for item in _PATTERNED_SECRETS).replace('\n', ' ')
    bad_file = tmp_path / f'broken{suffix}'
    bad_file.write_text(
        _build_malformed_file_content(suffix, joined_secrets),
        encoding='utf-8',
    )

    code, stdout, stderr = _run_cli([
        'validate',
        '--definition',
        str(bad_file),
        '--format',
        fmt,
    ])
    combined = stdout + stderr
    assert code == ExitCode.USAGE_ERROR
    _assert_no_raw_secrets(combined, extra=(_UNPATTERNED_SECRET,))
    if fmt == 'json':
        payload = json.loads(stdout)
        assert payload['ok'] is False
        assert payload['error']['code'] == 'parse_error'
    else:
        assert stdout == ''
        assert 'parse_error' in stderr


@pytest.mark.parametrize('fmt', ['json', 'text'])
def test_secret_redaction_in_cli_error(
    monkeypatch: pytest.MonkeyPatch,
    fmt: str,
) -> None:
    all_secrets = ' | '.join(item[1] for item in _PATTERNED_SECRETS)

    def _raise_cli_error(*_args: object, **_kwargs: object) -> NoReturn:
        raise CLIError(
            f'boom {all_secrets}',
            code=f'err_{_API_KEY}',
            hint=f'check {_PASSWORD} and {_BEARER}',
            details={'uri': _PG_URI, 'key': _PEM},
        )

    monkeypatch.setattr('airsql.cli.commands.run_validate', _raise_cli_error)
    code, stdout, stderr = _run_cli([
        'validate',
        '--sql',
        'SELECT 1',
        '--dialect',
        'postgres',
        '--format',
        fmt,
    ])
    combined = stdout + stderr
    assert code == ExitCode.INTERNAL_ERROR
    _assert_no_raw_secrets(combined)
    assert '[REDACTED]' in combined
    if fmt == 'json':
        payload = json.loads(stdout)
        assert payload['ok'] is False
        assert '[REDACTED]' in payload['error']['message']
        assert '[REDACTED]' in payload['error']['hint']
    else:
        assert stdout == ''
        assert '[REDACTED]' in stderr


@pytest.mark.parametrize('fmt', ['json', 'text'])
def test_secret_redaction_in_remote_cost_estimator_error(fmt: str) -> None:
    all_secrets = ' | '.join(item[1] for item in _PATTERNED_SECRETS)

    class _FailingEstimator:
        def estimate(self, _plan: Any) -> RemoteCostEstimate:
            raise RuntimeError(f'estimator failed: {all_secrets}')

    code, stdout, stderr = _run_cli(
        [
            'explain',
            '--sql',
            'SELECT id FROM public.orders',
            '--dialect',
            'postgres',
            '--estimate-cost',
            '--format',
            fmt,
        ],
        remote_cost_estimator=_FailingEstimator(),
    )
    combined = stdout + stderr
    assert code == ExitCode.INTERNAL_ERROR
    _assert_no_raw_secrets(combined)
    assert '[REDACTED]' in combined
    if fmt == 'json':
        payload = json.loads(stdout)
        assert payload['ok'] is False
        assert payload['error']['code'] == 'internal_error'
    else:
        assert stdout == ''
        assert 'internal_error' in stderr


@pytest.mark.parametrize('fmt', ['json', 'text'])
def test_secret_redaction_in_remote_cost_estimate_notes_and_raw_explain(
    fmt: str,
) -> None:
    all_secrets = ' | '.join(item[1] for item in _PATTERNED_SECRETS)

    class _SecretEstimator:
        def estimate(self, plan: Any) -> RemoteCostEstimate:
            return RemoteCostEstimate(
                plan_digest=plan.fingerprint.digest,
                provider='postgres-explain',
                total_estimated_bytes=1024,
                total_estimated_rows=10,
                total_estimated_cost_usd=0.01,
                sources=(
                    SourceCostEstimate(
                        binding_name='public.orders',
                        conn_id='static_postgres',
                        estimated_bytes_scanned=1024,
                        raw_metadata={'dsn': _PG_URI, 'pem': _PEM},
                    ),
                ),
                notes=(
                    f'auth header {_BEARER}',
                    f'leak {_API_KEY} {_PASSWORD}',
                ),
                raw_explain=f'EXPLAIN {_PG_URI}\n{_PEM}\n{all_secrets}',
            )

    code, stdout, stderr = _run_cli(
        [
            'explain',
            '--sql',
            'SELECT id FROM public.orders',
            '--dialect',
            'postgres',
            '--estimate-cost',
            '--format',
            fmt,
        ],
        remote_cost_estimator=_SecretEstimator(),
    )
    combined = stdout + stderr
    assert code == ExitCode.OK, combined
    _assert_no_raw_secrets(combined)
    if fmt == 'json':
        payload = json.loads(stdout)
        estimate = payload['cost_estimation']['estimate']
        assert '[REDACTED]' in estimate['raw_explain']
        assert all('[REDACTED]' in note for note in estimate['notes'])
        assert '[REDACTED]' in estimate['sources'][0]['raw_metadata']['dsn']
        assert '[REDACTED]' in estimate['sources'][0]['raw_metadata']['pem']


# ---------------------------------------------------------------------------
# 2. Runtime-plan consistency tests (bit-for-bit parity)
# ---------------------------------------------------------------------------


def test_direct_cross_engine_plan_request_parity(tmp_path: Any) -> None:
    pg_orders = Table(
        conn_id='pg_src',
        table_name='public.orders',
        db_type='postgres',
    )
    bq_users = Table(
        conn_id='bq_main',
        table_name='ds.users',
        project='proj',
        location='us-central1',
        db_type='bigquery',
    )
    bq_out = Table(
        conn_id='bq_main',
        table_name='ds.out',
        project='proj',
        location='us-central1',
        db_type='bigquery',
    )
    staging = StagingRoute(
        bucket='parity-staging',
        scheme='gs',
        region='us-central1',
        formats=('parquet',),
        conn_id='bq_main',
    )
    policy = PlannerPolicy(movement=MovementMode.ALLOW)
    schemas = {
        'pg_orders': {
            'id': 'INTEGER',
            'user_id': 'INTEGER',
            'status': 'TEXT',
            'amount': 'NUMERIC',
            'unused_note': 'TEXT',
        },
        'bq_users': {
            'id': 'INT64',
            'email': 'STRING',
            'unused_bio': 'STRING',
        },
    }
    stats = {
        'pg_orders': TableStatistics(
            total_bytes=10_000,
            column_bytes={
                'id': 1_000,
                'user_id': 1_000,
                'status': 2_000,
                'amount': 2_000,
                'unused_note': 4_000,
            },
        ),
        'bq_users': TableStatistics(
            total_bytes=6_000,
            column_bytes={
                'id': 1_000,
                'email': 2_000,
                'unused_bio': 3_000,
            },
        ),
    }
    query = (
        'SELECT pg_orders.id, bq_users.email '
        'FROM pg_orders '
        'JOIN bq_users ON pg_orders.user_id = bq_users.id '
        "WHERE pg_orders.status = 'paid'"
    )

    request = CrossEnginePlanRequest(
        sql=query,
        sources={'pg_orders': pg_orders, 'bq_users': bq_users},
        execution_engine='bigquery',
        destination=bq_out,
        authored_dialect='postgres',
        execution_dialect='bigquery',
        planner_policy=policy,
        schemas=cast('Any', schemas),
        source_stats=stats,
        staging_routes=(staging,),
    )
    runtime_plan = plan_cross_engine_sql(request)
    runtime_dict = runtime_plan.to_dict()

    spec = {
        'sql': query,
        'sources': {
            'pg_orders': pg_orders.model_dump(mode='json'),
            'bq_users': bq_users.model_dump(mode='json'),
        },
        'execution_engine': 'bigquery',
        'destination': bq_out.model_dump(mode='json'),
        'authored_dialect': 'postgres',
        'execution_dialect': 'bigquery',
        'planner_policy': {'movement': 'allow'},
        'schemas': schemas,
        'source_stats': {key: value.to_dict() for key, value in stats.items()},
        'staging_routes': [
            {
                'bucket': staging.bucket,
                'scheme': staging.scheme,
                'region': staging.region,
                'formats': list(staging.formats),
                'conn_id': staging.conn_id,
            }
        ],
    }
    spec_path = tmp_path / 'spec.json'
    spec_path.write_text(json.dumps(spec), encoding='utf-8')

    code, stdout, stderr = _run_cli([
        'explain',
        '--definition',
        str(spec_path),
        '--format',
        'json',
    ])
    assert code == ExitCode.OK, stdout + stderr
    payload = json.loads(stdout)
    cli_plan = payload['plan']

    assert cli_plan['fingerprint']['digest'] == runtime_plan.fingerprint.digest
    assert (
        cli_plan['fingerprint']['fingerprint_version']
        == runtime_plan.fingerprint.fingerprint_version
    )
    assert (
        f'v{cli_plan["fingerprint"]["fingerprint_version"]}:'
        f'{cli_plan["fingerprint"]["digest"]}'
        == runtime_plan.fingerprint.versioned_digest
    )
    assert (
        cli_plan['fingerprint']['component_digests']
        == runtime_dict['fingerprint']['component_digests']
    )
    assert cli_plan['requires_movement'] == runtime_plan.requires_movement
    assert cli_plan['moved_sources'] == list(runtime_plan.moved_sources)
    assert _binding_parity_slice(cli_plan['source_bindings']) == _binding_parity_slice(
        runtime_dict['source_bindings']
    )
    assert (
        cli_plan['optimization']['metrics'] == runtime_dict['optimization']['metrics']
    )
    assert cli_plan['optimization']['metrics']['total_pruned_columns'] > 0
    assert cli_plan['optimization']['metrics']['predicates_pushed'] > 0
    assert (cli_plan['optimization']['metrics']['estimated_bytes_avoided'] or 0) > 0
    assert (
        cli_plan['dialect_guard']['status'] == runtime_dict['dialect_guard']['status']
    )
    assert (
        cli_plan['dialect_guard']['divergences']
        == runtime_dict['dialect_guard']['divergences']
    )
    assert cli_plan['dependencies'] == runtime_dict['dependencies']

    expected_edges = _sorted_lineage_edges(query, dialect='postgres', schema=schemas)
    assert [_edge_comparison_key(edge) for edge in payload['lineage']['edges']] == [
        _edge_comparison_key(edge) for edge in expected_edges
    ]


def test_exported_sql_transformation_definition_parity(tmp_path: Any) -> None:
    pg_orders = Table(
        conn_id='pg_src',
        table_name='public.orders',
        db_type='postgres',
    )
    pg_users = Table(
        conn_id='pg_src',
        table_name='public.users',
        db_type='postgres',
    )
    pg_out = Table(
        conn_id='pg_src',
        table_name='public.summary',
        db_type='postgres',
    )
    query = (
        'SELECT pg_orders.id, pg_users.email '
        'FROM pg_orders '
        'JOIN pg_users ON pg_orders.user_id = pg_users.id '
        "WHERE pg_orders.status = 'paid'"
    )
    schemas = {
        'pg_orders': {
            'id': 'INTEGER',
            'user_id': 'INTEGER',
            'status': 'TEXT',
            'unused_col': 'TEXT',
        },
        'pg_users': {
            'id': 'INTEGER',
            'email': 'TEXT',
            'unused_name': 'TEXT',
        },
    }

    sql_path = tmp_path / 'summary.sql'
    sql_path.write_text(query, encoding='utf-8')

    with DAG(
        'cli_parity_exported_def',
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
    ):

        @sql.query(
            output_table=pg_out,
            sources={'pg_orders': pg_orders, 'pg_users': pg_users},
            execution_engine='postgres',
            sql_file=str(sql_path),
        )
        def summary_task() -> str:
            return query

        task = summary_task()

    operator = getattr(task, 'operator', None)
    assert operator is not None
    runtime_plan = explain(operator, sql=query, schemas=cast('Any', schemas))
    runtime_dict = runtime_plan.to_dict()

    def_path = tmp_path / 'def.json'
    schema_path = tmp_path / 'schema.json'
    def_path.write_text(
        json.dumps(operator.definition.to_dict()),
        encoding='utf-8',
    )
    schema_path.write_text(
        json.dumps({'snapshot_version': 1, 'dialect': 'postgres', 'tables': schemas}),
        encoding='utf-8',
    )

    code, stdout, stderr = _run_cli([
        'explain',
        '--definition',
        str(def_path),
        '--schema',
        str(schema_path),
        '--format',
        'json',
    ])
    assert code == ExitCode.OK, stdout + stderr
    payload = json.loads(stdout)
    cli_plan = payload['plan']

    assert cli_plan['fingerprint']['digest'] == runtime_plan.fingerprint.digest
    assert (
        cli_plan['fingerprint']['fingerprint_version']
        == runtime_plan.fingerprint.fingerprint_version
    )
    assert (
        f'v{cli_plan["fingerprint"]["fingerprint_version"]}:'
        f'{cli_plan["fingerprint"]["digest"]}'
        == runtime_plan.fingerprint.versioned_digest
    )
    assert (
        cli_plan['fingerprint']['component_digests']
        == runtime_dict['fingerprint']['component_digests']
    )
    assert cli_plan['requires_movement'] == runtime_plan.requires_movement
    assert cli_plan['moved_sources'] == list(runtime_plan.moved_sources)
    assert _binding_parity_slice(cli_plan['source_bindings']) == _binding_parity_slice(
        runtime_dict['source_bindings']
    )
    assert (
        cli_plan['optimization']['metrics'] == runtime_dict['optimization']['metrics']
    )
    assert cli_plan['optimization']['metrics']['total_pruned_columns'] > 0
    assert cli_plan['optimization']['metrics']['predicates_pushed'] > 0

    expected_edges = _sorted_lineage_edges(query, dialect='postgres', schema=schemas)
    assert [_edge_comparison_key(edge) for edge in payload['lineage']['edges']] == [
        _edge_comparison_key(edge) for edge in expected_edges
    ]


# ---------------------------------------------------------------------------
# 3. Zero arbitrary Python execution & remote_facts_resolved rejection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('command', ['validate', 'explain', 'lineage'])
@pytest.mark.parametrize('ext', ['.py', '.PY'])
@pytest.mark.parametrize(
    'flag',
    ['--definition', '--sql-file', '--schema', 'positional'],
)
def test_python_files_never_executed(
    tmp_path: Any,
    command: str,
    ext: str,
    flag: str,
) -> None:
    sentinel = tmp_path / 'must_not_exist.sentinel'
    module_stem = f'evil_dag_{command}_{flag.strip("-")}_{ext.strip(".")}'
    py_file = tmp_path / f'{module_stem}{ext}'
    py_file.write_text(
        f'from pathlib import Path\n'
        f'Path({str(sentinel)!r}).write_text("executed", encoding="utf-8")\n'
        "raise AssertionError('MUST NOT EXECUTE')\n",
        encoding='utf-8',
    )

    argv = [command, '--format', 'json']
    if flag == 'positional':
        argv.append(str(py_file))
    else:
        argv.extend([flag, str(py_file)])

    code, stdout, stderr = _run_cli(argv)
    assert code == ExitCode.USAGE_ERROR, stdout + stderr
    payload = json.loads(stdout)
    assert payload['ok'] is False
    assert payload['error']['code'] == 'python_execution_forbidden'
    assert not sentinel.exists()
    assert module_stem not in sys.modules


def test_remote_facts_resolved_rejected_in_definition_json(tmp_path: Any) -> None:
    spec = {
        'sql': 'SELECT id FROM public.orders',
        'sources': {
            'orders': {
                'conn_id': 'pg_src',
                'table_name': 'public.orders',
                'db_type': 'postgres',
            }
        },
        'execution_engine': 'postgres',
        'endpoint_capabilities': {
            'pg_src': {
                'conn_id': 'pg_src',
                'engine': 'postgres',
                'remote_facts_resolved': True,
            }
        },
    }
    spec_path = tmp_path / 'remote_facts.json'
    spec_path.write_text(json.dumps(spec), encoding='utf-8')

    code, stdout, stderr = _run_cli([
        'explain',
        '--definition',
        str(spec_path),
        '--format',
        'json',
    ])
    assert code == ExitCode.USAGE_ERROR, stdout + stderr
    payload = json.loads(stdout)
    assert payload['ok'] is False
    assert payload['error']['code'] == 'remote_facts_forbidden'


# ---------------------------------------------------------------------------
# 4. Lazy import & missing [analysis] extra subprocess tests
# ---------------------------------------------------------------------------


def _run_python_subprocess(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def test_missing_analysis_extra_subprocess() -> None:
    script = (
        'import io, json, sys\n'
        'class _BlockSqlglot:\n'
        '    def find_spec(self, fullname, path, target=None):\n'
        "        if fullname == 'sqlglot' or fullname.startswith('sqlglot.'):\n"
        "            raise ModuleNotFoundError(\"No module named 'sqlglot'\", name='sqlglot')\n"
        '        return None\n'
        'sys.meta_path.insert(0, _BlockSqlglot())\n'
        'import airsql\n'
        'import airsql.cli\n'
        'ver_buf = io.StringIO()\n'
        "assert airsql.cli.main(['--version'], stdout=ver_buf) == 0\n"
        "assert ver_buf.getvalue().startswith('airsql ')\n"
        "assert airsql.main(['--version']) == 0\n"
        'cases = [\n'
        "    ['validate', '--sql', 'SELECT 1', '--dialect', 'postgres', '--format', 'json'],\n"
        "    ['explain', '--sql', 'SELECT id FROM orders', '--dialect', 'postgres', '--format', 'json'],\n"
        "    ['lineage', '--sql', 'SELECT id FROM orders', '--dialect', 'postgres', '--format', 'json'],\n"
        ']\n'
        'for argv in cases:\n'
        '    buf = io.StringIO()\n'
        '    rc = airsql.cli.main(argv, stdout=buf)\n'
        '    assert rc == 5, (argv, rc, buf.getvalue())\n'
        '    payload = json.loads(buf.getvalue())\n'
        "    assert payload['error']['code'] == 'missing_extra', payload\n"
        "    combined = (payload['error']['message'] or '') + ' ' + (payload['error']['hint'] or '')\n"
        "    assert 'airsql[analysis]' in combined, payload\n"
        "print('MISSING_EXTRA_OK')\n"
    )
    result = _run_python_subprocess(script)
    assert result.returncode == 0, f'stdout={result.stdout}\nstderr={result.stderr}'
    assert 'MISSING_EXTRA_OK' in result.stdout
    assert f'airsql {airsql.__version__}' in result.stdout


def test_version_does_not_import_sqlglot_subprocess() -> None:
    script = (
        'import sys\n'
        'import airsql\n'
        'import airsql.cli\n'
        "rc = airsql.main(['--version'])\n"
        "assert rc == 0 and 'sqlglot' not in sys.modules\n"
        "print('VERSION_LAZY_OK')\n"
    )
    result = _run_python_subprocess(script)
    assert result.returncode == 0, f'stdout={result.stdout}\nstderr={result.stderr}'
    assert 'VERSION_LAZY_OK' in result.stdout


def test_cli_import_does_not_load_heavy_modules_subprocess() -> None:
    script = (
        'import sys\n'
        'from airsql.cli import main\n'
        'assert callable(main)\n'
        "for name in ('sqlglot', 'airsql.cli.commands', 'airsql.cli.loader'):\n"
        "    assert name not in sys.modules, f'unexpectedly loaded {name}'\n"
        "print('CLI_IMPORT_LAZY_OK')\n"
    )
    result = _run_python_subprocess(script)
    assert result.returncode == 0, f'stdout={result.stdout}\nstderr={result.stderr}'
    assert 'CLI_IMPORT_LAZY_OK' in result.stdout
