"""Offline unit tests for the compatibility matrix checker and workflow."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml

from airsql._extras import CANONICAL_EXTRAS, CORE_DEPENDENCIES

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = REPO_ROOT / 'scripts' / 'check_compatibility.py'
WORKFLOW_PATH = REPO_ROOT / '.github' / 'workflows' / 'compatibility.yml'
EXPECTED_MATRIX_NAMES = {
    'minimum-py312',
    'minimum-py313',
    'current-all-py312',
    'current-all-py313',
    'extra-core-py312',
    'extra-postgres-py312',
    'extra-bigquery-py312',
    'extra-dataframe-py312',
    'extra-openlineage-py312',
    'extra-analysis-py312',
    'extra-trino-py312',
    'extra-duckdb-py312',
    'extra-datafusion-py312',
    'extra-polars-py312',
    'extra-default-py312',
}
EXPECTED_MINIMUM_PINS = {
    'apache-airflow': '3.3.1',
    'apache-airflow-providers-common-sql': '1.31.0',
    'apache-airflow-providers-postgres': '6.5.4',
    'apache-airflow-providers-google': '19.5.0',
    'apache-airflow-providers-openlineage': '2.10.0',
    'apache-airflow-providers-trino': '6.4.0',
    'pandas': '3.0.1',
    'pyarrow': '23.0.1',
    'pydantic': '2.12.5',
    'minijinja': '3.1.0',
    'psycopg': '3.3.0',
    'db-dtypes': '1.4.4',
    'sqlglot': '30.40.0',
    'duckdb': '1.4.4',
    'datafusion': '50.0.0',
    'polars': '1.26.0',
}


def _load_compatibility_module() -> Any:
    spec = importlib.util.spec_from_file_location(
        'airsql_check_compatibility', SCRIPT_PATH
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope='module')
def compat() -> Any:
    return _load_compatibility_module()


@pytest.fixture(scope='module')
def default_report(compat: Any) -> dict[str, Any]:
    report: dict[str, Any] = compat.run_compatibility_suite(
        'default', label='unit-default', repo_root=REPO_ROOT
    )
    return report


def _core_check_results(compat: Any) -> list[Any]:
    required_passed, required_skipped = compat._PROFILE_EXPECTATIONS['core']
    results: list[Any] = []
    for name in compat.CHECK_NAMES:
        category = compat.CHECK_CATEGORIES[name]
        if name in required_passed:
            results.append(
                compat.CheckResult(
                    name=name,
                    category=category,
                    status='passed',
                    detail='validated',
                    duration_ms=1.0,
                )
            )
        elif name in required_skipped:
            results.append(
                compat.CheckResult(
                    name=name,
                    category=category,
                    status='skipped',
                    detail='Skipped: missing extra',
                    skip_reason='missing extra dependencies',
                    duration_ms=0.5,
                )
            )
    return results


def _lower_bounds(requirements: list[str]) -> dict[str, str]:
    floors: dict[str, str] = {}
    for requirement in requirements:
        match = re.match(
            r'^([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]+\])?\s*'
            r'(?:>=|==|~=)\s*([0-9][^,;\s]*)',
            requirement.split(';')[0].strip(),
        )
        if match is not None:
            floors[match.group(1).lower()] = match.group(2)
    return floors


def _minimum_pins_from_workflow(workflow: dict[str, Any]) -> dict[str, str]:
    steps = workflow['jobs']['compatibility']['steps']
    install_step = next(
        step
        for step in steps
        if str(step.get('name', '')).startswith('Create clean venv')
    )
    run_script = install_step['run']
    return {
        match.group(1).lower(): match.group(2)
        for match in re.finditer(
            r'"([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]+\])?==([0-9][^"]*)"',
            run_script,
        )
    }


def test_profile_expectations_partition_check_names(compat: Any) -> None:
    expected = set(compat.CHECK_NAMES)
    assert set(compat._PROFILE_EXPECTATIONS) == set(compat.PROFILES)
    for profile, (req_passed, req_skipped) in compat._PROFILE_EXPECTATIONS.items():
        passed_set = set(req_passed)
        skipped_set = set(req_skipped)
        assert passed_set.isdisjoint(skipped_set), profile
        assert passed_set | skipped_set == expected, profile


def test_default_profile_runs_and_reports_explicit_skip(
    compat: Any, default_report: dict[str, Any]
) -> None:
    assert default_report['ok'] is True
    assert default_report['errors'] == []
    assert default_report['profile'] == 'default'
    assert default_report['label'] == 'unit-default'

    results = {item['name']: item for item in default_report['results']}
    assert set(results) == set(compat.CHECK_NAMES)
    for name, item in results.items():
        if name == 'openlineage_facets':
            assert item['status'] == 'skipped'
            assert isinstance(item['skip_reason'], str)
            assert item['skip_reason'].strip()
            assert 'openlineage' in item['skip_reason'].lower()
        else:
            assert item['status'] == 'passed', (name, item)
            assert item['detail']
    assert (
        compat.validate_report_results(
            'default',
            [compat.CheckResult(**item) for item in default_report['results']],
        )
        == []
    )


def test_markdown_and_json_reports_include_matrix_metadata(
    compat: Any, default_report: dict[str, Any]
) -> None:
    markdown = compat.render_markdown_report(default_report)
    serialized = json.loads(json.dumps(default_report))
    assert serialized['ok'] is True
    assert serialized['profile'] == 'default'

    for package in compat.TRACKED_PACKAGES:
        assert package in markdown
        assert package in serialized['versions']

    for item in serialized['results']:
        assert item['name'] in markdown
        assert item['status'] in markdown
        if item['status'] == 'skipped':
            assert item['skip_reason'] in markdown

    documented = serialized['documented_incompatibilities']
    assert len(documented) == len(compat.DOCUMENTED_INCOMPATIBILITIES) >= 7
    for entry in documented:
        assert set(entry) == {'combination', 'status', 'reason', 'remediation'}
        assert entry['combination'] in markdown
        assert entry['remediation'] in markdown
    assert 'openlineage < 2.10.0' in markdown
    assert '| Check | Category | Status |' in markdown
    assert '| Package | Version |' in markdown


def test_validate_callable_kwargs_reports_unsupported_and_missing_kwargs(
    compat: Any,
) -> None:
    class BigQueryTableExistenceTrigger:
        def __init__(
            self,
            project_id: str,
            dataset_id: str,
            table_id: str,
            gcp_conn_id: str,
            poll_interval: float = 4.0,
        ) -> None:
            del project_id, dataset_id, table_id, gcp_conn_id, poll_interval

    with pytest.raises(AssertionError) as exc:
        compat.validate_callable_kwargs(
            BigQueryTableExistenceTrigger,
            {
                'project_id': 'p',
                'dataset_id': 'd',
                'table_id': 't',
                'gcp_conn_id': 'gcp',
                'hook_params': {},
            },
            label='BigQueryTableExistenceTrigger.__init__',
        )
    message = str(exc.value)
    assert 'hook_params' in message
    assert 'BigQueryTableExistenceTrigger.__init__' in message

    class GCSToBigQueryOperator:
        def __init__(
            self,
            *,
            bucket: str,
            source_objects: list[str],
            destination_project_dataset_table: str,
            **kwargs: object,
        ) -> None:
            del bucket, source_objects, destination_project_dataset_table, kwargs

    with pytest.raises(AssertionError) as drifted:
        compat.validate_callable_kwargs(
            GCSToBigQueryOperator,
            {
                'bucket': 'bucket',
                'source_objects': ['file.csv'],
                'destination_project_dataset_table': 'p.d.t',
                'deferrable': False,
            },
            label='GCSToBigQueryOperator.__init__',
        )
    assert 'deferrable' in str(drifted.value)
    assert 'GCSToBigQueryOperator.__init__' in str(drifted.value)

    with pytest.raises(AssertionError) as missing:
        compat.validate_callable_kwargs(
            BigQueryTableExistenceTrigger,
            {'project_id': 'p'},
            label='BigQueryTableExistenceTrigger.__init__',
        )
    assert 'BigQueryTableExistenceTrigger.__init__' in str(missing.value)
    assert 'gcp_conn_id' in str(missing.value) or 'dataset_id' in str(missing.value)

    compat.validate_callable_kwargs(
        BigQueryTableExistenceTrigger,
        {
            'project_id': 'p',
            'dataset_id': 'd',
            'table_id': 't',
            'gcp_conn_id': 'gcp',
        },
        label='BigQueryTableExistenceTrigger.__init__ (valid)',
    )


def test_validate_callable_kwargs_rejects_real_upstream_drift(
    compat: Any,
) -> None:
    from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (  # noqa: PLC0415
        GCSToBigQueryOperator,
    )

    valid_kwargs = {
        'bucket': 'bucket',
        'source_objects': ['file.csv'],
        'destination_project_dataset_table': 'p.d.t',
        'deferrable': False,
        'location': 'US',
    }
    compat.validate_callable_kwargs(
        GCSToBigQueryOperator,
        valid_kwargs,
        label='GCSToBigQueryOperator.__init__',
    )
    drifted_kwargs = dict(valid_kwargs)
    drifted_kwargs.pop('deferrable')
    drifted_kwargs['deferrable_removed'] = False
    with pytest.raises(AssertionError) as exc:
        compat.validate_callable_kwargs(
            GCSToBigQueryOperator,
            drifted_kwargs,
            label='GCSToBigQueryOperator.__init__',
        )
    assert 'deferrable_removed' in str(exc.value)


def test_validate_report_results_rejects_silent_skips(compat: Any) -> None:
    valid = _core_check_results(compat)
    assert compat.validate_report_results('core', valid) == []

    for bad_reason in (None, '', '   '):
        results = _core_check_results(compat)
        skipped = next(item for item in results if item.status == 'skipped')
        skipped.skip_reason = bad_reason
        errors = compat.validate_report_results('core', results)
        assert any(
            'skipped without an explicit skip_reason' in error and skipped.name in error
            for error in errors
        ), (bad_reason, errors)

    unexpected_skip = _core_check_results(compat)
    passed = next(item for item in unexpected_skip if item.status == 'passed')
    passed.status = 'skipped'
    passed.skip_reason = 'not actually optional'
    errors = compat.validate_report_results('core', unexpected_skip)
    assert any(passed.name in error and 'skip' in error for error in errors)

    unexpected_pass = _core_check_results(compat)
    optional = next(item for item in unexpected_pass if item.status == 'skipped')
    optional.status = 'passed'
    errors = compat.validate_report_results('core', unexpected_pass)
    assert any(
        optional.name in error and 'unexpectedly passed' in error for error in errors
    )


@pytest.fixture(scope='module')
def workflow() -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load(WORKFLOW_PATH.read_text(encoding='utf-8'))
    return loaded


def test_compatibility_workflow_triggers_and_matrix(workflow: dict[str, Any]) -> None:
    assert workflow['name'] == 'Compatibility Matrix'
    assert workflow['permissions'] == {'contents': 'read'}

    triggers = workflow.get('on', workflow.get(True))
    assert isinstance(triggers, dict)
    assert {'push', 'pull_request', 'schedule', 'workflow_dispatch'} <= set(triggers)
    assert 'main' in triggers['push']['branches']
    assert 'main' in triggers['pull_request']['branches']
    assert any(item.get('cron') == '0 6 * * 1' for item in triggers['schedule'])

    job = workflow['jobs']['compatibility']
    assert job['runs-on'] == 'ubuntu-latest'
    assert job['strategy']['fail-fast'] is False

    include = job['strategy']['matrix']['include']
    assert {entry['name'] for entry in include} == EXPECTED_MATRIX_NAMES
    assert {entry['python-version'] for entry in include} == {'3.12', '3.13'}
    assert {
        'minimum',
        'current',
        'core',
        'postgres',
        'bigquery',
        'dataframe',
        'openlineage',
        'analysis',
        'trino',
        'duckdb',
        'datafusion',
        'polars',
        'default',
    } <= {entry['profile'] for entry in include}
    for entry in include:
        if entry['profile'] == 'current':
            assert entry['install-mode'] == 'all'
        else:
            assert entry['install-mode'] == entry['profile']


def test_compatibility_workflow_matches_packaging_floors(
    workflow: dict[str, Any],
) -> None:
    job = workflow['jobs']['compatibility']
    pins = _minimum_pins_from_workflow(workflow)
    assert pins == EXPECTED_MINIMUM_PINS

    with (REPO_ROOT / 'pyproject.toml').open('rb') as handle:
        project = tomllib.load(handle)['project']
    pyproject_requirements = list(project['dependencies'])
    for extra_requirements in project['optional-dependencies'].values():
        pyproject_requirements.extend(extra_requirements)
    pyproject_floors = _lower_bounds(pyproject_requirements)

    extras_requirements = list(CORE_DEPENDENCIES)
    for requirements in CANONICAL_EXTRAS.values():
        extras_requirements.extend(requirements)
    extras_floors = _lower_bounds(extras_requirements)

    assert extras_floors['apache-airflow-providers-openlineage'] == '2.10.0'
    assert pyproject_floors['apache-airflow-providers-openlineage'] == '2.10.0'
    assert pins['apache-airflow-providers-openlineage'] == '2.10.0'
    assert extras_floors['sqlglot'] == '30.40.0'
    assert pyproject_floors['sqlglot'] == '30.40.0'
    assert pins['sqlglot'] == '30.40.0'
    assert extras_floors['apache-airflow-providers-trino'] == '6.4.0'
    assert pyproject_floors['apache-airflow-providers-trino'] == '6.4.0'
    assert pins['apache-airflow-providers-trino'] == '6.4.0'
    assert extras_floors['duckdb'] == '1.4.4'
    assert pyproject_floors['duckdb'] == '1.4.4'
    assert pins['duckdb'] == '1.4.4'
    assert extras_floors['datafusion'] == '50.0.0'
    assert pyproject_floors['datafusion'] == '50.0.0'
    assert pins['datafusion'] == '50.0.0'
    assert extras_floors['polars'] == '1.26.0'
    assert pyproject_floors['polars'] == '1.26.0'
    assert pins['polars'] == '1.26.0'
    assert pins['apache-airflow'] == '3.3.1'

    for package, version in pins.items():
        if package in extras_floors and package != 'sqlalchemy':
            assert version == extras_floors[package], (package, version)
        if package in pyproject_floors and package != 'sqlalchemy':
            assert version == pyproject_floors[package], (package, version)

    step_runs = [str(step.get('run', '')) for step in job['steps']]
    combined = '\n'.join(step_runs)
    assert 'pytest' not in combined
    assert 'uv build --wheel --out-dir dist' in combined
    assert 'uv venv --python' in combined
    assert (
        '/tmp/compat-venv/bin/python scripts/check_compatibility.py'  # noqa: S108
        in combined
    )
    assert '--github-step-summary' in combined
    assert 'actions/upload-artifact@v4' in {step.get('uses') for step in job['steps']}
