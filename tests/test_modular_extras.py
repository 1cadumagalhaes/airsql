"""Modular extras, clean-wheel installs, offline resolution, and lazy-import tests.

These tests exercise the modular packaging contract end to end: the extras
registry, the built wheel ``METADATA``, offline dependency resolution, real
isolated ``uv venv`` installs of the built wheel, and ``MissingExtraError``
guidance when an optional package is genuinely absent at runtime.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
import tomllib
import zipfile
from email.parser import Parser
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from airsql._extras import (
    CANONICAL_EXTRAS,
    CORE_DEPENDENCIES,
    EXTRA_ALIASES,
    OPTIONAL_EXTRAS,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from email.message import Message

REPO_ROOT = Path(__file__).resolve().parent.parent
PYTHON = sys.executable
UV = shutil.which('uv')
TIMEOUT = 900
RESULT_SENTINEL = '__AIRSQL_PROBE_RESULT__'

_POSTGRES_PACKAGES = frozenset({'apache-airflow-providers-postgres', 'psycopg'})
_POSTGRES_REQUIRED = _POSTGRES_PACKAGES | {'sqlalchemy'}
_BIGQUERY_PACKAGES = frozenset({
    'apache-airflow-providers-google',
    'db-dtypes',
    'google-cloud-bigquery',
})
_DATAFRAME_PACKAGES = frozenset({'pandas', 'pyarrow'})
_OPENLINEAGE_PACKAGES = frozenset({'apache-airflow-providers-openlineage'})
_ANALYSIS_PACKAGES = frozenset({'sqlglot'})
_TRINO_PACKAGES = frozenset({'apache-airflow-providers-trino', 'trino'})
_DUCKDB_PACKAGES = frozenset({'duckdb'})
_DATAFUSION_PACKAGES = frozenset({'datafusion'})
_POLARS_PACKAGES = frozenset({'polars'})
_COMPATIBILITY_DEFAULTS = (
    _POSTGRES_REQUIRED | _BIGQUERY_PACKAGES | _DATAFRAME_PACKAGES
) - {'google-cloud-bigquery'}
_REQUIREMENT_NAME_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]*')


def _squash(text: str) -> str:
    """Remove all whitespace so requirement and marker comparisons are stable."""
    return re.sub(r'\s+', '', text)


def _requirement_name(requirement: str) -> str:
    """Return the normalized distribution name of a PEP 508 requirement."""
    match = _REQUIREMENT_NAME_RE.match(requirement.strip())
    assert match is not None, requirement
    return match.group(0).lower().replace('_', '-')


def _names(requirements: Sequence[str]) -> set[str]:
    return {_requirement_name(requirement) for requirement in requirements}


_COLD_OFFLINE_CACHE_MARKERS = (
    'network was disabled',
    'network connectivity is disabled',
    'needs to be downloaded from a registry',
)


def _run_uv(
    args: Sequence[str], *, input_text: str | None = None
) -> subprocess.CompletedProcess[str]:
    """Execute uv and return the completed process."""
    assert UV is not None, 'uv executable not found on PATH'
    return subprocess.run(  # noqa: S603
        [UV, *args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        input=input_text,
        timeout=TIMEOUT,
        check=False,
    )


def _assert_uv_ok(args: Sequence[str], result: subprocess.CompletedProcess[str]) -> str:
    """Assert a uv process succeeded and return stdout with bounded diagnostics."""
    assert result.returncode == 0, (
        f'uv {" ".join(args)} failed with {result.returncode}:\n'
        f'{result.stdout[-2500:]}\n{result.stderr[-4000:]}'
    )
    return result.stdout


def _uv(args: Sequence[str], *, input_text: str | None = None) -> str:
    """Run a uv command and return stdout, failing loudly with bounded output."""
    return _assert_uv_ok(args, _run_uv(args, input_text=input_text))


def _is_cold_offline_cache_error(stderr: str) -> bool:
    """Return whether uv failed offline solely due to a missing cache entry."""
    lowered = stderr.lower()
    return any(marker in lowered for marker in _COLD_OFFLINE_CACHE_MARKERS)


def _uv_offline_with_fallback(
    prefix: Sequence[str],
    args: Sequence[str],
    *,
    input_text: str | None = None,
) -> str:
    """Try uv with --offline first; retry once online only on cold-cache errors."""
    offline_args = [*prefix, '--offline', *args]
    result = _run_uv(offline_args, input_text=input_text)
    if result.returncode == 0:
        return result.stdout
    if not _is_cold_offline_cache_error(result.stderr):
        return _assert_uv_ok(offline_args, result)
    return _uv([*prefix, *args], input_text=input_text)


def _probe(python: Path, script: str) -> dict[str, Any]:
    """Run a probe script in an isolated interpreter and return its JSON result."""
    result = subprocess.run(  # noqa: S603
        [str(python), '-c', script],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
        check=False,
    )
    assert result.returncode == 0, (
        f'probe failed in {python} with {result.returncode}:\n'
        f'{result.stdout[-2500:]}\n{result.stderr[-6000:]}'
    )
    for line in reversed(result.stdout.splitlines()):
        if line.startswith(RESULT_SENTINEL):
            return json.loads(line[len(RESULT_SENTINEL) :])
    raise AssertionError(f'probe produced no result sentinel:\n{result.stdout[-2500:]}')


def _venv_python(venv_dir: Path) -> Path:
    candidates = (
        venv_dir / 'bin' / 'python',
        venv_dir / 'Scripts' / 'python.exe',
    )
    for candidate in candidates:
        if candidate.exists():
            return candidate
    raise AssertionError(f'no interpreter found in {venv_dir}')


def _create_venv(base_dir: Path, name: str) -> Path:
    venv_dir = base_dir / name
    _uv(['venv', '--python', PYTHON, str(venv_dir)])
    return _venv_python(venv_dir)


def _install(
    venv_python: Path,
    requirements: Sequence[str],
    *,
    wheel: Path | None = None,
    no_deps: bool = True,
    constraints: Path | None = None,
) -> None:
    prefix = ('pip', 'install')
    base_args = ['--python', str(venv_python)]
    constraint_args = (
        ['--constraint', str(constraints)] if constraints is not None else []
    )
    if wheel is not None:
        _uv_offline_with_fallback(
            prefix,
            [*base_args, *(['--no-deps'] if no_deps else constraint_args), str(wheel)],
        )
    if requirements:
        _uv_offline_with_fallback(prefix, [*base_args, *constraint_args, *requirements])


@pytest.fixture(scope='module')
def constraints_file(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp('constraints') / 'constraints.txt'
    lockfile = REPO_ROOT / 'uv.lock'
    if lockfile.is_file():
        _uv([
            'export',
            '--frozen',
            '--all-groups',
            '--no-hashes',
            '--no-emit-project',
            '--no-annotate',
            '-o',
            str(path),
        ])
    else:
        stdout = _uv(['pip', 'freeze', '--python', PYTHON])
        lines: list[str] = []
        for line in stdout.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith(('#', '-e ')):
                continue
            if ' @ ' in stripped:
                continue
            if not stripped.startswith('-') and _requirement_name(stripped) == 'airsql':
                continue
            lines.append(stripped)
        path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return path


@pytest.fixture(scope='module')
def project_metadata() -> dict[str, Any]:
    with (REPO_ROOT / 'pyproject.toml').open('rb') as handle:
        return tomllib.load(handle)['project']


@pytest.fixture(scope='module')
def wheel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out_dir = tmp_path_factory.mktemp('wheel')
    _uv(['build', '--wheel', '--out-dir', str(out_dir)])
    wheels = sorted(out_dir.glob('airsql-*.whl'))
    assert len(wheels) == 1, wheels
    return wheels[0]


@pytest.fixture(scope='module')
def wheel_metadata(wheel: Path) -> Message:
    with zipfile.ZipFile(wheel) as archive:
        metadata_files = [
            name for name in archive.namelist() if name.endswith('.dist-info/METADATA')
        ]
        assert len(metadata_files) == 1, metadata_files
        return Parser().parsestr(archive.read(metadata_files[0]).decode('utf-8'))


@pytest.fixture(scope='module')
def venv_core(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-core'), 'core')
    _install(venv_python, CORE_DEPENDENCIES, wheel=wheel, constraints=constraints_file)
    return venv_python


@pytest.fixture(scope='module')
def venv_postgres(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-pg'), 'postgres')
    _install(
        venv_python,
        [*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['postgres']],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_postgres_dataframe(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    """Separate postgres+dataframe venv so the single-provider venv stays clean."""
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-pg-df'), 'postgres')
    _install(
        venv_python,
        [
            *CORE_DEPENDENCIES,
            *OPTIONAL_EXTRAS['postgres'],
            *OPTIONAL_EXTRAS['dataframe'],
        ],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_bigquery(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-bq'), 'bigquery')
    _install(
        venv_python,
        [*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['bigquery']],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_analysis(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-analysis'), 'analysis')
    _install(
        venv_python,
        [*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['analysis']],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_trino(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-trino'), 'trino')
    _install(
        venv_python,
        [*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['trino']],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_duckdb(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-duckdb'), 'duckdb')
    _install(
        venv_python,
        [*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['duckdb']],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_datafusion(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-datafusion'), 'datafusion')
    _install(
        venv_python,
        [*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['datafusion']],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_polars(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-polars'), 'polars')
    _install(
        venv_python,
        [*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['polars']],
        wheel=wheel,
        constraints=constraints_file,
    )
    return venv_python


@pytest.fixture(scope='module')
def venv_default(
    wheel: Path,
    constraints_file: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    venv_python = _create_venv(tmp_path_factory.mktemp('venv-default'), 'default')
    _install(
        venv_python,
        (),
        wheel=wheel,
        no_deps=False,
        constraints=constraints_file,
    )
    return venv_python


class TestExtrasRegistry:
    """Verify the extras registry and pyproject.toml stay in lockstep."""

    def test_core_dependencies_are_minimal(self) -> None:
        assert _names(CORE_DEPENDENCIES) == {
            'apache-airflow-providers-common-sql',
            'pydantic',
            'minijinja',
        }
        for placeholder in (
            'duckdb',
            'trino',
            'apache-airflow-providers-trino',
            'polars',
            'ingestr',
            'dbt-fusion',
            'dbt_fusion',
        ):
            assert placeholder not in _names(CORE_DEPENDENCIES), placeholder

    def test_pyproject_dependencies_match_core_plus_compatibility_defaults(
        self, project_metadata: Mapping[str, Any]
    ) -> None:
        dependencies = list(project_metadata['dependencies'])
        for requirement in CORE_DEPENDENCIES:
            assert requirement in dependencies, requirement
        declared = _names(dependencies)
        assert _names(CORE_DEPENDENCIES) <= declared
        assert declared >= _COMPATIBILITY_DEFAULTS
        expected = _names([*CORE_DEPENDENCIES, *OPTIONAL_EXTRAS['all']])
        expected -= _names(OPTIONAL_EXTRAS['openlineage'])
        expected -= _names(OPTIONAL_EXTRAS['analysis'])
        expected -= _names(OPTIONAL_EXTRAS['trino'])
        expected -= _names(OPTIONAL_EXTRAS['duckdb'])
        expected -= _names(OPTIONAL_EXTRAS['datafusion'])
        expected -= _names(OPTIONAL_EXTRAS['polars'])
        assert declared == expected

    def test_pyproject_optional_dependencies_match_registry(
        self, project_metadata: Mapping[str, Any]
    ) -> None:
        declared = {
            extra: list(requirements)
            for extra, requirements in project_metadata['optional-dependencies'].items()
        }
        expected = {
            extra: list(requirements) for extra, requirements in OPTIONAL_EXTRAS.items()
        }
        assert declared == expected

    def test_extra_aliases_and_union_are_consistent(self) -> None:
        assert EXTRA_ALIASES == {'google': 'bigquery', 'pandas': 'dataframe'}
        assert OPTIONAL_EXTRAS['google'] == OPTIONAL_EXTRAS['bigquery']
        assert OPTIONAL_EXTRAS['pandas'] == OPTIONAL_EXTRAS['dataframe']
        deduplicated = tuple(
            dict.fromkeys(
                dependency
                for requirements in CANONICAL_EXTRAS.values()
                for dependency in requirements
            )
        )
        assert OPTIONAL_EXTRAS['all'] == deduplicated
        assert set(OPTIONAL_EXTRAS) == {
            'postgres',
            'bigquery',
            'google',
            'dataframe',
            'pandas',
            'openlineage',
            'analysis',
            'trino',
            'duckdb',
            'datafusion',
            'polars',
            'all',
        }


class TestWheelMetadata:
    """Verify the built wheel advertises every extra and requirement."""

    def test_provides_extra_matches_registry(self, wheel_metadata: Message) -> None:
        declared = set(wheel_metadata.get_all('Provides-Extra') or [])
        assert declared == set(OPTIONAL_EXTRAS)

    def test_requires_dist_covers_core_and_every_extra(
        self, wheel_metadata: Message
    ) -> None:
        parsed: set[tuple[str, str]] = set()
        for raw in wheel_metadata.get_all('Requires-Dist') or []:
            spec, _, marker = raw.partition(';')
            normalized_marker = _squash(marker).replace('"', "'").lower()
            parsed.add((_squash(spec), normalized_marker))

        for requirement in CORE_DEPENDENCIES:
            assert (_squash(requirement), '') in parsed, requirement
        for extra, extra_requirements in OPTIONAL_EXTRAS.items():
            for requirement in extra_requirements:
                key = (_squash(requirement), f"extra=='{extra}'")
                assert key in parsed, f'{requirement} missing for {extra}'
        known_markers = {f"extra=='{extra}'" for extra in OPTIONAL_EXTRAS}
        assert {marker for _, marker in parsed if marker} <= known_markers


class TestOfflineDependencyResolution:
    """Verify optional extras resolve in isolation without network access."""

    @staticmethod
    def _resolve(extras: Sequence[str], *, constraints: Path) -> set[str]:
        requirements = list(CORE_DEPENDENCIES)
        for extra in extras:
            requirements.extend(OPTIONAL_EXTRAS[extra])
        # ``--python`` keeps the resolver on this interpreter's metadata; without it
        # uv needs cross-version data that the offline cache does not carry.
        stdout = _uv_offline_with_fallback(
            ('pip', 'compile'),
            [
                '--python',
                PYTHON,
                '--constraint',
                str(constraints),
                '--no-header',
                '--no-annotate',
                '-',
            ],
            input_text='\n'.join(requirements),
        )
        names: set[str] = set()
        for line in stdout.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith('#'):
                continue
            names.add(_requirement_name(stripped))
        return names

    @pytest.mark.parametrize(
        ('extras', 'present', 'absent'),
        [
            pytest.param(
                (),
                frozenset(),
                _POSTGRES_PACKAGES
                | _BIGQUERY_PACKAGES
                | _DATAFRAME_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core',
            ),
            pytest.param(
                ('postgres',),
                _POSTGRES_REQUIRED,
                _BIGQUERY_PACKAGES
                | _DATAFRAME_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core+postgres',
            ),
            pytest.param(
                ('dataframe',),
                _DATAFRAME_PACKAGES,
                _POSTGRES_PACKAGES
                | _BIGQUERY_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core+dataframe',
            ),
            pytest.param(
                ('postgres', 'dataframe'),
                frozenset({
                    'apache-airflow-providers-postgres',
                    'psycopg',
                    'pandas',
                    'pyarrow',
                }),
                _BIGQUERY_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core+postgres+dataframe',
            ),
            pytest.param(
                ('bigquery',),
                frozenset({
                    'apache-airflow-providers-google',
                    'google-cloud-bigquery',
                    'db-dtypes',
                }),
                _POSTGRES_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core+bigquery',
            ),
            pytest.param(
                ('analysis',),
                _ANALYSIS_PACKAGES,
                _POSTGRES_PACKAGES
                | _BIGQUERY_PACKAGES
                | _DATAFRAME_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core+analysis',
            ),
            pytest.param(
                ('trino',),
                _TRINO_PACKAGES,
                _POSTGRES_PACKAGES
                | _BIGQUERY_PACKAGES
                | {'pyarrow'}
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core+trino',
            ),
            pytest.param(
                ('duckdb',),
                _DUCKDB_PACKAGES,
                _POSTGRES_PACKAGES
                | _BIGQUERY_PACKAGES
                | _DATAFRAME_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DATAFUSION_PACKAGES
                | _POLARS_PACKAGES,
                id='core+duckdb',
            ),
            pytest.param(
                ('datafusion',),
                _DATAFUSION_PACKAGES | {'pyarrow'},
                _POSTGRES_PACKAGES
                | _BIGQUERY_PACKAGES
                | {'pandas'}
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _POLARS_PACKAGES,
                id='core+datafusion',
            ),
            pytest.param(
                ('polars',),
                _POLARS_PACKAGES,
                _POSTGRES_PACKAGES
                | _BIGQUERY_PACKAGES
                | _DATAFRAME_PACKAGES
                | _OPENLINEAGE_PACKAGES
                | _ANALYSIS_PACKAGES
                | _TRINO_PACKAGES
                | _DUCKDB_PACKAGES
                | _DATAFUSION_PACKAGES,
                id='core+polars',
            ),
        ],
    )
    def test_extras_resolve_offline_without_pulling_siblings(
        self,
        extras: Sequence[str],
        present: frozenset[str],
        absent: frozenset[str],
        constraints_file: Path,
    ) -> None:
        resolved = self._resolve(extras, constraints=constraints_file)
        missing = present - resolved
        leaked = absent & resolved
        assert not missing, f'missing from {list(extras)} resolution: {sorted(missing)}'
        assert not leaked, f'leaked into {list(extras)} resolution: {sorted(leaked)}'


class TestUvOfflineFallback:
    """Verify offline-first uv execution falls back online only on cold caches."""

    def test_warm_cache_succeeds_offline_without_retry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[tuple[list[str], str | None]] = []

        def fake_run_uv(
            args: Sequence[str], *, input_text: str | None = None
        ) -> subprocess.CompletedProcess[str]:
            calls.append((list(args), input_text))
            return subprocess.CompletedProcess(
                args=['uv', *args], returncode=0, stdout='ok\n', stderr=''
            )

        monkeypatch.setattr(sys.modules[__name__], '_run_uv', fake_run_uv)
        output = _uv_offline_with_fallback(
            ('pip', 'compile'),
            ['--constraint', 'constraints.txt', '-'],
            input_text='minijinja>=3.1.0',
        )
        assert output == 'ok\n'
        assert calls == [
            (
                ['pip', 'compile', '--offline', '--constraint', 'constraints.txt', '-'],
                'minijinja>=3.1.0',
            )
        ]

    @pytest.mark.parametrize(
        'stderr',
        [
            'minijinja==3.1.0 needs to be downloaded from a registry',
            'error: network was disabled',
            "cause: Network connectivity is disabled, but the requested data wasn't found in the cache",
        ],
    )
    def test_cold_cache_retries_once_online_preserving_args_and_input(
        self, monkeypatch: pytest.MonkeyPatch, stderr: str
    ) -> None:
        calls: list[tuple[list[str], str | None]] = []
        responses = [
            subprocess.CompletedProcess(
                args=['uv'], returncode=2, stdout='', stderr=stderr
            ),
            subprocess.CompletedProcess(
                args=['uv'], returncode=0, stdout='resolved\n', stderr=''
            ),
        ]

        def fake_run_uv(
            args: Sequence[str], *, input_text: str | None = None
        ) -> subprocess.CompletedProcess[str]:
            calls.append((list(args), input_text))
            return responses[len(calls) - 1]

        monkeypatch.setattr(sys.modules[__name__], '_run_uv', fake_run_uv)
        output = _uv_offline_with_fallback(
            ('pip', 'compile'),
            ['--constraint', 'constraints.txt', '-'],
            input_text='minijinja>=3.1.0',
        )
        assert output == 'resolved\n'
        assert calls == [
            (
                ['pip', 'compile', '--offline', '--constraint', 'constraints.txt', '-'],
                'minijinja>=3.1.0',
            ),
            (
                ['pip', 'compile', '--constraint', 'constraints.txt', '-'],
                'minijinja>=3.1.0',
            ),
        ]

    def test_unrelated_offline_error_fails_without_retry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[tuple[list[str], str | None]] = []

        def fake_run_uv(
            args: Sequence[str], *, input_text: str | None = None
        ) -> subprocess.CompletedProcess[str]:
            calls.append((list(args), input_text))
            return subprocess.CompletedProcess(
                args=['uv', *args],
                returncode=1,
                stdout='',
                stderr='error: No solution found when resolving dependencies',
            )

        monkeypatch.setattr(sys.modules[__name__], '_run_uv', fake_run_uv)
        with pytest.raises(AssertionError, match='No solution found'):
            _uv_offline_with_fallback(
                ('pip', 'compile'),
                ['--constraint', 'constraints.txt', '-'],
                input_text='minijinja>=3.1.0',
            )
        assert len(calls) == 1
        assert '--offline' in calls[0][0]

    def test_online_retry_failure_raises_after_two_calls(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[tuple[list[str], str | None]] = []
        responses = [
            subprocess.CompletedProcess(
                args=['uv'],
                returncode=2,
                stdout='',
                stderr='network was disabled',
            ),
            subprocess.CompletedProcess(
                args=['uv'],
                returncode=1,
                stdout='',
                stderr='error: registry unreachable',
            ),
        ]

        def fake_run_uv(
            args: Sequence[str], *, input_text: str | None = None
        ) -> subprocess.CompletedProcess[str]:
            calls.append((list(args), input_text))
            return responses[len(calls) - 1]

        monkeypatch.setattr(sys.modules[__name__], '_run_uv', fake_run_uv)
        with pytest.raises(AssertionError, match='registry unreachable'):
            _uv_offline_with_fallback(
                ('pip', 'install'),
                ['--python', 'python3', '--constraint', 'constraints.txt', 'pkg'],
            )
        assert len(calls) == 2
        assert '--offline' in calls[0][0]
        assert '--offline' not in calls[1][0]


class TestCleanWheelCoreInstall:
    """Verify a core-only wheel install imports everything and guides users."""

    def test_core_install_lazy_imports_and_missing_extra_guidance(
        self, venv_core: Path
    ) -> None:
        payload = _probe(venv_core, _CORE_PROBE)
        assert payload['absent'] == list(_CORE_PROBE_ABSENT)
        assert payload['modules'] == list(_CORE_PROBE_MODULES)
        assert payload['tasks'] == list(_CORE_PROBE_TASKS)
        assert payload['definitions'] == list(_CORE_PROBE_DEFINITIONS)
        assert payload['errors'] == [list(entry) for entry in _CORE_PROBE_ERRORS]


class TestSingleProviderInstalls:
    """Verify per-provider wheel installs keep sibling providers absent."""

    def test_postgres_extra_install(self, venv_postgres: Path) -> None:
        payload = _probe(venv_postgres, _POSTGRES_PROBE)
        assert payload == {
            'records': [{'id': 1, 'v': 2}],
            'errors': [
                ['read_dataframe', 'dataframe'],
                ['resolve_backend bq', 'bigquery'],
            ],
        }

    def test_postgres_and_dataframe_extra_install(
        self, venv_postgres_dataframe: Path
    ) -> None:
        payload = _probe(venv_postgres_dataframe, _POSTGRES_DATAFRAME_PROBE)
        assert payload == {
            'columns': ['id', 'v'],
            'rows_loaded': 2,
            'rows_extracted': 2,
        }

    def test_bigquery_extra_install(self, venv_bigquery: Path) -> None:
        payload = _probe(venv_bigquery, _BIGQUERY_PROBE)
        assert payload == {
            'backend': 'BigQueryBackend',
            'errors': [['resolve_backend pg', 'postgres']],
        }

    def test_analysis_extra_install(self, venv_analysis: Path) -> None:
        payload = _probe(venv_analysis, _ANALYSIS_PROBE)
        assert payload == {
            'sources': ['raw.orders'],
            'output_columns': ['id', 'amount'],
            'ctes': ['orders'],
            'has_unresolved_stars': False,
            'rewrites': 1,
            'preserved_ctes': ['orders'],
            'lineage': [
                ['amount', 'raw.orders', 'amount'],
                ['id', 'raw.orders', 'id'],
            ],
            'sqlglot_loaded': True,
        }

    def test_trino_extra_install(self, venv_trino: Path) -> None:
        payload = _probe(venv_trino, _TRINO_PROBE)
        assert payload == {
            'backend': 'TrinoBackend',
            'dialect': 'trino',
            'errors': [
                ['resolve_backend pg', 'postgres'],
                ['resolve_backend duck', 'duckdb'],
            ],
        }

    def test_duckdb_extra_install(self, venv_duckdb: Path) -> None:
        payload = _probe(venv_duckdb, _DUCKDB_PROBE)
        assert payload == {
            'backend': 'DuckDBBackend',
            'dialect': 'duckdb',
            'errors': [
                ['resolve_backend pg', 'postgres'],
                ['resolve_backend trino', 'trino'],
            ],
        }

    def test_datafusion_extra_install(self, venv_datafusion: Path) -> None:
        payload = _probe(venv_datafusion, _DATAFUSION_PROBE)
        assert payload == {
            'passed': True,
            'residual_bytes': 0,
            'errors': [['resolve_backend pg', 'postgres']],
        }

    def test_polars_extra_install(self, venv_polars: Path) -> None:
        payload = _probe(venv_polars, _POLARS_PROBE)
        assert payload == {
            'columns': ['id', 'v'],
            'height': 2,
            'xcom_blocked': True,
            'errors': [['resolve_backend pg', 'postgres']],
        }

    def test_default_install_keeps_compatibility_dependencies(
        self, venv_default: Path
    ) -> None:
        payload = _probe(venv_default, _DEFAULT_PROBE)
        assert payload == dict.fromkeys(_DEFAULT_PROBE_MODULES, True)


class TestLazyImportBlockers:
    """Verify runtime absence of a single optional package yields guidance."""

    def test_read_dataframe_requires_pandas(self) -> None:
        payload = _probe(Path(PYTHON), _BLOCKED_PANDAS_PROBE)
        assert payload['extra'] == 'dataframe'
        assert payload['package'] == 'pandas'
        assert 'airsql[dataframe]' in payload['message']

    def test_read_dataframe_requires_db_dtypes(self) -> None:
        payload = _probe(Path(PYTHON), _BLOCKED_DB_DTYPES_PROBE)
        assert payload['extra'] == 'bigquery'
        assert payload['package'] == 'db-dtypes'
        assert 'db-dtypes' in payload['message']

    def test_analysis_requires_sqlglot(self) -> None:
        payload = _probe(Path(PYTHON), _BLOCKED_SQLGLOT_PROBE)
        assert payload['extra'] == 'analysis'
        assert payload['package'] == 'sqlglot'
        assert 'airsql[analysis]' in payload['message']

    def test_trino_requires_provider(self) -> None:
        payload = _probe(Path(PYTHON), _BLOCKED_TRINO_PROBE)
        assert payload['extra'] == 'trino'
        assert payload['package'] == 'apache-airflow-providers-trino'
        assert 'airsql[trino]' in payload['message']

    def test_duckdb_requires_package(self) -> None:
        payload = _probe(Path(PYTHON), _BLOCKED_DUCKDB_PROBE)
        assert payload['extra'] == 'duckdb'
        assert payload['package'] == 'duckdb'
        assert 'airsql[duckdb]' in payload['message']

    def test_datafusion_requires_package(self) -> None:
        payload = _probe(Path(PYTHON), _BLOCKED_DATAFUSION_PROBE)
        assert payload['extra'] == 'datafusion'
        assert payload['package'] == 'datafusion'
        assert 'airsql[datafusion]' in payload['message']

    def test_polars_requires_package(self) -> None:
        payload = _probe(Path(PYTHON), _BLOCKED_POLARS_PROBE)
        assert payload['extra'] == 'polars'
        assert payload['package'] == 'polars'
        assert 'airsql[polars]' in payload['message']


_CORE_PROBE_ABSENT = (
    'psycopg',
    'pandas',
    'pyarrow',
    'db_dtypes',
    'airflow.providers.postgres',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'openlineage',
    'sqlglot',
    'trino',
    'airflow.providers.trino',
    'duckdb',
    'datafusion',
    'polars',
)
_CORE_PROBE_MODULES = (
    'airsql',
    'airsql._dataframe',
    'airsql._file_checks',
    'airsql.analysis',
    'airsql.checks',
    'airsql.operators',
    'airsql.decorators',
    'airsql.definition',
    'airsql.sensors',
    'airsql.sensors.postgres',
    'airsql.sensors.bigquery',
    'airsql.transfers',
    'airsql.transfers._common',
    'airsql.transfers._pg_copy',
    'airsql.transfers.bigquery_ops',
    'airsql.transfers.bigquery_postgres',
    'airsql.transfers.gcs_postgres',
    'airsql.transfers.postgres_bigquery',
    'airsql.transfers.postgres_gcs',
    'airsql.transfers.multi',
    'airsql.utils',
    'airsql.backends',
    'airsql.backends.postgres',
    'airsql.backends.bigquery',
    'airsql.backends.trino',
    'airsql.backends.duckdb',
    'airsql.planner',
    'airsql.planner.dialect',
    'airsql.planner.pushdown',
    'airsql.planner.cross_engine',
    'airsql.planner.trino_catalog',
    'airsql.planner.local_duckdb',
)
_CORE_PROBE_TASKS = (
    'q',
    'm',
    'd',
    'r',
    's',
    'c',
    'query_op',
    'pg_s',
    'bq_s',
    'bq_exists',
    'bq_copy',
    'bq_load',
    'gcs_pg',
    'pg_gcs',
    'bq_pg',
    'pg_bq',
    'multi',
)
_CORE_PROBE_DEFINITIONS = (
    '_SQLQueryDecoratedOperator',
    '_SQLMergeDecoratedOperator',
    '_SQLDataFrameDecoratedOperator',
    '_SQLRecordsDecoratedOperator',
    '_SQLScalarDecoratedOperator',
    '_SQLCheckDecoratedOperator',
    'SQLQueryOperator',
)
_CORE_PROBE_ERRORS = (
    (
        'resolve_backend pg',
        'postgres',
        'apache-airflow-providers-postgres',
    ),
    ('resolve_backend bq', 'bigquery', 'apache-airflow-providers-google'),
    ('resolve_backend trino', 'trino', 'apache-airflow-providers-trino'),
    ('resolve_backend duckdb', 'duckdb', 'duckdb'),
    (
        'PostgresSqlSensor._get_hook',
        'postgres',
        'apache-airflow-providers-postgres',
    ),
    ('BigQuerySqlSensor._get_hook', 'bigquery', 'apache-airflow-providers-google'),
    (
        'BigQueryTableExistenceSensor.poke',
        'bigquery',
        'apache-airflow-providers-google',
    ),
    ('DataFrameLoadOperator._resolve_dataframe', 'dataframe', 'pandas'),
    ('normalize_dataframe_dtypes', 'dataframe', 'pandas'),
    (
        'BigQueryCopyTableOperator.execute',
        'bigquery',
        'apache-airflow-providers-google',
    ),
    ('GCSToPostgresOperator.execute', 'postgres', 'apache-airflow-providers-postgres'),
    ('airsql.analysis.analyze_sql', 'analysis', 'sqlglot'),
    ('airsql.planner.dialect.guard_dialect_translation', 'analysis', 'sqlglot'),
    ('airsql.planner.pushdown.optimize_query_pushdown', 'analysis', 'sqlglot'),
    ('airsql.planner.cross_engine.plan_cross_engine_sql', 'analysis', 'sqlglot'),
    ('SQLCheckOperator file check', 'datafusion', 'datafusion'),
    ('SQLDataFrameOperator polars', 'polars', 'polars'),
)
_DEFAULT_PROBE_MODULES = (
    'airflow.providers.postgres',
    'airflow.providers.google',
    'psycopg',
    'pandas',
    'pyarrow',
    'db_dtypes',
    'sqlalchemy',
)

_CORE_PROBE = """
import importlib
import importlib.util
import json
from datetime import UTC, datetime

ABSENT = (
    'psycopg',
    'pandas',
    'pyarrow',
    'db_dtypes',
    'airflow.providers.postgres',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'openlineage',
    'sqlglot',
    'trino',
    'airflow.providers.trino',
    'duckdb',
    'datafusion',
    'polars',
)
MODULES = (
    'airsql',
    'airsql._dataframe',
    'airsql._file_checks',
    'airsql.analysis',
    'airsql.checks',
    'airsql.operators',
    'airsql.decorators',
    'airsql.definition',
    'airsql.sensors',
    'airsql.sensors.postgres',
    'airsql.sensors.bigquery',
    'airsql.transfers',
    'airsql.transfers._common',
    'airsql.transfers._pg_copy',
    'airsql.transfers.bigquery_ops',
    'airsql.transfers.bigquery_postgres',
    'airsql.transfers.gcs_postgres',
    'airsql.transfers.postgres_bigquery',
    'airsql.transfers.postgres_gcs',
    'airsql.transfers.multi',
    'airsql.utils',
    'airsql.backends',
    'airsql.backends.postgres',
    'airsql.backends.bigquery',
    'airsql.backends.trino',
    'airsql.backends.duckdb',
    'airsql.planner',
    'airsql.planner.dialect',
    'airsql.planner.pushdown',
    'airsql.planner.cross_engine',
    'airsql.planner.trino_catalog',
    'airsql.planner.local_duckdb',
)

for name in ABSENT:
    assert importlib.util.find_spec(name) is None, name

for name in MODULES:
    importlib.import_module(name)

from airflow.sdk import DAG
from airflow.sdk.bases.hook import BaseHook

from airsql._dataframe import read_backend_dataframe
from airsql._extras import MissingExtraError
from airsql._lineage import build_openlineage_facets
from airsql.analysis import analyze_sql
from airsql.backends import normalize_dataframe_dtypes, resolve_backend
from airsql.checks import FileCheckPolicy
from airsql.decorators import sql
from airsql.operators import (
    DataFrameLoadOperator,
    SQLCheckOperator,
    SQLDataFrameOperator,
    SQLQueryOperator,
)
from airsql.planner.cross_engine import CrossEnginePlanRequest, plan_cross_engine_sql
from airsql.planner.dialect import guard_dialect_translation
from airsql.planner.pushdown import optimize_query_pushdown
from airsql.sensors.bigquery import BigQuerySqlSensor, BigQueryTableExistenceSensor
from airsql.sensors.postgres import PostgresSqlSensor
from airsql.table import Table
from airsql.transfers import (
    BigQueryCopyTableOperator,
    BigQueryLoadRecordsOperator,
    BigQueryToPostgresOperator,
    GCSToPostgresOperator,
    MultiTransferOperator,
    PostgresToBigQueryOperator,
    PostgresToGCSOperator,
)
from airsql.utils import DataValidator

dst = Table(conn_id='pg_conn', table_name='public.dst', db_type='postgres')
src = Table(conn_id='pg_conn', table_name='public.src', db_type='postgres')


def _op(arg):
    return arg.operator


definitions = []
with DAG('modular_extras_probe', schedule=None, start_date=datetime(2026, 1, 1, tzinfo=UTC)):

    @sql.query(output_table=dst, source_conn='pg_conn', source_table=src)
    def q() -> str:
        return 'SELECT 1 AS id'

    @sql.merge(output_table=dst, conflict_columns=['id'], source_conn='pg_conn')
    def m() -> str:
        return 'SELECT 1 AS id'

    @sql.dataframe(source_conn='pg_conn')
    def d() -> str:
        return 'SELECT 1'

    @sql.records(source_conn='pg_conn')
    def r() -> str:
        return 'SELECT 1'

    @sql.scalar(source_conn='pg_conn')
    def s() -> str:
        return 'SELECT 1'

    @sql.check(conn_id='pg_conn')
    def c() -> str:
        return 'SELECT 1'

    decorated = [_op(f()) for f in (q, m, d, r, s, c)]
    query_op = SQLQueryOperator(
        task_id='query_op',
        sql='SELECT 1',
        output_table=dst,
        source_conn='pg_conn',
    )
    tasks = [
        *decorated,
        query_op,
        PostgresSqlSensor(task_id='pg_s', conn_id='pg_conn', sql='SELECT 1'),
        BigQuerySqlSensor(task_id='bq_s', conn_id='bq_conn', sql='SELECT 1'),
        BigQueryTableExistenceSensor(task_id='bq_exists', table='proj.ds.tbl'),
        BigQueryCopyTableOperator(
            task_id='bq_copy',
            source_tables='proj.ds.a',
            destination_table='proj.ds.b',
        ),
        BigQueryLoadRecordsOperator(
            task_id='bq_load',
            destination_table='proj.ds.b',
            records=[{'id': 1}],
        ),
        GCSToPostgresOperator(
            task_id='gcs_pg',
            target_table_name='public.dst',
            bucket_name='bkt',
            object_name='o.parquet',
            postgres_conn_id='pg_conn',
        ),
        PostgresToGCSOperator(
            task_id='pg_gcs',
            postgres_conn_id='pg_conn',
            sql='SELECT 1',
            bucket_name='bkt',
            object_name='o.csv',
        ),
        BigQueryToPostgresOperator(
            task_id='bq_pg',
            source_project_dataset_table='proj.ds.dst',
            postgres_conn_id='pg_conn',
            destination_table='public.dst',
            gcs_bucket='bkt',
        ),
        PostgresToBigQueryOperator(
            task_id='pg_bq',
            postgres_conn_id='pg_conn',
            sql='SELECT 1',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='bkt',
        ),
        MultiTransferOperator(
            task_id='multi',
            transfers=[
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.dst',
                    'bucket_name': 'bkt',
                    'object_name': 'o.parquet',
                    'postgres_conn_id': 'pg_conn',
                }
            ],
        ),
    ]

for op in [*decorated, query_op]:
    definition = op.definition.to_dict()
    assert isinstance(definition, dict) and definition, type(op).__name__
    assert op.inspect_static() is not None, type(op).__name__
    definitions.append(type(op).__name__)

assert build_openlineage_facets([], []) is None


class Rows:
    columns = ('id', 'name')

    def __len__(self):
        return 2


assert DataValidator.validate_row_count(Rows(), min_rows=1).is_valid
assert DataValidator.validate_columns(Rows(), ['id']).is_valid
assert not DataValidator.validate_columns(Rows(), ['missing']).is_valid

native_guard = guard_dialect_translation(
    'SELECT 1/2',
    authored_dialect='postgres',
    execution_dialect='postgres',
)
assert native_guard.preserved_verbatim is True, native_guard
assert native_guard.sql == 'SELECT 1/2', native_guard


class _Conn:
    def __init__(self, conn_type):
        self.conn_type = conn_type


def _patch_conn(conn_type):
    def _get_connection(cls, conn_id):
        return _Conn(conn_type)

    BaseHook.get_connection = classmethod(_get_connection)


captured = []


def _capture(label, expected, fn):
    try:
        fn()
    except MissingExtraError as exc:
        assert isinstance(exc, ImportError), label
        assert exc.extra == expected, (label, exc.extra)
        text = str(exc)
        for token in (
            f'airsql[{expected}]',
            f'uv add "airsql[{expected}]"',
            f'pip install "airsql[{expected}]"',
        ):
            assert token in text, (label, token, text)
        captured.append([label, exc.extra, exc.package])
    else:
        raise AssertionError(f'{label} did not raise MissingExtraError')


_patch_conn('postgres')
_capture('resolve_backend pg', 'postgres', lambda: resolve_backend('pg'))
_patch_conn('google_cloud_platform')
_capture('resolve_backend bq', 'bigquery', lambda: resolve_backend('bq'))
_patch_conn('trino')
_capture('resolve_backend trino', 'trino', lambda: resolve_backend('trino'))
_patch_conn('duckdb')
_capture('resolve_backend duckdb', 'duckdb', lambda: resolve_backend('duckdb'))
_capture(
    'PostgresSqlSensor._get_hook',
    'postgres',
    lambda: PostgresSqlSensor(
        task_id='pg_s_hook', conn_id='pg_conn', sql='SELECT 1'
    )._get_hook(),
)
_capture(
    'BigQuerySqlSensor._get_hook',
    'bigquery',
    lambda: BigQuerySqlSensor(
        task_id='bq_s_hook', conn_id='bq_conn', sql='SELECT 1'
    )._get_hook(),
)
_capture(
    'BigQueryTableExistenceSensor.poke',
    'bigquery',
    lambda: BigQueryTableExistenceSensor(
        task_id='bq_ext_poke', table='proj.ds.tbl'
    ).poke({}),
)
_capture(
    'DataFrameLoadOperator._resolve_dataframe',
    'dataframe',
    lambda: DataFrameLoadOperator(
        task_id='df_load', dataframe=object(), output_table=dst
    )._resolve_dataframe({}),
)
_capture(
    'normalize_dataframe_dtypes',
    'dataframe',
    lambda: normalize_dataframe_dtypes(object()),
)
_capture(
    'BigQueryCopyTableOperator.execute',
    'bigquery',
    lambda: BigQueryCopyTableOperator(
        task_id='bq_copy_exec',
        source_tables='proj.ds.a',
        destination_table='proj.ds.b',
    ).execute({}),
)
_capture(
    'GCSToPostgresOperator.execute',
    'postgres',
    lambda: GCSToPostgresOperator(
        task_id='gcs_pg_exec',
        target_table_name='public.dst',
        bucket_name='bkt',
        object_name='o.parquet',
        postgres_conn_id='pg_conn',
    ).execute({}),
)
_capture(
    'airsql.analysis.analyze_sql',
    'analysis',
    lambda: analyze_sql('SELECT 1', dialect='postgres'),
)
_capture(
    'airsql.planner.dialect.guard_dialect_translation',
    'analysis',
    lambda: guard_dialect_translation(
        'SELECT 1/2',
        authored_dialect='postgres',
        execution_dialect='bigquery',
    ),
)
_capture(
    'airsql.planner.pushdown.optimize_query_pushdown',
    'analysis',
    lambda: optimize_query_pushdown(
        'SELECT id FROM raw.orders',
        dialect='postgres',
    ),
)
_capture(
    'airsql.planner.cross_engine.plan_cross_engine_sql',
    'analysis',
    lambda: plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql='SELECT id FROM public.src',
            sources={'public.src': src},
            execution_engine='postgres',
        )
    ),
)
_capture(
    'SQLCheckOperator file check',
    'datafusion',
    lambda: SQLCheckOperator(
        task_id='file_chk_missing_df',
        sql='SELECT TRUE',
        file_sources={'orders': 'orders.parquet'},
        file_check_policy=FileCheckPolicy(
            allowed_directories=('.',),
            available_os_memory_mb=1024,
        ),
    ).execute({}),
)


class _StubPolarsBackend:
    dialect = 'postgres'

    def read_dataframe(self, sql, *, params=None, df_type='pandas'):
        raise AssertionError('should not execute without polars')


_polars_op = SQLDataFrameOperator(
    task_id='df_polars_missing',
    sql='SELECT 1',
    source_conn='pg_conn',
    df_type='polars',
)
assert _polars_op.df_type == 'polars'
_capture(
    'SQLDataFrameOperator polars',
    'polars',
    lambda: read_backend_dataframe(
        _StubPolarsBackend(), 'SELECT 1', df_type='polars'
    ),
)

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps(
        {
            'absent': list(ABSENT),
            'modules': list(MODULES),
            'tasks': [task.task_id for task in tasks],
            'definitions': definitions,
            'errors': captured,
        }
    )
)
"""

_FAKE_POSTGRES_BACKEND = """
from types import SimpleNamespace

from psycopg.sql import Composable


class _Copy:
    def __init__(self):
        self.written = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def write(self, data):
        self.written.extend(data)


class _Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = None
        self.rowcount = 0
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def execute(self, stmt, params=None):
        text = stmt.as_string(None) if isinstance(stmt, Composable) else str(stmt)
        self.conn.executed.append(text)
        if 'information_schema.tables' in text:
            self._rows = [(False,)]
            self.description = None
        elif 'information_schema.columns' in text:
            self._rows = [('id', 'bigint'), ('v', 'text')]
            self.description = None
        else:
            self._rows = [(1, 2)]
            self.description = [SimpleNamespace(name='id'), SimpleNamespace(name='v')]
        self.rowcount = len(self._rows)

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def copy(self, stmt):
        text = stmt.as_string(None) if isinstance(stmt, Composable) else str(stmt)
        self.conn.copy_statements.append(text)
        self.rowcount = 2
        return _Copy()


class _Conn:
    def __init__(self):
        self.executed = []
        self.copy_statements = []
        self.commits = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def cursor(self):
        return _Cursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        return None

    def close(self):
        return None


class _Hook:
    def __init__(self):
        self.conn = _Conn()

    def get_conn(self):
        return self.conn


class _ConnType:
    def __init__(self, conn_type):
        self.conn_type = conn_type


def _patch_conn(conn_type):
    from airflow.sdk.bases.hook import BaseHook

    BaseHook.get_connection = classmethod(lambda cls, conn_id: _ConnType(conn_type))


def _capture(label, expected, fn):
    from airsql._extras import MissingExtraError

    try:
        fn()
    except MissingExtraError as exc:
        assert exc.extra == expected, (label, exc.extra)
        assert f'airsql[{expected}]' in str(exc), (label, str(exc))
        captured.append([label, exc.extra])
    else:
        raise AssertionError(f'{label} did not raise MissingExtraError')


captured = []
hook = _Hook()
"""

_POSTGRES_PROBE = (
    _FAKE_POSTGRES_BACKEND  # noqa: S608 - static probe text, not user input
    + """
import importlib.util
import json

from airsql.backends import resolve_backend
from airsql.backends.postgres import PostgresBackend

for name in (
    'psycopg',
    'airflow.providers.postgres.hooks.postgres',
):
    assert importlib.util.find_spec(name) is not None, name
for name in (
    'pandas',
    'pyarrow',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'sqlglot',
):
    assert importlib.util.find_spec(name) is None, name

PostgresBackend._get_hook = lambda self: hook
_patch_conn('postgres')
backend = resolve_backend('pg')
assert type(backend).__name__ == 'PostgresBackend', type(backend)
assert backend.dialect == 'postgres'

records = backend.read_records('SELECT id, v FROM public.dst')
assert records == [{'id': 1, 'v': 2}], records
assert backend.read_scalar('SELECT id, v FROM public.dst') == 1
_capture('read_dataframe', 'dataframe', lambda: backend.read_dataframe('SELECT 1'))
_patch_conn('google_cloud_platform')
_capture('resolve_backend bq', 'bigquery', lambda: resolve_backend('bq'))

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps({'records': records, 'errors': captured})
)
"""
)

_POSTGRES_DATAFRAME_PROBE = (
    _FAKE_POSTGRES_BACKEND  # noqa: S608 - static probe text, not user input
    + """
import importlib.util
import json

import pandas as pd

from airsql import modes
from airsql.backends import resolve_backend
from airsql.backends.postgres import PostgresBackend
from airsql.table import Table

for name in ('pandas', 'pyarrow', 'psycopg', 'airflow.providers.postgres'):
    assert importlib.util.find_spec(name) is not None, name
for name in ('airflow.providers.google', 'google.cloud.bigquery'):
    assert importlib.util.find_spec(name) is None, name

PostgresBackend._get_hook = lambda self: hook
_patch_conn('postgres')
backend = resolve_backend('pg')
assert type(backend).__name__ == 'PostgresBackend', type(backend)

frame = backend.read_dataframe('SELECT id, v FROM public.dst')
assert isinstance(frame, pd.DataFrame), type(frame)
assert list(frame.columns) == ['id', 'v'], list(frame.columns)
assert len(frame) == 1, len(frame)

target = Table(conn_id='pg_conn', table_name='public.dst', db_type='postgres')
summary = backend.write_dataframe(
    pd.DataFrame({'id': [1, 2], 'v': ['a', 'b']}), target, modes.Append()
)
assert summary.rows_loaded == 2, summary
assert summary.rows_extracted == 2, summary
assert len(hook.conn.copy_statements) == 1, hook.conn.copy_statements
assert 'COPY' in hook.conn.copy_statements[0], hook.conn.copy_statements
assert any(
    sql.startswith('CREATE TABLE') for sql in hook.conn.executed
), hook.conn.executed

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps(
        {
            'columns': list(frame.columns),
            'rows_loaded': summary.rows_loaded,
            'rows_extracted': summary.rows_extracted,
        }
    )
)
"""
)

_BIGQUERY_PROBE = """
import importlib.util
import json

from airflow.sdk.bases.hook import BaseHook

from airsql._extras import MissingExtraError
from airsql.backends import resolve_backend

for name in (
    'airflow.providers.google.cloud.hooks.bigquery',
    'google.cloud.bigquery',
):
    assert importlib.util.find_spec(name) is not None, name
for name in ('airflow.providers.postgres', 'psycopg', 'sqlglot'):
    assert importlib.util.find_spec(name) is None, name


class _ConnType:
    def __init__(self, conn_type):
        self.conn_type = conn_type


def _patch_conn(conn_type):
    BaseHook.get_connection = classmethod(lambda cls, conn_id: _ConnType(conn_type))


errors = []
_patch_conn('google_cloud_platform')
backend = resolve_backend('bq')
assert type(backend).__name__ == 'BigQueryBackend', type(backend)
assert backend.dialect == 'bigquery'

_patch_conn('postgres')
try:
    resolve_backend('pg')
except MissingExtraError as exc:
    assert exc.extra == 'postgres', exc.extra
    assert 'airsql[postgres]' in str(exc), str(exc)
    errors.append(['resolve_backend pg', exc.extra])
else:
    raise AssertionError('resolve_backend pg did not raise MissingExtraError')

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps({'backend': type(backend).__name__, 'errors': errors})
)
"""

_DEFAULT_PROBE = """
import importlib.util
import json

MODULES = (
    'airflow.providers.postgres',
    'airflow.providers.google',
    'psycopg',
    'pandas',
    'pyarrow',
    'db_dtypes',
    'sqlalchemy',
)
found = {name: importlib.util.find_spec(name) is not None for name in MODULES}
assert all(found.values()), found
for absent_name in ('sqlglot', 'trino', 'airflow.providers.trino', 'duckdb', 'datafusion'):
    assert importlib.util.find_spec(absent_name) is None, absent_name
print('__AIRSQL_PROBE_RESULT__' + json.dumps(found))
"""

_TRINO_PROBE = """
import importlib.util
import json

from airflow.sdk.bases.hook import BaseHook

from airsql._extras import MissingExtraError
from airsql.backends import resolve_backend

for name in (
    'airflow.providers.trino.hooks.trino',
    'trino',
):
    assert importlib.util.find_spec(name) is not None, name
for name in (
    'pyarrow',
    'psycopg',
    'airflow.providers.postgres',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'openlineage',
    'sqlglot',
    'duckdb',
    'datafusion',
):
    assert importlib.util.find_spec(name) is None, name


class _ConnType:
    def __init__(self, conn_type):
        self.conn_type = conn_type


def _patch_conn(conn_type):
    BaseHook.get_connection = classmethod(lambda cls, conn_id: _ConnType(conn_type))


errors = []
_patch_conn('trino')
backend = resolve_backend('trino_conn')
assert type(backend).__name__ == 'TrinoBackend', type(backend)
assert backend.dialect == 'trino'

for label, conn_id, conn_type, expected_extra in (
    ('resolve_backend pg', 'pg', 'postgres', 'postgres'),
    ('resolve_backend duck', 'duck', 'duckdb', 'duckdb'),
):
    _patch_conn(conn_type)
    try:
        resolve_backend(conn_id)
    except MissingExtraError as exc:
        assert exc.extra == expected_extra, (label, exc.extra)
        assert f'airsql[{expected_extra}]' in str(exc), (label, str(exc))
        errors.append([label, exc.extra])
    else:
        raise AssertionError(f'{label} did not raise MissingExtraError')

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps(
        {'backend': type(backend).__name__, 'dialect': backend.dialect, 'errors': errors}
    )
)
"""

_DUCKDB_PROBE = """
import importlib.util
import json

from airflow.sdk.bases.hook import BaseHook

from airsql._extras import MissingExtraError
from airsql.backends import resolve_backend

assert importlib.util.find_spec('duckdb') is not None
for name in (
    'pandas',
    'pyarrow',
    'psycopg',
    'airflow.providers.postgres',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'openlineage',
    'sqlglot',
    'trino',
    'airflow.providers.trino',
    'datafusion',
):
    assert importlib.util.find_spec(name) is None, name


class _ConnType:
    def __init__(self, conn_type):
        self.conn_type = conn_type


def _patch_conn(conn_type):
    BaseHook.get_connection = classmethod(lambda cls, conn_id: _ConnType(conn_type))


errors = []
_patch_conn('duckdb')
backend = resolve_backend('duck_conn')
assert type(backend).__name__ == 'DuckDBBackend', type(backend)
assert backend.dialect == 'duckdb'

for label, conn_id, conn_type, expected_extra in (
    ('resolve_backend pg', 'pg', 'postgres', 'postgres'),
    ('resolve_backend trino', 'trino', 'trino', 'trino'),
):
    _patch_conn(conn_type)
    try:
        resolve_backend(conn_id)
    except MissingExtraError as exc:
        assert exc.extra == expected_extra, (label, exc.extra)
        assert f'airsql[{expected_extra}]' in str(exc), (label, str(exc))
        errors.append([label, exc.extra])
    else:
        raise AssertionError(f'{label} did not raise MissingExtraError')

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps(
        {'backend': type(backend).__name__, 'dialect': backend.dialect, 'errors': errors}
    )
)
"""

_BLOCKED_PANDAS_PROBE = """
import json
import sys

BLOCKED = ('pandas',)


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in BLOCKED):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)
        return None


sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

from airsql._extras import MissingExtraError
from airsql.backends.bigquery import BigQueryBackend

assert 'pandas' not in sys.modules, 'pandas imported while importing airsql'
backend = BigQueryBackend('bq_conn')
try:
    backend.read_dataframe('SELECT 1')
except MissingExtraError as exc:
    assert exc.extra == 'dataframe', exc.extra
    assert 'airsql[dataframe]' in str(exc), str(exc)
    payload = {'extra': exc.extra, 'package': exc.package, 'message': str(exc)}
else:
    raise AssertionError('read_dataframe did not raise MissingExtraError')
assert 'pandas' not in sys.modules
print('__AIRSQL_PROBE_RESULT__' + json.dumps(payload))
"""

_BLOCKED_DB_DTYPES_PROBE = """
import json
import sys

BLOCKED = ('db_dtypes',)


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in BLOCKED):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)
        return None


sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

import pandas  # noqa: F401
import pyarrow  # noqa: F401

from airsql._extras import MissingExtraError
from airsql.backends.bigquery import BigQueryBackend

for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

assert 'db_dtypes' not in sys.modules
backend = BigQueryBackend('bq_conn')
try:
    backend.read_dataframe('SELECT 1')
except MissingExtraError as exc:
    assert exc.extra == 'bigquery', exc.extra
    assert 'db-dtypes' in str(exc), str(exc)
    payload = {'extra': exc.extra, 'package': exc.package, 'message': str(exc)}
else:
    raise AssertionError('read_dataframe did not raise MissingExtraError')
print('__AIRSQL_PROBE_RESULT__' + json.dumps(payload))
"""

_ANALYSIS_PROBE = """
import importlib.util
import json
import sys

assert importlib.util.find_spec('sqlglot') is not None, 'sqlglot missing'
for name in (
    'psycopg',
    'pandas',
    'pyarrow',
    'db_dtypes',
    'airflow.providers.postgres',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'openlineage',
):
    assert importlib.util.find_spec(name) is None, name

import airsql  # noqa: F401
import airsql.analysis  # noqa: F401

assert 'sqlglot' not in sys.modules, 'sqlglot imported eagerly'

from airsql.analysis import analyze_sql, extract_column_lineage, rewrite_sql_tables

sql = (
    'WITH orders AS (SELECT id, amount FROM raw.orders) '
    'SELECT * FROM orders'
)
result = analyze_sql(
    sql,
    dialect='postgres',
    schema={'raw.orders': ['id', 'amount']},
)
assert 'sqlglot' in sys.modules, 'sqlglot not imported after analyze_sql'
sources = [source.identifier.qualified_name for source in result.sources]
output_columns = [column.name for column in result.output_columns]
ctes = [cte.name for cte in result.ctes]
assert sources == ['raw.orders'], sources
assert output_columns == ['id', 'amount'], output_columns
assert 'orders' in ctes, ctes
assert not result.has_unresolved_stars, result

rewritten = rewrite_sql_tables(
    sql,
    {'raw.orders': 'prod.orders'},
    dialect='postgres',
)
assert 'prod.orders' in rewritten.rewritten_sql, rewritten.rewritten_sql
assert 'WITH orders AS' in rewritten.rewritten_sql, rewritten.rewritten_sql
assert len(rewritten.rewrites) == 1, rewritten.rewrites
assert 'orders' in rewritten.preserved_ctes, rewritten.preserved_ctes

lineage = extract_column_lineage(
    sql,
    dialect='postgres',
    schema={'raw.orders': ['id', 'amount']},
)
lineage_rows = sorted(
    [edge.output_column, edge.source.qualified_name, edge.source_column]
    for edge in lineage
)
assert lineage_rows == [
    ['amount', 'raw.orders', 'amount'],
    ['id', 'raw.orders', 'id'],
], lineage_rows

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps(
        {
            'sources': sources,
            'output_columns': output_columns,
            'ctes': ctes,
            'has_unresolved_stars': result.has_unresolved_stars,
            'rewrites': len(rewritten.rewrites),
            'preserved_ctes': list(rewritten.preserved_ctes),
            'lineage': lineage_rows,
            'sqlglot_loaded': 'sqlglot' in sys.modules,
        }
    )
)
"""

_BLOCKED_SQLGLOT_PROBE = """
import json
import sys

BLOCKED = ('sqlglot',)


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in BLOCKED):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)
        return None


sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

from airsql._extras import MissingExtraError
from airsql.analysis import analyze_sql

assert 'sqlglot' not in sys.modules, 'sqlglot imported while importing airsql.analysis'
try:
    analyze_sql('SELECT 1', dialect='postgres')
except MissingExtraError as exc:
    assert exc.extra == 'analysis', exc.extra
    assert exc.package == 'sqlglot', exc.package
    assert 'airsql[analysis]' in str(exc), str(exc)
    payload = {'extra': exc.extra, 'package': exc.package, 'message': str(exc)}
else:
    raise AssertionError('analyze_sql did not raise MissingExtraError')
assert 'sqlglot' not in sys.modules
print('__AIRSQL_PROBE_RESULT__' + json.dumps(payload))
"""

_BLOCKED_TRINO_PROBE = """
import json
import sys

BLOCKED = ('airflow.providers.trino', 'trino')


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in BLOCKED):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)
        return None


sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

from airsql._extras import MissingExtraError
from airsql.backends.trino import TrinoBackend

assert 'trino' not in sys.modules, 'trino imported while importing airsql.backends.trino'
assert 'airflow.providers.trino' not in sys.modules
backend = TrinoBackend('trino_conn')
try:
    backend.read_records('SELECT 1')
except MissingExtraError as exc:
    assert exc.extra == 'trino', exc.extra
    assert exc.package == 'apache-airflow-providers-trino', exc.package
    assert 'airsql[trino]' in str(exc), str(exc)
    payload = {'extra': exc.extra, 'package': exc.package, 'message': str(exc)}
else:
    raise AssertionError('TrinoBackend.read_records did not raise MissingExtraError')
assert 'trino' not in sys.modules
print('__AIRSQL_PROBE_RESULT__' + json.dumps(payload))
"""

_BLOCKED_DUCKDB_PROBE = """
import json
import sys
from pathlib import Path

BLOCKED = ('duckdb',)


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in BLOCKED):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)
        return None


sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

from airsql._extras import MissingExtraError
from airsql.backends.duckdb import DuckDBBackend, DuckDBExecutionPolicy

assert 'duckdb' not in sys.modules, 'duckdb imported while importing airsql.backends.duckdb'
backend = DuckDBBackend(
    'duck_conn',
    policy=DuckDBExecutionPolicy(
        allowed_directories=(Path('.'),),
        available_os_memory_mb=1024,
    ),
)
try:
    backend.read_records('SELECT 1')
except MissingExtraError as exc:
    assert exc.extra == 'duckdb', exc.extra
    assert exc.package == 'duckdb', exc.package
    assert 'airsql[duckdb]' in str(exc), str(exc)
    payload = {'extra': exc.extra, 'package': exc.package, 'message': str(exc)}
else:
    raise AssertionError('DuckDBBackend.read_records did not raise MissingExtraError')
assert 'duckdb' not in sys.modules
print('__AIRSQL_PROBE_RESULT__' + json.dumps(payload))
"""

_DATAFUSION_PROBE = """
import importlib.util
import json
import sys
import tempfile
from pathlib import Path

assert importlib.util.find_spec('datafusion') is not None
assert importlib.util.find_spec('pyarrow') is not None
for name in (
    'pandas',
    'psycopg',
    'airflow.providers.postgres',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'openlineage',
    'sqlglot',
    'trino',
    'airflow.providers.trino',
    'duckdb',
):
    assert importlib.util.find_spec(name) is None, name

import airsql  # noqa: F401
import airsql._file_checks  # noqa: F401
import airsql.checks  # noqa: F401
assert 'datafusion' not in sys.modules, 'datafusion imported eagerly'

import pyarrow as pa
import pyarrow.parquet as pq
from airflow.sdk.bases.hook import BaseHook

from airsql._extras import MissingExtraError
from airsql.backends import resolve_backend
from airsql.checks import FileCheckPolicy
from airsql.operators import SQLCheckOperator

with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    parquet_file = root / 'orders.parquet'
    pq.write_table(pa.table({'id': [1, 2], 'amount': [10, 20]}), parquet_file)
    op = SQLCheckOperator(
        task_id='df_probe_chk',
        sql='SELECT COUNT(*) = 2 FROM orders',
        file_sources={'orders': parquet_file},
        file_check_policy=FileCheckPolicy(
            allowed_directories=(root,),
            memory_limit_mb=64,
            max_spill_mb=64,
            threads=1,
            spill_parent_dir=root / '_spill',
            available_os_memory_mb=1024,
        ),
    )
    op.execute({})
    assert op.last_file_check_stats is not None
    residual_bytes = op.last_file_check_stats.residual_spill_bytes
    assert residual_bytes == 0, residual_bytes


class _ConnType:
    def __init__(self, conn_type):
        self.conn_type = conn_type


errors = []
BaseHook.get_connection = classmethod(lambda cls, conn_id: _ConnType('postgres'))
try:
    resolve_backend('pg')
except MissingExtraError as exc:
    assert exc.extra == 'postgres', exc.extra
    assert 'airsql[postgres]' in str(exc), str(exc)
    errors.append(['resolve_backend pg', exc.extra])
else:
    raise AssertionError('resolve_backend pg did not raise MissingExtraError')

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps({'passed': True, 'residual_bytes': residual_bytes, 'errors': errors})
)
"""

_BLOCKED_DATAFUSION_PROBE = """
import json
import sys
from pathlib import Path

BLOCKED = ('datafusion',)


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in BLOCKED):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)
        return None


sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

from airsql._extras import MissingExtraError
from airsql.checks import FileCheckPolicy
from airsql.operators import SQLCheckOperator

assert 'datafusion' not in sys.modules, 'datafusion imported while importing airsql'
op = SQLCheckOperator(
    task_id='df_blocked_chk',
    sql='SELECT TRUE',
    file_sources={'orders': Path('orders.parquet')},
    file_check_policy=FileCheckPolicy(
        allowed_directories=(Path('.'),),
        available_os_memory_mb=1024,
    ),
)
try:
    op.execute({})
except MissingExtraError as exc:
    assert exc.extra == 'datafusion', exc.extra
    assert exc.package == 'datafusion', exc.package
    assert 'airsql[datafusion]' in str(exc), str(exc)
    payload = {'extra': exc.extra, 'package': exc.package, 'message': str(exc)}
else:
    raise AssertionError('SQLCheckOperator file check did not raise MissingExtraError')
assert 'datafusion' not in sys.modules
print('__AIRSQL_PROBE_RESULT__' + json.dumps(payload))
"""

_POLARS_PROBE = """
import importlib.util
import json
import sys

assert importlib.util.find_spec('polars') is not None
for name in (
    'pandas',
    'pyarrow',
    'psycopg',
    'airflow.providers.postgres',
    'airflow.providers.google',
    'google.cloud.bigquery',
    'db_dtypes',
    'openlineage',
    'sqlglot',
    'trino',
    'airflow.providers.trino',
    'duckdb',
    'datafusion',
):
    assert importlib.util.find_spec(name) is None, name

import airsql  # noqa: F401
import airsql._dataframe  # noqa: F401
assert 'polars' not in sys.modules, 'polars imported eagerly'

from airflow.sdk.bases.hook import BaseHook

from airsql._dataframe import guard_polars_xcom_handoff, polars_from_rows
from airsql._extras import MissingExtraError
from airsql.backends import resolve_backend

frame = polars_from_rows(
    [(1, 'a'), (2, None)],
    ['id', 'v'],
    feature='polars extra probe',
)
assert 'polars' in sys.modules
assert 'pandas' not in sys.modules
assert frame.columns == ['id', 'v']
assert frame.height == 2

xcom_blocked = False
try:
    guard_polars_xcom_handoff(frame, do_xcom_push=True, context={'ti': object()})
except TypeError:
    xcom_blocked = True
assert xcom_blocked


class _ConnType:
    def __init__(self, conn_type):
        self.conn_type = conn_type


errors = []
BaseHook.get_connection = classmethod(lambda cls, conn_id: _ConnType('postgres'))
try:
    resolve_backend('pg')
except MissingExtraError as exc:
    assert exc.extra == 'postgres', exc.extra
    assert 'airsql[postgres]' in str(exc), str(exc)
    errors.append(['resolve_backend pg', exc.extra])
else:
    raise AssertionError('resolve_backend pg did not raise MissingExtraError')

print(
    '__AIRSQL_PROBE_RESULT__'
    + json.dumps(
        {
            'columns': list(frame.columns),
            'height': frame.height,
            'xcom_blocked': xcom_blocked,
            'errors': errors,
        }
    )
)
"""

_BLOCKED_POLARS_PROBE = """
import json
import sys

BLOCKED = ('polars',)


class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in BLOCKED):
            raise ModuleNotFoundError(f'blocked for test: {fullname}', name=fullname)
        return None


sys.meta_path.insert(0, _Blocker())
for name in list(sys.modules):
    if any(name == blocked or name.startswith(blocked + '.') for blocked in BLOCKED):
        del sys.modules[name]

import airsql  # noqa: F401
import airsql._dataframe  # noqa: F401
from airsql._dataframe import read_backend_dataframe
from airsql._extras import MissingExtraError
from airsql.operators import SQLDataFrameOperator

op = SQLDataFrameOperator(
    task_id='polars_blocked',
    sql='SELECT 1',
    source_conn='pg_conn',
    df_type='polars',
)
assert op.df_type == 'polars'
assert 'polars' not in sys.modules, 'polars imported while constructing operator'


class _StubBackend:
    dialect = 'postgres'

    def read_dataframe(self, sql, *, params=None, df_type='pandas'):
        raise AssertionError('should not execute without polars')


try:
    read_backend_dataframe(_StubBackend(), 'SELECT 1', df_type='polars')
except MissingExtraError as exc:
    assert exc.extra == 'polars', exc.extra
    assert exc.package == 'polars', exc.package
    assert 'airsql[polars]' in str(exc), str(exc)
    payload = {'extra': exc.extra, 'package': exc.package, 'message': str(exc)}
else:
    raise AssertionError('read_backend_dataframe did not raise MissingExtraError')
assert 'polars' not in sys.modules
print('__AIRSQL_PROBE_RESULT__' + json.dumps(payload))
"""
