"""Provenance, license metadata, and distribution artifact hygiene tests."""

from __future__ import annotations

import re
import shutil
import subprocess
import tarfile
import tomllib
import zipfile
from email.parser import Parser
from pathlib import Path, PurePosixPath

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
NOTICE_FILES = {'LICENSE', 'THIRD_PARTY_NOTICES.md'}
FORBIDDEN_SUFFIXES = {
    '.woff2',
    '.woff',
    '.ttf',
    '.otf',
    '.so',
    '.dll',
    '.dylib',
    '.exe',
    '.bin',
}
FORBIDDEN_SEGMENTS = {
    'ingestr',
    'dbt_fusion',
    'dbt-fusion',
    'sqlglot',
    'vendor',
    'third_party',
}
POLICY_TOKENS = (
    'AirSQL remains MIT-licensed',
    'SQLGlot is MIT-licensed',
    'published APIs',
    'dedicated regression tests',
    'narrow adapter',
    'upstream fix',
    'upstream license headers',
    'upstream `NOTICE` file',
    'Never infer the license',
    'sibling repository',
    'explicit maintainer review',
    'Do not vendor `ingestr` (FSL',
    '`dbt Fusion` (ELv2',
    'third-party product binaries',
)


def _repo_version() -> str:
    with (REPO_ROOT / 'pyproject.toml').open('rb') as handle:
        data = tomllib.load(handle)
    return data['project']['version']


def _assert_no_forbidden_paths(names: list[str], suffixes: set[str]) -> None:
    for name in names:
        path = PurePosixPath(name.lower())
        assert path.suffix not in suffixes, f'forbidden artifact: {name}'
        leaked = set(path.parts) & FORBIDDEN_SEGMENTS
        assert not leaked, f'forbidden vendored path {sorted(leaked)}: {name}'


@pytest.fixture(scope='module')
def built_distributions(
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[Path, Path]:
    uv_bin = shutil.which('uv')
    assert uv_bin is not None, 'uv executable not found on PATH'
    out_dir = tmp_path_factory.mktemp('dist')
    result = subprocess.run(  # noqa: S603
        [uv_bin, 'build', '--out-dir', str(out_dir)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f'uv build failed:\n{result.stdout}\n{result.stderr}'
    version = _repo_version()
    wheels = list(out_dir.glob(f'airsql-{version}-*.whl'))
    sdists = list(out_dir.glob(f'airsql-{version}.tar.gz'))
    assert len(wheels) == 1, wheels
    assert len(sdists) == 1, sdists
    return wheels[0], sdists[0]


def test_pyproject_license_metadata_and_files() -> None:
    with (REPO_ROOT / 'pyproject.toml').open('rb') as handle:
        project = tomllib.load(handle)['project']
    assert project['license'] == 'MIT'
    license_files = project['license-files']
    assert NOTICE_FILES.issubset(license_files)
    for name in license_files:
        assert (REPO_ROOT / name).is_file(), f'missing license file: {name}'


def test_wheel_metadata_and_license_files(built_distributions) -> None:
    wheel_path, _ = built_distributions
    version = _repo_version()
    dist_info = f'airsql-{version}.dist-info'
    with zipfile.ZipFile(wheel_path) as archive:
        raw_metadata = archive.read(f'{dist_info}/METADATA').decode('utf-8')
        metadata = Parser().parsestr(raw_metadata)
        assert metadata['License-Expression'] == 'MIT'
        license_files = {
            value.strip() for value in metadata.get_all('License-File') or []
        }
        assert NOTICE_FILES.issubset(license_files)
        for name in NOTICE_FILES:
            packaged = archive.read(f'{dist_info}/licenses/{name}')
            assert packaged == (REPO_ROOT / name).read_bytes()


def test_wheel_contains_no_unapproved_vendored_or_binary_artifacts(
    built_distributions,
) -> None:
    wheel_path, _ = built_distributions
    version = _repo_version()
    allowed_prefixes = ('airsql/', f'airsql-{version}.dist-info/')
    with zipfile.ZipFile(wheel_path) as archive:
        names = archive.namelist()
    assert names
    for name in names:
        assert name.startswith(allowed_prefixes), name
    _assert_no_forbidden_paths(names, FORBIDDEN_SUFFIXES | {'.whl'})


def test_sdist_metadata_and_license_files(built_distributions) -> None:
    _, sdist_path = built_distributions
    version = _repo_version()
    root = f'airsql-{version}'
    with tarfile.open(sdist_path, mode='r:gz') as archive:
        pkg_info = archive.extractfile(f'{root}/PKG-INFO')
        assert pkg_info is not None
        metadata = Parser().parsestr(pkg_info.read().decode('utf-8'))
        assert metadata['License-Expression'] == 'MIT'
        license_files = {
            value.strip() for value in metadata.get_all('License-File') or []
        }
        assert NOTICE_FILES.issubset(license_files)
        for name in NOTICE_FILES:
            member = archive.extractfile(f'{root}/{name}')
            assert member is not None
            assert member.read() == (REPO_ROOT / name).read_bytes()


def test_sdist_contains_no_docs_fonts_or_unapproved_vendored_artifacts(
    built_distributions,
) -> None:
    _, sdist_path = built_distributions
    version = _repo_version()
    root = f'airsql-{version}'
    with tarfile.open(sdist_path, mode='r:gz') as archive:
        names = archive.getnames()
    assert names
    for name in names:
        assert name == root or name.startswith(f'{root}/'), name
    relatives = [name.removeprefix(f'{root}/') for name in names if name != root]
    for relative in relatives:
        assert PurePosixPath(relative).parts[0] != 'docs', relative
    _assert_no_forbidden_paths(relatives, FORBIDDEN_SUFFIXES)


def test_docs_fonts_have_license_files_and_provenance_entries() -> None:
    notices = (REPO_ROOT / 'THIRD_PARTY_NOTICES.md').read_text(encoding='utf-8')
    fonts_dir = REPO_ROOT / 'docs' / 'assets' / 'fonts'
    font_suffixes = {'.woff2', '.woff', '.ttf', '.otf'}
    font_files = sorted(
        path for path in fonts_dir.iterdir() if path.suffix.lower() in font_suffixes
    )
    assert font_files
    for font in font_files:
        entry = f'docs/assets/fonts/{font.name}'
        assert entry in notices, f'missing font provenance entry: {entry}'
    for license_name in ('LICENSE-Inter.txt', 'LICENSE-JetBrainsMono.txt'):
        assert (fonts_dir / license_name).is_file()
        entry = f'docs/assets/fonts/{license_name}'
        assert entry in notices, f'missing font license entry: {entry}'
    assert 'OFL-1.1' in notices
    assert 'SIL Open Font License' in notices


def test_third_party_notices_policy_clauses_and_docs_links() -> None:
    notices = (REPO_ROOT / 'THIRD_PARTY_NOTICES.md').read_text(encoding='utf-8')
    normalized = ' '.join(notices.split())
    for token in POLICY_TOKENS:
        assert token in normalized, f'missing policy clause: {token}'

    with (REPO_ROOT / 'pyproject.toml').open('rb') as handle:
        project = tomllib.load(handle)['project']
    declared = list(project['dependencies'])
    for extra in project.get('optional-dependencies', {}).values():
        declared.extend(extra)
    forbidden_packages = {'ingestr', 'dbt-fusion', 'dbt_fusion'}
    for requirement in declared:
        match = re.match(r'[A-Za-z0-9_.-]+', requirement)
        assert match is not None
        assert match.group(0).lower() not in forbidden_packages, requirement

    notice_url = (
        'https://github.com/1cadumagalhaes/airsql/blob/main/THIRD_PARTY_NOTICES.md'
    )
    for relative in ('docs/about/index.md', 'docs/pt/about/index.md'):
        text = (REPO_ROOT / relative).read_text(encoding='utf-8')
        assert notice_url in text, relative
        assert '../../THIRD_PARTY_NOTICES.md' not in text, relative
