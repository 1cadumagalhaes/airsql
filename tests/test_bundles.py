"""Unit and lifecycle tests for Airflow DAG bundle resolution (Issue #67)."""

from __future__ import annotations

import hashlib
import inspect
import json
import shutil
import subprocess
import tarfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.dag_processing.bundles.base import BaseDagBundle, BundleVersion
from airflow.dag_processing.bundles.local import LocalDagBundle
from airflow.dag_processing.bundles.manager import (
    DagBundlesManager,
    _load_bundle_config_snapshot,
)
from airflow.sdk import DAG
from airflow.sdk.bases.hook import BaseHook
from airflow.serialization.serialized_objects import DagSerialization

import airsql.backends as backends_mod
from airsql.bundles import (
    ActiveBundle,
    BundleArtifactMismatchError,
    BundleLookupOptions,
    BundlePathTraversalError,
    BundleResourceNotFoundError,
    BundleVersionMismatchError,
    load_bundle_manifest,
    render_bundle_template,
    resolve_active_bundle,
    resolve_bundle_path,
    resolve_paired_bundle_artifacts,
)
from airsql.decorators import sql
from airsql.file import File, resolve_sql_path
from airsql.operators import (
    SQLAppendOperator,
    SQLCheckOperator,
    SQLQueryOperator,
    _SQLExportOperator,
)
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Callable

_VALID_SHA = 'a' * 64
_BUNDLE_NAME = 'analytics'


def _op(arg: object) -> Any:
    """Return the operator wrapped by a decorator-built ``XComArg``."""
    return cast('Any', arg).operator


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def _write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def _write_json(path: Path, payload: object) -> None:
    _write_text(path, json.dumps(payload, indent=2))


def _run_git(cwd: Path, *args: str) -> str:
    git_bin = shutil.which('git')
    if git_bin is None:
        raise RuntimeError('git executable is required for bundle tests')
    result = subprocess.run(  # noqa: S603
        [git_bin, *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def _extract_git_commit(repo_path: Path, rev: str, dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    tar_path = dest.parent / f'.{dest.name}.tar'
    try:
        _run_git(repo_path, 'archive', '--format=tar', f'--output={tar_path}', rev)
        with tarfile.open(tar_path, 'r:') as archive:
            archive.extractall(dest, filter='data')
    finally:
        tar_path.unlink(missing_ok=True)


def _stamp_manifest(bundle_root: Path, version: str) -> None:
    manifest_file = bundle_root / 'manifest.json'
    if not manifest_file.exists():
        return
    data = json.loads(manifest_file.read_text(encoding='utf-8'))
    if isinstance(data, dict):
        data['bundle_version'] = version
        _write_json(manifest_file, data)


class GitTestDagBundle(BaseDagBundle):
    """Real git-backed versioned ``BaseDagBundle`` for tests."""

    supports_versioning = True

    def __init__(
        self,
        *,
        name: str,
        repo_path: str,
        version: str | None = None,
        version_data: dict[str, Any] | None = None,
        versions_root: str | None = None,
        checked_out_version: str | None = None,
        current_version_data: dict[str, Any] | None = None,
        stamp_manifest: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            name=name,
            version=version,
            version_data=version_data,
            **kwargs,
        )
        self._repo_path = Path(repo_path)
        if versions_root is not None:
            root = Path(versions_root)
            self.base_dir = root / name
            self.versions_dir = self.base_dir / 'versions'
        self._checked_out_version = checked_out_version
        self._current_version_data = current_version_data
        self._stamp_manifest = stamp_manifest
        self._resolved_version: str | None = None
        self._path: Path = self.versions_dir / (version or 'head')

    def initialize(self) -> None:
        target = self.version or _run_git(self._repo_path, 'rev-parse', 'HEAD')
        checkout_rev = self._checked_out_version or target
        checkout_sha = _run_git(
            self._repo_path, 'rev-parse', f'{checkout_rev}^{{commit}}'
        )
        dest = self.versions_dir / target
        if not dest.exists():
            _extract_git_commit(self._repo_path, checkout_sha, dest)
            if self._stamp_manifest:
                _stamp_manifest(dest, checkout_sha)
        self._resolved_version = checkout_sha
        self._path = dest
        super().initialize()

    @property
    def path(self) -> Path:
        return self._path

    def get_current_version(self) -> BundleVersion:
        sha = self._resolved_version or _run_git(self._repo_path, 'rev-parse', 'HEAD')
        return BundleVersion(version=sha, data=self._current_version_data)

    def refresh(self) -> None:
        if self.version is None:
            self._resolved_version = _run_git(self._repo_path, 'rev-parse', 'HEAD')


@dataclass(frozen=True)
class _BundleRepoState:
    repo: Path
    versions_root: Path
    sha_a: str
    orders_a: str
    compiled_a: str
    report_a: str
    deploy_b: Callable[[], _DeployedB]


@dataclass(frozen=True)
class _DeployedB:
    sha_b: str
    cwd_b: Path
    orders_b: str
    compiled_b: str
    report_b: str


def _commit_release(
    repo: Path,
    *,
    label: str,
    orders_sql: str,
    compiled_sql: str,
    report_sql: str,
    extra_files: dict[str, str] | None = None,
    include_manifest_version: str | None = None,
) -> str:
    _write_text(repo / 'dags' / 'orders_dag.py', '# orders dag\n')
    _write_text(repo / 'sql' / 'orders.sql', orders_sql)
    _write_text(repo / 'compiled' / 'orders.sql', compiled_sql)
    _write_text(repo / 'sql' / 'report.sql', report_sql)
    for rel, content in (extra_files or {}).items():
        _write_text(repo / rel, content)
    manifest: dict[str, Any] = {
        'bundle_name': _BUNDLE_NAME,
        'artifacts': {
            'sql/orders.sql': {
                'sha256': _sha256(orders_sql),
                'compiled_path': 'compiled/orders.sql',
                'compiled_sha256': _sha256(compiled_sql),
                'metadata': {'version': label},
            }
        },
    }
    if include_manifest_version is not None:
        manifest['bundle_version'] = include_manifest_version
    _write_json(repo / 'manifest.json', manifest)
    _run_git(repo, 'add', '-A')
    _run_git(repo, 'commit', '-m', f'release {label}')
    return _run_git(repo, 'rev-parse', 'HEAD')


def _make_git_bundle_repo(tmp_path: Path) -> _BundleRepoState:
    repo = tmp_path / 'git_repo'
    repo.mkdir()
    _run_git(repo, 'init')
    _run_git(repo, 'config', 'user.email', 'tests@example.com')
    _run_git(repo, 'config', 'user.name', 'AirSQL Tests')

    orders_a = 'SELECT 1 AS version_a'
    compiled_a = 'SELECT 10 AS compiled_version_a'
    report_a = "SELECT 'A' AS ver, '{{ ds }}' AS ds, '{{ env }}' AS env"
    sha_a = _commit_release(
        repo,
        label='A',
        orders_sql=orders_a,
        compiled_sql=compiled_a,
        report_sql=report_a,
    )

    def _deploy_b() -> _DeployedB:
        orders_b = 'SELECT 2 AS version_b'
        compiled_b = 'SELECT 20 AS compiled_version_b'
        report_b = "SELECT 'B' AS ver, '{{ ds }}' AS ds, '{{ env }}' AS env"
        sha_b = _commit_release(
            repo,
            label='B',
            orders_sql=orders_b,
            compiled_sql=compiled_b,
            report_sql=report_b,
            extra_files={'sql/only_in_b.sql': 'SELECT 999 AS only_b'},
        )
        cwd_b = tmp_path / 'cwd_version_b'
        _extract_git_commit(repo, sha_b, cwd_b)
        return _DeployedB(
            sha_b=sha_b,
            cwd_b=cwd_b,
            orders_b=orders_b,
            compiled_b=compiled_b,
            report_b=report_b,
        )

    return _BundleRepoState(
        repo=repo,
        versions_root=tmp_path / 'versions_root',
        sha_a=sha_a,
        orders_a=orders_a,
        compiled_a=compiled_a,
        report_a=report_a,
        deploy_b=_deploy_b,
    )


def _new_bundle(
    state: _BundleRepoState,
    *,
    version: str | None,
    stamp_manifest: bool = True,
    checked_out_version: str | None = None,
    version_data: dict[str, Any] | None = None,
    current_version_data: dict[str, Any] | None = None,
    initialize: bool = True,
) -> GitTestDagBundle:
    bundle = GitTestDagBundle(
        name=_BUNDLE_NAME,
        repo_path=str(state.repo),
        version=version,
        versions_root=str(state.versions_root),
        checked_out_version=checked_out_version,
        version_data=version_data,
        current_version_data=current_version_data,
        stamp_manifest=stamp_manifest,
    )
    if initialize:
        bundle.initialize()
    return bundle


def _execute_sql_query_stub(
    op: SQLQueryOperator,
    ctx: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> str:
    captured: list[str] = []

    def _stub(self: SQLQueryOperator, _c: Any) -> str:
        captured.append(str(self.sql))
        return 'stub'

    with monkeypatch.context() as mp:
        mp.setattr(SQLQueryOperator, 'execute', _stub)
        op.render_template_fields(ctx)
        assert op.execute(cast('Any', ctx)) == 'stub'
    return captured[0]


def _assert_resume_a_operators(
    *,
    ctx: dict[str, Any],
    sha_a: str,
    orders_a: str,
    compiled_a: str,
    export_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dst = Table(conn_id='postgres_conn', table_name='public.orders_out')

    @sql.query(
        sql_file='orders.sql',
        bundle_manifest='manifest.json',
        require_manifest_version=True,
        prefer_compiled_sql=True,
        output_table=dst,
        source_conn='postgres_conn',
    )
    def query_compiled_a() -> None:
        return None

    monkeypatch.setattr(SQLQueryOperator, 'execute', lambda self, c: 'stub')
    q_compiled = _op(query_compiled_a())
    q_compiled.render_template_fields(ctx)
    assert q_compiled.execute(ctx) == 'stub'
    assert q_compiled.sql == compiled_a
    assert q_compiled.last_active_bundle.version == sha_a
    assert q_compiled.last_bundle_artifact.compiled_sha256 == _sha256(compiled_a)
    assert q_compiled.last_bundle_artifact.metadata['version'] == 'A'

    @sql.append(output_table=dst, source_conn='postgres_conn')
    def append_returned_file() -> File:
        return File(
            'orders.sql',
            manifest_path='manifest.json',
            require_manifest_version=True,
            prefer_compiled=True,
        )

    monkeypatch.setattr(SQLAppendOperator, 'execute', lambda self, c: 'stub')
    app_op = _op(append_returned_file())
    app_op.render_template_fields(ctx)
    assert app_op.execute(ctx) == 'stub'
    assert app_op.sql == compiled_a
    assert app_op.last_active_bundle.version == sha_a

    sql_q = SQLQueryOperator(
        task_id='sql_query_a',
        sql_file='orders.sql',
        output_table=dst,
        source_conn='postgres_conn',
        bundle_manifest='manifest.json',
        require_manifest_version=True,
        prefer_compiled_sql=True,
    )
    sql_q.render_template_fields(ctx)
    assert sql_q.sql == compiled_a
    assert sql_q.last_active_bundle is not None
    assert sql_q.last_active_bundle.version == sha_a

    sql_chk = SQLCheckOperator(
        task_id='sql_check_a',
        sql_file='orders.sql',
        source_conn='postgres_conn',
        bundle_manifest='manifest.json',
        require_manifest_version=True,
        prefer_compiled_sql=False,
    )
    sql_chk.render_template_fields(ctx)
    assert sql_chk.sql == orders_a
    assert sql_chk.last_active_bundle is not None
    assert sql_chk.last_active_bundle.version == sha_a

    exp_op = _SQLExportOperator(
        task_id='sql_export_a',
        path=str(export_path),
        sql_file='orders.sql',
        source_conn='postgres_conn',
        bundle_manifest='manifest.json',
        require_manifest_version=True,
        prefer_compiled_sql=True,
    )
    exp_op.render_template_fields(ctx)
    assert exp_op.sql == compiled_a
    assert exp_op.last_active_bundle is not None
    assert exp_op.last_active_bundle.version == sha_a

    rendered_tpl = render_bundle_template(
        'report.sql',
        {'ds': '2026-01-15', 'env': 'prod'},
        context=ctx,
    )
    assert rendered_tpl == "SELECT 'A' AS ver, '2026-01-15' AS ds, 'prod' AS env"


class TestBundleLifecycleAndSurfaces:
    """End-to-end version A -> deploy B -> resume A tests across both surfaces."""

    def test_version_a_deploy_b_resume_a_task_sdk_and_manager(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        dst = Table(conn_id='postgres_conn', table_name='public.orders_out')

        # 1. Start Run A at sha_A (raw and compiled).
        bundle_a = _new_bundle(state, version=state.sha_a)
        ctx_a = {'ti': SimpleNamespace(bundle_instance=bundle_a), 'ds': '2026-01-15'}
        q_raw_a = SQLQueryOperator(
            task_id='run_a_raw',
            sql_file='orders.sql',
            output_table=dst,
            source_conn='postgres_conn',
            bundle_manifest='manifest.json',
            require_manifest_version=True,
            prefer_compiled_sql=False,
        )
        q_raw_a.render_template_fields(ctx_a)
        assert q_raw_a.sql == state.orders_a
        assert q_raw_a.last_active_bundle is not None
        assert q_raw_a.last_active_bundle.version == state.sha_a
        assert q_raw_a.last_bundle_artifact is not None
        assert q_raw_a.last_bundle_artifact.metadata['version'] == 'A'

        q_comp_a = SQLQueryOperator(
            task_id='run_a_compiled',
            sql_file='orders.sql',
            output_table=dst,
            source_conn='postgres_conn',
            bundle_manifest='manifest.json',
            require_manifest_version=True,
            prefer_compiled_sql=True,
        )
        q_comp_a.render_template_fields(ctx_a)
        assert q_comp_a.sql == state.compiled_a
        assert q_comp_a.last_bundle_artifact is not None
        assert q_comp_a.last_bundle_artifact.compiled_sha256 == _sha256(
            state.compiled_a
        )

        # 2. Deploy B on the same repo (HEAD advances to sha_B) and switch CWD to B.
        deployed_b = state.deploy_b()
        monkeypatch.chdir(deployed_b.cwd_b)
        assert _run_git(state.repo, 'rev-parse', 'HEAD') == deployed_b.sha_b

        # 3. Start Run B at sha_B.
        bundle_b = _new_bundle(state, version=None)
        ctx_b = {'ti': SimpleNamespace(bundle_instance=bundle_b), 'ds': '2026-01-15'}
        q_b = SQLQueryOperator(
            task_id='run_b_compiled',
            sql_file='orders.sql',
            output_table=dst,
            source_conn='postgres_conn',
            bundle_manifest='manifest.json',
            require_manifest_version=True,
            prefer_compiled_sql=True,
        )
        executed_b_sql = _execute_sql_query_stub(q_b, ctx_b, monkeypatch)
        assert executed_b_sql == deployed_b.compiled_b
        assert q_b.sql == deployed_b.compiled_b
        assert q_b.last_active_bundle is not None
        assert q_b.last_active_bundle.version == deployed_b.sha_b
        assert q_b.last_bundle_artifact is not None
        assert q_b.last_bundle_artifact.metadata['version'] == 'B'

        # 4a. Resume Run A via Task SDK surface (ti.bundle_instance).
        _assert_resume_a_operators(
            ctx=ctx_a,
            sha_a=state.sha_a,
            orders_a=state.orders_a,
            compiled_a=state.compiled_a,
            export_path=tmp_path / 'out_sdk.parquet',
            monkeypatch=monkeypatch,
        )

        # 4b. Resume Run A via real DagBundlesManager + dag.bundle_name + dag_run.bundle_version.
        config_json = json.dumps([
            {
                'name': _BUNDLE_NAME,
                'classpath': f'{__name__}.GitTestDagBundle',
                'kwargs': {
                    'repo_path': str(state.repo),
                    'versions_root': str(state.versions_root),
                    'stamp_manifest': True,
                },
            }
        ])
        monkeypatch.setenv(
            'AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST', config_json
        )
        _load_bundle_config_snapshot.cache_clear()
        try:
            ctx_mgr_a = {
                'dag': SimpleNamespace(
                    bundle_name=_BUNDLE_NAME,
                    relative_fileloc='dags/orders_dag.py',
                ),
                'dag_run': SimpleNamespace(bundle_version=state.sha_a),
                'ds': '2026-01-15',
            }
            _assert_resume_a_operators(
                ctx=ctx_mgr_a,
                sha_a=state.sha_a,
                orders_a=state.orders_a,
                compiled_a=state.compiled_a,
                export_path=tmp_path / 'out_mgr.parquet',
                monkeypatch=monkeypatch,
            )
            real_mgr = DagBundlesManager()
            active_mgr = resolve_active_bundle(ctx_mgr_a, bundle_manager=real_mgr)
            assert active_mgr is not None
            assert active_mgr.version == state.sha_a
        finally:
            _load_bundle_config_snapshot.cache_clear()

    def test_compatible_bundle_manager_object_resolution(
        self,
        tmp_path: Path,
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        calls: list[tuple[str, str | None, dict[str, Any] | None]] = []

        class _CompatManager:
            def get_bundle(
                self,
                name: str,
                version: str | None = None,
                version_data: dict[str, Any] | None = None,
            ) -> GitTestDagBundle:
                calls.append((name, version, version_data))
                return _new_bundle(state, version=version, initialize=False)

        ctx = {
            'dag': SimpleNamespace(
                bundle_name=_BUNDLE_NAME,
                relative_fileloc='dags/orders_dag.py',
            ),
            'dag_run': SimpleNamespace(bundle_version=state.sha_a),
        }
        active = resolve_active_bundle(ctx, bundle_manager=_CompatManager())
        assert active is not None
        assert active.version == state.sha_a
        assert (
            active.root
            == (state.versions_root / _BUNDLE_NAME / 'versions' / state.sha_a).resolve()
        )
        assert calls == [(_BUNDLE_NAME, state.sha_a, None)]

    def test_explicit_paths_preserved_with_active_versioned_bundle(
        self,
        tmp_path: Path,
        conn_registry: dict[str, str],
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        bundle_a = _new_bundle(state, version=state.sha_a)
        ctx = {'ti': SimpleNamespace(bundle_instance=bundle_a)}

        ext_dir = tmp_path / 'external_sql'
        ext_file = ext_dir / 'custom.sql'
        _write_text(ext_file, 'SELECT 42 AS external_val')

        assert resolve_sql_path(ext_file, context=ctx) == ext_file
        assert (
            resolve_sql_path('custom.sql', base_path=ext_dir, context=ctx) == ext_file
        )
        assert File(ext_file).read_content(context=ctx) == 'SELECT 42 AS external_val'
        assert (
            File('custom.sql', base_path=ext_dir).read_content(context=ctx)
            == 'SELECT 42 AS external_val'
        )

        dst = Table(conn_id='postgres_conn', table_name='public.orders_out')
        op = SQLQueryOperator(
            task_id='abs_sql',
            sql_file=ext_file,
            output_table=dst,
            source_conn='postgres_conn',
        )
        op.render_template_fields(ctx)
        assert op.sql == 'SELECT 42 AS external_val'


class TestBundleMismatchAndIntegrity:
    """Verify strict version, metadata, JSON, and digest error handling."""

    def test_dag_run_version_vs_ti_bundle_instance_mismatch(
        self,
        tmp_path: Path,
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        deployed_b = state.deploy_b()
        bundle_b = _new_bundle(state, version=deployed_b.sha_b)
        ctx = {
            'dag_run': SimpleNamespace(bundle_version=state.sha_a),
            'ti': SimpleNamespace(bundle_instance=bundle_b),
        }
        with pytest.raises(BundleVersionMismatchError, match=deployed_b.sha_b):
            resolve_active_bundle(ctx)

    def test_checked_out_sha_disagrees_with_declared_bundle_version(
        self,
        tmp_path: Path,
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        deployed_b = state.deploy_b()
        mismatched_bundle = _new_bundle(
            state,
            version=state.sha_a,
            checked_out_version=deployed_b.sha_b,
        )
        with pytest.raises(BundleVersionMismatchError, match=state.sha_a):
            resolve_active_bundle(bundle=mismatched_bundle)

    def test_conflicting_version_data_bundle_version_and_name(
        self,
        tmp_path: Path,
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        deployed_b = state.deploy_b()

        bad_ver_bundle = _new_bundle(
            state,
            version=state.sha_a,
            current_version_data={'bundle_version': state.sha_a},
            version_data={'bundle_version': deployed_b.sha_b},
        )
        with pytest.raises(BundleVersionMismatchError, match='version_data'):
            resolve_active_bundle(bundle=bad_ver_bundle)

        bad_name_bundle = _new_bundle(
            state,
            version=state.sha_a,
            current_version_data={'bundle_name': _BUNDLE_NAME},
            version_data={'bundle_name': 'other_bundle'},
        )
        with pytest.raises(BundleArtifactMismatchError, match='bundle_name'):
            resolve_active_bundle(bundle=bad_name_bundle)

    def test_manifest_version_mismatch_and_missing_required_version(
        self,
        tmp_path: Path,
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        deployed_b = state.deploy_b()
        bundle_a = _new_bundle(state, version=state.sha_a, stamp_manifest=False)
        active_a = resolve_active_bundle(bundle=bundle_a)
        assert active_a is not None

        with pytest.raises(BundleVersionMismatchError, match='bundle_version'):
            load_bundle_manifest('manifest.json', active_a, require_version=True)

        _stamp_manifest(bundle_a.path, deployed_b.sha_b)
        with pytest.raises(BundleVersionMismatchError, match=deployed_b.sha_b):
            load_bundle_manifest('manifest.json', active_a)

    def test_manifest_bundle_name_mismatch(self, tmp_path: Path) -> None:
        bundle_root = tmp_path / 'b'
        _write_text(bundle_root / 'sql' / 'q.sql', 'SELECT 1')
        _write_json(
            bundle_root / 'manifest.json',
            {'bundle_name': 'wrong_bundle', 'bundle_version': 'v1', 'artifacts': {}},
        )
        active = ActiveBundle(
            name=_BUNDLE_NAME,
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        with pytest.raises(BundleArtifactMismatchError, match='wrong_bundle'):
            load_bundle_manifest('manifest.json', active)

    def test_sql_sha256_mismatch(self, tmp_path: Path) -> None:
        bundle_root = tmp_path / 'b'
        _write_text(bundle_root / 'sql' / 'q.sql', 'SELECT 1')
        _write_json(
            bundle_root / 'manifest.json',
            {
                'bundle_name': _BUNDLE_NAME,
                'bundle_version': 'v1',
                'artifacts': {'sql/q.sql': {'sha256': '0' * 64}},
            },
        )
        active = ActiveBundle(
            name=_BUNDLE_NAME,
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        with pytest.raises(BundleArtifactMismatchError, match='SQL digest mismatch'):
            resolve_paired_bundle_artifacts(
                'sql/q.sql', bundle=active, manifest_path='manifest.json'
            )

    def test_orphan_manifest_artifact_entry(self, tmp_path: Path) -> None:
        bundle_root = tmp_path / 'b'
        _write_text(bundle_root / 'sql' / 'orders.sql', 'SELECT 1')
        _write_json(
            bundle_root / 'manifest.json',
            {
                'bundle_name': _BUNDLE_NAME,
                'bundle_version': 'v1',
                'artifacts': {'sql/orphan_only.sql': {'sha256': _VALID_SHA}},
            },
        )
        active = ActiveBundle(
            name=_BUNDLE_NAME,
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        with pytest.raises(BundleResourceNotFoundError, match=r'orphan_only\.sql'):
            resolve_paired_bundle_artifacts(
                'sql/orphan_only.sql',
                bundle=active,
                manifest_path='manifest.json',
            )

        with pytest.raises(BundleArtifactMismatchError, match='missing artifact entry'):
            resolve_paired_bundle_artifacts(
                'sql/orders.sql',
                bundle=active,
                manifest_path='manifest.json',
                options=BundleLookupOptions(require_manifest_entry=True),
            )

    @pytest.mark.parametrize(
        'entry',
        [
            {'sha256': ''},
            {'sha256': 123},
            {'compiled_path': 'compiled/q.sql', 'compiled_sha256': 'not-a-sha'},
            {'compiled_sha256': _VALID_SHA},
            {'metadata': ['not', 'a', 'mapping']},
        ],
    )
    def test_malformed_manifest_entry_fields(
        self,
        tmp_path: Path,
        entry: dict[str, Any],
    ) -> None:
        bundle_root = tmp_path / 'b'
        _write_text(bundle_root / 'sql' / 'q.sql', 'SELECT 1')
        _write_text(bundle_root / 'compiled' / 'q.sql', 'SELECT 1')
        _write_json(
            bundle_root / 'manifest.json',
            {
                'bundle_name': _BUNDLE_NAME,
                'bundle_version': 'v1',
                'artifacts': {'sql/q.sql': entry},
            },
        )
        active = ActiveBundle(
            name=_BUNDLE_NAME,
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        with pytest.raises(BundleArtifactMismatchError):
            resolve_paired_bundle_artifacts(
                'sql/q.sql', bundle=active, manifest_path='manifest.json'
            )

    def test_compiled_sql_missing_and_digest_mismatch(self, tmp_path: Path) -> None:
        bundle_root = tmp_path / 'b'
        raw_sql = 'SELECT 1'
        _write_text(bundle_root / 'sql' / 'q.sql', raw_sql)
        _write_json(
            bundle_root / 'manifest.json',
            {
                'bundle_name': _BUNDLE_NAME,
                'bundle_version': 'v1',
                'artifacts': {
                    'sql/q.sql': {
                        'sha256': _sha256(raw_sql),
                        'compiled_path': 'compiled/missing.sql',
                    }
                },
            },
        )
        active = ActiveBundle(
            name=_BUNDLE_NAME,
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        with pytest.raises(BundleResourceNotFoundError, match=r'missing\.sql'):
            resolve_paired_bundle_artifacts(
                'sql/q.sql', bundle=active, manifest_path='manifest.json'
            )

        _write_text(bundle_root / 'compiled' / 'q.sql', 'SELECT 2')
        _write_json(
            bundle_root / 'manifest.json',
            {
                'bundle_name': _BUNDLE_NAME,
                'bundle_version': 'v1',
                'artifacts': {
                    'sql/q.sql': {
                        'sha256': _sha256(raw_sql),
                        'compiled_path': 'compiled/q.sql',
                        'compiled_sha256': 'f' * 64,
                    }
                },
            },
        )
        with pytest.raises(BundleArtifactMismatchError, match='Compiled artifact'):
            resolve_paired_bundle_artifacts(
                'sql/q.sql', bundle=active, manifest_path='manifest.json'
            )

    def test_missing_sql_entry_with_require_manifest_entry(
        self,
        tmp_path: Path,
    ) -> None:
        bundle_root = tmp_path / 'b'
        _write_text(bundle_root / 'sql' / 'q.sql', 'SELECT 1')
        _write_json(
            bundle_root / 'manifest.json',
            {'bundle_name': _BUNDLE_NAME, 'bundle_version': 'v1', 'artifacts': {}},
        )
        active = ActiveBundle(
            name=_BUNDLE_NAME,
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        with pytest.raises(BundleArtifactMismatchError, match='missing artifact entry'):
            resolve_paired_bundle_artifacts(
                'sql/q.sql',
                bundle=active,
                manifest_path='manifest.json',
                options=BundleLookupOptions(require_manifest_entry=True),
            )

    @pytest.mark.parametrize('payload', ['{not-json', '["a", "list"]'])
    def test_malformed_json_and_non_object_manifest(
        self,
        tmp_path: Path,
        payload: str,
    ) -> None:
        bundle_root = tmp_path / 'b'
        _write_text(bundle_root / 'manifest.json', payload)
        active = ActiveBundle(
            name=_BUNDLE_NAME,
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        with pytest.raises(BundleArtifactMismatchError):
            load_bundle_manifest('manifest.json', active)

    def test_pinned_version_against_unversioned_local_bundle(
        self,
        tmp_path: Path,
    ) -> None:
        local_dir = tmp_path / 'local_bundle'
        local_dir.mkdir()
        local_bundle = LocalDagBundle(name='local', path=str(local_dir))
        local_bundle.initialize()
        ctx = {
            'dag_run': SimpleNamespace(bundle_version='v1'),
            'ti': SimpleNamespace(bundle_instance=local_bundle),
        }
        with pytest.raises(BundleVersionMismatchError, match='unversioned'):
            resolve_active_bundle(ctx)

    def test_missing_sql_in_versioned_bundle_does_not_leak_cwd_version_b(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        state = _make_git_bundle_repo(tmp_path)
        deployed_b = state.deploy_b()
        monkeypatch.chdir(deployed_b.cwd_b)
        assert (deployed_b.cwd_b / 'sql' / 'only_in_b.sql').exists()

        bundle_a = _new_bundle(state, version=state.sha_a)
        ctx_a = {'ti': SimpleNamespace(bundle_instance=bundle_a)}
        with pytest.raises(BundleResourceNotFoundError, match=r'only_in_b\.sql'):
            resolve_sql_path('only_in_b.sql', context=ctx_a)


class TestBundlePathSecurity:
    """Ensure traversal, symlinks, and external base paths are contained."""

    @pytest.mark.parametrize('versioned', [True, False])
    def test_traversal_and_symlink_escape_rejected(
        self,
        tmp_path: Path,
        versioned: bool,
    ) -> None:
        bundle_root = tmp_path / f'bundle_{versioned}'
        outside_dir = tmp_path / 'outside'
        outside_sql = outside_dir / 'outside.sql'
        _write_text(outside_sql, 'SELECT 999')
        _write_text(bundle_root / 'sql' / 'ok.sql', 'SELECT 1')
        escape_link = bundle_root / 'sql' / 'escape.sql'
        escape_link.symlink_to(outside_sql)
        _write_json(
            bundle_root / 'manifest.json',
            {
                'bundle_name': 'local',
                'bundle_version': 'v1' if versioned else None,
                'artifacts': {
                    'sql/ok.sql': {'compiled_path': '../outside/outside.sql'}
                },
            },
        )
        active = ActiveBundle(
            name='local',
            root=bundle_root,
            version='v1' if versioned else None,
            supports_versioning=versioned,
        )

        for bad_path in ('../outside/outside.sql', 'sql/../../outside/outside.sql'):
            with pytest.raises(BundlePathTraversalError):
                resolve_bundle_path(bad_path, active)
            with pytest.raises(BundlePathTraversalError):
                load_bundle_manifest(bad_path, active)

        with pytest.raises(BundlePathTraversalError):
            resolve_bundle_path('sql/escape.sql', active)

        with pytest.raises(BundlePathTraversalError):
            resolve_paired_bundle_artifacts(
                'sql/ok.sql', bundle=active, manifest_path='manifest.json'
            )

        with pytest.raises(BundlePathTraversalError):
            resolve_bundle_path(
                'outside.sql',
                active,
                base_path=outside_dir,
                allow_external_absolute=False,
            )


class TestLocalDagBundle:
    """Verify real unversioned ``LocalDagBundle`` behavior."""

    def test_local_bundle_resolves_sql_template_and_manifest(
        self,
        tmp_path: Path,
    ) -> None:
        local_dir = tmp_path / 'local'
        raw_sql = 'SELECT 100 AS local_val'
        _write_text(local_dir / 'sql' / 'orders.sql', raw_sql)
        _write_text(
            local_dir / 'sql' / 'tpl.sql',
            "SELECT '{{ ds }}' AS ds, '{{ env }}' AS env",
        )
        _write_json(
            local_dir / 'manifest.json',
            {
                'bundle_name': 'local',
                'artifacts': {
                    'sql/orders.sql': {
                        'sha256': _sha256(raw_sql),
                        'metadata': {'source': 'local'},
                    }
                },
            },
        )
        bundle = LocalDagBundle(name='local', path=str(local_dir))
        bundle.initialize()
        ctx = {'ti': SimpleNamespace(bundle_instance=bundle)}

        active = resolve_active_bundle(ctx)
        assert active is not None
        assert active.is_versioned is False
        assert active.supports_versioning is False

        paired = resolve_paired_bundle_artifacts(
            'orders.sql', context=ctx, manifest_path='manifest.json'
        )
        assert paired.sql_text == raw_sql
        assert paired.metadata['source'] == 'local'

        rendered = render_bundle_template(
            'tpl.sql', {'ds': '2026-01-15', 'env': 'dev'}, context=ctx
        )
        assert rendered == "SELECT '2026-01-15' AS ds, 'dev' AS env"

    def test_local_bundle_falls_back_for_non_manifest_sql(
        self,
        tmp_path: Path,
    ) -> None:
        local_dir = tmp_path / 'local'
        local_dir.mkdir()
        fallback_dir = tmp_path / 'fallback'
        caller_dir = tmp_path / 'caller'
        _write_text(fallback_dir / 'extra.sql', 'SELECT 1')
        _write_text(caller_dir / 'from_caller.sql', 'SELECT 2')

        bundle = LocalDagBundle(name='local', path=str(local_dir))
        bundle.initialize()
        ctx = {'ti': SimpleNamespace(bundle_instance=bundle)}

        assert (
            resolve_sql_path('extra.sql', extra_search_dirs=[fallback_dir], context=ctx)
            == fallback_dir / 'extra.sql'
        )
        assert (
            resolve_sql_path('from_caller.sql', caller_dir=caller_dir, context=ctx)
            == caller_dir / 'from_caller.sql'
        )

    def test_local_bundle_rejects_traversal(self, tmp_path: Path) -> None:
        local_dir = tmp_path / 'local'
        local_dir.mkdir()
        _write_text(tmp_path / 'secret.sql', 'SELECT 0')
        bundle = LocalDagBundle(name='local', path=str(local_dir))
        bundle.initialize()
        active = resolve_active_bundle(bundle=bundle)
        assert active is not None
        with pytest.raises(BundlePathTraversalError):
            resolve_bundle_path('../secret.sql', active)


class TestDagParseTimeAndSerialization:
    """Confirm zero warehouse calls, zero disk reads at parse time, and serialization."""

    def test_dag_parse_time_zero_queries_no_disk_reads_and_serializes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def _forbid(*args: object, **kwargs: object) -> Any:
            raise AssertionError(
                f'Unexpected warehouse/connection call at parse time: {args} {kwargs}'
            )

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_forbid))
        monkeypatch.setattr(backends_mod, 'resolve_backend', _forbid)
        dst = Table(conn_id='postgres_conn', table_name='public.orders_out')

        # Intentionally reference SQL and manifest files that do not exist yet.
        with DAG(
            dag_id='bundle_parse_only',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule=None,
        ) as dag:

            @sql.query(
                sql_file='nonexistent_orders.sql',
                bundle_manifest='nonexistent_manifest.json',
                require_manifest_version=True,
                prefer_compiled_sql=True,
                output_table=dst,
                source_conn='postgres_conn',
            )
            def q_task() -> None:
                return None

            @sql.append(
                output_table=dst,
                source_conn='postgres_conn',
                bundle_manifest='nonexistent_manifest.json',
            )
            def a_task() -> File:
                return File(
                    'nonexistent_append.sql',
                    manifest_path='nonexistent_manifest.json',
                )

            q_task()
            a_task()
            SQLQueryOperator(
                task_id='raw_query_op',
                sql_file='nonexistent_q.sql',
                output_table=dst,
                source_conn='postgres_conn',
                bundle_manifest='nonexistent_manifest.json',
            )
            SQLCheckOperator(
                task_id='raw_check_op',
                sql_file='nonexistent_check.sql',
                source_conn='postgres_conn',
                bundle_manifest='nonexistent_manifest.json',
            )

        serialized = DagSerialization.to_dict(dag)
        restored = DagSerialization.from_dict(serialized)
        assert restored.dag_id == 'bundle_parse_only'
        assert {
            'q_task',
            'a_task',
            'raw_query_op',
            'raw_check_op',
        }.issubset({task.task_id for task in restored.tasks})

    def test_all_17_sql_decorators_accept_bundle_kwargs(self) -> None:
        decorator_names = sorted(
            name
            for name in dir(sql)
            if not name.startswith('_') and callable(getattr(sql, name))
        )
        assert len(decorator_names) == 17
        required_kwargs = (
            'bundle_manifest',
            'require_manifest_version',
            'prefer_compiled_sql',
        )
        for name in decorator_names:
            fn = getattr(sql, name)
            params = inspect.signature(fn).parameters
            has_var_kw = any(
                param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()
            )
            for kwarg in required_kwargs:
                assert kwarg in params or has_var_kw, (
                    f'@sql.{name} does not accept {kwarg}'
                )
