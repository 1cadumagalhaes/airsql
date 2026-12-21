"""Unit and parity tests for AirSQL SQLMesh interoperability (#89, #90)."""

from __future__ import annotations

import copy
import importlib.util
import json
import sqlite3
import subprocess
import sys
import tomllib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk import DAG, TaskGroup
from airflow.serialization.serialized_objects import DagSerialization

import airsql.operators as operators_mod
from airsql import modes
from airsql.bundles import (
    ActiveBundle,
    BundlePathTraversalError,
    BundleVersionMismatchError,
)
from airsql.decorators import sql as sql_decorators
from airsql.operators import SQLReplaceOperator
from airsql.sqlmesh import (
    CONTRACT_VERSION,
    SQLMeshBuildOptions,
    SQLMeshBundleMismatchError,
    SQLMeshContractError,
    SQLMeshExporterUnavailableError,
    SQLMeshExportOptions,
    SQLMeshIntervalBoundaryError,
    SQLMeshIntervalSpec,
    SQLMeshLoadOptions,
    SQLMeshModelOperator,
    SQLMeshOwnershipViolationError,
    SQLMeshRelationRef,
    SQLMeshStaleArtifactError,
    SQLMeshUnsupportedFeatureError,
    build_sqlmesh_tasks,
    compute_interval_variables,
    export_sqlmesh_context,
    export_sqlmesh_project,
    exporter_main,
    load_sqlmesh_contract,
    parse_sqlmesh_contract,
    sha256_text,
    validate_rendered_sql_safety,
)
from airsql.sqlmesh.exporter import (
    SENTINEL_END_DS,
    SENTINEL_END_TS,
    SENTINEL_EXEC_DS,
    SENTINEL_START_DS,
    SENTINEL_START_TS,
)
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Mapping

_REPO_ROOT = Path(__file__).resolve().parents[1]
_FIXTURE_DIR = _REPO_ROOT / 'tests' / 'fixtures' / 'sqlmesh_project' / 'exported'
_FIXTURE_CONTRACT = _FIXTURE_DIR / 'sqlmesh_contract.json'
_FIXTURE_REF = _FIXTURE_DIR / 'reference_expected_output.json'
_EXAMPLE_DAG = _REPO_ROOT / 'examples' / 'sqlmesh_compiled_models_dag.py'
_BASE_NOW = datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
_INTERVAL_START = datetime(2026, 1, 15, 0, 0, 0, tzinfo=UTC)
_INTERVAL_END = datetime(2026, 1, 16, 0, 0, 0, tzinfo=UTC)
_STG_SQL = (
    'SELECT order_id, customer_id, order_date, created_at, '
    'CAST(amount_cents AS INTEGER) AS amount_cents '
    "FROM raw.orders WHERE status = 'paid' "
    "AND created_at >= '{{ start_ts }}' AND created_at < '{{ end_ts }}' "
    'ORDER BY order_id'
)
_REV_SQL = (
    "SELECT '{{ start_ds }}' AS metric_date, "
    "'{{ end_ds_inclusive }}' AS interval_end_date, "
    'seg.segment, COUNT(o.order_id) AS order_count, '
    'SUM(o.amount_cents) AS gross_revenue_cents '
    'FROM analytics.stg_orders AS o '
    'INNER JOIN analytics.customer_segments AS seg '
    'ON o.customer_id = seg.customer_id '
    'GROUP BY seg.segment ORDER BY seg.segment'
)


def _write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def _write_json(path: Path, payload: object) -> None:
    _write_text(path, json.dumps(payload, indent=2))


def _load_fixture_json() -> dict[str, Any]:
    return json.loads(_FIXTURE_CONTRACT.read_text(encoding='utf-8'))


def _load_ref_json() -> dict[str, Any]:
    return json.loads(_FIXTURE_REF.read_text(encoding='utf-8'))


def _make_dag(dag_id: str = 'sqlmesh_test_dag') -> DAG:
    return DAG(
        dag_id=dag_id,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
    )


def _make_context(
    *,
    start: datetime | str | None = _INTERVAL_START,
    end: datetime | str | None = _INTERVAL_END,
    **extra: Any,
) -> Any:
    ctx: dict[str, Any] = {
        'data_interval_start': start,
        'data_interval_end': end,
        'ti': SimpleNamespace(xcom_push=lambda **_: None),
    }
    ctx.update(extra)
    return cast('Any', ctx)


def _make_inline_contract_dict(
    *,
    generated_at: datetime = _BASE_NOW,
    expires_at: datetime | None = None,
    max_age_seconds: int | None = None,
    bundle_version: str | None = '2026.01.15-rev1',
    stg_sql: str = _STG_SQL,
    rev_sql: str = _REV_SQL,
) -> dict[str, Any]:
    data = _load_fixture_json()
    data['generated_at'] = (
        generated_at.astimezone(UTC).isoformat().replace('+00:00', 'Z')
    )
    data['expires_at'] = (
        expires_at.astimezone(UTC).isoformat().replace('+00:00', 'Z')
        if expires_at is not None
        else None
    )
    data['max_age_seconds'] = max_age_seconds
    data['bundle_version'] = bundle_version
    data['artifacts'] = {}
    for model, sql_text in zip(data['models'], (stg_sql, rev_sql), strict=True):
        model['rendered_sql'] = sql_text
        model['rendered_sql_path'] = None
        model['rendered_sql_sha256'] = sha256_text(sql_text)
    return data


def _make_bundle_dir(
    root: Path,
    *,
    bundle_name: str = 'sqlmesh_analytics',
    bundle_version: str = 'vA',
    sql_overrides: Mapping[str, str] | None = None,
    contract_overrides: Mapping[str, Any] | None = None,
    tamper_sql: Mapping[str, str] | None = None,
) -> ActiveBundle:
    raw = _load_fixture_json()
    raw['bundle_name'] = bundle_name
    raw['bundle_version'] = bundle_version
    for model in raw['models']:
        rel_path = model['rendered_sql_path']
        source_text = (
            sql_overrides[model['name']]
            if sql_overrides and model['name'] in sql_overrides
            else (_FIXTURE_DIR / rel_path).read_text(encoding='utf-8')
        )
        digest = sha256_text(source_text)
        model['rendered_sql_sha256'] = digest
        raw['artifacts'][rel_path] = {'sha256': digest}
        disk_text = (
            tamper_sql[model['name']]
            if tamper_sql and model['name'] in tamper_sql
            else source_text
        )
        _write_text(root / rel_path, disk_text)
    if contract_overrides:
        raw.update(contract_overrides)
    _write_json(root / 'sqlmesh_contract.json', raw)
    return ActiveBundle(
        name=bundle_name,
        root=root,
        version=bundle_version,
        supports_versioning=True,
    )


class _SQLiteFakeBackend:
    """Minimal in-memory SQLite fake ``Backend`` with attached schemas."""

    dialect = 'postgres'

    def __init__(self, *, fail_once_targets: set[str] | None = None) -> None:
        self.conn = sqlite3.connect(':memory:')
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("ATTACH DATABASE ':memory:' AS raw")
        self.conn.execute("ATTACH DATABASE ':memory:' AS analytics")
        self.executed_targets: list[str] = []
        self.executed_sql: list[tuple[str, str]] = []
        self.fail_once_targets: set[str] = set(fail_once_targets or ())
        self.calls: int = 0

    def seed_table(self, table_name: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            raise ValueError(f'Cannot infer schema for empty seed table {table_name}')
        cols = list(rows[0].keys())
        col_defs = ', '.join(
            f'"{col}" {"INTEGER" if isinstance(rows[0][col], int) else "TEXT"}'
            for col in cols
        )
        self.conn.execute(f'DROP TABLE IF EXISTS {table_name}')
        self.conn.execute(f'CREATE TABLE {table_name} ({col_defs})')
        placeholders = ', '.join('?' for _ in cols)
        quoted_cols = ', '.join(f'"{col}"' for col in cols)
        values = [tuple(row[col] for col in cols) for row in rows]
        self.conn.executemany(
            f'INSERT INTO {table_name} ({quoted_cols}) VALUES ({placeholders})',  # noqa: S608
            values,
        )
        self.conn.commit()

    def fetch_rows(self, table_name: str) -> list[dict[str, Any]]:
        cur = self.conn.execute(f'SELECT * FROM {table_name}')  # noqa: S608
        return [dict(row) for row in cur.fetchall()]

    def table_exists(self, table: Table) -> bool:
        schema, name = table.table_name.split('.', 1)
        cur = self.conn.execute(
            f'SELECT 1 FROM {schema}.sqlite_master WHERE type=? AND name=?',  # noqa: S608
            ('table', name),
        )
        return cur.fetchone() is not None

    def drop_table(self, target: Table) -> None:
        self.conn.execute(f'DROP TABLE IF EXISTS {target.table_name}')
        self.conn.commit()

    def get_table_schema(self, target: Table) -> dict[str, str]:
        schema, name = target.table_name.split('.', 1)
        cur = self.conn.execute(f'PRAGMA {schema}.table_info("{name}")')
        return {row['name']: row['type'] for row in cur.fetchall()}

    def execute_sql_to_table(
        self,
        sql: str,
        target: Table,
        mode: Any,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: Mapping[str, Any] | None = None,
        on_table_created: Any = None,
    ) -> modes.OperationSummary:
        self.calls += 1
        target_name = target.table_name
        if target_name in self.fail_once_targets:
            self.fail_once_targets.remove(target_name)
            raise RuntimeError(f'Transient failure materializing {target_name}')
        self.executed_targets.append(target_name)
        self.executed_sql.append((target_name, sql))
        if dry_run:
            return modes.OperationSummary(operation_type='replace', dry_run=True)
        existed = self.table_exists(target)
        self.conn.execute(f'DROP TABLE IF EXISTS {target_name}')
        self.conn.execute(f'CREATE TABLE {target_name} AS {sql}')
        self.conn.commit()
        if not existed and on_table_created is not None:
            on_table_created()
        cur = self.conn.execute(f'SELECT COUNT(*) FROM {target_name}')  # noqa: S608
        row_count = int(cur.fetchone()[0])
        return modes.OperationSummary(
            operation_type='replace',
            rows_extracted=row_count,
            rows_loaded=row_count,
        )

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
    ) -> modes.OperationSummary:
        if not dry_run:
            self.conn.execute(sql)
            self.conn.commit()
        return modes.OperationSummary(operation_type='ddl', dry_run=dry_run)

    def read_records(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        as_dict: bool = True,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        cur = self.conn.execute(sql)
        rows = cur.fetchall()
        return [dict(row) for row in rows] if as_dict else [tuple(row) for row in rows]

    def read_scalar(self, sql: str, *, params: Mapping[str, Any] | None = None) -> Any:
        row = self.conn.execute(sql).fetchone()
        return row[0] if row is not None else None

    def read_dataframe(
        self, sql: str, *, params: Mapping[str, Any] | None = None
    ) -> Any:
        raise NotImplementedError

    def write_dataframe(
        self,
        df: Any,
        target: Table,
        mode: Any,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        on_table_created: Any = None,
    ) -> modes.OperationSummary:
        raise NotImplementedError


def _patch_backend(
    monkeypatch: pytest.MonkeyPatch, backend: _SQLiteFakeBackend
) -> None:
    monkeypatch.setattr(operators_mod, 'resolve_backend', lambda *a, **kw: backend)


def _seed_reference(backend: _SQLiteFakeBackend) -> dict[str, Any]:
    ref = _load_ref_json()
    for table_name, rows in ref['seed_tables'].items():
        backend.seed_table(table_name, rows)
    return ref


def _load_example_dag_module() -> Any:
    spec = importlib.util.spec_from_file_location(
        'sqlmesh_compiled_models_dag_test', _EXAMPLE_DAG
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _FakeQuery:
    def __init__(self, sql_text: str) -> None:
        self._sql_text = sql_text

    def sql(self, dialect: str | None = None) -> str:
        _ = dialect
        return self._sql_text


class _FakeModel:
    def __init__(
        self,
        *,
        name: str,
        sql_text: str,
        physical_name: str | None = None,
        kind: str = 'FULL',
        language: str = 'sql',
        is_python: bool = False,
        depends_on: tuple[str, ...] = (),
        interval_unit: str | None = 'day',
        cron: str | None = '@daily',
        start: str | None = '2026-01-01',
        audits: tuple[str, ...] = (),
        macros: tuple[str, ...] = (),
        pre_statements: tuple[str, ...] = (),
        post_statements: tuple[str, ...] = (),
        python_env: dict[str, Any] | None = None,
        columns_to_types: dict[str, str] | None = None,
        description: str | None = None,
    ) -> None:
        self.name = name
        self.physical_name = physical_name or name
        self.kind = SimpleNamespace(name=kind)
        self.language = language
        self.is_python = is_python
        self.depends_on = depends_on
        self.interval_unit = interval_unit
        self.cron = cron
        self.start = start
        self.audits = audits
        self.macros = macros
        self.pre_statements = pre_statements
        self.post_statements = post_statements
        self.python_env = python_env or {}
        self.columns_to_types = columns_to_types or {}
        self.description = description
        self._sql_text = sql_text

    def render_query(
        self,
        start: str | None = None,
        end: str | None = None,
        execution_time: str | None = None,
    ) -> _FakeQuery:
        rendered = self._sql_text
        if start is not None:
            rendered = rendered.replace('@start_ts', start).replace(
                '@start_ds', start[:10]
            )
        if end is not None:
            rendered = rendered.replace('@end_ts', end).replace('@end_ds', end[:10])
        if execution_time is not None:
            rendered = rendered.replace('@execution_ds', execution_time[:10])
        return _FakeQuery(rendered)


class _FakeContext:
    def __init__(self, models: dict[str, _FakeModel]) -> None:
        self.project_name = 'fake_commerce'
        self.gateway = 'postgres_analytics'
        self.default_dialect = 'postgres'
        self.default_schema = 'analytics'
        self.config = SimpleNamespace(
            project='fake_commerce', default_gateway='postgres_analytics'
        )
        self.models = models


def _build_fake_export_context() -> _FakeContext:
    stg = _FakeModel(
        name='analytics.stg_orders',
        sql_text=(
            'SELECT order_id, customer_id, amount_cents '
            'FROM raw.orders '
            "WHERE created_at >= '@start_ts' AND created_at < '@end_ts' "
            "AND '@execution_ds' IS NOT NULL"
        ),
        depends_on=('raw.orders',),
        columns_to_types={'order_id': 'integer', 'customer_id': 'integer'},
        description='Staged paid orders.',
    )
    rev = _FakeModel(
        name='analytics.daily_customer_revenue',
        sql_text=(
            "SELECT '@start_ds' AS metric_date, '@end_ds' AS next_date, "
            'seg.segment, COUNT(o.order_id) AS order_count '
            'FROM analytics.stg_orders AS o '
            'JOIN analytics.customer_segments AS seg '
            'ON o.customer_id = seg.customer_id '
            'GROUP BY seg.segment'
        ),
        depends_on=('analytics.stg_orders', 'analytics.customer_segments'),
        columns_to_types={'metric_date': 'text', 'segment': 'text'},
    )
    return _FakeContext({
        'analytics.stg_orders': stg,
        'analytics.daily_customer_revenue': rev,
    })


class TestZeroSQLMeshImportGuard:
    """Prove runtime has zero sqlmesh/dbt/sqlglot dependency."""

    def test_subprocess_blocks_sqlmesh_dbt_and_sqlglot_imports(self) -> None:
        script = f"""
import importlib.util
import sys

class _Blocker:
    def find_spec(self, fullname, path=None, target=None):
        root = fullname.split('.')[0]
        if root in {{'sqlmesh', 'dbt', 'sqlglot'}}:
            raise ImportError(f'Blocked forbidden import: {{fullname}}')
        return None

sys.meta_path.insert(0, _Blocker())
import airsql
import airsql.sqlmesh as sm
from datetime import UTC, datetime
from airflow.sdk import DAG

loaded = sm.load_sqlmesh_contract({str(_FIXTURE_CONTRACT)!r})
dag = DAG(
    dag_id='sqlmesh_import_guard',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule='@daily',
)
graph = sm.build_sqlmesh_tasks(
    loaded,
    gateway_connections={{'postgres_analytics': 'pg_analytics'}},
    dag=dag,
)
assert graph.task_order == ('analytics.stg_orders', 'analytics.daily_customer_revenue')

spec = importlib.util.spec_from_file_location('example_dag', {str(_EXAMPLE_DAG)!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
assert module.dag.dag_id == 'sqlmesh_compiled_models_example'

for forbidden in ('sqlmesh', 'dbt', 'sqlglot'):
    assert not any(
        name == forbidden or name.startswith(forbidden + '.')
        for name in sys.modules
    ), f'Unexpected module imported: {{forbidden}}'
print('OK')
"""
        result = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            cwd=_REPO_ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == 'OK'

    def test_pyproject_and_uv_lock_exclude_sqlmesh(self) -> None:
        pyproject = tomllib.loads((_REPO_ROOT / 'pyproject.toml').read_text('utf-8'))
        deps = list(pyproject['project']['dependencies'])
        for group_deps in pyproject['project']['optional-dependencies'].values():
            deps.extend(group_deps)
        for group_deps in pyproject.get('dependency-groups', {}).values():
            deps.extend(group_deps)
        assert not any('sqlmesh' in str(dep).lower() for dep in deps)

        lock = tomllib.loads((_REPO_ROOT / 'uv.lock').read_text('utf-8'))
        locked_names = {pkg['name'].lower() for pkg in lock.get('package', [])}
        assert 'sqlmesh' not in locked_names

    def test_export_sqlmesh_project_raises_unavailable_guidance(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        real_import = importlib.import_module

        def _fake_import(name: str, package: str | None = None) -> Any:
            if name == 'sqlmesh' or name.startswith('sqlmesh.'):
                raise ModuleNotFoundError("No module named 'sqlmesh'")
            return real_import(name, package)

        monkeypatch.setattr(importlib, 'import_module', _fake_import)
        with pytest.raises(SQLMeshExporterUnavailableError) as exc_info:
            export_sqlmesh_project(tmp_path, tmp_path / 'out')
        message = str(exc_info.value)
        assert 'sqlglot~=30.8.0' in message
        assert 'uv run --no-project --with' in message
        assert 'build/CI-only' in message

    def test_sql_decorator_inventory_count_remains_17(self) -> None:
        decorator_names = sorted(
            name
            for name in dir(sql_decorators)
            if not name.startswith('_') and callable(getattr(sql_decorators, name))
        )
        assert len(decorator_names) == 17


class TestContractParsingAndValidation:
    """Validate schema parsing, digests, round-trip, and path safety."""

    def test_fixture_load_roundtrip_and_deterministic_topology(self) -> None:
        loaded = load_sqlmesh_contract(_FIXTURE_CONTRACT)
        artifact = loaded.artifact
        assert artifact.contract_version == CONTRACT_VERSION
        assert [m.name for m in artifact.topological_order()] == [
            'analytics.stg_orders',
            'analytics.daily_customer_revenue',
        ]
        reparsed_dict = parse_sqlmesh_contract(artifact.to_dict())
        reparsed_json = parse_sqlmesh_contract(json.loads(artifact.to_json()))
        assert reparsed_dict.to_dict() == artifact.to_dict()
        assert reparsed_json.to_dict() == artifact.to_dict()

    @pytest.mark.parametrize(
        'mutator',
        [
            lambda d: d.pop('contract_version'),
            lambda d: d.__setitem__('contract_version', 'airsql_sqlmesh_contract_v99'),
            lambda d: d['models'].append(copy.deepcopy(d['models'][0])),
            lambda d: d['models'][1].__setitem__(
                'physical_name', '"ANALYTICS"."STG_ORDERS"'
            ),
            lambda d: d['relations'].append(copy.deepcopy(d['relations'][0])),
            lambda d: d['models'][1].__setitem__('depends_on', ['analytics.missing']),
            lambda d: d['models'][0].__setitem__('sources', ['raw.missing']),
            lambda d: d['models'][0].__setitem__(
                'depends_on', ['analytics.daily_customer_revenue']
            ),
            lambda d: d.__setitem__('max_age_seconds', True),
            lambda d: d['models'][1].__setitem__('depends_on', 'analytics.stg_orders'),
            lambda d: d['models'][1].__setitem__(
                'depends_on', {'analytics.stg_orders': 1}
            ),
        ],
        ids=[
            'missing_version',
            'unsupported_version',
            'duplicate_model_name',
            'duplicate_normalized_physical_name',
            'duplicate_relation_name',
            'unknown_depends_on',
            'unknown_sources',
            'dependency_cycle',
            'bool_max_age_seconds',
            'str_instead_of_list',
            'dict_instead_of_list',
        ],
    )
    def test_rejects_invalid_contract_schemas(self, mutator: Any) -> None:
        raw = _make_inline_contract_dict()
        mutator(raw)
        with pytest.raises(SQLMeshContractError):
            parse_sqlmesh_contract(raw)

    def test_digest_mismatch_and_inline_disagreement(self, tmp_path: Path) -> None:
        sql_file = tmp_path / 'rendered' / 'stg.sql'
        _write_text(sql_file, _STG_SQL)
        bad_sha = _make_inline_contract_dict()
        bad_sha['models'][0]['rendered_sql_sha256'] = '0' * 64
        _write_json(tmp_path / 'bad_sha.json', bad_sha)
        with pytest.raises(SQLMeshContractError, match='SHA-256 mismatch'):
            load_sqlmesh_contract(tmp_path / 'bad_sha.json')

        mismatch = _make_inline_contract_dict()
        mismatch['models'][0]['rendered_sql_path'] = 'rendered/stg.sql'
        mismatch['models'][0]['rendered_sql'] = f'{_STG_SQL} -- inline drift'
        _write_json(tmp_path / 'mismatch.json', mismatch)
        with pytest.raises(SQLMeshContractError, match='disagrees'):
            load_sqlmesh_contract(tmp_path / 'mismatch.json')

    def test_path_traversal_and_symlink_escape_rejected(self, tmp_path: Path) -> None:
        outside = tmp_path / 'outside.sql'
        _write_text(outside, _STG_SQL)
        root = tmp_path / 'contract_root'
        root.mkdir()
        escape_link = root / 'rendered' / 'escape.sql'
        escape_link.parent.mkdir(parents=True)
        escape_link.symlink_to(outside)

        for bad_path in ('../outside.sql', str(outside), 'rendered/escape.sql'):
            raw = _make_inline_contract_dict()
            raw['models'][0]['rendered_sql'] = None
            raw['models'][0]['rendered_sql_path'] = bad_path
            contract_file = root / 'contract.json'
            _write_json(contract_file, raw)
            with pytest.raises(SQLMeshContractError):
                load_sqlmesh_contract(contract_file)

    @pytest.mark.parametrize(
        'filename', ['../bad.json', 'sub/bad.json', '..', '', 'dir\\bad.json']
    )
    def test_exporter_rejects_invalid_contract_filename(
        self, tmp_path: Path, filename: str
    ) -> None:
        ctx = _build_fake_export_context()
        with pytest.raises(SQLMeshContractError, match='contract_filename'):
            export_sqlmesh_context(
                ctx,
                tmp_path,
                options=SQLMeshExportOptions(contract_filename=filename),
            )


class TestGraphMappingAssetsAndSerialization:
    """Validate task wiring, canonical Asset URIs, and DAG serialization."""

    def test_gateway_mapping_topology_assets_and_operator_shape(self) -> None:
        with DAG(
            dag_id='sqlmesh_shape_test',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule='@daily',
        ) as dag:
            graph = build_sqlmesh_tasks(
                _FIXTURE_CONTRACT,
                gateway_connections={'postgres_analytics': 'pg_analytics'},
                dag=dag,
            )
        stg = graph.tasks['analytics.stg_orders']
        rev = graph.tasks['analytics.daily_customer_revenue']
        assert graph.task_order == (
            'analytics.stg_orders',
            'analytics.daily_customer_revenue',
        )
        assert stg.downstream_task_ids == {rev.task_id}
        assert rev.upstream_task_ids == {stg.task_id}
        assert [a.uri for a in stg.outlets] == [
            'airsql://database/pg_analytics/analytics.stg_orders'
        ]
        assert [a.uri for a in rev.outlets] == [
            'airsql://database/pg_analytics/analytics.daily_customer_revenue'
        ]
        assert {a.uri for a in stg.inlets} == {
            'airsql://database/pg_analytics/raw.orders'
        }
        assert {a.uri for a in rev.inlets} == {
            'airsql://database/pg_analytics/analytics.customer_segments',
            'airsql://database/pg_analytics/analytics.stg_orders',
        }
        for op in (stg, rev):
            assert isinstance(op, SQLReplaceOperator)
            assert isinstance(op, SQLMeshModelOperator)
            assert not op.sources
            json.dumps(op.definition.to_dict())
            assert op.inspect_static() is not None

    def test_unmapped_gateway_fails_closed(self) -> None:
        with pytest.raises(SQLMeshContractError, match='postgres_analytics'):
            build_sqlmesh_tasks(_FIXTURE_CONTRACT)

    def test_multi_model_dag_none_outside_context_raises_contract_error(self) -> None:
        with pytest.raises(SQLMeshContractError, match='active Airflow DAG'):
            build_sqlmesh_tasks(
                _FIXTURE_CONTRACT,
                gateway_connections={'postgres_analytics': 'pg_analytics'},
                dag=None,
            )

    def test_single_model_dag_none_outside_context_succeeds(self) -> None:
        raw = _make_inline_contract_dict()
        raw['models'] = [raw['models'][0]]
        artifact = parse_sqlmesh_contract(raw)
        graph = build_sqlmesh_tasks(
            artifact,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=None,
        )
        assert graph.task_order == ('analytics.stg_orders',)
        assert not graph.tasks['analytics.stg_orders'].has_dag()

    def test_multi_model_ambient_dag_context_succeeds_and_wires_dependencies(
        self,
    ) -> None:
        with DAG(
            dag_id='sqlmesh_ambient_dag_test',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule='@daily',
        ):
            graph = build_sqlmesh_tasks(
                _FIXTURE_CONTRACT,
                gateway_connections={'postgres_analytics': 'pg_analytics'},
            )
        stg = graph.tasks['analytics.stg_orders']
        rev = graph.tasks['analytics.daily_customer_revenue']
        assert graph.task_order == (
            'analytics.stg_orders',
            'analytics.daily_customer_revenue',
        )
        assert rev.upstream_task_ids == {stg.task_id}
        assert stg.downstream_task_ids == {rev.task_id}

    def test_dag_serialization_roundtrip(self) -> None:
        with DAG(
            dag_id='sqlmesh_ser_test',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule='@daily',
        ) as dag:
            graph = build_sqlmesh_tasks(
                _FIXTURE_CONTRACT,
                gateway_connections={'postgres_analytics': 'pg_analytics'},
                dag=dag,
            )
        blob = DagSerialization.to_dict(dag)
        restored = DagSerialization.from_dict(blob)
        assert restored.dag_id == 'sqlmesh_ser_test'
        expected_ids = {op.task_id for op in graph.tasks.values()}
        assert expected_ids == {task.task_id for task in restored.tasks}

    @pytest.mark.parametrize(
        'key',
        [
            'sql',
            'output_table',
            'mode',
            'sources',
            'source_table',
            'inlets',
            'outlets',
            'task_id',
            'dag',
            'task_group',
        ],
    )
    def test_forbidden_operator_kwargs_rejected(self, key: str) -> None:
        with pytest.raises(SQLMeshContractError, match='Forbidden keys'):
            SQLMeshBuildOptions(operator_kwargs={key: 'forbidden'})


class TestSQLOutputParity:
    """Validate real SQL execution parity against reference SQLMesh output."""

    def test_end_to_end_parity_and_managed_table_immutability(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend = _SQLiteFakeBackend()
        ref = _seed_reference(backend)
        segments_before = backend.fetch_rows('analytics.customer_segments')
        _patch_backend(monkeypatch, backend)

        graph = build_sqlmesh_tasks(
            _FIXTURE_CONTRACT,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_parity_test'),
        )
        ctx = _make_context(
            start=ref['interval']['data_interval_start'],
            end=ref['interval']['data_interval_end'],
        )
        for model_name in graph.task_order:
            graph.tasks[model_name].execute(ctx)

        assert backend.executed_targets == ref['expected_execution_order']
        for table_name, expected_rows in ref['expected_outputs'].items():
            assert backend.fetch_rows(table_name) == expected_rows
        assert backend.fetch_rows('analytics.customer_segments') == segments_before


class TestIntervalBoundaries:
    """Validate half-open interval boundaries and alignment enforcement."""

    def test_half_open_boundary_edge_rows_and_end_ds_inclusive(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spec = SQLMeshIntervalSpec(
            unit='day',
            start_date='2026-01-01',
            sql_interval_params=('start_ts', 'end_ts', 'start_ds', 'end_ds_inclusive'),
        )
        vars_out = compute_interval_variables(
            spec,
            data_interval_start=_INTERVAL_START,
            data_interval_end=_INTERVAL_END,
        )
        assert vars_out['end_ds_inclusive'] == '2026-01-15'
        assert vars_out['start_ts'] == '2026-01-15T00:00:00Z'
        assert vars_out['end_ts'] == '2026-01-16T00:00:00Z'

        backend = _SQLiteFakeBackend()
        ref = _seed_reference(backend)
        _patch_backend(monkeypatch, backend)
        graph = build_sqlmesh_tasks(
            _FIXTURE_CONTRACT,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_boundary_test'),
        )
        graph.tasks['analytics.stg_orders'].execute(_make_context())
        order_ids = [r['order_id'] for r in backend.fetch_rows('analytics.stg_orders')]
        assert order_ids == [101, 102, 104]
        assert ref['seed_tables']['raw.orders'][0]['created_at'] == (
            '2026-01-14T23:59:59Z'
        )
        assert ref['seed_tables']['raw.orders'][-1]['created_at'] == (
            '2026-01-16T00:00:00Z'
        )

    @pytest.mark.parametrize(
        ('unit', 'start', 'end'),
        [
            ('day', None, _INTERVAL_END),
            ('day', _INTERVAL_START, None),
            ('day', _INTERVAL_END, _INTERVAL_END),
            ('day', _INTERVAL_END, _INTERVAL_START),
            ('day', datetime(2026, 1, 15, 0, 0), _INTERVAL_END),  # noqa: DTZ001
            ('day', _INTERVAL_START, datetime(2026, 1, 16, 0, 0)),  # noqa: DTZ001
            ('day', datetime(2025, 12, 31, tzinfo=UTC), _INTERVAL_START),
            ('day', _INTERVAL_START, datetime(2026, 1, 21, tzinfo=UTC)),
            ('day', datetime(2026, 1, 15, 1, 0, tzinfo=UTC), _INTERVAL_END),
            (
                'hour',
                datetime(2026, 1, 15, 1, 15, tzinfo=UTC),
                datetime(2026, 1, 15, 2, 0, tzinfo=UTC),
            ),
            (
                'month',
                datetime(2026, 1, 2, tzinfo=UTC),
                datetime(2026, 2, 1, tzinfo=UTC),
            ),
        ],
        ids=[
            'missing_start',
            'missing_end',
            'start_eq_end',
            'start_gt_end',
            'naive_start',
            'naive_end',
            'before_start_date',
            'after_end_date',
            'misaligned_day',
            'misaligned_hour',
            'misaligned_month',
        ],
    )
    def test_invalid_intervals_fail_closed(
        self, unit: Any, start: Any, end: Any
    ) -> None:
        spec = SQLMeshIntervalSpec(
            unit=unit, start_date='2026-01-01', end_date='2026-01-19'
        )
        with pytest.raises(SQLMeshIntervalBoundaryError):
            compute_interval_variables(
                spec, data_interval_start=start, data_interval_end=end
            )

    def test_valid_hour_and_month_intervals(self) -> None:
        hour_vars = compute_interval_variables(
            SQLMeshIntervalSpec(unit='hour'),
            data_interval_start=datetime(2026, 1, 15, 4, 0, tzinfo=UTC),
            data_interval_end=datetime(2026, 1, 15, 5, 0, tzinfo=UTC),
        )
        assert hour_vars['start_ts'] == '2026-01-15T04:00:00Z'
        assert hour_vars['end_ds_inclusive'] == '2026-01-15'

        month_vars = compute_interval_variables(
            SQLMeshIntervalSpec(unit='month'),
            data_interval_start=datetime(2026, 1, 1, tzinfo=UTC),
            data_interval_end=datetime(2026, 2, 1, tzinfo=UTC),
        )
        assert month_vars['start_ds'] == '2026-01-01'
        assert month_vars['end_ds'] == '2026-02-01'
        assert month_vars['end_ds_inclusive'] == '2026-01-31'


class TestIndependentModelRetry:
    """Validate single-model retry without re-running upstream or double-rendering."""

    def test_retry_only_failed_model_same_and_fresh_instances(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend = _SQLiteFakeBackend(
            fail_once_targets={'analytics.daily_customer_revenue'}
        )
        ref = _seed_reference(backend)
        _patch_backend(monkeypatch, backend)
        ctx = _make_context()

        graph = build_sqlmesh_tasks(
            _FIXTURE_CONTRACT,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_retry_1'),
        )
        stg_op = graph.tasks['analytics.stg_orders']
        rev_op = graph.tasks['analytics.daily_customer_revenue']
        base_vars_snapshot = dict(rev_op._base_template_vars)

        stg_op.execute(ctx)
        with pytest.raises(RuntimeError, match='Transient failure'):
            rev_op.execute(ctx)
        rev_op.execute(ctx)
        assert rev_op._base_template_vars == base_vars_snapshot

        fresh_graph = build_sqlmesh_tasks(
            _FIXTURE_CONTRACT,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_retry_2'),
        )
        fresh_graph.tasks['analytics.daily_customer_revenue'].execute(ctx)

        assert backend.executed_targets == [
            'analytics.stg_orders',
            'analytics.daily_customer_revenue',
            'analytics.daily_customer_revenue',
        ]
        assert (
            backend.fetch_rows('analytics.daily_customer_revenue')
            == ref['expected_outputs']['analytics.daily_customer_revenue']
        )


class TestBundleVersionPairing:
    """Validate Airflow DAG bundle version isolation and fail-closed guards (#67)."""

    def test_bundle_va_survives_vb_deploy_and_executes_va_sql(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sql_va = _STG_SQL.replace('amount_cents AS INTEGER', 'amount_cents AS INTEGER')
        sql_vb = _STG_SQL.replace('amount_cents', 'amount_cents * 10')
        bundle_a = _make_bundle_dir(
            tmp_path / 'vA',
            bundle_version='vA',
            sql_overrides={'analytics.stg_orders': sql_va},
        )
        bundle_b = _make_bundle_dir(
            tmp_path / 'vB',
            bundle_version='vB',
            sql_overrides={'analytics.stg_orders': sql_vb},
        )
        backend = _SQLiteFakeBackend()
        ref = _seed_reference(backend)
        _patch_backend(monkeypatch, backend)

        loaded_a = load_sqlmesh_contract(
            'sqlmesh_contract.json',
            bundle=bundle_a,
            options=SQLMeshLoadOptions(expected_bundle_version='vA'),
        )
        graph_a = build_sqlmesh_tasks(
            loaded_a,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_bundle_va'),
            options=SQLMeshBuildOptions(
                expected_bundle_version='vA', require_bundle_version=True
            ),
        )
        # Deploy vB in parallel while vA run resumes on bundle_a.
        assert bundle_b.version == 'vB'
        ctx_a = _make_context(
            bundle=bundle_a, dag_run=SimpleNamespace(bundle_version='vA')
        )
        graph_a.tasks['analytics.stg_orders'].execute(ctx_a)
        assert (
            backend.fetch_rows('analytics.stg_orders')
            == ref['expected_outputs']['analytics.stg_orders']
        )

    def test_bundle_version_mismatch_fails_before_backend(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bundle_a = _make_bundle_dir(tmp_path / 'vA', bundle_version='vA')
        bundle_b = _make_bundle_dir(tmp_path / 'vB', bundle_version='vB')
        backend = _SQLiteFakeBackend()
        _patch_backend(monkeypatch, backend)

        graph = build_sqlmesh_tasks(
            load_sqlmesh_contract('sqlmesh_contract.json', bundle=bundle_a),
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_bundle_mismatch'),
            options=SQLMeshBuildOptions(expected_bundle_version='vA'),
        )
        ctx_mismatch = _make_context(
            bundle=bundle_b, dag_run=SimpleNamespace(bundle_version='vB')
        )
        with pytest.raises(SQLMeshBundleMismatchError) as exc_info:
            graph.tasks['analytics.stg_orders'].execute(ctx_mismatch)
        assert isinstance(exc_info.value, BundleVersionMismatchError)
        assert backend.calls == 0

    def test_expected_bundle_version_rejects_none_and_require_bundle_version(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        raw_unversioned = _make_inline_contract_dict(bundle_version=None)
        with pytest.raises(SQLMeshBundleMismatchError):
            parse_sqlmesh_contract(
                raw_unversioned,
                options=SQLMeshLoadOptions(expected_bundle_version='v1'),
            )
        with pytest.raises(SQLMeshBundleMismatchError):
            parse_sqlmesh_contract(
                raw_unversioned,
                options=SQLMeshLoadOptions(require_bundle_version=True),
            )

        bundle_a = _make_bundle_dir(tmp_path / 'vA', bundle_version='vA')
        backend = _SQLiteFakeBackend()
        _patch_backend(monkeypatch, backend)
        graph = build_sqlmesh_tasks(
            load_sqlmesh_contract('sqlmesh_contract.json', bundle=bundle_a),
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_bundle_require'),
            options=SQLMeshBuildOptions(require_bundle_version=True),
        )
        with pytest.raises(SQLMeshBundleMismatchError):
            graph.tasks['analytics.stg_orders'].execute(_make_context())
        assert backend.calls == 0

    def test_tampered_sql_in_bundle_fails_before_backend(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bundle_ok = _make_bundle_dir(tmp_path / 'ok', bundle_version='vA')
        graph = build_sqlmesh_tasks(
            load_sqlmesh_contract('sqlmesh_contract.json', bundle=bundle_ok),
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_bundle_tamper'),
        )
        tampered = _make_bundle_dir(
            tmp_path / 'tampered',
            bundle_version='vA',
            tamper_sql={'analytics.stg_orders': f'{_STG_SQL} -- tampered'},
        )
        backend = _SQLiteFakeBackend()
        _patch_backend(monkeypatch, backend)
        with pytest.raises(SQLMeshContractError, match='SHA-256 mismatch'):
            graph.tasks['analytics.stg_orders'].execute(_make_context(bundle=tampered))
        assert backend.calls == 0

    def test_bundle_path_traversal_raises_bundle_path_traversal_error(
        self, tmp_path: Path
    ) -> None:
        outside = tmp_path / 'escape.sql'
        _write_text(outside, _STG_SQL)
        bundle = _make_bundle_dir(tmp_path / 'bundle', bundle_version='vA')
        contract_file = bundle.root / 'sqlmesh_contract.json'
        raw = json.loads(contract_file.read_text(encoding='utf-8'))
        raw['models'][0]['rendered_sql_path'] = '../escape.sql'
        _write_json(contract_file, raw)
        with pytest.raises(BundlePathTraversalError):
            load_sqlmesh_contract('sqlmesh_contract.json', bundle=bundle)


class TestStaleArtifactRejection:
    """Validate expiration, max_age_seconds, and future-skew rejection."""

    @pytest.mark.parametrize(
        ('gen_delta', 'exp_delta', 'max_age', 'override_max_age'),
        [
            (timedelta(hours=-2), timedelta(hours=-1), None, None),
            (timedelta(minutes=-10), None, 60, None),
            (timedelta(minutes=-10), None, None, 60),
            (timedelta(hours=2), None, None, None),
        ],
        ids=['expired_at', 'contract_ttl', 'caller_ttl', 'future_skew'],
    )
    def test_load_and_parse_reject_expired_exceeded_ttl_and_future_skew(
        self,
        tmp_path: Path,
        gen_delta: timedelta,
        exp_delta: timedelta | None,
        max_age: int | None,
        override_max_age: int | None,
    ) -> None:
        raw = _make_inline_contract_dict(
            generated_at=_BASE_NOW + gen_delta,
            expires_at=_BASE_NOW + exp_delta if exp_delta is not None else None,
            max_age_seconds=max_age,
        )
        opts = SQLMeshLoadOptions(now=_BASE_NOW, max_age_seconds=override_max_age)
        with pytest.raises(SQLMeshStaleArtifactError):
            parse_sqlmesh_contract(raw, options=opts)

        path = tmp_path / 'stale.json'
        _write_json(path, raw)
        with pytest.raises(SQLMeshStaleArtifactError):
            load_sqlmesh_contract(path, options=opts)

    def test_runtime_execute_rejects_stale_artifact_before_backend(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        now = datetime.now(UTC)
        fresh_raw = _make_inline_contract_dict(
            generated_at=now - timedelta(minutes=1),
            expires_at=now + timedelta(hours=1),
        )
        artifact = parse_sqlmesh_contract(
            fresh_raw, options=SQLMeshLoadOptions(now=now)
        )
        graph = build_sqlmesh_tasks(
            artifact,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_stale_runtime'),
        )
        op = graph.tasks['analytics.stg_orders']
        op.sqlmesh_artifact_expires_at = (
            (now - timedelta(seconds=1)).isoformat().replace('+00:00', 'Z')
        )
        backend = _SQLiteFakeBackend()
        _patch_backend(monkeypatch, backend)
        with pytest.raises(SQLMeshStaleArtifactError):
            op.execute(_make_context())
        assert backend.calls == 0


class TestReadOnlyGuardAndStateMutationProhibition:
    """Validate ownership guards and prohibition of SQLMesh state mutation."""

    @pytest.mark.parametrize(
        ('mutator', 'error_cls'),
        [
            (
                lambda d: d['models'][0].__setitem__('ownership', 'sqlmesh_managed'),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['models'][0].__setitem__(
                    'physical_name', 'analytics.customer_segments'
                ),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['models'][0].__setitem__(
                    'physical_name', 'sqlmesh__analytics.stg_orders'
                ),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['models'][0].__setitem__(
                    'physical_name', 'sqlmesh._snapshots'
                ),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['models'][0].__setitem__(
                    'physical_name', 'sqlmesh._environments'
                ),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['models'][0].__setitem__(
                    'physical_name', 'sqlmesh._intervals'
                ),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['ownership'].__setitem__(
                    'allow_sqlmesh_state_mutation', True
                ),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['ownership'].__setitem__('publication', 'sqlmesh_managed'),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['ownership'].__setitem__(
                    'physical_naming', 'sqlmesh_versioned'
                ),
                SQLMeshOwnershipViolationError,
            ),
            (
                lambda d: d['relations'][1].__setitem__('access', 'read_write'),
                SQLMeshOwnershipViolationError,
            ),
        ],
    )
    def test_contract_ownership_and_state_targets_rejected(
        self, mutator: Any, error_cls: type[Exception]
    ) -> None:
        raw = _make_inline_contract_dict()
        mutator(raw)
        with pytest.raises(error_cls):
            parse_sqlmesh_contract(raw)

    def test_post_init_output_table_mutation_fails_before_backend(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        graph = build_sqlmesh_tasks(
            _FIXTURE_CONTRACT,
            gateway_connections={'postgres_analytics': 'pg_analytics'},
            dag=_make_dag('sqlmesh_post_init_guard'),
        )
        op = graph.tasks['analytics.stg_orders']
        op.output_table = Table(
            conn_id='pg_analytics',
            table_name='analytics.customer_segments',
            db_type='postgres',
        )
        backend = _SQLiteFakeBackend()
        _patch_backend(monkeypatch, backend)
        with pytest.raises(SQLMeshOwnershipViolationError):
            op.execute(_make_context())
        assert backend.calls == 0

    @pytest.mark.parametrize(
        ('sql_text', 'error_cls'),
        [
            ('DELETE FROM sqlmesh._snapshots', SQLMeshOwnershipViolationError),
            ('DROP TABLE analytics.stg_orders', SQLMeshUnsupportedFeatureError),
            ('SELECT 1; DROP TABLE analytics.stg_orders', SQLMeshContractError),
        ],
    )
    def test_mutating_sql_and_multi_statement_rejected(
        self,
        tmp_path: Path,
        sql_text: str,
        error_cls: type[Exception],
    ) -> None:
        raw = _make_inline_contract_dict(stg_sql=sql_text)
        artifact = parse_sqlmesh_contract(raw)
        with pytest.raises(error_cls):
            build_sqlmesh_tasks(
                artifact, gateway_connections={'postgres_analytics': 'pg_analytics'}
            )
        sql_file = tmp_path / 'bad.sql'
        _write_text(sql_file, sql_text)
        raw_file = copy.deepcopy(raw)
        raw_file['models'][0]['rendered_sql'] = None
        raw_file['models'][0]['rendered_sql_path'] = 'bad.sql'
        _write_json(tmp_path / 'contract.json', raw_file)
        with pytest.raises(error_cls):
            load_sqlmesh_contract(tmp_path / 'contract.json')


class TestUnsupportedFeatureMatrix:
    """Validate fail-closed rejection of unsupported SQLMesh features."""

    @pytest.mark.parametrize(
        'kind',
        [
            'INCREMENTAL_BY_TIME_RANGE',
            'INCREMENTAL_BY_UNIQUE_KEY',
            'INCREMENTAL_BY_PARTITION',
            'INCREMENTAL_UNMANAGED',
            'SCD_TYPE_2',
            'SCD_TYPE_2_BY_TIME',
            'SCD_TYPE_2_BY_COLUMN',
            'VIEW',
            'SEED',
            'EMBEDDED',
            'EXTERNAL',
            'PYTHON',
            'CUSTOM',
        ],
    )
    def test_unsupported_model_kinds_fail_closed(self, kind: str) -> None:
        raw = _make_inline_contract_dict()
        raw['models'][0]['kind'] = kind
        with pytest.raises(SQLMeshUnsupportedFeatureError):
            parse_sqlmesh_contract(raw)

    @pytest.mark.parametrize(
        'mutator',
        [
            lambda d: d['models'][0].__setitem__('language', 'python'),
            lambda d: d['models'][0].__setitem__('audits', ['not_null']),
            lambda d: d['models'][0].__setitem__('macros', ['@def foo()']),
            lambda d: d['models'][0].__setitem__(
                'pre_statements', ['ANALYZE raw.orders']
            ),
            lambda d: d['models'][0].__setitem__(
                'post_statements', ['ANALYZE analytics.stg_orders']
            ),
            lambda d: d['models'][0].__setitem__('python_env_keys', ['helper_fn']),
            lambda d: d['environment'].__setitem__('dialect', 'snowflake'),
            lambda d: d['ownership'].__setitem__('scheduling', 'sqlmesh'),
            lambda d: d['ownership'].__setitem__('backfills', 'sqlmesh'),
            lambda d: d['ownership'].__setitem__('snapshots', 'sqlmesh'),
        ],
        ids=[
            'python_lang',
            'audits',
            'macros',
            'pre_statements',
            'post_statements',
            'python_env_keys',
            'snowflake_dialect',
            'scheduling_sqlmesh',
            'backfills_sqlmesh',
            'snapshots_sqlmesh',
        ],
    )
    def test_unsupported_language_audits_macros_hooks_env_dialect_ownership(
        self, mutator: Any
    ) -> None:
        raw = _make_inline_contract_dict()
        mutator(raw)
        with pytest.raises(SQLMeshUnsupportedFeatureError):
            parse_sqlmesh_contract(raw)

    @pytest.mark.parametrize(
        'bad_sql',
        [
            'SELECT * FROM raw.orders WHERE dt = @start_ds',
            'SELECT * FROM raw.orders WHERE dt = @end_ds',
            'SELECT @def(x) FROM raw.orders',
            'SELECT @each([1], x -> x) FROM raw.orders',
            'SELECT @if(true, 1, 0) FROM raw.orders',
            "SELECT @var('x') FROM raw.orders",
            'SELECT {% if true %}1{% endif %} FROM raw.orders',
            "SELECT * FROM {{ ref('orders') }}",
            'SELECT {{ foo }} FROM raw.orders',
        ],
        ids=[
            'start_ds_macro',
            'end_ds_macro',
            'def_macro',
            'each_macro',
            'if_macro',
            'var_macro',
            'jinja_block',
            'dbt_ref',
            'undeclared_jinja',
        ],
    )
    def test_unsupported_sql_tokens_and_jinja_fail_closed(self, bad_sql: str) -> None:
        raw = _make_inline_contract_dict(stg_sql=bad_sql)
        artifact = parse_sqlmesh_contract(raw)
        with pytest.raises(SQLMeshUnsupportedFeatureError):
            build_sqlmesh_tasks(
                artifact, gateway_connections={'postgres_analytics': 'pg_analytics'}
            )

    @pytest.mark.parametrize(
        'macro_sql',
        [
            'SELECT @my_custom_macro FROM raw.orders',
            'SELECT @my_custom_macro(a, b) FROM raw.orders',
            'SELECT * FROM raw.orders WHERE flag = @unknown',
        ],
        ids=['custom_macro', 'custom_macro_with_args', 'unknown_macro'],
    )
    def test_arbitrary_unrendered_sqlmesh_macros_fail_closed(
        self, macro_sql: str
    ) -> None:
        with pytest.raises(SQLMeshUnsupportedFeatureError) as exc_info:
            validate_rendered_sql_safety(macro_sql, model_name='analytics.stg_orders')
        assert exc_info.value.feature_code == 'unsupported_macro'

    @pytest.mark.parametrize(
        'safe_sql',
        [
            "SELECT 'user@example.com' AS email FROM raw.orders",
            'SELECT payload @> \'{"ok": true}\'::jsonb FROM raw.orders',
            'SELECT payload <@ \'{"ok": true}\'::jsonb FROM raw.orders',
            "SELECT search_vec @@ to_tsquery('paid') FROM raw.orders",
        ],
        ids=[
            'email_literal',
            'pg_contains_op',
            'pg_contained_by_op',
            'pg_textsearch_match_op',
        ],
    )
    def test_email_literal_and_postgres_at_operators_pass_safety_check(
        self, safe_sql: str
    ) -> None:
        validate_rendered_sql_safety(safe_sql, model_name='analytics.stg_orders')


class TestLazyExporter:
    """Validate fake SQLMesh context export round-trip and fail-closed writes."""

    def test_export_sqlmesh_context_roundtrip_and_sentinel_replacement(
        self, tmp_path: Path
    ) -> None:
        ctx = _build_fake_export_context()
        exported = export_sqlmesh_context(
            ctx,
            tmp_path / 'out',
            options=SQLMeshExportOptions(
                airflow_conn_id='pg_analytics',
                readonly_managed_relations=('analytics.customer_segments',),
                generated_at=_BASE_NOW,
            ),
        )
        assert exported.contract_path.exists()
        stg_sql = exported.sql_paths['analytics.stg_orders'].read_text('utf-8')
        assert '{{ start_ts }}' in stg_sql
        assert '{{ end_ts }}' in stg_sql
        assert '{{ execution_ds }}' in stg_sql
        for sentinel in (
            SENTINEL_START_TS,
            SENTINEL_END_TS,
            SENTINEL_START_DS,
            SENTINEL_END_DS,
            SENTINEL_EXEC_DS,
        ):
            assert sentinel not in stg_sql

        loaded = load_sqlmesh_contract(exported.contract_path)
        graph = build_sqlmesh_tasks(loaded, dag=_make_dag('sqlmesh_exporter_rt'))
        assert graph.task_order == (
            'analytics.stg_orders',
            'analytics.daily_customer_revenue',
        )
        assert 'analytics.customer_segments' in graph.managed_readonly_tables
        assert list((tmp_path / 'out').rglob('*.airsql-tmp-*')) == []

    @pytest.mark.parametrize(
        'readonly_relations',
        [
            ('analytics.seg', 'ANALYTICS.SEG'),
            (
                SQLMeshRelationRef(
                    name='analytics.seg_a',
                    physical_name='analytics.seg',
                    ownership='sqlmesh_managed',
                    access='read_only',
                    gateway='postgres_analytics',
                    dialect='postgres',
                ),
                SQLMeshRelationRef(
                    name='analytics.seg_b',
                    physical_name='"ANALYTICS"."SEG"',
                    ownership='sqlmesh_managed',
                    access='read_only',
                    gateway='postgres_analytics',
                    dialect='postgres',
                ),
            ),
        ],
        ids=['duplicate_normalized_strings', 'colliding_relation_ref_physical_names'],
    )
    def test_export_rejects_duplicate_or_colliding_readonly_aliases(
        self,
        tmp_path: Path,
        readonly_relations: tuple[str | SQLMeshRelationRef, ...],
    ) -> None:
        ctx = _build_fake_export_context()
        out_dir = tmp_path / 'out'
        with pytest.raises(SQLMeshContractError):
            export_sqlmesh_context(
                ctx,
                out_dir,
                options=SQLMeshExportOptions(
                    airflow_conn_id='pg_analytics',
                    readonly_managed_relations=readonly_relations,
                    generated_at=_BASE_NOW,
                ),
            )
        assert not out_dir.exists()

    def test_export_atomic_staged_write_cleans_up_fresh_dir_on_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ctx = _build_fake_export_context()
        out_dir = tmp_path / 'fresh_out'
        real_write_text = Path.write_text
        write_calls = 0

        def _fail_second_write(
            self: Path,
            data: str,
            encoding: str | None = None,
            errors: str | None = None,
            newline: str | None = None,
        ) -> int:
            nonlocal write_calls
            write_calls += 1
            if write_calls == 2:
                raise OSError('disk full')
            return real_write_text(
                self, data, encoding=encoding, errors=errors, newline=newline
            )

        monkeypatch.setattr(Path, 'write_text', _fail_second_write)
        with pytest.raises(OSError, match='disk full'):
            export_sqlmesh_context(
                ctx,
                out_dir,
                options=SQLMeshExportOptions(
                    airflow_conn_id='pg_analytics',
                    readonly_managed_relations=('analytics.customer_segments',),
                    generated_at=_BASE_NOW,
                ),
            )
        assert write_calls == 2
        if out_dir.exists():
            assert [p for p in out_dir.rglob('*') if p.is_file()] == []
            assert list(out_dir.rglob('*.airsql-tmp-*')) == []
            assert list(out_dir.rglob('*.airsql-bak-*')) == []

    def test_export_atomic_staged_write_preserves_existing_files_on_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ctx = _build_fake_export_context()
        out_dir = tmp_path / 'existing_out'
        export_sqlmesh_context(
            ctx,
            out_dir,
            options=SQLMeshExportOptions(
                airflow_conn_id='pg_analytics',
                readonly_managed_relations=('analytics.customer_segments',),
                generated_at=_BASE_NOW,
            ),
        )
        assert list(out_dir.rglob('*.airsql-tmp-*')) == []
        before_files = {
            p.relative_to(out_dir): p.read_bytes()
            for p in out_dir.rglob('*')
            if p.is_file()
        }
        assert before_files

        real_write_text = Path.write_text
        write_calls = 0

        def _fail_second_write(
            self: Path,
            data: str,
            encoding: str | None = None,
            errors: str | None = None,
            newline: str | None = None,
        ) -> int:
            nonlocal write_calls
            write_calls += 1
            if write_calls == 2:
                raise OSError('disk full')
            return real_write_text(
                self, data, encoding=encoding, errors=errors, newline=newline
            )

        monkeypatch.setattr(Path, 'write_text', _fail_second_write)
        with pytest.raises(OSError, match='disk full'):
            export_sqlmesh_context(
                ctx,
                out_dir,
                options=SQLMeshExportOptions(
                    airflow_conn_id='pg_analytics',
                    readonly_managed_relations=('analytics.customer_segments',),
                    generated_at=_BASE_NOW + timedelta(minutes=5),
                ),
            )
        assert write_calls == 2
        assert list(out_dir.rglob('*.airsql-tmp-*')) == []
        assert list(out_dir.rglob('*.airsql-bak-*')) == []
        after_files = {
            p.relative_to(out_dir): p.read_bytes()
            for p in out_dir.rglob('*')
            if p.is_file()
        }
        assert after_files == before_files

    def test_export_rollback_restores_existing_files_on_replace_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ctx_v1 = _build_fake_export_context()
        out_dir = tmp_path / 'existing_replace_out'
        export_sqlmesh_context(
            ctx_v1,
            out_dir,
            options=SQLMeshExportOptions(
                airflow_conn_id='pg_analytics',
                readonly_managed_relations=('analytics.customer_segments',),
                generated_at=_BASE_NOW,
            ),
        )
        before_files = {
            p.relative_to(out_dir): p.read_bytes()
            for p in out_dir.rglob('*')
            if p.is_file()
        }
        assert len(before_files) == 3

        ctx_v2 = _build_fake_export_context()
        ctx_v2.models['analytics.stg_orders'] = _FakeModel(
            name='analytics.stg_orders',
            sql_text=(
                'SELECT order_id, customer_id, amount_cents, 1 AS gen_v2 '
                'FROM raw.orders '
                "WHERE created_at >= '@start_ts' AND created_at < '@end_ts' "
                "AND '@execution_ds' IS NOT NULL"
            ),
            depends_on=('raw.orders',),
            columns_to_types={'order_id': 'integer', 'customer_id': 'integer'},
            description='Staged paid orders v2.',
        )

        real_replace = Path.replace
        replaced_sql_targets: list[Path] = []

        def _fail_contract_replace(self: Path, target: str | Path) -> Path:
            target_path = Path(target)
            if (
                '.airsql-tmp-' in self.name
                and target_path.name == 'sqlmesh_contract.json'
            ):
                raise OSError('rename failed')
            if '.airsql-tmp-' in self.name and target_path.suffix == '.sql':
                replaced_sql_targets.append(target_path)
            return real_replace(self, target)

        monkeypatch.setattr(Path, 'replace', _fail_contract_replace)
        with pytest.raises(OSError, match='rename failed'):
            export_sqlmesh_context(
                ctx_v2,
                out_dir,
                options=SQLMeshExportOptions(
                    airflow_conn_id='pg_analytics',
                    readonly_managed_relations=('analytics.customer_segments',),
                    generated_at=_BASE_NOW + timedelta(minutes=5),
                ),
            )
        assert len(replaced_sql_targets) == 2
        assert list(out_dir.rglob('*.airsql-tmp-*')) == []
        assert list(out_dir.rglob('*.airsql-bak-*')) == []
        after_files = {
            p.relative_to(out_dir): p.read_bytes()
            for p in out_dir.rglob('*')
            if p.is_file()
        }
        assert after_files == before_files

    def test_export_rollback_cleans_up_fresh_dir_on_replace_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ctx = _build_fake_export_context()
        out_dir = tmp_path / 'fresh_replace_out'
        real_replace = Path.replace
        replaced_sql_targets: list[Path] = []

        def _fail_contract_replace(self: Path, target: str | Path) -> Path:
            target_path = Path(target)
            if (
                '.airsql-tmp-' in self.name
                and target_path.name == 'sqlmesh_contract.json'
            ):
                raise OSError('rename failed')
            if '.airsql-tmp-' in self.name and target_path.suffix == '.sql':
                replaced_sql_targets.append(target_path)
            return real_replace(self, target)

        monkeypatch.setattr(Path, 'replace', _fail_contract_replace)
        with pytest.raises(OSError, match='rename failed'):
            export_sqlmesh_context(
                ctx,
                out_dir,
                options=SQLMeshExportOptions(
                    airflow_conn_id='pg_analytics',
                    readonly_managed_relations=('analytics.customer_segments',),
                    generated_at=_BASE_NOW,
                ),
            )
        assert len(replaced_sql_targets) == 2
        if out_dir.exists():
            assert [p for p in out_dir.rglob('*') if p.is_file()] == []
            assert list(out_dir.rglob('*.airsql-tmp-*')) == []
            assert list(out_dir.rglob('*.airsql-bak-*')) == []

    @pytest.mark.parametrize(
        ('model_kwargs', 'error_cls'),
        [
            ({'kind': 'INCREMENTAL_BY_TIME_RANGE'}, SQLMeshUnsupportedFeatureError),
            ({'language': 'python', 'is_python': True}, SQLMeshUnsupportedFeatureError),
            ({'audits': ('not_null',)}, SQLMeshUnsupportedFeatureError),
            ({'macros': ('@def m()',)}, SQLMeshUnsupportedFeatureError),
            ({'pre_statements': ('SELECT 1',)}, SQLMeshUnsupportedFeatureError),
            ({'python_env': {'fn': object()}}, SQLMeshUnsupportedFeatureError),
            (
                {'physical_name': 'analytics.customer_segments'},
                SQLMeshOwnershipViolationError,
            ),
        ],
        ids=[
            'incremental',
            'python',
            'audited',
            'macro',
            'hooked',
            'python_env',
            'managed_target_collision',
        ],
    )
    def test_export_sqlmesh_context_fails_closed_without_writing_files(
        self,
        tmp_path: Path,
        model_kwargs: dict[str, Any],
        error_cls: type[Exception],
    ) -> None:
        bad_model = _FakeModel(
            name='analytics.bad_model',
            sql_text='SELECT 1 FROM raw.orders',
            **model_kwargs,
        )
        ctx = _FakeContext({'analytics.bad_model': bad_model})
        out_dir = tmp_path / 'out'
        with pytest.raises(error_cls):
            export_sqlmesh_context(
                ctx,
                out_dir,
                options=SQLMeshExportOptions(
                    readonly_managed_relations=('analytics.customer_segments',)
                ),
            )
        assert not out_dir.exists()

    def test_exporter_main_returns_2_when_sqlmesh_absent(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        real_import = importlib.import_module

        def _fake_import(name: str, package: str | None = None) -> Any:
            if name == 'sqlmesh' or name.startswith('sqlmesh.'):
                raise ModuleNotFoundError("No module named 'sqlmesh'")
            return real_import(name, package)

        monkeypatch.setattr(importlib, 'import_module', _fake_import)
        code = exporter_main(['--project', '.', '--output', str(tmp_path / 'out')])
        assert code == 2


class TestExampleDAG:
    """Validate offline parse and serialization of examples/sqlmesh_compiled_models_dag.py."""

    def test_example_dag_offline_parse_wiring_assets_and_serialization(self) -> None:
        sqlglot_before = any(
            name == 'sqlglot' or name.startswith('sqlglot.') for name in sys.modules
        )
        module = _load_example_dag_module()
        dag = module.dag
        assert isinstance(dag, DAG)
        assert isinstance(module.sqlmesh_group, TaskGroup)

        tasks_by_id = {task.task_id: task for task in dag.tasks}
        stg_id = 'sqlmesh_models.sqlmesh__analytics__stg_orders'
        rev_id = 'sqlmesh_models.sqlmesh__analytics__daily_customer_revenue'
        assert set(tasks_by_id) == {stg_id, rev_id}
        assert tasks_by_id[stg_id].downstream_task_ids == {rev_id}
        assert tasks_by_id[rev_id].upstream_task_ids == {stg_id}
        assert tasks_by_id[stg_id].retries == 2
        assert tasks_by_id[rev_id].retries == 2
        assert [a.uri for a in tasks_by_id[stg_id].outlets] == [
            'airsql://database/pg_analytics/analytics.stg_orders'
        ]
        assert [a.uri for a in tasks_by_id[rev_id].outlets] == [
            'airsql://database/pg_analytics/analytics.daily_customer_revenue'
        ]

        serialized = DagSerialization.to_dict(dag)
        restored = DagSerialization.from_dict(serialized)
        assert restored.dag_id == 'sqlmesh_compiled_models_example'
        assert {task.task_id for task in restored.tasks} == {stg_id, rev_id}
        assert not any(
            name == 'sqlmesh' or name.startswith('sqlmesh.') for name in sys.modules
        )
        if not sqlglot_before:
            assert not any(
                name == 'sqlglot' or name.startswith('sqlglot.') for name in sys.modules
            )
