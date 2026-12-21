"""Offline validation tests for all example DAGs under examples/ (#75)."""

from __future__ import annotations

import ast
import importlib.util
import json
import subprocess
import sys
import tomllib
import types
from datetime import UTC, datetime
from pathlib import Path

import pytest
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, TaskGroup
from airflow.serialization.serialized_objects import DagSerialization

from airsql import sql

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLES_DIR = REPO_ROOT / 'examples'
PYPROJECT_PATH = REPO_ROOT / 'pyproject.toml'

EXPECTED_EXAMPLE_FILES = frozenset({
    'cross_db_join_revenue_dag.py',
    'dbt_compiled_models_dag.py',
    'dlt_to_airsql_dag.py',
    'file_check_preload_dag.py',
    'hitl_approval_dag.py',
    'partition_alignment_dag.py',
    'sqlmesh_compiled_models_dag.py',
})

EXPECTED_DAG_IDS = frozenset({
    'cross_db_join_revenue_example',
    'dbt_compiled_models_example',
    'dbt_cross_engine_revenue_example',
    'dlt_to_airsql_asset_consumer_example',
    'dlt_to_airsql_same_dag_example',
    'example_daily_events_rollup_consumer',
    'example_daily_orders_producer',
    'example_daily_payments_producer',
    'example_daily_reconciliation_consumer',
    'example_hourly_events_producer',
    'file_check_preload_example',
    'hitl_approval_materialization_example',
    'sqlmesh_compiled_models_example',
})

AST_FORBIDDEN_IMPORTS = (
    'dlt',
    'datafusion',
    'polars',
    'duckdb',
    'sqlglot',
    'airflow.providers.standard.operators.hitl',
    'sqlmesh',
    'dbt',
)

SUBPROCESS_FORBIDDEN_IMPORTS = (
    'dlt',
    'datafusion',
    'polars',
    'duckdb',
    'sqlglot',
    'airflow.providers.standard.operators.hitl',
)


def _discover_example_files() -> list[Path]:
    return sorted(EXAMPLES_DIR.glob('*.py'))


def _is_type_checking_guard(node: ast.expr) -> bool:
    if isinstance(node, ast.Name):
        return node.id == 'TYPE_CHECKING'
    if isinstance(node, ast.Attribute):
        return node.attr == 'TYPE_CHECKING'
    return False


def _matches_forbidden(module_name: str, forbidden: tuple[str, ...]) -> bool:
    return any(
        module_name == target or module_name.startswith(f'{target}.')
        for target in forbidden
    )


def _collect_runtime_module_level_imports(tree: ast.Module) -> list[str]:
    found: list[str] = []

    def _visit(stmts: list[ast.stmt]) -> None:
        for stmt in stmts:
            if isinstance(stmt, ast.If) and _is_type_checking_guard(stmt.test):
                _visit(stmt.orelse)
                continue
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                continue
            if isinstance(stmt, ast.Import):
                found.extend(alias.name for alias in stmt.names)
                continue
            if isinstance(stmt, ast.ImportFrom) and stmt.module is not None:
                found.append(stmt.module)
                continue
            for child in ast.iter_child_nodes(stmt):
                if isinstance(child, ast.stmt):
                    _visit([child])

    _visit(tree.body)
    return found


def test_expected_example_files_present() -> None:
    discovered = {path.name for path in _discover_example_files()}
    assert EXPECTED_EXAMPLE_FILES.issubset(discovered)
    assert discovered == EXPECTED_EXAMPLE_FILES


@pytest.mark.parametrize(
    'example_path',
    _discover_example_files(),
    ids=lambda path: path.name,
)
def test_example_ast_no_eager_optional_imports(example_path: Path) -> None:
    source = example_path.read_text(encoding='utf-8')
    tree = ast.parse(source, filename=str(example_path))
    imports = _collect_runtime_module_level_imports(tree)
    violations = [
        name for name in imports if _matches_forbidden(name, AST_FORBIDDEN_IMPORTS)
    ]
    assert violations == [], (
        f'{example_path.name} eagerly imports optional packages: {violations}'
    )


def test_all_example_dags_parse_and_serialize_roundtrip() -> None:
    marker = 'DAGBAG_RESULT:'
    probe = (
        'import contextlib, io, json\n'
        'from airflow.dag_processing.dagbag import DagBag\n'
        'from airflow.serialization.serialized_objects import DagSerialization\n'
        f'examples_dir = {str(EXAMPLES_DIR)!r}\n'
        'with contextlib.redirect_stdout(io.StringIO()):\n'
        '    bag = DagBag(dag_folder=examples_dir, safe_mode=False)\n'
        '    mismatches = []\n'
        '    task_counts = {}\n'
        '    for dag_id, dag in sorted(bag.dags.items()):\n'
        '        expected_tasks = sorted(t.task_id for t in dag.tasks)\n'
        '        task_counts[dag_id] = len(expected_tasks)\n'
        '        restored = DagSerialization.from_dict(DagSerialization.to_dict(dag))\n'
        '        restored_tasks = sorted(t.task_id for t in restored.tasks)\n'
        '        if restored.dag_id != dag_id or restored_tasks != expected_tasks:\n'
        '            mismatches.append({\n'
        "                'dag_id': dag_id,\n"
        "                'restored_dag_id': restored.dag_id,\n"
        "                'expected_tasks': expected_tasks,\n"
        "                'restored_tasks': restored_tasks,\n"
        '            })\n'
        'payload = {\n'
        "    'import_errors': bag.import_errors,\n"
        "    'dag_ids': sorted(bag.dags),\n"
        "    'roundtrip_mismatches': mismatches,\n"
        "    'task_counts': task_counts,\n"
        '}\n'
        f'print({marker!r} + json.dumps(payload), flush=True)\n'
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', probe],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f'DagBag subprocess failed:\n{proc.stderr}'
    result_lines = [
        line for line in proc.stdout.splitlines() if line.startswith(marker)
    ]
    assert len(result_lines) == 1, (
        f'Expected single {marker!r} line in stdout, got:\n{proc.stdout}'
    )
    payload = json.loads(result_lines[0].removeprefix(marker))
    assert payload['import_errors'] == {}
    assert set(payload['dag_ids']) == EXPECTED_DAG_IDS
    assert payload['roundtrip_mismatches'] == []


@pytest.mark.parametrize(
    'example_path',
    _discover_example_files(),
    ids=lambda path: path.name,
)
def test_example_fresh_subprocess_zero_eager_optional_imports(
    example_path: Path,
) -> None:
    probe = (
        'import importlib.util, json, sys; '
        f'sys.path.insert(0, {str(REPO_ROOT)!r}); '
        f'spec = importlib.util.spec_from_file_location("example_probe", {str(example_path)!r}); '
        'mod = importlib.util.module_from_spec(spec); '
        'sys.modules["example_probe"] = mod; '
        'spec.loader.exec_module(mod); '
        f'targets = {SUBPROCESS_FORBIDDEN_IMPORTS!r}; '
        'loaded = [t for t in targets if t in sys.modules or any(k.startswith(t + ".") for k in sys.modules)]; '
        'print(json.dumps(sorted(loaded)))'
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', probe],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f'{example_path.name} failed:\n{proc.stderr}'
    loaded = json.loads(proc.stdout)
    if example_path.name == 'hitl_approval_dag.py':
        # build_hitl_materialization_tasks() instantiates SQLHITLApprovalOperator at
        # DAG-build time, which calls airsql.approvals.load_airflow_hitl_operators()
        # and imports airflow.providers.standard.operators.hitl. Data/ML/dlt extras
        # must remain unloaded.
        assert loaded == ['airflow.providers.standard.operators.hitl']
    else:
        assert loaded == []


def _load_dlt_example_module():
    example_path = EXAMPLES_DIR / 'dlt_to_airsql_dag.py'
    spec = importlib.util.spec_from_file_location('dlt_example_mod', example_path)
    assert spec is not None
    assert spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules['dlt_example_mod'] = mod
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.modules.pop('dlt_example_mod', None)
    return mod


def test_dlt_example_specific_contract() -> None:
    mod = _load_dlt_example_module()

    assert callable(mod.build_dlt_pipeline_tasks_group)
    assert mod.RAW_CRM_ORDERS.as_asset().uri == (
        'airsql://database/pg_warehouse/raw_crm.orders'
    )
    assert mod.ORDERS_SILVER.as_asset().uri == (
        'airsql://database/pg_warehouse/analytics.orders_silver'
    )
    assert mod.CUSTOMER_ORDERS_MART.as_asset().uri == (
        'airsql://database/pg_warehouse/analytics.customer_orders_mart'
    )

    same_dag = mod.same_dag
    assert same_dag.dag_id == 'dlt_to_airsql_same_dag_example'
    assert 'crm_orders_ingest' in same_dag.task_group_dict
    assert 'crm_orders_ingest.run_dlt_crm_orders' in same_dag.task_ids
    ingest_task = same_dag.get_task('crm_orders_ingest.run_dlt_crm_orders')
    outlet_uris = {asset.uri for asset in ingest_task.outlets}
    assert mod.RAW_CRM_ORDERS.as_asset().uri in outlet_uris
    assert 'check_raw_orders_not_null' in ingest_task.downstream_task_ids
    assert (
        'merge_orders_silver'
        in same_dag.get_task('check_raw_orders_not_null').downstream_task_ids
    )
    assert (
        'check_orders_silver_freshness'
        in same_dag.get_task('merge_orders_silver').downstream_task_ids
    )

    consumer_dag = mod.asset_consumer_dag
    assert consumer_dag.dag_id == 'dlt_to_airsql_asset_consumer_example'
    assert 'build_customer_orders_mart' in consumer_dag.task_ids

    with PYPROJECT_PATH.open('rb') as handle:
        raw = tomllib.load(handle)
    project = raw['project']
    all_deps = list(project['dependencies'])
    for extra_deps in project['optional-dependencies'].values():
        all_deps.extend(extra_deps)
    assert all(not dep.lower().startswith('dlt') for dep in all_deps)


def test_dlt_pipeline_tasks_group_builder_wires_add_run_and_asset_handoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mod = _load_dlt_example_module()
    pipeline_calls: list[dict[str, object]] = []
    group_init_calls: list[dict[str, object]] = []
    add_run_calls: list[dict[str, object]] = []
    sentinel_pipeline = object()

    def _fake_pipeline(**kwargs: object) -> object:
        pipeline_calls.append(dict(kwargs))
        return sentinel_pipeline

    fake_dlt = types.SimpleNamespace(pipeline=_fake_pipeline)

    class FakePipelineTasksGroup(TaskGroup):
        def __init__(
            self,
            pipeline_group_name: str,
            *,
            use_data_folder: bool = False,
            wipe_local_data: bool = True,
        ) -> None:
            group_init_calls.append({
                'pipeline_group_name': pipeline_group_name,
                'use_data_folder': use_data_folder,
                'wipe_local_data': wipe_local_data,
            })
            super().__init__(group_id=pipeline_group_name)

        def add_run(
            self,
            pipeline: object,
            data: object,
            *,
            decompose: str = 'none',
            table_name: str | None = None,
            write_disposition: str | None = None,
            **kwargs: object,
        ) -> list[EmptyOperator]:
            add_run_calls.append({
                'pipeline': pipeline,
                'data': data,
                'decompose': decompose,
                'table_name': table_name,
                'write_disposition': write_disposition,
                **kwargs,
            })
            with self:
                extract = EmptyOperator(task_id='extract')
                load = EmptyOperator(task_id='load')
                extract >> load
            return [extract, load]

    with DAG(
        dag_id='test_dlt_builder',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
        catchup=False,
    ) as dag:
        dlt_group = mod.build_dlt_pipeline_tasks_group(
            dag,
            target_table=mod.RAW_CRM_ORDERS,
            dlt_module=fake_dlt,
            pipeline_tasks_group_cls=FakePipelineTasksGroup,
        )

        @sql.check.not_null(
            table=mod.RAW_CRM_ORDERS,
            columns=['order_id', 'customer_id'],
            allow_empty=False,
        )
        def check_raw_orders_not_null() -> None:
            """Check raw CRM order keys."""

        @sql.merge(
            output_table=mod.ORDERS_SILVER,
            source_table=mod.RAW_CRM_ORDERS,
            conflict_columns=['order_id'],
        )
        def merge_orders_silver() -> str:
            return 'SELECT order_id, customer_id FROM raw_crm.orders'

        dlt_group >> check_raw_orders_not_null() >> merge_orders_silver()

    assert pipeline_calls == [
        {
            'pipeline_name': 'crm_orders_ingest',
            'destination': 'postgres',
            'dataset_name': 'raw_crm',
        }
    ]
    assert group_init_calls == [
        {
            'pipeline_group_name': 'crm_orders_ingest',
            'use_data_folder': False,
            'wipe_local_data': True,
        }
    ]
    assert add_run_calls == [
        {
            'pipeline': sentinel_pipeline,
            'data': mod._load_crm_orders_source,
            'decompose': 'serialize',
            'table_name': 'orders',
            'write_disposition': 'merge',
        }
    ]

    extract_task = dag.get_task('crm_orders_ingest.extract')
    load_task = dag.get_task('crm_orders_ingest.load')
    assert not extract_task.outlets
    assert {asset.uri for asset in load_task.outlets} == {
        'airsql://database/pg_warehouse/raw_crm.orders'
    }
    assert 'check_raw_orders_not_null' in load_task.downstream_task_ids
    assert (
        'merge_orders_silver'
        in dag.get_task('check_raw_orders_not_null').downstream_task_ids
    )

    restored = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    assert sorted(t.task_id for t in restored.tasks) == sorted(
        t.task_id for t in dag.tasks
    )

    real_find_spec = importlib.util.find_spec

    def _hide_dlt(name: str, package: str | None = None):
        if name == 'dlt':
            return None
        return real_find_spec(name, package)

    monkeypatch.setattr(importlib.util, 'find_spec', _hide_dlt)
    with (
        DAG(
            dag_id='test_dlt_no_fallback',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule='@daily',
            catchup=False,
        ) as no_fallback_dag,
        pytest.raises(ModuleNotFoundError, match='dlt'),
    ):
        mod.build_dlt_pipeline_tasks_group(
            no_fallback_dag,
            target_table=mod.RAW_CRM_ORDERS,
            allow_offline_fallback=False,
        )
