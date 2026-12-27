"""Public API contract tests locking AirSQL's 1.0 surface (#75)."""

from __future__ import annotations

import inspect
import json
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any, cast

import pytest

import airsql
from airsql import (
    File,
    Table,
    approvals,
    async_metadata,
    bundles,
    checks,
    cursors,
    dbt,
    modes,
    operators,
    partitions,
    scd2,
    sensors,
    sql,
    sqlmesh,
    staging,
    transfers,
)
from airsql.cli.exit_codes import CLIError, CLIMissingExtraError
from airsql.planner.cross_engine import CrossEnginePlanError

REPO_ROOT = Path(__file__).resolve().parent.parent
AUDIT_SCRIPT = REPO_ROOT / 'scripts' / 'audit_public_api.py'
PYPROJECT_PATH = REPO_ROOT / 'pyproject.toml'

EXPECTED_TOP_LEVEL_ALL = frozenset({
    'ConcurrentSnapshotReplaceError',
    'DeleteInsert',
    'File',
    'FileCheckPolicy',
    'FileCheckSource',
    'LoadReaderSafeReplace',
    'LoadStrategy',
    'MissingExtraError',
    'OperationSummary',
    'PostgresPartitionType',
    'SourceSpec',
    'Table',
    'TableCreation',
    'WriteMode',
    'freshness',
    'lookback_where',
    'not_null',
    'sql',
    'unique',
})

EXPECTED_SQL_DECORATORS: dict[str, tuple[tuple[str, ...], dict[str, Any]]] = {
    'append': (('output_table',), {'dry_run': False, 'durable': True}),
    'check': ((), {'conn_id': None, 'durable': True, 'file_sources': None}),
    'dataframe': ((), {'df_type': 'pandas', 'durable': True}),
    'ddl': ((), {'dry_run': False, 'durable': True}),
    'delete_insert': (
        ('output_table', 'delete_where'),
        {'dry_run': False, 'durable': True},
    ),
    'export': (('path',), {'batch_size': 50_000, 'compression': 'snappy'}),
    'extract_and_load': (
        ('output_table',),
        {'if_exists': 'append', 'dry_run': False, 'durable': True},
    ),
    'extract_and_merge': (
        ('output_table', 'conflict_columns'),
        {'dry_run': False, 'durable': True},
    ),
    'load': (
        ('output_table',),
        {'path': None, 'if_exists': 'append', 'batch_size': 50_000},
    ),
    'load_dataframe': (
        ('output_table',),
        {'if_exists': 'append', 'dataframe': None, 'dry_run': False},
    ),
    'merge': (
        ('output_table', 'conflict_columns'),
        {'pre_truncate': False, 'dry_run': False, 'durable': True},
    ),
    'merge_dataframe': (
        ('output_table', 'conflict_columns'),
        {'dataframe': None, 'pre_truncate': False, 'dry_run': False},
    ),
    'query': (
        (),
        {'output_table': None, 'dry_run': False, 'pre_truncate': False, 'mode': None},
    ),
    'records': ((), {'as_dict': True, 'durable': True}),
    'replace': (
        ('output_table',),
        {
            'method': 'replace',
            'writer_lock': 'serialize',
            'allow_empty_snapshot': True,
            'publication_strategy': 'auto',
            'durable': True,
        },
    ),
    'scalar': ((), {'durable': True}),
    'truncate': (('output_table',), {'dry_run': False, 'durable': True}),
}

FORBIDDEN_EAGER_IMPORTS = (
    'dlt',
    'datafusion',
    'polars',
    'duckdb',
    'sqlglot',
    'airflow.providers.standard.operators.hitl',
    'sqlmesh',
    'dbt',
)


def _required_params(obj: Any) -> list[str]:
    sig = inspect.signature(obj)
    return [
        name
        for name, param in sig.parameters.items()
        if name != 'self'
        and param.default is inspect.Parameter.empty
        and param.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    ]


def _assert_contract(
    obj: Any,
    *,
    required: tuple[str, ...] = (),
    defaults: dict[str, Any] | None = None,
) -> None:
    sig = inspect.signature(obj)
    actual_required = _required_params(obj)
    assert actual_required == list(required), (
        f'{obj}: expected required {list(required)}, got {actual_required}'
    )
    for name, expected_default in (defaults or {}).items():
        assert name in sig.parameters, f'{obj}: missing parameter {name!r}'
        assert sig.parameters[name].default == expected_default, (
            f'{obj}.{name}: expected default {expected_default!r}, '
            f'got {sig.parameters[name].default!r}'
        )


def test_top_level_exports_and_main() -> None:
    assert len(airsql.__all__) == 19
    assert set(airsql.__all__) == EXPECTED_TOP_LEVEL_ALL
    for symbol in airsql.__all__:
        assert hasattr(airsql, symbol)
    assert callable(airsql.main)
    _assert_contract(airsql.main, defaults={'argv': None})


def test_sql_decorators_and_check_rules_surface() -> None:
    decorator_names = sorted(
        name
        for name in dir(sql)
        if not name.startswith('_') and name != 'sql_files_path'
    )
    assert len(decorator_names) == 17
    assert set(decorator_names) == set(EXPECTED_SQL_DECORATORS)
    assert hasattr(sql, 'sql_files_path')
    assert hasattr(sql, 'scd2') is False

    check_rules = sorted(name for name in dir(sql.check) if not name.startswith('_'))
    assert check_rules == ['freshness', 'not_null', 'unique']

    for name, (required, defaults) in EXPECTED_SQL_DECORATORS.items():
        target = getattr(type(sql), name) if name != 'check' else sql.check.__wrapped__
        _assert_contract(
            target,
            required=required,
            defaults=defaults,
        )

    _assert_contract(
        sql.check.not_null,
        defaults={'table': None, 'columns': None, 'allow_empty': False},
    )
    _assert_contract(
        sql.check.unique,
        defaults={
            'table': None,
            'columns': None,
            'allow_empty': False,
            'allow_nulls': False,
        },
    )
    _assert_contract(
        sql.check.freshness,
        defaults={
            'table': None,
            'timestamp_column': None,
            'max_age': None,
            'allow_empty': False,
            'allow_nulls': False,
        },
    )


def test_scd2_operator_instantiates_offline() -> None:
    op = operators.SQLToTableOperator(
        task_id='scd2_test',
        sql='SELECT 1 AS id',
        output_table=Table(
            conn_id='pg',
            table_name='public.dim_customers',
            db_type='postgres',
        ),
        mode=modes.SCD2(business_keys=('id',)),
    )
    assert op.task_id == 'scd2_test'
    assert isinstance(op.mode, modes.SCD2)
    assert op.mode.business_keys == ('id',)


def test_query_decorator_and_operator_accept_scd2_offline() -> None:
    assert (
        inspect.signature(operators.SQLQueryOperator).parameters['mode'].kind
        is inspect.Parameter.KEYWORD_ONLY
    )
    assert (
        inspect.signature(type(sql).query).parameters['mode'].kind
        is inspect.Parameter.KEYWORD_ONLY
    )
    assert hasattr(sql, 'scd2') is False
    decorator_names = [
        name
        for name in dir(sql)
        if not name.startswith('_') and name != 'sql_files_path'
    ]
    assert len(decorator_names) == 17

    target = Table(
        conn_id='pg',
        table_name='public.dim_customers',
        db_type='postgres',
    )
    mode = modes.SCD2(business_keys=('id',))

    op = operators.SQLQueryOperator(
        task_id='scd2_query_op',
        sql='SELECT 1 AS id',
        output_table=target,
        mode=mode,
    )
    assert isinstance(op.mode, modes.SCD2)
    assert op.definition.write_mode == op.mode
    assert op.pre_truncate is False

    @sql.query(output_table=target, mode=mode)
    def scd2_query_task() -> str:
        return 'SELECT 1 AS id'

    dec_op = cast('Any', scd2_query_task()).operator
    assert isinstance(dec_op.mode, modes.SCD2)
    assert dec_op.definition.write_mode == dec_op.mode
    assert dec_op.pre_truncate is False

    guard_code = (
        'import json, sys; '
        'from airsql import Table, modes, operators, sql; '
        "t = Table(conn_id='pg', table_name='public.dim_customers', db_type='postgres'); "
        "m = modes.SCD2(business_keys=('id',)); "
        "operators.SQLQueryOperator(task_id='q', sql='SELECT 1', output_table=t, mode=m)\n"
        "def _f(): return 'SELECT 1'\n"
        'sql.query(output_table=t, mode=m)(_f)(); '
        f'targets = {FORBIDDEN_EAGER_IMPORTS!r}; '
        'loaded = [x for x in targets if x in sys.modules or any(k.startswith(x + ".") for k in sys.modules)]; '
        'print(json.dumps(loaded))'
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', guard_code],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == []


def test_core_models_table_and_file_contracts() -> None:
    table_fields = Table.model_fields
    assert table_fields['conn_id'].is_required()
    assert table_fields['table_name'].is_required()
    assert table_fields['db_type'].default is None
    assert table_fields['temporary'].default is False
    assert table_fields['temporary_mode'].default == 'schema'

    _assert_contract(
        File,
        required=('file_path',),
        defaults={
            'variables': None,
            'base_path': None,
            'manifest_path': None,
            'require_manifest_version': False,
            'prefer_compiled': False,
        },
    )


@pytest.mark.parametrize(
    ('name', 'required', 'defaults'),
    [
        ('BaseSQLOperator', (), {}),
        ('SQLToTableOperator', (), {'mode': None, 'dry_run_flag': False}),
        ('SQLDataFrameOperator', (), {'df_type': 'pandas'}),
        ('SQLRecordsOperator', (), {'as_dict': True}),
        ('SQLScalarOperator', (), {}),
        (
            'DataFrameToTableOperator',
            ('dataframe', 'output_table'),
            {'dry_run_flag': False},
        ),
        ('SQLCheckOperator', (), {'retries': 1}),
        (
            'SQLQueryOperator',
            (),
            {'pre_truncate': False, 'dry_run_flag': False, 'mode': None},
        ),
        ('SQLAppendOperator', (), {'dry_run_flag': False}),
        (
            'SQLReplaceOperator',
            (),
            {
                'replace_mode': None,
                'replace_writer_lock': 'serialize',
                'allow_empty_snapshot': True,
            },
        ),
        ('SQLTruncateOperator', (), {'dry_run_flag': False}),
        ('SQLMergeOperator', (), {'conflict_columns': (), 'pre_truncate': False}),
        ('SQLDeleteInsertOperator', (), {'delete_where': '', 'dry_run_flag': False}),
        (
            'DataFrameLoadOperator',
            ('dataframe', 'output_table'),
            {'if_exists': 'append'},
        ),
        (
            'DataFrameMergeOperator',
            ('dataframe', 'output_table', 'conflict_columns'),
            {'pre_truncate': False},
        ),
    ],
)
def test_operator_signatures(
    name: str,
    required: tuple[str, ...],
    defaults: dict[str, Any],
) -> None:
    _assert_contract(getattr(operators, name), required=required, defaults=defaults)


def test_sensors_and_transfers_signatures() -> None:
    assert len(sensors.__all__) == 5
    _assert_contract(
        sensors.RetryingSqlSensor, defaults={'poke_retries': None, 'retries': None}
    )
    _assert_contract(
        sensors.PostgresSqlSensor,
        defaults={
            'poke_retries': None,
            'retries': None,
            'conn_id': 'postgres_default',
            'deferrable': False,
        },
    )
    _assert_contract(
        sensors.BigQuerySqlSensor,
        defaults={
            'poke_retries': None,
            'retries': None,
            'location': None,
            'deferrable': False,
        },
    )
    _assert_contract(
        sensors.BigQueryTableExistenceSensor,
        defaults={'table': None, 'gcp_conn_id': None, 'deferrable': False},
    )
    _assert_contract(
        sensors.PostgresSqlSensorTrigger,
        required=('sql', 'conn_id'),
        defaults={'poke_interval': 60.0, 'fail_on_empty': False},
    )

    assert len(transfers.__all__) == 29
    _assert_contract(
        transfers.BigQueryCopyTableOperator,
        required=('source_tables', 'destination_table'),
        defaults={
            'write_disposition': 'WRITE_TRUNCATE',
            'create_disposition': 'CREATE_IF_NEEDED',
        },
    )
    _assert_contract(
        transfers.BigQueryLoadRecordsOperator,
        required=('destination_table',),
        defaults={'source_format': 'NEWLINE_DELIMITED_JSON'},
    )
    _assert_contract(
        transfers.BigQueryToPostgresOperator,
        required=('postgres_conn_id', 'destination_table'),
        defaults={'gcp_conn_id': 'google_cloud_default'},
    )
    _assert_contract(
        transfers.GCSToPostgresOperator,
        required=('target_table_name',),
        defaults={'gcp_conn_id': 'google_cloud_default', 'replace': False},
    )
    _assert_contract(
        transfers.MultiTransferOperator,
        required=('transfers',),
        defaults={
            'on_item_failure': 'fail_fast',
            'durable': True,
            'non_idempotent_retry_policy': 'fail',
        },
    )
    _assert_contract(
        transfers.PostgresToBigQueryOperator,
        required=(
            'postgres_conn_id',
            'destination_project_dataset_table',
            'gcs_bucket',
        ),
        defaults={'gcp_conn_id': 'google_cloud_default'},
    )
    _assert_contract(
        transfers.PostgresToGCSOperator,
        required=('postgres_conn_id',),
        defaults={'gcp_conn_id': 'google_cloud_default'},
    )
    _assert_contract(
        transfers.MultiTransferTaskGroup,
        required=('group_id', 'transfers'),
        defaults={'on_item_failure': 'continue', 'durable': True, 'deferrable': True},
    )
    _assert_contract(
        transfers.build_multi_transfer,
        required=('task_id', 'transfers'),
        defaults={'durable': True},
    )
    _assert_contract(
        transfers.lookback_where,
        required=('column',),
        defaults={'dialect': 'postgres', 'inclusive': True},
    )


def test_modes_contracts() -> None:
    _assert_contract(modes.Append)
    _assert_contract(
        modes.Replace,
        defaults={
            'truncate': False,
            'reader_safe': False,
            'writer_lock': 'serialize',
            'allow_empty_snapshot': True,
        },
    )
    _assert_contract(modes.FailIfExists)
    _assert_contract(
        modes.Merge,
        required=('conflict_columns',),
        defaults={'update_columns': None, 'pre_truncate': False, 'update_where': None},
    )
    _assert_contract(modes.DeleteInsert, required=('where',))
    _assert_contract(modes.ExecuteDDL)
    _assert_contract(
        modes.SCD2,
        required=('business_keys',),
        defaults={
            'valid_from_column': 'valid_from',
            'valid_to_column': 'valid_to',
            'is_current_column': 'is_current',
        },
    )
    _assert_contract(modes.LoadAppend)
    _assert_contract(modes.LoadReplace)
    _assert_contract(
        modes.LoadReaderSafeReplace,
        defaults={'writer_lock': 'serialize', 'allow_empty_snapshot': True},
    )
    _assert_contract(
        modes.LoadUpsert,
        required=('conflict_columns',),
        defaults={'update_where': None},
    )
    _assert_contract(
        modes.LoadPartitionSwap, required=('column',), defaults={'pg_type': None}
    )
    _assert_contract(modes.LoadDeleteInsert, required=('where',))
    _assert_contract(
        modes.CreateTable, defaults={'create_if_empty': False, 'evolve_schema': False}
    )
    _assert_contract(
        modes.CopyStream,
        defaults={'via_temp_file': False, 'include_header': True, 'delimiter': ','},
    )
    _assert_contract(
        modes.OperationSummary,
        required=('operation_type',),
        defaults={
            'rows_extracted': 0,
            'rows_loaded': 0,
            'rows_skipped': 0,
            'format_used': 'parquet',
        },
    )


def test_helper_module_contracts() -> None:
    _assert_contract(
        checks.not_null, required=('table', 'columns'), defaults={'allow_empty': False}
    )
    _assert_contract(
        checks.unique,
        required=('table', 'columns'),
        defaults={'allow_empty': False, 'allow_nulls': False},
    )
    _assert_contract(
        checks.freshness,
        required=('table', 'timestamp_column', 'max_age'),
        defaults={'allow_empty': False, 'allow_nulls': False},
    )
    _assert_contract(
        checks.FileCheckPolicy,
        defaults={'memory_limit_mb': 256, 'max_spill_mb': 512, 'threads': 2},
    )
    _assert_contract(
        checks.FileCheckSource, required=('path',), defaults={'file_format': None}
    )

    _assert_contract(
        approvals.ApprovalPolicy, defaults={'require_on_destructive_schema': False}
    )
    _assert_contract(
        approvals.build_hitl_materialization_tasks,
        required=('task_id_prefix', 'sql', 'target'),
    )
    _assert_contract(
        approvals.SQLStagedPrepareOperator, required=('task_id', 'sql', 'target')
    )
    _assert_contract(
        approvals.SQLStagedPromoteOperator, required=('task_id', 'sql', 'target')
    )
    _assert_contract(approvals.SQLStagedCleanupOperator, required=('task_id', 'target'))

    _assert_contract(
        async_metadata.BoundedAsyncConfig, defaults={'max_concurrency_per_conn': 4}
    )
    _assert_contract(
        async_metadata.BoundedAsyncMetadataRunner, defaults={'config': None}
    )

    _assert_contract(
        dbt.load_dbt_project, defaults={'project_root': None, 'options': None}
    )
    _assert_contract(
        dbt.parse_dbt_manifest, required=('raw',), defaults={'options': None}
    )
    _assert_contract(dbt.build_dbt_tasks, required=('project', 'config'))
    _assert_contract(
        dbt.verify_dbt_runtime_artifacts, required=('spec',), defaults={'context': None}
    )

    _assert_contract(sqlmesh.load_sqlmesh_contract, required=('contract_path',))
    _assert_contract(
        sqlmesh.parse_sqlmesh_contract, required=('raw',), defaults={'options': None}
    )
    _assert_contract(sqlmesh.build_sqlmesh_tasks, required=('contract',))
    _assert_contract(
        sqlmesh.export_sqlmesh_project, required=('project_path', 'output_dir')
    )

    _assert_contract(bundles.load_bundle_manifest, required=('manifest_path', 'bundle'))
    _assert_contract(
        bundles.resolve_active_bundle, defaults={'context': None, 'bundle': None}
    )
    _assert_contract(bundles.resolve_paired_bundle_artifacts, required=('sql_path',))

    _assert_contract(
        partitions.align_daily_assets,
        required=('sources',),
        defaults={'timezone': 'UTC'},
    )
    _assert_contract(
        partitions.align_hourly_to_daily_rollup, required=('hourly_sources',)
    )
    _assert_contract(
        partitions.align_partitioned_assets,
        required=('sources',),
        defaults={'batch_asset_events': True},
    )
    _assert_contract(partitions.as_partitioned_asset, required=('source',))
    _assert_contract(
        partitions.extract_partition_key,
        required=('context',),
        defaults={'required': False},
    )
    _assert_contract(
        partitions.require_partition_alignment,
        defaults={'feature': 'Partition alignment'},
    )

    _assert_contract(
        staging.StagedValidationConfig,
        defaults={'pre_publish_checks': (), 'post_publish_checks': ()},
    )
    _assert_contract(staging.StagedCheck, required=('name',))

    _assert_contract(
        scd2.build_postgres_scd2_statements,
        required=(
            'plan',
            'target_ident',
            'raw_ident',
            'stg_ident',
            'act_ident',
            'source_sql',
        ),
    )
    _assert_contract(
        scd2.build_bigquery_scd2_script,
        required=('plan', 'target_table_id', 'source_sql'),
    )

    _assert_contract(cursors.IncrementalCursor, required=('spec',))
    _assert_contract(
        cursors.CursorSpec,
        required=('name', 'column', 'owner'),
        defaults={'value_type': 'timestamp'},
    )
    _assert_contract(
        cursors.AirflowVariableCursorStore, defaults={'prefix': 'airsql:cursor:v1'}
    )


def test_exception_hierarchy_and_audit_counts() -> None:
    assert issubclass(airsql.MissingExtraError, ImportError)
    assert issubclass(airsql.ConcurrentSnapshotReplaceError, RuntimeError)
    assert issubclass(
        transfers.AmbiguousNonIdempotentRetryError,
        transfers.MultiTransferCheckpointError,
    )
    assert issubclass(dbt.DbtManifestError, dbt.DbtInteropError)
    assert issubclass(sqlmesh.SQLMeshContractError, sqlmesh.SQLMeshInteropError)
    assert issubclass(approvals.ApprovalRejectedError, approvals.ApprovalError)
    assert issubclass(scd2.SCD2Error, Exception)
    assert issubclass(cursors.CursorConcurrencyError, Exception)
    assert issubclass(CrossEnginePlanError, Exception)
    assert issubclass(CLIError, Exception)
    assert issubclass(CLIMissingExtraError, CLIError)

    sys.path.insert(0, str(REPO_ROOT))
    try:
        from scripts.audit_public_api import (  # noqa: PLC0415
            collect_public_api_inventory,
        )
    finally:
        sys.path.remove(str(REPO_ROOT))

    inventory = collect_public_api_inventory(REPO_ROOT)
    assert inventory['exception_count'] >= 86
    assert inventory['exception_count'] == len(inventory['exceptions'])


def test_pyproject_dependency_floors_and_no_dlt() -> None:
    with PYPROJECT_PATH.open('rb') as handle:
        raw = tomllib.load(handle)
    project = raw['project']
    assert project['requires-python'] == '>=3.12'

    deps = project['dependencies']
    for expected in (
        'apache-airflow-providers-common-sql>=1.31.0',
        'pydantic>=2.12.5',
        'minijinja>=3.1.0',
        'apache-airflow-providers-postgres>=6.5.4',
        'apache-airflow-providers-google>=19.5.0',
        'pandas>=3.0.1',
        'pyarrow>=23.0.1',
        'sqlalchemy>=2.0.0',
        'psycopg[binary,pool]>=3.3.0',
        'db-dtypes>=1.4.4',
    ):
        assert expected in deps

    extras = project['optional-dependencies']
    assert len(extras) == 12
    assert set(extras) == {
        'all',
        'analysis',
        'bigquery',
        'dataframe',
        'datafusion',
        'duckdb',
        'google',
        'openlineage',
        'pandas',
        'polars',
        'postgres',
        'trino',
    }

    all_specs = list(deps)
    for extra_deps in extras.values():
        all_specs.extend(extra_deps)
    assert all(not spec.lower().startswith('dlt') for spec in all_specs)


def test_audit_script_fresh_subprocess_json_and_summary() -> None:
    json_proc = subprocess.run(  # noqa: S603
        [sys.executable, str(AUDIT_SCRIPT), '--format', 'json'],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert json_proc.returncode == 0, json_proc.stderr
    inventory = json.loads(json_proc.stdout)

    assert inventory['top_level']['all_count'] == 19
    assert inventory['sql_decorators']['decorator_count'] == 17
    assert inventory['sql_decorators']['has_scd2_decorator'] is False
    assert inventory['exception_count'] >= 86
    assert inventory['eager_optional_imports'] == []

    # Verify retry and deprecation sections explicitly
    retry_surfaces = {entry['surface'] for entry in inventory['retries']}
    assert 'SQLCheckOperator' in retry_surfaces
    assert 'RetryingSqlSensor' in retry_surfaces
    assert 'BigQuery durable=True' in retry_surfaces
    assert 'MultiTransferOperator' in retry_surfaces
    assert 'IncrementalCursor.duplicate_retry_policy' in retry_surfaces
    assert 'Cross-engine retry guard' in retry_surfaces
    assert 'HITL RunFreshnessIdentity binding' in retry_surfaces

    deprecations = inventory['deprecations']
    assert deprecations['active_deprecation_warning_count'] == 0
    assert deprecations['active_deprecation_warning_files'] == []
    scd2_notes = [
        item
        for item in deprecations['scheduled_changes']
        if item['area'] == 'scd2_invocation_surface'
    ]
    assert len(scd2_notes) == 1
    scd2_detail = scd2_notes[0]['detail']
    assert 'modes.SCD2' in scd2_detail
    assert 'no @sql.scd2 decorator' in scd2_detail
    assert '@sql.query(output_table=..., mode=modes.SCD2(...))' in scd2_detail
    assert 'SQLQueryOperator(..., mode=modes.SCD2(...))' in scd2_detail
    assert 'SQLToTableOperator' in scd2_detail
    assert 'backend.execute_sql_to_table' in scd2_detail

    summary_proc = subprocess.run(  # noqa: S603
        [sys.executable, str(AUDIT_SCRIPT), '--format', 'summary'],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert summary_proc.returncode == 0, summary_proc.stderr
    assert 'Top-level __all__: 19 symbols + airsql.main' in summary_proc.stdout
    assert 'Active DeprecationWarning files: 0' in summary_proc.stdout
    assert 'Eager optional imports detected: []' in summary_proc.stdout

    # Guard against any transitive forbidden imports in the audit script itself
    guard_code = (
        'import json, sys; '
        f'sys.path.insert(0, {str(REPO_ROOT)!r}); '
        'from scripts.audit_public_api import collect_public_api_inventory; '
        'collect_public_api_inventory(); '
        f'targets = {FORBIDDEN_EAGER_IMPORTS!r}; '
        'loaded = [t for t in targets if t in sys.modules or any(k.startswith(t + ".") for k in sys.modules)]; '
        'print(json.dumps(loaded))'
    )
    guard_proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', guard_code],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert guard_proc.returncode == 0, guard_proc.stderr
    assert json.loads(guard_proc.stdout) == []
