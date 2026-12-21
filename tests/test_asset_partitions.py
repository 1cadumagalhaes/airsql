"""Comprehensive tests for Issue #47 logical asset partition keys and Airflow 3.4+ E2E DAGs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import airflow.sdk.execution_time.context as sdk_context_mod
import pandas as pd
import pytest
from airflow.sdk import DAG, Asset
from google.api_core.exceptions import NotFound

import airsql._assets as assets_mod
import airsql._file_io as file_io_mod
import airsql.operators as ops_mod
import airsql.transfers._common as cmn
import airsql.transfers.bigquery_postgres as bq_pg_mod
import airsql.transfers.gcs_postgres as gcs_pg_mod
import airsql.transfers.multi as multi_mod
import airsql.transfers.postgres_bigquery as pg_bq_mod
import airsql.transfers.postgres_gcs as pg_gcs_mod
from airsql import modes
from airsql._assets import (
    MAX_PARTITION_KEY_LENGTH,
    MIN_AIRFLOW_PARTITION_VERSION,
    MIN_TASK_SDK_PARTITION_VERSION,
    UnsupportedAirflowPartitioningError,
    init_auto_outlets,
    publish_write_metrics,
    require_asset_partition_keys,
    resolve_asset_partition_keys,
    validate_asset_partition_key_spec,
)
from airsql._recovery import JobCheckpoint
from airsql.decorators import sql
from airsql.modes import OperationSummary
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameToTableOperator,
    SQLAppendOperator,
    SQLDeleteInsertOperator,
    SQLMergeOperator,
    SQLReplaceOperator,
    SQLToTableOperator,
)
from airsql.table import Table
from airsql.transfers import (
    BigQueryCopyTableOperator,
    BigQueryLoadRecordsOperator,
    BigQueryToPostgresOperator,
    GCSToPostgresOperator,
    MultiTransferOperator,
    MultiTransferWatcherSensor,
    PostgresToBigQueryOperator,
    PostgresToGCSOperator,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path


class _FakeAccessor:
    """Mutable Airflow 3.4+ OutletEventAccessor stand-in with add_partitions."""

    def __init__(self, extra: dict[str, Any] | None = None) -> None:
        self.extra: dict[str, Any] = dict(extra) if extra is not None else {}
        self.partition_keys: set[str] = set()
        self.add_partitions_calls: list[str | list[str]] = []

    def add_partitions(self, keys: str | list[str]) -> None:
        self.add_partitions_calls.append(keys)
        if isinstance(keys, str):
            self.partition_keys.add(keys)
        else:
            self.partition_keys.update(keys)


class _LegacyAccessor:
    """Pre-3.4 OutletEventAccessor stand-in lacking add_partitions."""

    def __init__(self, extra: dict[str, Any] | None = None) -> None:
        self.extra: dict[str, Any] = dict(extra) if extra is not None else {}


class _OutletEvents:
    """Airflow outlet_events mapping stand-in keyed by Asset URI."""

    def __init__(
        self,
        assets: tuple[Asset, ...] = (),
        *,
        initial_extra: dict[str, dict[str, Any]] | None = None,
        legacy_uris: set[str] | None = None,
    ) -> None:
        self._accessors: dict[str, Any] = {}
        legacy = legacy_uris or set()
        init = initial_extra or {}
        for asset in assets:
            if asset.uri in legacy:
                self._accessors[asset.uri] = _LegacyAccessor(init.get(asset.uri))
            else:
                self._accessors[asset.uri] = _FakeAccessor(init.get(asset.uri))

    def __getitem__(self, asset: object) -> Any:
        uri = asset.uri if isinstance(asset, Asset) else str(asset)
        if uri not in self._accessors:
            raise KeyError(uri)
        return self._accessors[uri]

    def extra_for(self, asset: Asset | str) -> dict[str, Any]:
        uri = asset.uri if isinstance(asset, Asset) else asset
        return dict(self._accessors[uri].extra)

    def partitions_for(self, asset: Asset | str) -> set[str]:
        uri = asset.uri if isinstance(asset, Asset) else asset
        return set(self._accessors[uri].partition_keys)

    def calls_for(self, asset: Asset | str) -> list[str | list[str]]:
        uri = asset.uri if isinstance(asset, Asset) else asset
        return list(self._accessors[uri].add_partitions_calls)


class _DictCheckpointStore:
    """In-memory TaskStateCheckpointStore replacement for unit tests."""

    def __init__(self, initial: dict[str, JobCheckpoint] | None = None) -> None:
        self.data: dict[str, JobCheckpoint] = dict(initial or {})
        self.is_active = True

    def load(self, phase_key: str) -> JobCheckpoint | None:
        return self.data.get(phase_key)

    def save(self, checkpoint: JobCheckpoint) -> None:
        self.data[checkpoint.phase_key] = checkpoint


class _DummyOp:
    def __init__(self, outlets: list[Any] | None = None) -> None:
        self.outlets: list[Any] = list(outlets or [])


class _FakeBQJobObj:
    """Minimal BigQuery job stub supporting output_rows and bytes attributes."""

    def __init__(
        self,
        *,
        job_id: str = 'job-1',
        output_rows: int | None = 12,
        total_bytes_processed: int | None = 2048,
        input_file_bytes: int | None = 1024,
    ) -> None:
        self.job_id = job_id
        self.output_rows = output_rows
        self.total_bytes_processed = total_bytes_processed
        self.input_file_bytes = input_file_bytes
        self.state = 'DONE'
        self.error_result = None
        self.errors = None

    def result(self, timeout: float | None = None) -> None:
        _ = timeout


class _FakeBQOpsClient:
    """Minimal BigQuery client for copy/load unit tests."""

    def __init__(
        self,
        *,
        copy_job: _FakeBQJobObj | None = None,
        load_jobs: list[_FakeBQJobObj] | None = None,
    ) -> None:
        self.project = 'proj'
        self._copy_job = copy_job or _FakeBQJobObj()
        self._load_jobs = list(load_jobs or [])
        self._jobs: dict[str, _FakeBQJobObj] = {self._copy_job.job_id: self._copy_job}
        for job in self._load_jobs:
            self._jobs[job.job_id] = job

    def copy_table(self, *args: Any, **kwargs: Any) -> _FakeBQJobObj:
        return self._copy_job

    def load_table_from_file(self, *args: Any, **kwargs: Any) -> _FakeBQJobObj:
        return self._load_jobs.pop(0) if self._load_jobs else _FakeBQJobObj()

    def load_table_from_uri(self, *args: Any, **kwargs: Any) -> _FakeBQJobObj:
        return self._load_jobs.pop(0) if self._load_jobs else _FakeBQJobObj()

    def extract_table(self, *args: Any, **kwargs: Any) -> _FakeBQJobObj:
        job_id = kwargs.get('job_id') or 'extract-1'
        job = _FakeBQJobObj(job_id=job_id)
        self._jobs[job_id] = job
        return job

    def get_job(self, job_id: str, **kwargs: Any) -> _FakeBQJobObj:
        if job_id not in self._jobs:
            raise NotFound(f'Job {job_id} not found')
        return self._jobs[job_id]


class _FakeBQOpsHook:
    def __init__(self, client: _FakeBQOpsClient) -> None:
        self.client = client
        self.location = 'US'
        self.project_id = 'proj'

    def get_client(self, **kwargs: Any) -> _FakeBQOpsClient:
        return self.client


def _make_context(
    outlets: tuple[Asset, ...] = (),
    *,
    ds: str = '2026-01-01',
    ti: Any = None,
    legacy_uris: set[str] | None = None,
) -> tuple[Any, _OutletEvents]:
    oe = _OutletEvents(outlets, legacy_uris=legacy_uris)
    ctx: dict[str, Any] = {
        'ds': ds,
        'ds_nodash': ds.replace('-', ''),
        'ts_nodash': f'{ds.replace("-", "")}T000000',
        'dag_id': 'test_dag',
        'task_id': 'test_task',
        'run_id': f'manual__{ds}T00:00:00+00:00',
        'params': {},
        'outlet_events': oe,
    }
    if ti is not None:
        ctx['ti'] = ti
        ctx['task_instance'] = ti
    return ctx, oe


def _pk_spec(mode: str) -> Any:
    if mode == 'template':
        return '{{ ds }}'
    return lambda ctx: ctx['ds']


# =============================================================================
# Part 1 — Core src/airsql/_assets.py Partition Helpers & Guards
# =============================================================================


class TestAssetPartitionHelpers:
    """Unit tests for partition key validation, resolution, and capability checks."""

    def test_validate_and_resolve_valid_specs(self) -> None:
        validate_asset_partition_key_spec(None)
        assert resolve_asset_partition_keys(None, {'ds': '2026-01-01'}) == ()

        validate_asset_partition_key_spec('2026-01-01')
        assert resolve_asset_partition_keys('2026-01-01', None) == ('2026-01-01',)

        long_template = '{{ ' + 'a' * (MAX_PARTITION_KEY_LENGTH + 20) + ' }}'
        validate_asset_partition_key_spec('{{ ds }}')
        validate_asset_partition_key_spec(long_template)
        assert resolve_asset_partition_keys('a' * MAX_PARTITION_KEY_LENGTH, None) == (
            'a' * MAX_PARTITION_KEY_LENGTH,
        )

        validate_asset_partition_key_spec(['2026-01-01', '2026-01-02', '2026-01-01'])
        assert resolve_asset_partition_keys(
            ['2026-01-01', '2026-01-02', '2026-01-01'],
            None,
        ) == ('2026-01-01', '2026-01-02')
        assert resolve_asset_partition_keys(
            ('2026-01-02', '2026-01-01', '2026-01-02'),
            None,
        ) == ('2026-01-02', '2026-01-01')

        fn_single = lambda ctx: ctx['ds']  # noqa: E731
        fn_multi = lambda ctx: [ctx['ds'], '2026-01-02', ctx['ds']]  # noqa: E731
        fn_none = lambda _ctx: None  # noqa: E731
        validate_asset_partition_key_spec(fn_single)
        validate_asset_partition_key_spec(fn_multi)
        validate_asset_partition_key_spec(fn_none)
        assert resolve_asset_partition_keys(fn_single, {'ds': '2026-01-01'}) == (
            '2026-01-01',
        )
        assert resolve_asset_partition_keys(fn_multi, {'ds': '2026-01-01'}) == (
            '2026-01-01',
            '2026-01-02',
        )
        assert resolve_asset_partition_keys(fn_none, {'ds': '2026-01-01'}) == ()

    @pytest.mark.parametrize(
        ('bad_spec', 'exc_type'),
        [
            ('', ValueError),
            ('   ', ValueError),
            ('2026-01-01\n', ValueError),
            ('2026-01-01\x00', ValueError),
            ('x' * (MAX_PARTITION_KEY_LENGTH + 1), ValueError),
            ([], ValueError),
            ((), ValueError),
            (b'2026-01-01', TypeError),
            (bytearray(b'2026-01-01'), TypeError),
            ([123], TypeError),
            (123, TypeError),
            (True, TypeError),
            ({}, TypeError),
        ],
    )
    def test_validate_and_resolve_reject_invalid_values(
        self, bad_spec: object, exc_type: type[Exception]
    ) -> None:
        with pytest.raises(exc_type):
            validate_asset_partition_key_spec(cast('Any', bad_spec))
        with pytest.raises(exc_type):
            resolve_asset_partition_keys(cast('Any', bad_spec), {'ds': '2026-01-01'})

    @pytest.mark.parametrize(
        ('returned', 'exc_type'),
        [
            ('', ValueError),
            ('   ', ValueError),
            ('2026-01-01\n', ValueError),
            ('x' * (MAX_PARTITION_KEY_LENGTH + 1), ValueError),
            ([], ValueError),
            ([123], TypeError),
            (123, TypeError),
            (b'2026-01-01', TypeError),
        ],
    )
    def test_resolve_rejects_invalid_callable_return(
        self, returned: object, exc_type: type[Exception]
    ) -> None:
        with pytest.raises(exc_type):
            resolve_asset_partition_keys(
                lambda _ctx: cast('Any', returned),
                {'ds': '2026-01-01'},
            )

    def test_none_spec_does_not_require_airflow_partition_support(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(assets_mod, 'supports_asset_partition_keys', lambda: False)
        validate_asset_partition_key_spec(None)
        assert resolve_asset_partition_keys(None, {}) == ()

        asset = Asset(uri='airsql://database/pg_wh/public.legacy_ok')
        op = _DummyOp(outlets=[asset])
        init_auto_outlets(op, [asset], user_supplied=False)
        ctx, oe = _make_context((asset,), legacy_uris={asset.uri})
        extra = publish_write_metrics(
            op,
            ctx,
            summary=OperationSummary(operation_type='append', rows_loaded=3),
            partition_key=None,
        )
        assert extra == {'operation': 'append', 'rows': 3, 'duration': 0.0}
        assert oe.extra_for(asset) == {
            'operation': 'append',
            'rows': 3,
            'duration': 0.0,
        }

    def test_missing_add_partitions_fails_closed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            sdk_context_mod.OutletEventAccessor,
            'add_partitions',
            None,
        )
        assert not assets_mod.supports_asset_partition_keys()

        with pytest.raises(UnsupportedAirflowPartitioningError) as req_exc:
            require_asset_partition_keys()
        req_msg = str(req_exc.value)
        assert f'Apache Airflow >= {MIN_AIRFLOW_PARTITION_VERSION}' in req_msg
        assert f'apache-airflow-task-sdk >= {MIN_TASK_SDK_PARTITION_VERSION}' in req_msg
        assert 'add_partitions' in req_msg

        with pytest.raises(UnsupportedAirflowPartitioningError) as val_exc:
            validate_asset_partition_key_spec('2026-01-01')
        val_msg = str(val_exc.value)
        assert f'Apache Airflow >= {MIN_AIRFLOW_PARTITION_VERSION}' in val_msg
        assert f'apache-airflow-task-sdk >= {MIN_TASK_SDK_PARTITION_VERSION}' in val_msg
        assert 'add_partitions' in val_msg

    def test_legacy_accessor_without_add_partitions_fails_closed(self) -> None:
        asset = Asset(uri='airsql://database/pg_wh/public.legacy_fail')
        op = _DummyOp(outlets=[asset])
        init_auto_outlets(op, [asset], user_supplied=False)
        ctx, _oe = _make_context((asset,), legacy_uris={asset.uri})
        with pytest.raises(UnsupportedAirflowPartitioningError) as exc_info:
            publish_write_metrics(
                op,
                ctx,
                summary=OperationSummary(operation_type='append', rows_loaded=1),
                partition_key='2026-01-01',
            )
        assert 'add_partitions' in str(exc_info.value)

    def test_publish_write_metrics_edge_cases(self) -> None:
        asset = Asset(uri='airsql://database/pg_wh/public.edge_tbl')
        custom_asset = Asset(uri='airsql://database/pg_wh/public.custom_tbl')

        # Empty extra with partition_key STILL calls add_partitions
        op_empty = _DummyOp(outlets=[asset])
        init_auto_outlets(op_empty, [asset], user_supplied=False)
        ctx_empty, oe_empty = _make_context((asset,))
        assert (
            publish_write_metrics(
                op_empty,
                ctx_empty,
                summary=None,
                partition_key='2026-01-01',
            )
            == {}
        )
        assert oe_empty.calls_for(asset) == ['2026-01-01']
        assert oe_empty.partitions_for(asset) == {'2026-01-01'}

        # Multi-key passes list to add_partitions
        op_multi = _DummyOp(outlets=[asset])
        init_auto_outlets(op_multi, [asset], user_supplied=False)
        ctx_multi, oe_multi = _make_context((asset,))
        publish_write_metrics(
            op_multi,
            ctx_multi,
            summary=None,
            partition_key=['2026-01-01', '2026-01-02', '2026-01-01'],
        )
        assert oe_multi.calls_for(asset) == [['2026-01-01', '2026-01-02']]

        # dry_run=True and summary.dry_run=True skip callable and emit zero partitions
        called = {'count': 0}

        def _should_not_run(_ctx: Mapping[str, Any]) -> str:
            called['count'] += 1
            return '2026-01-01'

        op_dry = _DummyOp(outlets=[asset])
        init_auto_outlets(op_dry, [asset], user_supplied=False)
        ctx_dry, oe_dry = _make_context((asset,))
        publish_write_metrics(
            op_dry, ctx_dry, summary=None, dry_run=True, partition_key=_should_not_run
        )
        assert op_dry.outlets == []
        assert oe_dry.partitions_for(asset) == set()
        assert called['count'] == 0

        op_sum_dry = _DummyOp(outlets=[custom_asset])
        init_auto_outlets(op_sum_dry, [asset], user_supplied=True)
        ctx_sd, oe_sd = _make_context((custom_asset,))
        publish_write_metrics(
            op_sum_dry,
            ctx_sd,
            summary=OperationSummary(operation_type='append', dry_run=True),
            partition_key=_should_not_run,
        )
        assert op_sum_dry.outlets == [custom_asset]
        assert oe_sd.partitions_for(custom_asset) == set()
        assert called['count'] == 0

        # Explicit user-supplied outlets on non-dry-run receive partition_key
        op_user = _DummyOp(outlets=[custom_asset])
        init_auto_outlets(op_user, [asset], user_supplied=True)
        ctx_u, oe_u = _make_context((custom_asset,))
        publish_write_metrics(
            op_user,
            ctx_u,
            summary=OperationSummary(operation_type='append', rows_loaded=5),
            partition_key='2026-01-03',
        )
        assert oe_u.partitions_for(custom_asset) == {'2026-01-03'}


# =============================================================================
# Part 2 — Operators, Decorators & Transfer Operators
# =============================================================================


class _StubPGBackend:
    dialect = 'postgres'

    def execute_sql_to_table(self, *args: Any, **kwargs: Any) -> OperationSummary:
        return OperationSummary(
            operation_type='append',
            rows_loaded=10,
            duration_seconds=0.2,
            bytes_processed=256,
            dry_run=bool(kwargs.get('dry_run')),
        )

    def execute_ddl(self, *args: Any, **kwargs: Any) -> OperationSummary:
        return OperationSummary(
            operation_type='ddl', rows_loaded=0, duration_seconds=0.1
        )

    def write_dataframe(self, *args: Any, **kwargs: Any) -> OperationSummary:
        return OperationSummary(
            operation_type='load_dataframe',
            rows_loaded=2,
            duration_seconds=0.1,
            dry_run=bool(kwargs.get('dry_run')),
        )


def _build_decorated_sql_op(
    decorator_name: str,
    dst: Table,
    src: Table,
    pk: Any,
    export_path: str,
    exp_asset: Asset,
) -> Any:
    df = pd.DataFrame({'id': [1, 2]})

    def sql_fn() -> str:
        return 'SELECT id FROM public.src'

    def df_fn() -> pd.DataFrame:
        return df

    def ddl_fn() -> str:
        return 'CREATE TABLE IF NOT EXISTS public.dst (id INT)'

    def path_fn() -> str:
        return export_path

    factories: dict[str, Any] = {
        'append': sql.append(
            output_table=dst,
            source_conn='pg_wh',
            source_table=src,
            asset_partition_key=pk,
        )(sql_fn),
        'replace': sql.replace(
            output_table=dst,
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(sql_fn),
        'merge': sql.merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(sql_fn),
        'delete_insert': sql.delete_insert(
            output_table=dst,
            delete_where="dt = '{{ ds }}'",
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(sql_fn),
        'query': sql.query(
            output_table=dst,
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(sql_fn),
        'truncate': sql.truncate(
            output_table=dst,
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(sql_fn),
        'ddl': sql.ddl(
            output_table=dst,
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(ddl_fn),
        'extract_and_load': sql.extract_and_load(
            output_table=dst,
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(sql_fn),
        'extract_and_merge': sql.extract_and_merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='pg_wh',
            asset_partition_key=pk,
        )(sql_fn),
        'load_dataframe': sql.load_dataframe(
            output_table=dst,
            dataframe=df,
            asset_partition_key=pk,
        )(df_fn),
        'merge_dataframe': sql.merge_dataframe(
            output_table=dst,
            conflict_columns=['id'],
            dataframe=df,
            asset_partition_key=pk,
        )(df_fn),
        'export': sql.export(
            path=export_path,
            source_conn='pg_wh',
            asset_partition_key=pk,
            outlets=[exp_asset],
        )(sql_fn),
        'load': sql.load(
            output_table=dst,
            path=export_path,
            asset_partition_key=pk,
        )(path_fn),
    }
    with DAG(dag_id=f'pk_{decorator_name}', schedule=None):
        result = factories[decorator_name]()
        return getattr(result, 'operator', result)


class TestDecoratorsAndSQLOperatorsPartitions:
    """Test @sql.* decorators and deferrable operators with template and callable keys."""

    @pytest.mark.parametrize(
        'decorator_name',
        [
            'append',
            'replace',
            'merge',
            'delete_insert',
            'query',
            'truncate',
            'ddl',
            'extract_and_load',
            'extract_and_merge',
            'load_dataframe',
            'merge_dataframe',
            'export',
            'load',
        ],
    )
    @pytest.mark.parametrize('pk_mode', ['template', 'callable'])
    def test_all_sql_decorators_render_and_publish_partition_keys(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        decorator_name: str,
        pk_mode: str,
    ) -> None:
        src = Table(conn_id='pg_wh', table_name='public.src')
        dst = Table(conn_id='pg_wh', table_name=f'public.dst_{decorator_name}')
        dst_asset = dst.as_asset()
        export_path = f'file://{tmp_path}/{decorator_name}_{pk_mode}.parquet'
        exp_asset = Asset(uri=export_path)
        target_asset = exp_asset if decorator_name == 'export' else dst_asset

        monkeypatch.setattr(
            ops_mod, 'resolve_backend', lambda *a, **kw: _StubPGBackend()
        )
        monkeypatch.setattr(
            file_io_mod,
            'export_sql_to_parquet',
            lambda *a, **kw: SimpleNamespace(
                summary=OperationSummary(
                    operation_type='export',
                    rows_extracted=15,
                    duration_seconds=0.1,
                ),
                ref={'path': str(a[2])},
            ),
        )
        monkeypatch.setattr(
            file_io_mod,
            'load_parquet_to_table',
            lambda *a, **kw: SimpleNamespace(
                summary=OperationSummary(
                    operation_type='load',
                    rows_loaded=15,
                    duration_seconds=0.1,
                )
            ),
        )

        op = _build_decorated_sql_op(
            decorator_name, dst, src, _pk_spec(pk_mode), export_path, exp_asset
        )
        ctx, oe = _make_context((target_asset,), ds='2026-01-01')
        op.render_template_fields(ctx)
        op.execute(ctx)
        assert oe.partitions_for(target_asset) == {'2026-01-01'}

    @pytest.mark.parametrize('pk_mode', ['template', 'callable'])
    def test_sql_and_dataframe_deferrable_execute_complete(
        self, monkeypatch: pytest.MonkeyPatch, pk_mode: str
    ) -> None:
        bq_dst = Table(
            conn_id='bq_wh', table_name='proj.ds.dst_def', db_type='bigquery'
        )
        bq_asset = bq_dst.as_asset()

        class _StubBQBackend:
            dialect = 'bigquery'

            def finalize_sql_job(self, handle: Any, **kw: Any) -> OperationSummary:
                return OperationSummary(
                    operation_type='append', rows_loaded=33, duration_seconds=0.5
                )

            def finalize_load_dataframe(
                self, handle: Any, **kw: Any
            ) -> OperationSummary:
                return OperationSummary(
                    operation_type='load_dataframe',
                    rows_loaded=21,
                    duration_seconds=0.4,
                )

            def mark_checkpoint_phase(self, *args: Any, **kwargs: Any) -> None:
                return None

        fake_handle = SimpleNamespace(
            conn_id='bq_wh',
            location='US',
            deadline_iso=None,
            operation='append',
            state='succeeded',
            project_id='proj',
            temp_table_id=None,
        )
        monkeypatch.setattr(
            ops_mod, 'resolve_backend', lambda *a, **kw: _StubBQBackend()
        )
        monkeypatch.setattr(
            ops_mod, '_recover_bq_handle', lambda *a, **kw: (fake_handle, {})
        )
        monkeypatch.setattr(ops_mod, '_check_deadline_or_cancel', lambda *a, **kw: None)
        monkeypatch.setattr(ops_mod, '_cleanup_deferred_temp', lambda *a, **kw: None)

        sql_op = SQLToTableOperator(
            task_id='def_sql',
            sql='SELECT 1',
            source_conn='bq_wh',
            output_table=bq_dst,
            deferrable=True,
            asset_partition_key=_pk_spec(pk_mode),
        )
        sql_ctx, sql_oe = _make_context((bq_asset,), ds='2026-01-01')
        sql_op.render_template_fields(sql_ctx)
        sql_op.execute_complete(sql_ctx, event={'status': 'success'})
        assert sql_oe.partitions_for(bq_asset) == {'2026-01-01'}

        df_op = DataFrameToTableOperator(
            task_id='def_df',
            dataframe=pd.DataFrame({'id': [1]}),
            output_table=bq_dst,
            deferrable=True,
            asset_partition_key=_pk_spec(pk_mode),
        )
        df_ctx, df_oe = _make_context((bq_asset,), ds='2026-01-01')
        df_op.render_template_fields(df_ctx)
        df_op.execute_complete(df_ctx, event={'status': 'success'})
        assert df_oe.partitions_for(bq_asset) == {'2026-01-01'}

    @staticmethod
    def _assert_rerender_two_dates(
        op: Any,
        target_asset: Asset,
        expected_d1: set[str] | None = None,
        expected_d2: set[str] | None = None,
    ) -> None:
        ctx1, oe1 = _make_context((target_asset,), ds='2026-01-01')
        op.render_template_fields(ctx1)
        op.execute(ctx1)
        assert oe1.partitions_for(target_asset) == (expected_d1 or {'2026-01-01'})

        ctx2, oe2 = _make_context((target_asset,), ds='2026-01-02')
        op.render_template_fields(ctx2)
        op.execute(ctx2)
        assert oe2.partitions_for(target_asset) == (expected_d2 or {'2026-01-02'})

    @pytest.mark.parametrize('decorator_name', ['append', 'export', 'load'])
    @pytest.mark.parametrize(
        ('pk_spec', 'expected_d1', 'expected_d2'),
        [
            ('{{ ds }}', {'2026-01-01'}, {'2026-01-02'}),
            (
                ['{{ ds }}', '{{ ds_nodash }}'],
                {'2026-01-01', '20260101'},
                {'2026-01-02', '20260102'},
            ),
        ],
    )
    def test_repeated_render_template_fields_decorated_sql_operators(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        decorator_name: str,
        pk_spec: str | list[str],
        expected_d1: set[str],
        expected_d2: set[str],
    ) -> None:
        src = Table(conn_id='pg_wh', table_name='public.src')
        dst = Table(conn_id='pg_wh', table_name=f'public.dst_rerender_{decorator_name}')
        dst_asset = dst.as_asset()
        export_path = f'file://{tmp_path}/rerender_{decorator_name}.parquet'
        exp_asset = Asset(uri=export_path)
        target_asset = exp_asset if decorator_name == 'export' else dst_asset

        monkeypatch.setattr(
            ops_mod, 'resolve_backend', lambda *a, **kw: _StubPGBackend()
        )
        monkeypatch.setattr(
            file_io_mod,
            'export_sql_to_parquet',
            lambda *a, **kw: SimpleNamespace(
                summary=OperationSummary(
                    operation_type='export',
                    rows_extracted=15,
                    duration_seconds=0.1,
                ),
                ref={'path': str(a[2])},
            ),
        )
        monkeypatch.setattr(
            file_io_mod,
            'load_parquet_to_table',
            lambda *a, **kw: SimpleNamespace(
                summary=OperationSummary(
                    operation_type='load',
                    rows_loaded=15,
                    duration_seconds=0.1,
                )
            ),
        )

        op = _build_decorated_sql_op(
            decorator_name, dst, src, pk_spec, export_path, exp_asset
        )
        self._assert_rerender_two_dates(op, target_asset, expected_d1, expected_d2)

    def test_repeated_render_template_fields_direct_operators(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        assert BigQueryCopyTableOperator.template_fields == (
            'source_table_ids',
            'destination_table_id',
        )
        assert BigQueryLoadRecordsOperator.template_fields == (
            'destination_table_id',
            'records',
            'source_uris',
        )

        monkeypatch.setattr(
            ops_mod, 'resolve_backend', lambda *a, **kw: _StubPGBackend()
        )

        sql_dst = Table(conn_id='pg_wh', table_name='public.dst_direct_append')
        sql_op = SQLAppendOperator(
            task_id='direct_sql_rerender',
            sql='SELECT 1',
            output_table=sql_dst,
            source_conn='pg_wh',
            asset_partition_key='{{ ds }}',
        )
        self._assert_rerender_two_dates(sql_op, sql_dst.as_asset())

        df_dst = Table(conn_id='pg_wh', table_name='public.dst_direct_df')
        df_op = DataFrameLoadOperator(
            task_id='direct_df_rerender',
            dataframe=pd.DataFrame({'id': [1]}),
            output_table=df_dst,
            asset_partition_key='{{ ds }}',
        )
        self._assert_rerender_two_dates(df_op, df_dst.as_asset())

        copy_asset = Asset(uri='airsql://database/bq_wh/proj.ds.copy_dst')
        load_asset = Asset(uri='airsql://database/bq_wh/proj.ds.load_dst')
        client = _FakeBQOpsClient(
            copy_job=_FakeBQJobObj(job_id='copy-1', output_rows=40),
            load_jobs=[
                _FakeBQJobObj(job_id='load-1', output_rows=10),
                _FakeBQJobObj(job_id='load-2', output_rows=10),
            ],
        )
        monkeypatch.setattr(
            BigQueryCopyTableOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(client),
        )
        monkeypatch.setattr(
            BigQueryLoadRecordsOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(client),
        )

        copy_op = BigQueryCopyTableOperator(
            task_id='bq_copy_rerender',
            source_tables='proj.ds.src',
            destination_table='proj.ds.copy_dst',
            gcp_conn_id='bq_wh',
            asset_partition_key='{{ ds }}',
        )
        self._assert_rerender_two_dates(copy_op, copy_asset)

        parquet_file = tmp_path / 'part.parquet'
        parquet_file.write_bytes(b'p1')
        load_op = BigQueryLoadRecordsOperator(
            task_id='bq_load_rerender',
            destination_table='proj.ds.load_dst',
            source_uris=[f'file://{parquet_file}'],
            source_format='PARQUET',
            gcp_conn_id='bq_wh',
            durable=False,
            asset_partition_key='{{ ds }}',
        )
        self._assert_rerender_two_dates(load_op, load_asset)


class TestTransferOperatorsPartitions:
    """Test transfer operators, MultiTransferOperator, and watcher with partition keys."""

    @pytest.mark.parametrize('pk_mode', ['template', 'callable'])
    def test_gcs_to_postgres_and_postgres_to_gcs(
        self, monkeypatch: pytest.MonkeyPatch, pk_mode: str
    ) -> None:
        monkeypatch.setattr(
            gcs_pg_mod,
            'load_gcs_to_postgres',
            lambda *a, **kw: OperationSummary(
                operation_type='gcs_to_postgres', rows_loaded=11, duration_seconds=0.3
            ),
        )
        pg_asset = Asset(uri='airsql://database/pg_wh/public.gcs_dst')
        gcs_pg_op = GCSToPostgresOperator(
            task_id='gcs_pg',
            target_table_name='public.gcs_dst',
            bucket_name='bkt',
            object_name='in.parquet',
            postgres_conn_id='pg_wh',
            asset_partition_key=_pk_spec(pk_mode),
        )
        gp_ctx, gp_oe = _make_context((pg_asset,), ds='2026-01-01')
        gcs_pg_op.render_template_fields(gp_ctx)
        gcs_pg_op.execute(gp_ctx)
        assert gp_oe.partitions_for(pg_asset) == {'2026-01-01'}

        dest_uri = 'gs://my-bkt/exports/data.parquet'
        gcs_asset = Asset(uri=dest_uri)
        monkeypatch.setattr(
            pg_gcs_mod,
            'export_postgres_to_gcs',
            lambda *a, **kw: SimpleNamespace(
                object_name='exports/data.parquet',
                export_format='parquet',
                gcs_uri=dest_uri,
                uploaded_objects={},
                summary=OperationSummary(
                    operation_type='postgres_to_gcs',
                    rows_extracted=22,
                    duration_seconds=0.2,
                ),
            ),
        )
        pg_gcs_op = PostgresToGCSOperator(
            task_id='pg_gcs',
            postgres_conn_id='pg_wh',
            destination_path=dest_uri,
            source_table='public.events',
            asset_partition_key=_pk_spec(pk_mode),
        )
        pg_ctx, pg_oe = _make_context((gcs_asset,), ds='2026-01-01')
        pg_gcs_op.render_template_fields(pg_ctx)
        pg_gcs_op.execute(pg_ctx)
        assert pg_oe.partitions_for(gcs_asset) == {'2026-01-01'}

    @pytest.mark.parametrize('pk_mode', ['template', 'callable'])
    def test_bq_to_pg_sync_and_cached(
        self, monkeypatch: pytest.MonkeyPatch, pk_mode: str
    ) -> None:
        class _FakeInnerLoadOp:
            def __init__(self, **kw: Any) -> None:
                self.last_summary = OperationSummary(
                    operation_type='bigquery_to_postgres',
                    rows_loaded=31,
                    duration_seconds=0.5,
                )

            def execute(self, ctx: Any) -> str:
                return 'public.dst_real'

        monkeypatch.setattr(bq_pg_mod, 'GCSToPostgresOperator', _FakeInnerLoadOp)
        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn, 'inspect_bigquery_schema', lambda *a, **kw: ({'id': 'INT64'}, set())
        )
        monkeypatch.setattr(cmn, 'resolve_bq_location', lambda *a, **kw: 'US')
        monkeypatch.setattr(
            cmn,
            'get_gcs_hook_cls',
            lambda: (
                lambda **kw: SimpleNamespace(
                    list=lambda *a, **k: [], get_conn=lambda: None
                )
            ),
        )
        snap = {'n': 0}

        def _snap_fn(*a: Any, **kw: Any) -> dict[str, int]:
            snap['n'] += 1
            return {} if snap['n'] % 2 == 1 else {'staged/p0.parquet': 1}

        monkeypatch.setattr(cmn, 'snapshot_gcs_objects', _snap_fn)
        monkeypatch.setattr(
            cmn, 'owned_gcs_objects', lambda pre, post: {'staged/p0.parquet': 1}
        )
        monkeypatch.setattr(cmn, 'cleanup_gcs_owned', lambda *a, **kw: None)
        monkeypatch.setattr(
            BigQueryToPostgresOperator, '_extract_to_gcs', lambda self, *a, **kw: None
        )
        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            '_select_load_object',
            lambda self, *a, **kw: 'staged/p0.parquet',
        )
        monkeypatch.setattr(
            BigQueryToPostgresOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(_FakeBQOpsClient()),
        )
        monkeypatch.setattr(
            bq_pg_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore(),
        )
        bp_asset = Asset(uri='airsql://database/pg_wh/public.dst_real')
        bp_sync = BigQueryToPostgresOperator(
            task_id='bp_sync',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst_real',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=False,
            asset_partition_key=_pk_spec(pk_mode),
        )
        bp_ctx, bp_oe = _make_context((bp_asset,), ds='2026-01-01')
        bp_sync.render_template_fields(bp_ctx)
        bp_sync.execute(bp_ctx)
        assert bp_oe.partitions_for(bp_asset) == {'2026-01-01'}

        # Cached/deferred BigQueryToPostgresOperator
        prior_bp = JobCheckpoint(
            backend='bigquery',
            operation='bigquery_to_postgres',
            phase='completed',
            job_id='tr-1',
            fingerprint='fp-1',
            phase_key='transfer',
            metadata={'stage': 'completed'},
        )
        monkeypatch.setattr(
            bq_pg_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore({'transfer': prior_bp}),
        )
        bp_cached = BigQueryToPostgresOperator(
            task_id='bp_cached',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst_real',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=True,
            asset_partition_key=_pk_spec(pk_mode),
        )
        bpc_ctx, bpc_oe = _make_context((bp_asset,), ds='2026-01-01')
        bp_cached.render_template_fields(bpc_ctx)
        bp_cached.execute_complete(bpc_ctx, event={'status': 'success'})
        assert bpc_oe.partitions_for(bp_asset) == {'2026-01-01'}

    @pytest.mark.parametrize('pk_mode', ['template', 'callable'])
    def test_pg_to_bq_sync_and_cached(
        self, monkeypatch: pytest.MonkeyPatch, pk_mode: str
    ) -> None:
        # Sync PostgresToBigQueryOperator
        class _FakeInnerExtractOp:
            def __init__(self, **kw: Any) -> None:
                self.schema_filename = 'schema.json'
                self.actual_export_format = 'parquet'
                self.last_uploaded_objects = {'staged/p0.parquet': 1}
                self.last_summary = OperationSummary(
                    operation_type='postgres_to_gcs', rows_extracted=44
                )

            def execute(self, ctx: Any) -> str:
                return 'gs://staging/staged/p0.parquet'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'snapshot_gcs_objects', lambda *a, **kw: {})
        monkeypatch.setattr(
            cmn,
            'get_gcs_hook_cls',
            lambda: (
                lambda **kw: SimpleNamespace(
                    list=lambda *a, **k: [], get_conn=lambda: None
                )
            ),
        )
        monkeypatch.setattr(pg_bq_mod, 'PostgresToGCSOperator', _FakeInnerExtractOp)
        monkeypatch.setattr(
            pg_bq_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore(),
        )
        monkeypatch.setattr(
            PostgresToBigQueryOperator,
            '_run_bq_load',
            lambda self, context, store, fresh, gcs_hook, started_at: (
                self._publish_write_outcome(
                    context,
                    OperationSummary(
                        operation_type='postgres_to_bigquery',
                        rows_loaded=44,
                        duration_seconds=0.4,
                    ),
                )
                or self.destination_table
            ),
        )
        pb_asset = Asset(uri='airsql://database/bq_wh/proj.ds.dst_real')
        pb_sync = PostgresToBigQueryOperator(
            task_id='pb_sync',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst_real',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=False,
            asset_partition_key=_pk_spec(pk_mode),
        )
        pb_ctx, pb_oe = _make_context((pb_asset,), ds='2026-01-01')
        pb_sync.render_template_fields(pb_ctx)
        pb_sync.execute(pb_ctx)
        assert pb_oe.partitions_for(pb_asset) == {'2026-01-01'}

        # Cached/deferred PostgresToBigQueryOperator
        prior_pb = JobCheckpoint(
            backend='bigquery',
            operation='postgres_to_bigquery',
            phase='completed',
            job_id='tr-2',
            fingerprint='fp-2',
            phase_key='transfer',
            metadata={'stage': 'completed'},
        )
        monkeypatch.setattr(
            pg_bq_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore({'transfer': prior_pb}),
        )
        pb_cached = PostgresToBigQueryOperator(
            task_id='pb_cached',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst_real',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=True,
            asset_partition_key=_pk_spec(pk_mode),
        )
        pbc_ctx, pbc_oe = _make_context((pb_asset,), ds='2026-01-01')
        pb_cached.render_template_fields(pbc_ctx)
        pb_cached.execute_complete(pbc_ctx, event={'status': 'success'})
        assert pbc_oe.partitions_for(pb_asset) == {'2026-01-01'}

    @pytest.mark.parametrize('pk_mode', ['template', 'callable'])
    def test_bq_copy_and_load_records_including_empty_noop(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, pk_mode: str
    ) -> None:
        copy_asset = Asset(uri='airsql://database/bq_wh/proj.ds.copy_dst')
        load_asset = Asset(uri='airsql://database/bq_wh/proj.ds.load_dst')
        client = _FakeBQOpsClient(
            copy_job=_FakeBQJobObj(job_id='copy-1', output_rows=40),
            load_jobs=[_FakeBQJobObj(job_id='load-1', output_rows=10)],
        )
        monkeypatch.setattr(
            BigQueryCopyTableOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(client),
        )
        monkeypatch.setattr(
            BigQueryLoadRecordsOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(client),
        )

        copy_op = BigQueryCopyTableOperator(
            task_id='bq_copy',
            source_tables='proj.ds.src',
            destination_table='proj.ds.copy_dst',
            gcp_conn_id='bq_wh',
            asset_partition_key=_pk_spec(pk_mode),
        )
        c_ctx, c_oe = _make_context((copy_asset,), ds='2026-01-01')
        copy_op.render_template_fields(c_ctx)
        copy_op.execute(c_ctx)
        assert c_oe.partitions_for(copy_asset) == {'2026-01-01'}

        parquet_file = tmp_path / 'part.parquet'
        parquet_file.write_bytes(b'p1')
        load_op = BigQueryLoadRecordsOperator(
            task_id='bq_load',
            destination_table='proj.ds.load_dst',
            source_uris=[f'file://{parquet_file}'],
            source_format='PARQUET',
            gcp_conn_id='bq_wh',
            durable=False,
            asset_partition_key=_pk_spec(pk_mode),
        )
        l_ctx, l_oe = _make_context((load_asset,), ds='2026-01-01')
        load_op.render_template_fields(l_ctx)
        load_op.execute(l_ctx)
        assert l_oe.partitions_for(load_asset) == {'2026-01-01'}

        empty_op = BigQueryLoadRecordsOperator(
            task_id='bq_load_empty',
            destination_table='proj.ds.load_dst',
            records=[],
            gcp_conn_id='bq_wh',
            asset_partition_key=_pk_spec(pk_mode),
        )
        e_ctx, e_oe = _make_context((load_asset,), ds='2026-01-01')
        empty_op.render_template_fields(e_ctx)
        empty_op.execute(e_ctx)
        assert empty_op.outlets == []
        assert e_oe.partitions_for(load_asset) == set()

    def test_multi_transfer_defaults_overrides_mixed_batch_and_fingerprint(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        a0 = Asset(uri='airsql://database/pg_wh/public.dst_0')
        a1 = Asset(uri='airsql://database/pg_wh/public.dst_1')
        a2 = Asset(uri='airsql://database/pg_wh/public.dst_2')
        a3 = Asset(uri='airsql://database/pg_wh/public.dst_3')
        items = [
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.dst_0',
                'bucket_name': 'bkt',
                'object_name': '0.parquet',
                'postgres_conn_id': 'pg_wh',
            },
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.dst_1',
                'bucket_name': 'bkt',
                'object_name': '1.parquet',
                'postgres_conn_id': 'pg_wh',
                'asset_partition_key': lambda ctx: [ctx['ds'], '2026-01-02'],
            },
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.dst_2',
                'bucket_name': 'bkt',
                'object_name': '2.parquet',
                'postgres_conn_id': 'pg_wh',
                'dry_run': True,
            },
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.dst_3',
                'bucket_name': 'bkt',
                'object_name': '3.parquet',
                'postgres_conn_id': 'pg_wh',
            },
        ]

        def _fake_exec(op_self: GCSToPostgresOperator, ctx: Any) -> str:
            if op_self.target_table_name == 'public.dst_3':
                raise RuntimeError('item 3 boom')
            is_dry = op_self.target_table_name == 'public.dst_2'
            op_self.last_summary = OperationSummary(
                operation_type='gcs_to_postgres',
                rows_loaded=0 if is_dry else 9,
                duration_seconds=0.1,
                dry_run=is_dry,
            )
            return str(op_self.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fake_exec)

        batch_op = MultiTransferOperator(
            task_id='multi_pk',
            transfers=items,
            on_item_failure='continue',
            fail_on_item_failure=False,
            durable=False,
            asset_partition_key='{{ ds }}',
        )
        ctx, oe = _make_context((a0, a1, a2, a3), ds='2026-01-01')
        batch_op.execute(ctx)
        assert oe.partitions_for(a0) == {'2026-01-01'}
        assert oe.partitions_for(a1) == {'2026-01-01', '2026-01-02'}
        assert oe.partitions_for(a2) == set()
        assert oe.partitions_for(a3) == set()

        # Checkpoint fingerprint invariance when asset_partition_key is None vs set
        base_child = GCSToPostgresOperator(
            task_id='child_base',
            target_table_name='public.dst_0',
            bucket_name='bkt',
            object_name='0.parquet',
            postgres_conn_id='pg_wh',
        )
        pk_child = GCSToPostgresOperator(
            task_id='child_pk',
            target_table_name='public.dst_0',
            bucket_name='bkt',
            object_name='0.parquet',
            postgres_conn_id='pg_wh',
            asset_partition_key='2026-01-01',
        )
        fn_child = GCSToPostgresOperator(
            task_id='child_fn',
            target_table_name='public.dst_0',
            bucket_name='bkt',
            object_name='0.parquet',
            postgres_conn_id='pg_wh',
            asset_partition_key=lambda ctx: ctx['ds'],
        )
        fp_none = multi_mod._compute_item_plan_fingerprint(
            0,
            'gcs_to_postgres',
            None,
            ('postgres', 'pg_wh', 'public.dst_0'),
            base_child,
            effective_dry_run=False,
            isolated_temp=False,
        )
        fp_str = multi_mod._compute_item_plan_fingerprint(
            0,
            'gcs_to_postgres',
            None,
            ('postgres', 'pg_wh', 'public.dst_0'),
            pk_child,
            effective_dry_run=False,
            isolated_temp=False,
        )
        fp_fn = multi_mod._compute_item_plan_fingerprint(
            0,
            'gcs_to_postgres',
            None,
            ('postgres', 'pg_wh', 'public.dst_0'),
            fn_child,
            effective_dry_run=False,
            isolated_temp=False,
        )
        assert fp_none.digest == fp_str.digest == fp_fn.digest

    @pytest.mark.parametrize('pk_mode', ['template', 'callable'])
    def test_watcher_sensor_xcom_completion_and_dry_run_suppression(
        self, pk_mode: str
    ) -> None:
        pg_gcs_asset = Asset(uri='gs://bkt/out.parquet')
        cfg = {
            'postgres_conn_id': 'pg_wh',
            'bucket_name': 'bkt',
            'object_name': 'out.parquet',
            'source_table': 'public.src',
            'asset_partition_key': _pk_spec(pk_mode),
        }
        payload = {
            'status': 'success',
            'item_id': 'item_0',
            'direction': 'postgres_to_gcs',
            'dry_run': False,
            'summary': {
                'operation_type': 'postgres_to_gcs',
                'rows_extracted': 71,
                'rows_loaded': 0,
                'duration_seconds': 0.4,
            },
        }

        nd_sensor = MultiTransferWatcherSensor(
            task_id='w_nd',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config=cfg,
            deferrable=False,
            poke_interval=0.01,
        )
        nd_ctx, nd_oe = _make_context(
            (pg_gcs_asset,),
            ds='2026-01-01',
            ti=SimpleNamespace(try_number=1, xcom_pull=lambda **kw: payload),
        )
        nd_sensor.execute(nd_ctx)
        assert nd_oe.partitions_for(pg_gcs_asset) == {'2026-01-01'}

        ec_sensor = MultiTransferWatcherSensor(
            task_id='w_ec',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config=cfg,
            deferrable=True,
        )
        ec_ctx, ec_oe = _make_context(
            (pg_gcs_asset,), ds='2026-01-01', ti=SimpleNamespace(try_number=1)
        )
        ec_sensor.execute_complete(
            ec_ctx, event={'status': 'success', 'payload': payload}
        )
        assert ec_oe.partitions_for(pg_gcs_asset) == {'2026-01-01'}

        called = {'n': 0}

        def _pk_spy(ctx: Mapping[str, Any]) -> str:
            called['n'] += 1
            return str(ctx['ds'])

        dry_sensor = MultiTransferWatcherSensor(
            task_id='w_dry',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config={**cfg, 'asset_partition_key': _pk_spy},
            deferrable=True,
        )
        dry_ctx, dry_oe = _make_context(
            (pg_gcs_asset,), ds='2026-01-01', ti=SimpleNamespace(try_number=1)
        )
        dry_sensor.execute_complete(
            dry_ctx,
            event={'status': 'success', 'payload': {**payload, 'dry_run': True}},
        )
        assert dry_sensor.outlets == []
        assert dry_oe.partitions_for(pg_gcs_asset) == set()
        assert called['n'] == 0


# =============================================================================
# Part 3 — Non-Inference of Physical Table Partitioning (#20 Separation)
# =============================================================================


class TestNoPhysicalPartitionInference:
    """Ensure logical asset_partition_key never mutates physical partitioning or SQL."""

    def test_sql_operators_never_infer_physical_partitioning(self) -> None:
        pg_tbl = Table(conn_id='pg_wh', table_name='public.events')
        pk = '2026-01-01'

        append_op = SQLAppendOperator(
            task_id='sql_append',
            sql='SELECT * FROM public.src',
            output_table=pg_tbl,
            source_conn='pg_wh',
            asset_partition_key=pk,
        )
        assert isinstance(append_op.mode, modes.Append)
        assert append_op.sql == 'SELECT * FROM public.src'
        assert pg_tbl.partition_by is None
        assert pg_tbl.postgres_partition_by is None
        assert append_op.outlets[0].uri == 'airsql://database/pg_wh/public.events'
        assert pk not in append_op.outlets[0].uri

        replace_op = SQLReplaceOperator(
            task_id='sql_replace',
            sql='SELECT * FROM public.src',
            output_table=pg_tbl,
            source_conn='pg_wh',
            asset_partition_key=pk,
        )
        assert isinstance(replace_op.mode, modes.Replace)
        assert replace_op.sql == 'SELECT * FROM public.src'
        assert replace_op.outlets[0].uri == 'airsql://database/pg_wh/public.events'

        merge_op = SQLMergeOperator(
            task_id='sql_merge',
            sql='SELECT * FROM public.src',
            output_table=pg_tbl,
            conflict_columns=['id'],
            source_conn='pg_wh',
            asset_partition_key=pk,
        )
        assert isinstance(merge_op.mode, modes.Merge)
        assert merge_op.update_where is None
        assert merge_op.outlets[0].uri == 'airsql://database/pg_wh/public.events'

        di_op = SQLDeleteInsertOperator(
            task_id='sql_di',
            sql='SELECT * FROM public.src',
            output_table=pg_tbl,
            delete_where='event_date = CURRENT_DATE',
            source_conn='pg_wh',
            asset_partition_key=pk,
        )
        assert isinstance(di_op.mode, modes.DeleteInsert)
        assert di_op.delete_where == 'event_date = CURRENT_DATE'
        assert pk not in di_op.delete_where
        assert di_op.outlets[0].uri == 'airsql://database/pg_wh/public.events'

    def test_transfer_operators_never_infer_physical_partitioning(self) -> None:
        pk = '2026-01-01'

        gcs_pg = GCSToPostgresOperator(
            task_id='gcs_pg_sep',
            target_table_name='public.events',
            bucket_name='bkt',
            object_name='f.parquet',
            postgres_conn_id='pg_wh',
            asset_partition_key=pk,
        )
        assert gcs_pg.partition_column is None
        assert gcs_pg.delete_where is None
        assert gcs_pg.target_table_name == 'public.events'
        assert gcs_pg.outlets[0].uri == 'airsql://database/pg_wh/public.events'
        assert pk not in gcs_pg.outlets[0].uri

        bq_pg = BigQueryToPostgresOperator(
            task_id='bq_pg_sep',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.events',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            asset_partition_key=pk,
        )
        assert bq_pg.partition_column is None
        assert bq_pg.destination_table == 'public.events'
        assert bq_pg.outlets[0].uri == 'airsql://database/pg_wh/public.events'
        assert pk not in bq_pg.outlets[0].uri

        pg_bq = PostgresToBigQueryOperator(
            task_id='pg_bq_sep',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.events',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            asset_partition_key=pk,
        )
        assert pg_bq.partition_by is None
        assert pg_bq.where is None
        assert pg_bq.write_disposition == 'WRITE_TRUNCATE'
        assert pg_bq.destination_table == 'proj.ds.events'
        assert '$20260101' not in pg_bq.destination_table
        assert pg_bq.outlets[0].uri == 'airsql://database/bq_wh/proj.ds.events'

        bq_load = BigQueryLoadRecordsOperator(
            task_id='bq_load_sep',
            destination_table='proj.ds.events',
            records=[{'id': 1}],
            gcp_conn_id='bq_wh',
            asset_partition_key=pk,
        )
        assert bq_load.partition_by is None
        assert bq_load.write_disposition == 'WRITE_TRUNCATE'
        assert bq_load.destination_table_id == 'proj.ds.events'
        assert '$20260101' not in bq_load.destination_table_id
        assert bq_load.outlets[0].uri == 'airsql://database/bq_wh/proj.ds.events'


# =============================================================================
# Part 4 — Real Airflow 3.4+ Subprocess E2E Partitioned Asset Tests
# =============================================================================

_E2E_DAG_TEMPLATE = """
from pathlib import Path
from airflow.exceptions import AirflowSkipException
from airflow.sdk import DAG, Asset, PartitionedAssetTimetable
from airsql.decorators import sql
from airsql.modes import OperationSummary
from airsql.table import Table
from airsql.transfers import GCSToPostgresOperator
import airsql.operators as ops_mod
import airsql.transfers.gcs_postgres as gcs_pg_mod

MARKER_DIR = Path(__MARKER_DIR__)

class _StubE2EBackend:
    dialect = 'postgres'

    def execute_sql_to_table(self, sql_text, dst, mode, **kw):
        name = dst.table_name
        if 'retry' in name:
            marker = MARKER_DIR / 'retry_attempt1_failed'
            if not marker.exists():
                marker.write_text('1')
                raise RuntimeError('transient failure on attempt 1')
            return OperationSummary(
                operation_type='append',
                rows_loaded=14,
                duration_seconds=0.25,
                bytes_processed=512,
            )
        if 'fail' in name:
            raise RuntimeError('simulated write failure')
        return OperationSummary(
            operation_type='append',
            rows_loaded=7,
            duration_seconds=0.12,
            bytes_processed=256,
        )

def _stub_gcs_load(pg, gcs, tbl, *args, **kwargs):
    return OperationSummary(
        operation_type='gcs_to_postgres',
        rows_loaded=11,
        duration_seconds=0.34,
        bytes_processed=512,
    )

ops_mod.resolve_backend = lambda *a, **kw: _StubE2EBackend()
gcs_pg_mod.load_gcs_to_postgres = _stub_gcs_load

src = Table(conn_id='pg_e2e', table_name='public.src')

# 1a. @sql.append with templated partition key
dst_sql = Table(conn_id='pg_e2e', table_name='public.dst_sql')
with DAG(dag_id='prod_sql_pk', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_sql,
        source_conn='pg_e2e',
        source_table=src,
        asset_partition_key='{{ dag_run.conf["pk"] }}',
    )
    def t_sql_pk():
        return 'SELECT id FROM public.src'
    t_sql_pk()

with DAG(
    dag_id='cons_sql_pk',
    schedule=PartitionedAssetTimetable(assets=dst_sql.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_sql'), source_conn='pg_e2e')
    def t_cons_sql():
        return 'SELECT 1'
    t_cons_sql()

# 1b. GCSToPostgresOperator with callable partition key
dst_gcs = Table(conn_id='pg_e2e', table_name='public.dst_gcs')
with DAG(dag_id='prod_gcs_pk', schedule=None, is_paused_upon_creation=False):
    GCSToPostgresOperator(
        task_id='t_gcs_pk',
        target_table_name='public.dst_gcs',
        bucket_name='bkt',
        object_name='ok.parquet',
        postgres_conn_id='pg_e2e',
        asset_partition_key=lambda ctx: ctx['dag_run'].conf['pk'],
    )

with DAG(
    dag_id='cons_gcs_pk',
    schedule=PartitionedAssetTimetable(assets=dst_gcs.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_gcs'), source_conn='pg_e2e')
    def t_cons_gcs():
        return 'SELECT 1'
    t_cons_gcs()

# 2. Selective backfill
dst_bf = Table(conn_id='pg_e2e', table_name='public.dst_bf')
with DAG(dag_id='prod_bf_pk', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_bf,
        source_conn='pg_e2e',
        source_table=src,
        asset_partition_key=lambda ctx: ctx['dag_run'].conf['pks'],
    )
    def t_bf_pk():
        return 'SELECT id FROM public.src'
    t_bf_pk()

with DAG(
    dag_id='cons_bf_pk',
    schedule=PartitionedAssetTimetable(assets=dst_bf.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_bf'), source_conn='pg_e2e')
    def t_cons_bf():
        return 'SELECT 1'
    t_cons_bf()

# 3. Retry scenario
dst_retry = Table(conn_id='pg_e2e', table_name='public.dst_retry')
with DAG(dag_id='prod_retry_pk', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_retry,
        source_conn='pg_e2e',
        source_table=src,
        asset_partition_key='2026-01-10',
    )
    def t_retry_pk():
        return 'SELECT id FROM public.src'
    t_retry_pk()

with DAG(
    dag_id='cons_retry_pk',
    schedule=PartitionedAssetTimetable(assets=dst_retry.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_retry'), source_conn='pg_e2e')
    def t_cons_retry():
        return 'SELECT 1'
    t_cons_retry()

# 4a. Dry-run @sql.append
dst_dry_sql = Table(conn_id='pg_e2e', table_name='public.dst_dry_sql')
with DAG(dag_id='prod_dry_sql_pk', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_dry_sql,
        source_conn='pg_e2e',
        dry_run=True,
        asset_partition_key='2026-01-11',
    )
    def t_dry_sql_pk():
        return 'SELECT 1'
    t_dry_sql_pk()

with DAG(
    dag_id='cons_dry_sql_pk',
    schedule=PartitionedAssetTimetable(assets=dst_dry_sql.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_dry_sql'), source_conn='pg_e2e')
    def t_cons_dry_sql():
        return 'SELECT 1'
    t_cons_dry_sql()

# 4b. Dry-run GCSToPostgresOperator
dst_dry_gcs = Table(conn_id='pg_e2e', table_name='public.dst_dry_gcs')
with DAG(dag_id='prod_dry_gcs_pk', schedule=None, is_paused_upon_creation=False):
    GCSToPostgresOperator(
        task_id='t_dry_gcs_pk',
        target_table_name='public.dst_dry_gcs',
        bucket_name='bkt',
        object_name='dry.parquet',
        postgres_conn_id='pg_e2e',
        dry_run=True,
        asset_partition_key='2026-01-12',
    )

with DAG(
    dag_id='cons_dry_gcs_pk',
    schedule=PartitionedAssetTimetable(assets=dst_dry_gcs.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_dry_gcs'), source_conn='pg_e2e')
    def t_cons_dry_gcs():
        return 'SELECT 1'
    t_cons_dry_gcs()

# 4c. Dry-run explicit outlet preserves unpartitioned empty-extra event
dst_user_ignored = Table(conn_id='pg_e2e', table_name='public.dst_user_ignored')
user_explicit_asset = Asset(uri='airsql://database/pg_e2e/public.user_explicit')
with DAG(dag_id='prod_user_dry_pk', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_user_ignored,
        source_conn='pg_e2e',
        dry_run=True,
        outlets=[user_explicit_asset],
        asset_partition_key='2026-01-13',
    )
    def t_user_dry_pk():
        return 'SELECT 1'
    t_user_dry_pk()

with DAG(
    dag_id='cons_user_dry_pk',
    schedule=PartitionedAssetTimetable(assets=user_explicit_asset),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_user'), source_conn='pg_e2e')
    def t_cons_user():
        return 'SELECT 1'
    t_cons_user()

# 5a. Failed write
dst_fail = Table(conn_id='pg_e2e', table_name='public.dst_fail')
with DAG(dag_id='prod_fail_pk', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_fail,
        source_conn='pg_e2e',
        asset_partition_key='2026-01-14',
    )
    def t_fail_pk():
        return 'SELECT 1'
    t_fail_pk()

with DAG(
    dag_id='cons_fail_pk',
    schedule=PartitionedAssetTimetable(assets=dst_fail.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_fail'), source_conn='pg_e2e')
    def t_cons_fail():
        return 'SELECT 1'
    t_cons_fail()

# 5b. Skipped task
dst_skip = Table(conn_id='pg_e2e', table_name='public.dst_skip')
with DAG(dag_id='prod_skip_pk', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_skip,
        source_conn='pg_e2e',
        asset_partition_key='2026-01-15',
    )
    def t_skip_pk():
        raise AirflowSkipException('skipping intentionally')
    t_skip_pk()

with DAG(
    dag_id='cons_skip_pk',
    schedule=PartitionedAssetTimetable(assets=dst_skip.as_asset()),
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_skip'), source_conn='pg_e2e')
    def t_cons_skip():
        return 'SELECT 1'
    t_cons_skip()

# 6. Unpartitioned compatibility
dst_unpart = Table(conn_id='pg_e2e', table_name='public.dst_unpart')
with DAG(dag_id='prod_unpart', schedule=None, is_paused_upon_creation=False):
    @sql.append(output_table=dst_unpart, source_conn='pg_e2e')
    def t_unpart():
        return 'SELECT 1'
    t_unpart()

with DAG(
    dag_id='cons_unpart',
    schedule=[dst_unpart.as_asset()],
    is_paused_upon_creation=False,
):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_unpart'), source_conn='pg_e2e')
    def t_cons_unpart():
        return 'SELECT 1'
    t_cons_unpart()
"""

_E2E_RUNNER_SCRIPT = """
import json
import sys
from pathlib import Path

dags_dir = Path(sys.argv[1])

from airflow.utils.db import initdb
initdb()
from airflow.dag_processing.bundles.manager import DagBundlesManager
DagBundlesManager().sync_bundles_to_db()
from airflow.dag_processing.dagbag import DagBag, sync_bag_to_db
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models.asset import (
    AssetDagRunQueue,
    AssetEvent,
    AssetModel,
    AssetPartitionDagRun,
)
from airflow.models.dagrun import DagRun
from airflow.utils.session import create_session

bag = DagBag(dag_folder=str(dags_dir))
assert not bag.import_errors, bag.import_errors
with create_session() as sess:
    sync_bag_to_db(bag, bundle_name='dags-folder', bundle_version=None, session=sess)
    sess.commit()

runner = SchedulerJobRunner(job=Job())

def _snapshot():
    with create_session() as sess:
        ev_rows = (
            sess.query(AssetEvent, AssetModel.uri)
            .join(AssetModel, AssetEvent.asset_id == AssetModel.id)
            .all()
        )
        apdr_rows = sess.query(AssetPartitionDagRun).all()
        adrq_rows = sess.query(AssetDagRunQueue).all()
        dr_rows = (
            sess.query(DagRun)
            .filter(DagRun.dag_id.like('cons_%'))
            .all()
        )
        return {
            'events': [
                {
                    'uri': uri,
                    'partition_key': e.partition_key,
                    'extra': e.extra,
                }
                for e, uri in ev_rows
            ],
            'apdrs': [
                {
                    'target_dag_id': r.target_dag_id,
                    'partition_key': r.partition_key,
                }
                for r in apdr_rows
            ],
            'adrq': [q.target_dag_id for q in adrq_rows],
            'consumer_runs': [
                {
                    'dag_id': dr.dag_id,
                    'partition_key': dr.partition_key,
                }
                for dr in dr_rows
            ],
        }

def _schedule_partitioned():
    with create_session() as sess:
        runner._create_dagruns_for_partitioned_asset_dags(session=sess)
        sess.commit()

# Retry attempt 1
dr_retry_1 = bag.dags['prod_retry_pk'].test()
_schedule_partitioned()
snap_after_retry_1 = _snapshot()

states = {
    'prod_sql_pk_d1': str(bag.dags['prod_sql_pk'].test(run_conf={'pk': '2026-01-01'}).state),
    'prod_sql_pk_d2': str(bag.dags['prod_sql_pk'].test(run_conf={'pk': '2026-01-02'}).state),
    'prod_gcs_pk_d1': str(bag.dags['prod_gcs_pk'].test(run_conf={'pk': '2026-01-01'}).state),
    'prod_gcs_pk_d2': str(bag.dags['prod_gcs_pk'].test(run_conf={'pk': '2026-01-02'}).state),
    'prod_bf_1': str(bag.dags['prod_bf_pk'].test(run_conf={'pks': ['2026-01-05', '2026-01-07']}).state),
    'prod_bf_2': str(bag.dags['prod_bf_pk'].test(run_conf={'pks': '2026-01-09'}).state),
    'prod_retry_1': str(dr_retry_1.state),
    'prod_retry_2': str(bag.dags['prod_retry_pk'].test().state),
    'prod_dry_sql_pk': str(bag.dags['prod_dry_sql_pk'].test().state),
    'prod_dry_gcs_pk': str(bag.dags['prod_dry_gcs_pk'].test().state),
    'prod_user_dry_pk': str(bag.dags['prod_user_dry_pk'].test().state),
    'prod_fail_pk': str(bag.dags['prod_fail_pk'].test().state),
    'prod_skip_pk': str(bag.dags['prod_skip_pk'].test().state),
    'prod_unpart': str(bag.dags['prod_unpart'].test().state),
}
_schedule_partitioned()
final_snap = _snapshot()

print('__E2E_PK_JSON__:' + json.dumps({
    'states': states,
    'after_retry_1': snap_after_retry_1,
    'final': final_snap,
}))
"""


def _assert_e2e_partition_payload(data: dict[str, Any]) -> None:
    states = data['states']
    assert states == {
        'prod_sql_pk_d1': 'success',
        'prod_sql_pk_d2': 'success',
        'prod_gcs_pk_d1': 'success',
        'prod_gcs_pk_d2': 'success',
        'prod_bf_1': 'success',
        'prod_bf_2': 'success',
        'prod_retry_1': 'failed',
        'prod_retry_2': 'success',
        'prod_dry_sql_pk': 'success',
        'prod_dry_gcs_pk': 'success',
        'prod_user_dry_pk': 'success',
        'prod_fail_pk': 'failed',
        'prod_skip_pk': 'success',
        'prod_unpart': 'success',
    }

    # Attempt 1 failure produced zero events, APDRs, or consumer runs
    assert data['after_retry_1']['events'] == []
    assert data['after_retry_1']['apdrs'] == []
    assert data['after_retry_1']['consumer_runs'] == []

    events_by_uri: dict[str, list[dict[str, Any]]] = {}
    for ev in data['final']['events']:
        events_by_uri.setdefault(ev['uri'], []).append(ev)

    runs_by_dag: dict[str, list[str | None]] = {}
    for dr in data['final']['consumer_runs']:
        runs_by_dag.setdefault(dr['dag_id'], []).append(dr['partition_key'])

    # 1. Two dates emitted and scheduled for both @sql.append and GCSToPostgresOperator
    sql_evs = events_by_uri['airsql://database/pg_e2e/public.dst_sql']
    assert sorted(ev['partition_key'] for ev in sql_evs) == ['2026-01-01', '2026-01-02']
    for ev in sql_evs:
        assert ev['extra'] == {
            'operation': 'append',
            'rows': 7,
            'duration': 0.12,
            'bytes': 256,
        }
    assert sorted(runs_by_dag['cons_sql_pk'], key=str) == ['2026-01-01', '2026-01-02']

    gcs_evs = events_by_uri['airsql://database/pg_e2e/public.dst_gcs']
    assert sorted(ev['partition_key'] for ev in gcs_evs) == ['2026-01-01', '2026-01-02']
    for ev in gcs_evs:
        assert ev['extra'] == {
            'operation': 'gcs_to_postgres',
            'rows': 11,
            'duration': 0.34,
            'bytes': 512,
        }
    assert sorted(runs_by_dag['cons_gcs_pk'], key=str) == ['2026-01-01', '2026-01-02']

    # 2. Selective backfill only emits and schedules requested dates
    bf_evs = events_by_uri['airsql://database/pg_e2e/public.dst_bf']
    assert sorted(ev['partition_key'] for ev in bf_evs) == [
        '2026-01-05',
        '2026-01-07',
        '2026-01-09',
    ]
    assert sorted(runs_by_dag['cons_bf_pk'], key=str) == [
        '2026-01-05',
        '2026-01-07',
        '2026-01-09',
    ]

    # 3. Retry attempt 2 emits exactly 1 event and schedules 1 consumer run
    retry_evs = events_by_uri['airsql://database/pg_e2e/public.dst_retry']
    assert len(retry_evs) == 1
    assert retry_evs[0]['partition_key'] == '2026-01-10'
    assert retry_evs[0]['extra'] == {
        'operation': 'append',
        'rows': 14,
        'duration': 0.25,
        'bytes': 512,
    }
    assert runs_by_dag['cons_retry_pk'] == ['2026-01-10']

    # 4 & 5. Dry-run, failed write, and skipped task emit zero events and runs
    for suppressed_uri, consumer_dag in (
        ('airsql://database/pg_e2e/public.dst_dry_sql', 'cons_dry_sql_pk'),
        ('airsql://database/pg_e2e/public.dst_dry_gcs', 'cons_dry_gcs_pk'),
        ('airsql://database/pg_e2e/public.dst_user_ignored', 'cons_user_dry_pk'),
        ('airsql://database/pg_e2e/public.dst_fail', 'cons_fail_pk'),
        ('airsql://database/pg_e2e/public.dst_skip', 'cons_skip_pk'),
    ):
        assert suppressed_uri not in events_by_uri
        assert consumer_dag not in runs_by_dag

    # Explicit outlet on dry-run has partition_key=None and extra={}
    user_evs = events_by_uri['airsql://database/pg_e2e/public.user_explicit']
    assert len(user_evs) == 1
    assert user_evs[0]['partition_key'] is None
    assert user_evs[0]['extra'] == {}

    # 6. Unpartitioned compatibility emits partition_key=None and queues ADRQ
    unpart_evs = events_by_uri['airsql://database/pg_e2e/public.dst_unpart']
    assert len(unpart_evs) == 1
    assert unpart_evs[0]['partition_key'] is None
    assert 'cons_unpart' in data['final']['adrq']


class TestAssetPartitionsAirflow3E2E:
    """Real Airflow 3.4+ partitioned asset E2E tests in an isolated subprocess."""

    def test_partitioned_asset_events_and_consumer_dagruns(
        self, tmp_path: Path
    ) -> None:
        dags_dir = tmp_path / 'dags'
        dags_dir.mkdir()
        marker_dir = tmp_path / 'markers'
        marker_dir.mkdir()
        (dags_dir / 'e2e_partition_dags.py').write_text(
            _E2E_DAG_TEMPLATE.replace('__MARKER_DIR__', repr(str(marker_dir))),
            encoding='utf-8',
        )
        runner_file = tmp_path / 'run_e2e_pk.py'
        runner_file.write_text(_E2E_RUNNER_SCRIPT, encoding='utf-8')

        env = os.environ.copy()
        env.update({
            'AIRFLOW_HOME': str(tmp_path),
            'AIRFLOW__CORE__DAGS_FOLDER': str(dags_dir),
            'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': f'sqlite:///{tmp_path}/airflow.db',
            'AIRFLOW__CORE__LOAD_EXAMPLES': 'False',
            'AIRFLOW__CORE__UNIT_TEST_MODE': 'True',
        })
        proc = subprocess.run(  # noqa: S603
            [sys.executable, str(runner_file), str(dags_dir)],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert proc.returncode == 0, f'Subprocess failed:\n{proc.stderr}\n{proc.stdout}'

        payload_line = next(
            (
                line.removeprefix('__E2E_PK_JSON__:')
                for line in proc.stdout.splitlines()
                if line.startswith('__E2E_PK_JSON__:')
            ),
            None,
        )
        assert payload_line is not None, f'Missing JSON output:\n{proc.stdout}'
        _assert_e2e_partition_payload(json.loads(payload_line))
