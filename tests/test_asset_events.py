"""Comprehensive tests for Issue #42 asset write metrics, dry-run guards, and Airflow 3 E2E DAGs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pandas as pd
import pytest
from airflow.sdk import DAG, Asset
from google.api_core.exceptions import NotFound

import airsql._file_io as file_io_mod
import airsql.operators as ops_mod
import airsql.transfers._common as cmn
import airsql.transfers.bigquery_postgres as bq_pg_mod
import airsql.transfers.gcs_postgres as gcs_pg_mod
import airsql.transfers.postgres_bigquery as pg_bq_mod
import airsql.transfers.postgres_gcs as pg_gcs_mod
from airsql import modes
from airsql._assets import (
    build_write_metrics_extra,
    init_auto_outlets,
    publish_write_metrics,
    redact_secret_text,
    resolve_target_assets,
    restore_auto_outlets,
    suppress_auto_outlets,
)
from airsql._recovery import JobCheckpoint
from airsql.decorators import sql
from airsql.modes import OperationSummary
from airsql.operators import (
    DataFrameToTableOperator,
    SQLToTableOperator,
    _SQLExportOperator,
    _SQLLoadOperator,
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
    from pathlib import Path


class _FakeAccessor:
    """Mutable Airflow OutletEventAccessor stand-in."""

    def __init__(self, extra: dict[str, Any] | None = None) -> None:
        self.extra: dict[str, Any] = dict(extra) if extra is not None else {}


class _ReadOnlyAccessor:
    """Read-only accessor whose .extra assignment raises AttributeError."""

    @property
    def extra(self) -> dict[str, Any]:
        return {'keep': True}


class _OutletEvents:
    """Airflow outlet_events mapping stand-in keyed by Asset URI."""

    def __init__(
        self,
        assets: tuple[Asset, ...] = (),
        *,
        initial_extra: dict[str, dict[str, Any]] | None = None,
        read_only_uris: set[str] | None = None,
        none_uris: set[str] | None = None,
    ) -> None:
        self._accessors: dict[str, Any] = {}
        ro = read_only_uris or set()
        nones = none_uris or set()
        init = initial_extra or {}
        for asset in assets:
            if asset.uri in nones:
                self._accessors[asset.uri] = None
            elif asset.uri in ro:
                self._accessors[asset.uri] = _ReadOnlyAccessor()
            else:
                self._accessors[asset.uri] = _FakeAccessor(init.get(asset.uri))

    def __getitem__(self, asset: object) -> Any:
        uri = asset.uri if isinstance(asset, Asset) else str(asset)
        if uri not in self._accessors:
            raise KeyError(uri)
        return self._accessors[uri]

    def extra_for(self, asset: Asset | str) -> dict[str, Any]:
        uri = asset.uri if isinstance(asset, Asset) else asset
        acc = self._accessors[uri]
        return dict(acc.extra)


class _DictCheckpointStore:
    """In-memory TaskStateCheckpointStore replacement for unit tests."""

    def __init__(self, initial: dict[str, JobCheckpoint] | None = None) -> None:
        self.data: dict[str, JobCheckpoint] = dict(initial or {})
        self.is_active = True

    def load(self, phase_key: str) -> JobCheckpoint | None:
        return self.data.get(phase_key)

    def save(self, checkpoint: JobCheckpoint) -> None:
        self.data[checkpoint.phase_key] = checkpoint


def _make_context(
    outlets: tuple[Asset, ...] = (),
    *,
    ds: str = '2026-01-01',
    ti: Any = None,
    initial_extra: dict[str, dict[str, Any]] | None = None,
) -> tuple[Any, _OutletEvents]:
    oe = _OutletEvents(outlets, initial_extra=initial_extra)
    ctx: dict[str, Any] = {
        'ds': ds,
        'ds_nodash': ds.replace('-', ''),
        'ts_nodash': f'{ds.replace("-", "")}T000000',
        'dag_id': 'test_dag',
        'task_id': 'test_task',
        'run_id': 'manual__2026-01-01T00:00:00+00:00',
        'params': {},
        'outlet_events': oe,
    }
    if ti is not None:
        ctx['ti'] = ti
        ctx['task_instance'] = ti
    return ctx, oe


class _DummyOp:
    def __init__(self, outlets: list[Any] | None = None) -> None:
        self.outlets: list[Any] = list(outlets or [])


# =============================================================================
# Part A.1 — src/airsql/_assets.py Core Contracts
# =============================================================================


class TestAssetHelpersCoreContracts:
    """Unit tests for airsql._assets helpers, redaction, and guards."""

    def test_build_write_metrics_extra_summary_mapping_and_zero_rows(self) -> None:
        summary = OperationSummary(
            operation_type='append',
            rows_loaded=0,
            rows_extracted=42,
            duration_seconds=1.23456,
            bytes_processed=4096,
            file_size_mb=9.0,
        )
        extra = build_write_metrics_extra(summary)
        assert extra == {
            'operation': 'append',
            'rows': 0,
            'duration': 1.2346,
            'bytes': 4096,
        }

        mapping_extra = build_write_metrics_extra(
            {
                'operation_type': 'export',
                'rows_loaded': 10,
                'rows_extracted': 77,
                'duration_seconds': 2.5,
                'file_size_mb': 2.0,
            },
            prefer_extracted_rows=True,
        )
        assert mapping_extra == {
            'operation': 'export',
            'rows': 77,
            'duration': 2.5,
            'bytes': 2 * 1024 * 1024,
        }

    def test_build_write_metrics_extra_omits_unmeasured_fields(self) -> None:
        summary = OperationSummary(
            operation_type='bigquery_copy',
            rows_loaded=0,
            duration_seconds=0.5,
        )
        unmeasured_rows = build_write_metrics_extra(summary, rows_measured=False)
        assert 'rows' not in unmeasured_rows
        assert unmeasured_rows == {'operation': 'bigquery_copy', 'duration': 0.5}

        none_rows = build_write_metrics_extra({
            'operation_type': 'bigquery_copy',
            'rows_loaded': None,
            'duration_seconds': 0.25,
        })
        assert 'rows' not in none_rows
        assert none_rows == {'operation': 'bigquery_copy', 'duration': 0.25}

        no_dur = build_write_metrics_extra(
            {'operation_type': 'bq_to_pg', 'duration_seconds': 1.0},
            rows_measured=False,
            duration_measured=False,
        )
        assert no_dur == {'operation': 'bq_to_pg'}

    @pytest.mark.parametrize(
        'bad_op',
        [
            'SELECT * FROM secret_table',
            'insert into t values (1)',
            'MERGE INTO t USING s ON t.id = s.id',
            'WITH cte AS (SELECT 1) SELECT * FROM cte',
            'append; DROP TABLE users',
            '   ',
        ],
    )
    def test_build_write_metrics_extra_rejects_sql_and_semicolon_operations(
        self, bad_op: str
    ) -> None:
        extra = build_write_metrics_extra({'operation_type': bad_op, 'rows_loaded': 3})
        assert 'operation' not in extra
        assert extra['rows'] == 3

    def test_redact_secret_text_and_operation_length_cap(self) -> None:
        pem = (
            '-----BEGIN RSA PRIVATE KEY-----\n'
            'MIIBOgIBAAJBALe\n'
            '-----END RSA PRIVATE KEY-----'
        )
        raw = (
            f'op {pem} '
            'Bearer tok123 Basic dXNlcjpwYXNz '
            'postgres://alice:s3cr3t@db.local:5432/app '
            'password=pw1 token="tk2" api_key=\'ak3\' client_secret: cs4\n\r\t'
        )
        redacted = redact_secret_text(raw)
        for secret in (
            'MIIBOgIBAAJBALe',
            'tok123',
            'dXNlcjpwYXNz',
            's3cr3t',
            'pw1',
            'tk2',
            'ak3',
            'cs4',
        ):
            assert secret not in redacted
        assert '[REDACTED_PRIVATE_KEY]' in redacted
        assert 'Bearer [REDACTED]' in redacted
        assert 'Basic [REDACTED]' in redacted
        assert 'postgres://alice:[REDACTED]@db.local:5432/app' in redacted
        assert '\n' not in redacted
        assert '\r' not in redacted
        assert '\t' not in redacted

        long_op = 'a' * 200
        extra = build_write_metrics_extra({'operation_type': long_op})
        assert len(extra['operation']) == 128

    def test_auto_outlet_lifecycle_and_deduplication(self) -> None:
        a1 = Asset(uri='airsql://database/pg/public.t1')
        a1_dup = Asset(uri='airsql://database/pg/public.t1')
        a2 = Asset(uri='airsql://database/pg/public.t2')
        user_asset = Asset(uri='airsql://database/pg/public.user_custom')

        op = _DummyOp(outlets=[a1, a2])
        init_auto_outlets(op, [a1, a1_dup, a2], user_supplied=False)
        assert resolve_target_assets(op, [a1_dup, a2]) == (a1, a2)

        suppress_auto_outlets(op, [a1])
        assert op.outlets == [a2]
        restore_auto_outlets(op, [a1])
        assert op.outlets == [a2, a1]
        restore_auto_outlets(op)
        assert op.outlets == [a2, a1]

        user_op = _DummyOp(outlets=[user_asset])
        init_auto_outlets(user_op, [a1], user_supplied=True)
        suppress_auto_outlets(user_op)
        assert user_op.outlets == [user_asset]
        assert resolve_target_assets(user_op, [a1]) == (a1,)

    def test_publish_write_metrics_guards_merge_and_target_scoping(self) -> None:
        target = Asset(uri='airsql://database/pg/public.target')
        unrelated = Asset(uri='airsql://database/pg/public.unrelated')
        ro_asset = Asset(uri='airsql://database/pg/public.readonly')
        none_asset = Asset(uri='airsql://database/pg/public.none_acc')

        op = _DummyOp(outlets=[target, unrelated, ro_asset, none_asset])
        init_auto_outlets(
            op, [target, unrelated, ro_asset, none_asset], user_supplied=False
        )
        summary = OperationSummary(
            operation_type='append', rows_loaded=5, duration_seconds=0.5
        )

        assert publish_write_metrics(op, None, summary=summary) == {
            'operation': 'append',
            'rows': 5,
            'duration': 0.5,
        }
        publish_write_metrics(op, {'outlet_events': None}, summary=summary)
        publish_write_metrics(op, {'outlet_events': SimpleNamespace()}, summary=summary)

        oe = _OutletEvents(
            (target, unrelated, ro_asset, none_asset),
            initial_extra={target.uri: {'custom_tag': 'keep_me'}},
            read_only_uris={ro_asset.uri},
            none_uris={none_asset.uri},
        )
        missing_target = Asset(uri='airsql://database/pg/public.missing')
        op_with_missing = _DummyOp(
            outlets=[missing_target, none_asset, ro_asset, target, unrelated]
        )
        init_auto_outlets(
            op_with_missing,
            [missing_target, none_asset, ro_asset, target, unrelated],
            user_supplied=False,
        )
        publish_write_metrics(
            op_with_missing,
            {'outlet_events': oe},
            summary=summary,
            target_assets=[missing_target, none_asset, ro_asset, target],
        )
        assert oe.extra_for(target) == {
            'custom_tag': 'keep_me',
            'operation': 'append',
            'rows': 5,
            'duration': 0.5,
        }
        assert oe.extra_for(unrelated) == {}


# =============================================================================
# Part A.2 — SQL, DataFrame, Export, and Load Operators
# =============================================================================


class TestSQLAndDataFrameOperators:
    """Verify write metrics and dry-run guards across SQL and DataFrame operators."""

    def test_sql_to_table_sync_ddl_and_dry_run(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        src = Table(conn_id='pg_wh', table_name='public.src')
        dst = Table(conn_id='pg_wh', table_name='public.dst')
        dst_asset = dst.as_asset()

        class _StubPGBackend:
            dialect = 'postgres'

            def execute_sql_to_table(
                self, *args: Any, **kwargs: Any
            ) -> OperationSummary:
                dry = bool(kwargs.get('dry_run'))
                return OperationSummary(
                    operation_type='append',
                    rows_loaded=0 if dry else 12,
                    duration_seconds=0.45,
                    bytes_processed=2048,
                    dry_run=dry,
                )

            def execute_ddl(self, *args: Any, **kwargs: Any) -> OperationSummary:
                return OperationSummary(
                    operation_type='ddl',
                    rows_loaded=0,
                    duration_seconds=0.2,
                )

        monkeypatch.setattr(
            ops_mod, 'resolve_backend', lambda *a, **kw: _StubPGBackend()
        )
        with DAG(dag_id='sql_sync_dag', schedule=None):

            @sql.append(output_table=dst, source_conn='pg_wh', source_table=src)
            def append_task() -> str:
                return 'SELECT id FROM public.src'

            op = cast('Any', append_task()).operator

        ctx, oe = _make_context((dst_asset,))
        op.execute(ctx)
        assert oe.extra_for(dst_asset) == {
            'operation': 'append',
            'rows': 12,
            'duration': 0.45,
            'bytes': 2048,
        }
        assert 'SELECT' not in str(oe.extra_for(dst_asset))

        ddl_op = SQLToTableOperator(
            task_id='ddl_task',
            sql='CREATE TABLE IF NOT EXISTS public.dst (id INT)',
            source_conn='pg_wh',
            output_table=None,
            ddl_output_table=dst,
            mode=modes.ExecuteDDL(),
        )
        ddl_ctx, ddl_oe = _make_context((dst_asset,))
        ddl_op.execute(ddl_ctx)
        assert ddl_oe.extra_for(dst_asset) == {'operation': 'ddl', 'duration': 0.2}
        assert 'rows' not in ddl_oe.extra_for(dst_asset)

        dry_op = SQLToTableOperator(
            task_id='dry_sql',
            sql='SELECT 1',
            source_conn='pg_wh',
            output_table=dst,
            dry_run_flag=True,
        )
        dry_ctx, dry_oe = _make_context((dst_asset,))
        dry_op.execute(dry_ctx)
        assert dry_op.outlets == []
        assert dry_oe.extra_for(dst_asset) == {}

        user_out = Asset(uri='airsql://database/pg_wh/public.explicit_user')
        explicit_dry = SQLToTableOperator(
            task_id='explicit_dry_sql',
            sql='SELECT 1',
            source_conn='pg_wh',
            output_table=dst,
            dry_run_flag=True,
            outlets=[user_out],
        )
        exp_ctx, exp_oe = _make_context((user_out,))
        explicit_dry.execute(exp_ctx)
        assert explicit_dry.outlets == [user_out]
        assert exp_oe.extra_for(user_out) == {}

    def test_sql_and_dataframe_deferred_execute_complete(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bq_dst = Table(conn_id='bq_wh', table_name='proj.ds.dst', db_type='bigquery')
        bq_asset = bq_dst.as_asset()

        class _StubBQBackend:
            dialect = 'bigquery'

            def finalize_sql_job(self, handle: Any, **kw: Any) -> OperationSummary:
                return OperationSummary(
                    operation_type='append',
                    rows_loaded=33,
                    duration_seconds=1.1,
                    bytes_processed=4096,
                )

            def finalize_load_dataframe(
                self, handle: Any, **kw: Any
            ) -> OperationSummary:
                return OperationSummary(
                    operation_type='load_dataframe',
                    rows_loaded=21,
                    duration_seconds=0.9,
                    bytes_processed=1024,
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

        def_sql = SQLToTableOperator(
            task_id='def_sql',
            sql='SELECT 1',
            source_conn='bq_wh',
            output_table=bq_dst,
            deferrable=True,
        )
        sql_ctx, sql_oe = _make_context((bq_asset,))
        def_sql.execute_complete(sql_ctx, event={'status': 'success'})
        assert sql_oe.extra_for(bq_asset) == {
            'operation': 'append',
            'rows': 33,
            'duration': 1.1,
            'bytes': 4096,
        }

        def_df = DataFrameToTableOperator(
            task_id='def_df',
            dataframe=pd.DataFrame({'id': [1]}),
            output_table=bq_dst,
            deferrable=True,
        )
        df_ctx, df_oe = _make_context((bq_asset,))
        def_df.execute_complete(df_ctx, event={'status': 'success'})
        assert df_oe.extra_for(bq_asset) == {
            'operation': 'load_dataframe',
            'rows': 21,
            'duration': 0.9,
            'bytes': 1024,
        }

    def test_dataframe_to_table_sync_dry_run_and_user_outlets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dst = Table(conn_id='pg_wh', table_name='public.df_dst')
        dst_asset = dst.as_asset()
        user_asset = Asset(uri='airsql://database/pg_wh/public.user_df')
        df = pd.DataFrame({'id': [1, 2]})

        class _StubDFBackend:
            dialect = 'postgres'

            def write_dataframe(self, *args: Any, **kwargs: Any) -> OperationSummary:
                dry = bool(kwargs.get('dry_run'))
                return OperationSummary(
                    operation_type='load_dataframe',
                    rows_loaded=0 if dry else 2,
                    duration_seconds=0.15,
                    bytes_processed=128,
                    dry_run=dry,
                )

        monkeypatch.setattr(
            ops_mod, 'resolve_backend', lambda *a, **kw: _StubDFBackend()
        )

        op = DataFrameToTableOperator(
            task_id='df_write',
            dataframe=df,
            output_table=dst,
        )
        ctx, oe = _make_context((dst_asset,))
        op.execute(ctx)
        assert oe.extra_for(dst_asset) == {
            'operation': 'load_dataframe',
            'rows': 2,
            'duration': 0.15,
            'bytes': 128,
        }

        dry_op = DataFrameToTableOperator(
            task_id='df_dry',
            dataframe=df,
            output_table=dst,
            dry_run_flag=True,
        )
        dry_ctx, dry_oe = _make_context((dst_asset,))
        dry_op.execute(dry_ctx)
        assert dry_op.outlets == []
        assert dry_oe.extra_for(dst_asset) == {}

        exp_op = DataFrameToTableOperator(
            task_id='df_user_dry',
            dataframe=df,
            output_table=dst,
            dry_run_flag=True,
            outlets=[user_asset],
        )
        exp_ctx, exp_oe = _make_context((user_asset,))
        exp_op.execute(exp_ctx)
        assert exp_op.outlets == [user_asset]
        assert exp_oe.extra_for(user_asset) == {}

    def test_sql_export_and_load_templated_metrics_and_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        exp_static = f'file://{tmp_path}/static.parquet'
        static_asset = Asset(uri=exp_static)
        exp_template = f'file://{tmp_path}/out_{{{{ ds_nodash }}}}.parquet'
        rendered_uri = f'file://{tmp_path}/out_20260101.parquet'
        exp_asset = Asset(uri=rendered_uri)

        class _StubBackend:
            dialect = 'postgres'

        monkeypatch.setattr(ops_mod, 'resolve_backend', lambda *a, **kw: _StubBackend())
        monkeypatch.setattr(
            file_io_mod,
            'export_sql_to_parquet',
            lambda *a, **kw: SimpleNamespace(
                summary=OperationSummary(
                    operation_type='export',
                    rows_extracted=55,
                    rows_loaded=0,
                    duration_seconds=0.33,
                    bytes_processed=1024,
                    dry_run=bool(kw['options'].dry_run),
                ),
                ref={'path': str(a[2])},
            ),
        )

        # Static path: auto-outlet populated at init; real write attaches rows_extracted
        static_op = _SQLExportOperator(
            task_id='export_static',
            path=exp_static,
            sql='SELECT 1',
            source_conn='pg_wh',
        )
        s_ctx, s_oe = _make_context((static_asset,))
        static_op.execute(s_ctx)
        assert s_oe.extra_for(static_asset) == {
            'operation': 'export',
            'rows': 55,
            'duration': 0.33,
            'bytes': 1024,
        }

        # Templated path: real write attaches metrics when outlet is attached, dry_run suppresses
        exp_op = _SQLExportOperator(
            task_id='export_op',
            path=exp_template,
            sql='SELECT 1',
            source_conn='pg_wh',
            outlets=[exp_asset],
        )
        ctx, oe = _make_context((exp_asset,), ds='2026-01-01')
        exp_op.render_template_fields(ctx)
        assert exp_op.path == rendered_uri
        exp_op.execute(ctx)
        assert oe.extra_for(exp_asset) == {
            'operation': 'export',
            'rows': 55,
            'duration': 0.33,
            'bytes': 1024,
        }

        dry_exp = _SQLExportOperator(
            task_id='export_dry',
            path=exp_template,
            sql='SELECT 1',
            source_conn='pg_wh',
            dry_run_flag=True,
        )
        dry_ctx, dry_oe = _make_context((exp_asset,), ds='2026-01-01')
        dry_exp.render_template_fields(dry_ctx)
        dry_exp.execute(dry_ctx)
        assert dry_exp.outlets == []
        assert dry_oe.extra_for(exp_asset) == {}

        dry_static_exp = _SQLExportOperator(
            task_id='export_static_dry',
            path=exp_static,
            sql='SELECT 1',
            source_conn='pg_wh',
            dry_run_flag=True,
        )
        ds_ctx, ds_oe = _make_context((static_asset,))
        dry_static_exp.execute(ds_ctx)
        assert dry_static_exp.outlets == []
        assert ds_oe.extra_for(static_asset) == {}

    def test_sql_load_metrics_and_dry_run(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            ops_mod,
            'resolve_backend',
            lambda *a, **kw: SimpleNamespace(dialect='postgres'),
        )
        dst = Table(conn_id='pg_wh', table_name='public.loaded')
        dst_asset = dst.as_asset()
        user_asset = Asset(uri='airsql://database/pg_wh/public.load_user')
        monkeypatch.setattr(
            file_io_mod,
            'load_parquet_to_table',
            lambda *a, **kw: SimpleNamespace(
                summary=OperationSummary(
                    operation_type='load',
                    rows_loaded=19,
                    duration_seconds=0.25,
                    bytes_processed=512,
                    dry_run=bool(kw['options'].dry_run),
                )
            ),
        )
        load_op = _SQLLoadOperator(
            task_id='load_op',
            output_table=dst,
            path='gs://bkt/in.parquet',
        )
        load_ctx, load_oe = _make_context((dst_asset,))
        load_op.execute(load_ctx)
        assert load_oe.extra_for(dst_asset) == {
            'operation': 'load',
            'rows': 19,
            'duration': 0.25,
            'bytes': 512,
        }

        dry_load = _SQLLoadOperator(
            task_id='load_dry',
            output_table=dst,
            path='gs://bkt/in.parquet',
            dry_run_flag=True,
        )
        dl_ctx, dl_oe = _make_context((dst_asset,))
        dry_load.execute(dl_ctx)
        assert dry_load.outlets == []
        assert dl_oe.extra_for(dst_asset) == {}

        user_dry_load = _SQLLoadOperator(
            task_id='load_user_dry',
            output_table=dst,
            path='gs://bkt/in.parquet',
            dry_run_flag=True,
            outlets=[user_asset],
        )
        ul_ctx, ul_oe = _make_context((user_asset,))
        user_dry_load.execute(ul_ctx)
        assert user_dry_load.outlets == [user_asset]
        assert ul_oe.extra_for(user_asset) == {}


# =============================================================================
# Part A.3 — GCS <-> Postgres Transfer Operators
# =============================================================================


class TestGCSTransferOperators:
    """Verify templated destinations, rows_extracted, and dry-run suppression."""

    def test_gcs_to_postgres_templated_target_and_user_outlets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            gcs_pg_mod,
            'load_gcs_to_postgres',
            lambda *a, **kw: OperationSummary(
                operation_type='gcs_to_postgres',
                rows_loaded=24,
                duration_seconds=0.8,
                bytes_processed=4096,
            ),
        )

        parse_asset = Asset(uri='airsql://database/pg_wh/public.t_{{ ds_nodash }}')
        rendered_asset = Asset(uri='airsql://database/pg_wh/public.t_20260101')

        dry_op = GCSToPostgresOperator(
            task_id='gcs_pg_dry',
            target_table_name='public.t_{{ ds_nodash }}',
            bucket_name='bkt',
            object_name='f.parquet',
            postgres_conn_id='pg_wh',
            dry_run=True,
        )
        dry_ctx, dry_oe = _make_context((parse_asset, rendered_asset), ds='2026-01-01')
        dry_op.render_template_fields(dry_ctx)
        assert dry_op.target_table_name == 'public.t_20260101'
        dry_op.execute(dry_ctx)
        assert dry_op.outlets == []
        assert dry_oe.extra_for(parse_asset) == {}
        assert dry_oe.extra_for(rendered_asset) == {}

        real_op = GCSToPostgresOperator(
            task_id='gcs_pg_real',
            target_table_name='public.t_{{ ds_nodash }}',
            bucket_name='bkt',
            object_name='f.parquet',
            postgres_conn_id='pg_wh',
            dry_run=False,
        )
        real_ctx, real_oe = _make_context(
            (parse_asset, rendered_asset), ds='2026-01-01'
        )
        real_op.render_template_fields(real_ctx)
        real_op.execute(real_ctx)
        assert real_oe.extra_for(parse_asset) == {
            'operation': 'gcs_to_postgres',
            'rows': 24,
            'duration': 0.8,
            'bytes': 4096,
        }

        user_asset = Asset(uri='airsql://database/pg_wh/public.custom_gcs')
        user_dry = GCSToPostgresOperator(
            task_id='gcs_pg_user_dry',
            target_table_name='public.t_{{ ds_nodash }}',
            bucket_name='bkt',
            object_name='f.parquet',
            postgres_conn_id='pg_wh',
            dry_run=True,
            outlets=[user_asset],
        )
        u_ctx, u_oe = _make_context((user_asset,), ds='2026-01-01')
        user_dry.render_template_fields(u_ctx)
        user_dry.execute(u_ctx)
        assert user_dry.outlets == [user_asset]
        assert u_oe.extra_for(user_asset) == {}

    def test_postgres_to_gcs_rows_extracted_and_templated_destination_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dest_tmpl = 'gs://my-bkt/exports/{{ ds_nodash }}/data.parquet'
        parse_asset = Asset(uri=dest_tmpl)
        rendered_uri = 'gs://my-bkt/exports/20260101/data.parquet'
        rendered_asset = Asset(uri=rendered_uri)

        monkeypatch.setattr(
            pg_gcs_mod,
            'export_postgres_to_gcs',
            lambda *a, **kw: SimpleNamespace(
                object_name='exports/20260101/data.parquet',
                export_format='parquet',
                gcs_uri=rendered_uri,
                uploaded_objects={},
                summary=OperationSummary(
                    operation_type='postgres_to_gcs',
                    rows_extracted=99,
                    rows_loaded=0,
                    duration_seconds=0.65,
                    bytes_processed=8192,
                ),
            ),
        )

        op = PostgresToGCSOperator(
            task_id='pg_gcs_real',
            postgres_conn_id='pg_wh',
            destination_path=dest_tmpl,
            source_table='public.events',
        )
        ctx, oe = _make_context((parse_asset, rendered_asset), ds='2026-01-01')
        op.render_template_fields(ctx)
        op.execute(ctx)
        assert oe.extra_for(parse_asset) == {
            'operation': 'postgres_to_gcs',
            'rows': 99,
            'duration': 0.65,
            'bytes': 8192,
        }

        dry_op = PostgresToGCSOperator(
            task_id='pg_gcs_dry',
            postgres_conn_id='pg_wh',
            destination_path=dest_tmpl,
            source_table='public.events',
            dry_run=True,
        )
        dry_ctx, dry_oe = _make_context((parse_asset, rendered_asset), ds='2026-01-01')
        dry_op.render_template_fields(dry_ctx)
        dry_op.execute(dry_ctx)
        assert dry_op.outlets == []
        assert dry_oe.extra_for(parse_asset) == {}


# =============================================================================
# Part A.4 — BigQuery Ops & Composite BQ <-> PG Transfers
# =============================================================================


class _FakeBQJobObj:
    """Minimal BigQuery job stub supporting output_rows and bytes attributes."""

    def __init__(
        self,
        *,
        job_id: str = 'job-1',
        output_rows: int | None = None,
        total_bytes_processed: int | None = None,
        input_file_bytes: int | None = None,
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
    """Minimal BigQuery client for BigQueryCopyTableOperator and LoadRecords tests."""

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
        for j in self._load_jobs:
            self._jobs[j.job_id] = j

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

    def query(self, *args: Any, **kwargs: Any) -> _FakeBQJobObj:
        job_id = kwargs.get('job_id') or 'query-1'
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


class TestBigQueryTransferOperators:
    """Verify BQ copy/load and BQ<->PG composite transfers asset metrics."""

    def test_bq_copy_metrics_guards_and_deferred(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        copy_asset = Asset(uri='airsql://database/bq_wh/proj.ds.copy_dst')
        user_asset = Asset(uri='airsql://database/bq_wh/proj.ds.user_out')

        copy_job = _FakeBQJobObj(
            job_id='copy-1', output_rows=40, total_bytes_processed=16384
        )
        copy_client = _FakeBQOpsClient(copy_job=copy_job)
        monkeypatch.setattr(
            BigQueryCopyTableOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(copy_client),
        )
        copy_op = BigQueryCopyTableOperator(
            task_id='bq_copy',
            source_tables='proj.ds.src',
            destination_table='proj.ds.copy_dst',
            gcp_conn_id='bq_wh',
        )
        c_ctx, c_oe = _make_context((copy_asset,))
        copy_op.execute(c_ctx)
        assert c_oe.extra_for(copy_asset)['operation'] == 'bigquery_copy'
        assert c_oe.extra_for(copy_asset)['rows'] == 40
        assert c_oe.extra_for(copy_asset)['bytes'] == 16384

        # Missing output_rows on copy does NOT fabricate rows: 0
        no_rows_job = _FakeBQJobObj(
            job_id='copy-no-rows', output_rows=None, total_bytes_processed=2048
        )
        no_rows_client = _FakeBQOpsClient(copy_job=no_rows_job)
        monkeypatch.setattr(
            BigQueryCopyTableOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(no_rows_client),
        )
        no_rows_op = BigQueryCopyTableOperator(
            task_id='bq_copy_no_rows',
            source_tables='proj.ds.src',
            destination_table='proj.ds.copy_dst',
            gcp_conn_id='bq_wh',
        )
        nr_ctx, nr_oe = _make_context((copy_asset,))
        no_rows_op.execute(nr_ctx)
        assert 'rows' not in nr_oe.extra_for(copy_asset)
        assert nr_oe.extra_for(copy_asset)['bytes'] == 2048

        # dry_run=True suppresses auto-outlet, preserves explicit user outlets
        dry_copy = BigQueryCopyTableOperator(
            task_id='bq_copy_dry',
            source_tables='proj.ds.src',
            destination_table='proj.ds.copy_dst',
            gcp_conn_id='bq_wh',
            dry_run=True,
        )
        dry_copy.execute(_make_context((copy_asset,))[0])
        assert dry_copy.outlets == []

        user_copy = BigQueryCopyTableOperator(
            task_id='bq_copy_user_dry',
            source_tables='proj.ds.src',
            destination_table='proj.ds.copy_dst',
            gcp_conn_id='bq_wh',
            dry_run=True,
            outlets=[user_asset],
        )
        user_copy.execute(_make_context((user_asset,))[0])
        assert user_copy.outlets == [user_asset]

        # Deferred execute_complete publishes metrics
        monkeypatch.setattr(
            BigQueryCopyTableOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(copy_client),
        )
        def_copy = BigQueryCopyTableOperator(
            task_id='bq_copy_def',
            source_tables='proj.ds.src',
            destination_table='proj.ds.copy_dst',
            gcp_conn_id='bq_wh',
            deferrable=True,
            durable=False,
        )
        dc_ctx, dc_oe = _make_context((copy_asset,))
        def_copy.execute_complete(
            dc_ctx,
            event={'status': 'success', 'job_id': 'copy-1'},
            deferred_state={
                'operation': 'bigquery_copy',
                'job_id': 'copy-1',
                'destination_table_id': 'proj.ds.copy_dst',
                'fingerprint': 'fp-1',
                'format_used': 'bigquery',
            },
        )
        assert dc_oe.extra_for(copy_asset)['rows'] == 40
        assert dc_oe.extra_for(copy_asset)['bytes'] == 16384

    def test_bq_load_records_empty_streamed_and_deferred(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        load_asset = Asset(uri='airsql://database/bq_wh/proj.ds.load_dst')
        user_asset = Asset(uri='airsql://database/bq_wh/proj.ds.user_out')

        # records=[] no-op suppresses auto-outlet, preserves explicit user outlets
        empty_load = BigQueryLoadRecordsOperator(
            task_id='bq_load_empty',
            destination_table='proj.ds.load_dst',
            records=[],
            gcp_conn_id='bq_wh',
        )
        empty_load.execute(_make_context((load_asset,))[0])
        assert empty_load.outlets == []

        user_empty_load = BigQueryLoadRecordsOperator(
            task_id='bq_load_empty_user',
            destination_table='proj.ds.load_dst',
            records=[],
            gcp_conn_id='bq_wh',
            outlets=[user_asset],
        )
        user_empty_load.execute(_make_context((user_asset,))[0])
        assert user_empty_load.outlets == [user_asset]

        # Streamed multi-file load aggregates metrics once
        f1 = tmp_path / 'part_1.parquet'
        f2 = tmp_path / 'part_2.parquet'
        f1.write_bytes(b'p1')
        f2.write_bytes(b'p2')
        jobs = [
            _FakeBQJobObj(job_id='load-1', output_rows=10, input_file_bytes=100),
            _FakeBQJobObj(job_id='load-2', output_rows=15, input_file_bytes=250),
        ]
        load_client = _FakeBQOpsClient(load_jobs=jobs)
        monkeypatch.setattr(
            BigQueryLoadRecordsOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(load_client),
        )
        multi_file_load = BigQueryLoadRecordsOperator(
            task_id='bq_load_files',
            destination_table='proj.ds.load_dst',
            source_uris=[f'file://{f1}', f'file://{f2}'],
            source_format='PARQUET',
            gcp_conn_id='bq_wh',
            durable=False,
        )
        mf_ctx, mf_oe = _make_context((load_asset,))
        multi_file_load.execute(mf_ctx)
        assert mf_oe.extra_for(load_asset)['operation'] == 'bigquery_load'
        assert mf_oe.extra_for(load_asset)['rows'] == 25
        assert mf_oe.extra_for(load_asset)['bytes'] == 350

        # Deferred BigQueryLoadRecordsOperator execute_complete
        def_load_job = _FakeBQJobObj(
            job_id='load-def', output_rows=18, input_file_bytes=900
        )
        def_load_client = _FakeBQOpsClient(load_jobs=[def_load_job])
        monkeypatch.setattr(
            BigQueryLoadRecordsOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(def_load_client),
        )
        def_load = BigQueryLoadRecordsOperator(
            task_id='bq_load_def',
            destination_table='proj.ds.load_dst',
            records=[{'id': i} for i in range(18)],
            gcp_conn_id='bq_wh',
            deferrable=True,
            durable=False,
        )
        dl_ctx, dl_oe = _make_context((load_asset,))
        def_load.execute_complete(
            dl_ctx,
            event={'status': 'success', 'job_id': 'load-def'},
            deferred_state={
                'operation': 'bigquery_load',
                'job_id': 'load-def',
                'destination_table_id': 'proj.ds.load_dst',
                'fingerprint': 'fp-load',
                'rows_input': 18,
                'format_used': 'newline_delimited_json',
            },
        )
        assert dl_oe.extra_for(load_asset)['rows'] == 18
        assert dl_oe.extra_for(load_asset)['bytes'] == 900

    def test_bq_pg_and_pg_bq_dry_run_templated_and_cached(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pg_parse = Asset(uri='airsql://database/pg_wh/public.dst_{{ ds_nodash }}')
        pg_rendered = Asset(uri='airsql://database/pg_wh/public.dst_20260101')
        bq_parse = Asset(uri='airsql://database/bq_wh/proj.ds.dst_{{ ds_nodash }}')
        bq_rendered = Asset(uri='airsql://database/bq_wh/proj.ds.dst_20260101')
        user_asset = Asset(uri='airsql://database/pg_wh/public.user_kept')

        bq_pg_dry = BigQueryToPostgresOperator(
            task_id='bq_pg_dry',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst_{{ ds_nodash }}',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            dry_run=True,
        )
        d_ctx, d_oe = _make_context((pg_parse, pg_rendered), ds='2026-01-01')
        bq_pg_dry.render_template_fields(d_ctx)
        bq_pg_dry.execute(d_ctx)
        assert bq_pg_dry.outlets == []
        assert d_oe.extra_for(pg_parse) == {}

        bq_pg_user = BigQueryToPostgresOperator(
            task_id='bq_pg_user',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst_{{ ds_nodash }}',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            dry_run=True,
            outlets=[user_asset],
        )
        bq_pg_user.render_template_fields(_make_context((user_asset,))[0])
        bq_pg_user.execute(_make_context((user_asset,))[0])
        assert bq_pg_user.outlets == [user_asset]

        pg_bq_dry = PostgresToBigQueryOperator(
            task_id='pg_bq_dry',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst_{{ ds_nodash }}',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            dry_run=True,
        )
        pb_ctx, pb_oe = _make_context((bq_parse, bq_rendered), ds='2026-01-01')
        pg_bq_dry.render_template_fields(pb_ctx)
        pg_bq_dry.execute(pb_ctx)
        assert pg_bq_dry.outlets == []
        assert pb_oe.extra_for(bq_parse) == {}

        pg_bq_user = PostgresToBigQueryOperator(
            task_id='pg_bq_user',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst_{{ ds_nodash }}',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            dry_run=True,
            outlets=[user_asset],
        )
        pg_bq_user.render_template_fields(_make_context((user_asset,))[0])
        pg_bq_user.execute(_make_context((user_asset,))[0])
        assert pg_bq_user.outlets == [user_asset]

        # Cached checkpoint completion without summary omits unmeasured rows/duration
        bq_pg_cached = BigQueryToPostgresOperator(
            task_id='bq_pg_cached',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst_cached',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=True,
        )
        bq_pg_asset = Asset(uri='airsql://database/pg_wh/public.dst_cached')
        c_ctx, c_oe = _make_context((bq_pg_asset,))
        prior_bq_pg = JobCheckpoint(
            backend='bigquery',
            operation='bigquery_to_postgres',
            phase='completed',
            job_id='tr-1',
            fingerprint='fp-tr',
            phase_key='transfer',
            metadata={'stage': 'completed'},
        )
        monkeypatch.setattr(
            bq_pg_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore({'transfer': prior_bq_pg}),
        )
        bq_pg_cached.execute_complete(c_ctx, event={'status': 'success'})
        cached_extra = c_oe.extra_for(bq_pg_asset)
        assert cached_extra == {'operation': 'bigquery_to_postgres'}
        assert 'rows' not in cached_extra
        assert 'duration' not in cached_extra

        pg_bq_cached = PostgresToBigQueryOperator(
            task_id='pg_bq_cached',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst_cached',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=True,
        )
        pg_bq_asset = Asset(uri='airsql://database/bq_wh/proj.ds.dst_cached')
        pc_ctx, pc_oe = _make_context((pg_bq_asset,))
        prior_pg_bq = JobCheckpoint(
            backend='bigquery',
            operation='postgres_to_bigquery',
            phase='completed',
            job_id='tr-2',
            fingerprint='fp-tr-2',
            phase_key='transfer',
            metadata={'stage': 'completed'},
        )
        monkeypatch.setattr(
            pg_bq_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore({'transfer': prior_pg_bq}),
        )
        pg_bq_cached.execute_complete(pc_ctx, event={'status': 'success'})
        pg_cached_extra = pc_oe.extra_for(pg_bq_asset)
        assert pg_cached_extra == {'operation': 'postgres_to_bigquery'}
        assert 'rows' not in pg_cached_extra
        assert 'duration' not in pg_cached_extra

    def test_bq_pg_and_pg_bq_real_write_and_inner_emit_asset_false(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_inner_gcs_pg_emit: list[Any] = []
        captured_inner_pg_gcs_emit: list[Any] = []

        class _FakeInnerLoadOp:
            def __init__(self, **kw: Any) -> None:
                captured_inner_gcs_pg_emit.append(kw.get('emit_asset'))
                self.last_summary = OperationSummary(
                    operation_type='bigquery_to_postgres',
                    rows_loaded=31,
                    duration_seconds=0.7,
                    bytes_processed=1024,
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
        snap_calls = {'count': 0}

        def _snap_objects(*a: Any, **kw: Any) -> dict[str, int]:
            snap_calls['count'] += 1
            return {} if snap_calls['count'] == 1 else {'staged/p0.parquet': 1}

        monkeypatch.setattr(cmn, 'snapshot_gcs_objects', _snap_objects)
        monkeypatch.setattr(
            cmn, 'owned_gcs_objects', lambda pre, post: {'staged/p0.parquet': 1}
        )
        monkeypatch.setattr(cmn, 'cleanup_gcs_owned', lambda *a, **kw: None)
        monkeypatch.setattr(
            bq_pg_mod.BigQueryToPostgresOperator,
            '_extract_to_gcs',
            lambda self, *a, **kw: None,
        )
        monkeypatch.setattr(
            bq_pg_mod.BigQueryToPostgresOperator,
            '_select_load_object',
            lambda self, *a, **kw: 'staged/p0.parquet',
        )
        monkeypatch.setattr(
            bq_pg_mod.BigQueryToPostgresOperator,
            '_make_bq_hook',
            lambda self, loc=None: _FakeBQOpsHook(_FakeBQOpsClient()),
        )
        monkeypatch.setattr(
            bq_pg_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore(),
        )
        bq_pg_real = BigQueryToPostgresOperator(
            task_id='bq_pg_real',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst_real',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=False,
        )
        bq_pg_real_asset = Asset(uri='airsql://database/pg_wh/public.dst_real')
        br_ctx, br_oe = _make_context((bq_pg_real_asset,))
        bq_pg_real.execute(br_ctx)
        assert captured_inner_gcs_pg_emit == [False]
        assert br_oe.extra_for(bq_pg_real_asset) == {
            'operation': 'bigquery_to_postgres',
            'rows': 31,
            'duration': 0.7,
            'bytes': 1024,
        }

        class _FakeInnerExtractOp:
            def __init__(self, **kw: Any) -> None:
                captured_inner_pg_gcs_emit.append(kw.get('emit_asset'))
                self.schema_filename = 'schema.json'
                self.actual_export_format = 'parquet'
                self.last_uploaded_objects = {'staged/p0.parquet': 1}
                self.last_summary = OperationSummary(
                    operation_type='postgres_to_gcs',
                    rows_extracted=44,
                    duration_seconds=0.3,
                    bytes_processed=2048,
                )

            def execute(self, ctx: Any) -> str:
                return 'gs://staging/staged/p0.parquet'

        monkeypatch.setattr(pg_bq_mod, 'PostgresToGCSOperator', _FakeInnerExtractOp)
        monkeypatch.setattr(
            pg_bq_mod,
            'TaskStateCheckpointStore',
            lambda *a, **kw: _DictCheckpointStore(),
        )
        monkeypatch.setattr(
            pg_bq_mod.PostgresToBigQueryOperator,
            '_run_bq_load',
            lambda self, context, store, fresh, gcs_hook, started_at: (
                self._publish_write_outcome(
                    context,
                    OperationSummary(
                        operation_type='postgres_to_bigquery',
                        rows_loaded=44,
                        duration_seconds=0.9,
                        bytes_processed=2048,
                    ),
                )
                or self.destination_table
            ),
        )
        monkeypatch.setattr(cmn, 'snapshot_gcs_objects', lambda *a, **kw: {})
        pg_bq_real = PostgresToBigQueryOperator(
            task_id='pg_bq_real',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst_real',
            gcp_conn_id='bq_wh',
            gcs_bucket='staging',
            deferrable=False,
        )
        assert (
            pg_bq_real._extract_kwargs('obj.parquet', 'schema.json')['emit_asset']
            is False
        )
        pg_bq_real_asset = Asset(uri='airsql://database/bq_wh/proj.ds.dst_real')
        pr_ctx, pr_oe = _make_context((pg_bq_real_asset,))
        pg_bq_real.execute(pr_ctx)
        assert captured_inner_pg_gcs_emit == [False]
        assert pr_oe.extra_for(pg_bq_real_asset) == {
            'operation': 'postgres_to_bigquery',
            'rows': 44,
            'duration': 0.9,
            'bytes': 2048,
        }


# =============================================================================
# Part A.5 — MultiTransferOperator & MultiTransferWatcherSensor
# =============================================================================


class TestMultiTransferAndWatcher:
    """Verify mixed batches, emit_asset=False, and all 3 watcher success paths."""

    def test_multi_transfer_mixed_batch_and_partial_failure(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        a0 = Asset(uri='airsql://database/pg_wh/public.dst_0')
        a1 = Asset(uri='airsql://database/pg_wh/public.dst_1')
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
                'dry_run': True,
            },
        ]

        def _fake_gcs_pg_exec(op_self: GCSToPostgresOperator, ctx: Any) -> str:
            assert 'outlet_events' not in ctx
            if op_self.target_table_name == 'public.dst_0':
                op_self.last_summary = OperationSummary(
                    operation_type='gcs_to_postgres',
                    rows_loaded=15,
                    duration_seconds=0.4,
                    bytes_processed=1024,
                )
            else:
                op_self.last_summary = OperationSummary(
                    operation_type='gcs_to_postgres',
                    rows_loaded=0,
                    dry_run=True,
                )
            return str(op_self.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fake_gcs_pg_exec)

        mixed_op = MultiTransferOperator(
            task_id='multi_mixed',
            transfers=items,
            durable=False,
        )
        ctx, oe = _make_context((a0, a1))
        mixed_op.execute(ctx)
        assert oe.extra_for(a0) == {
            'operation': 'gcs_to_postgres',
            'rows': 15,
            'duration': 0.4,
            'bytes': 1024,
        }
        assert oe.extra_for(a1) == {}
        assert [a.uri for a in mixed_op.outlets] == [a0.uri]

        # Failed item 1 with fail_on_item_failure=False suppresses item 1's outlet
        def _fail_second_exec(op_self: GCSToPostgresOperator, ctx: Any) -> str:
            if op_self.target_table_name == 'public.dst_1':
                raise RuntimeError('item 1 boom')
            op_self.last_summary = OperationSummary(
                operation_type='gcs_to_postgres',
                rows_loaded=8,
                duration_seconds=0.2,
            )
            return str(op_self.target_table_name)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fail_second_exec)
        fail_items = [items[0], {**items[1], 'dry_run': False}]
        partial_op = MultiTransferOperator(
            task_id='multi_partial_fail',
            transfers=fail_items,
            on_item_failure='continue',
            fail_on_item_failure=False,
            durable=False,
        )
        p_ctx, p_oe = _make_context((a0, a1))
        partial_op.execute(p_ctx)
        assert p_oe.extra_for(a0) == {
            'operation': 'gcs_to_postgres',
            'rows': 8,
            'duration': 0.2,
        }
        assert p_oe.extra_for(a1) == {}
        assert [a.uri for a in partial_op.outlets] == [a0.uri]

    def test_multi_transfer_dry_run_user_outlets_and_emit_false(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        a0 = Asset(uri='airsql://database/pg_wh/public.dst_0')
        a1 = Asset(uri='airsql://database/pg_wh/public.dst_1')
        user_asset = Asset(uri='airsql://database/pg_wh/public.multi_user')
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
            },
        ]

        monkeypatch.setattr(
            GCSToPostgresOperator,
            'execute',
            lambda op_self, ctx: (
                setattr(
                    op_self,
                    'last_summary',
                    OperationSummary(
                        operation_type='gcs_to_postgres',
                        rows_loaded=10,
                        duration_seconds=0.3,
                    ),
                )
                or str(op_self.target_table_name)
            ),
        )

        all_dry_op = MultiTransferOperator(
            task_id='multi_all_dry',
            transfers=items,
            dry_run=True,
            durable=False,
        )
        ad_ctx, ad_oe = _make_context((a0, a1))
        all_dry_op.execute(ad_ctx)
        assert all_dry_op.outlets == []
        assert ad_oe.extra_for(a0) == {}
        assert ad_oe.extra_for(a1) == {}

        user_dry_op = MultiTransferOperator(
            task_id='multi_user_dry',
            transfers=items,
            dry_run=True,
            outlets=[user_asset],
            durable=False,
        )
        ud_ctx, ud_oe = _make_context((user_asset,))
        user_dry_op.execute(ud_ctx)
        assert user_dry_op.outlets == [user_asset]
        assert ud_oe.extra_for(user_asset) == {}

        no_emit_op = MultiTransferOperator(
            task_id='multi_no_emit',
            transfers=[items[0]],
            emit_asset=False,
            durable=False,
        )
        ne_ctx, ne_oe = _make_context((a0,))
        no_emit_op.execute(ne_ctx)
        assert ne_oe.extra_for(a0) == {}

    def test_watcher_sensor_all_three_success_paths_and_dry_run(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pg_gcs_cfg = {
            'postgres_conn_id': 'pg_wh',
            'bucket_name': 'bkt',
            'object_name': 'out.parquet',
            'source_table': 'public.src',
        }
        pg_gcs_asset = Asset(uri='gs://bkt/out.parquet')

        def _fake_pg_gcs_exec(op_self: PostgresToGCSOperator, ctx: Any) -> str:
            assert 'outlet_events' not in ctx
            if op_self._dry_run:
                op_self.last_summary = OperationSummary(
                    operation_type='postgres_to_gcs',
                    rows_extracted=0,
                    dry_run=True,
                )
            else:
                op_self.last_summary = OperationSummary(
                    operation_type='postgres_to_gcs',
                    rows_extracted=63,
                    rows_loaded=0,
                    duration_seconds=0.55,
                    bytes_processed=2048,
                )
            return 'gs://bkt/out.parquet'

        monkeypatch.setattr(PostgresToGCSOperator, 'execute', _fake_pg_gcs_exec)

        # Path 1: _execute_fallback_item
        fb_sensor = MultiTransferWatcherSensor(
            task_id='w_fb',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config=pg_gcs_cfg,
            deferrable=False,
        )
        fb_ctx, fb_oe = _make_context((pg_gcs_asset,))
        fb_sensor._execute_fallback_item(fb_ctx)
        assert fb_oe.extra_for(pg_gcs_asset) == {
            'operation': 'postgres_to_gcs',
            'rows': 63,
            'duration': 0.55,
            'bytes': 2048,
        }

        fb_dry = MultiTransferWatcherSensor(
            task_id='w_fb_dry',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config={**pg_gcs_cfg, 'dry_run': True},
            deferrable=False,
        )
        fbd_ctx, fbd_oe = _make_context((pg_gcs_asset,))
        fb_dry._execute_fallback_item(fbd_ctx)
        assert fb_dry.outlets == []
        assert fbd_oe.extra_for(pg_gcs_asset) == {}

        # Path 2: non-deferrable execute
        success_payload = {
            'status': 'success',
            'item_id': 'item_0',
            'direction': 'postgres_to_gcs',
            'dry_run': False,
            'summary': {
                'operation_type': 'postgres_to_gcs',
                'rows_extracted': 71,
                'rows_loaded': 0,
                'duration_seconds': 0.42,
                'bytes_processed': 4096,
            },
        }
        nd_sensor = MultiTransferWatcherSensor(
            task_id='w_nd',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config=pg_gcs_cfg,
            deferrable=False,
            poke_interval=0.01,
        )
        nd_ctx, nd_oe = _make_context(
            (pg_gcs_asset,),
            ti=SimpleNamespace(try_number=1, xcom_pull=lambda **kw: success_payload),
        )
        nd_sensor.execute(nd_ctx)
        assert nd_oe.extra_for(pg_gcs_asset) == {
            'operation': 'postgres_to_gcs',
            'rows': 71,
            'duration': 0.42,
            'bytes': 4096,
        }

        nd_dry = MultiTransferWatcherSensor(
            task_id='w_nd_dry',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config=pg_gcs_cfg,
            deferrable=False,
            poke_interval=0.01,
        )
        ndd_ctx, ndd_oe = _make_context(
            (pg_gcs_asset,),
            ti=SimpleNamespace(
                try_number=1,
                xcom_pull=lambda **kw: {**success_payload, 'dry_run': True},
            ),
        )
        nd_dry.execute(ndd_ctx)
        assert nd_dry.outlets == []
        assert ndd_oe.extra_for(pg_gcs_asset) == {}

        # Path 3: deferrable execute_complete
        ec_sensor = MultiTransferWatcherSensor(
            task_id='w_ec',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config=pg_gcs_cfg,
            deferrable=True,
        )
        ec_ctx, ec_oe = _make_context((pg_gcs_asset,), ti=SimpleNamespace(try_number=1))
        ec_sensor.execute_complete(
            ec_ctx,
            event={'status': 'success', 'payload': success_payload},
        )
        assert ec_oe.extra_for(pg_gcs_asset) == {
            'operation': 'postgres_to_gcs',
            'rows': 71,
            'duration': 0.42,
            'bytes': 4096,
        }

        ec_dry = MultiTransferWatcherSensor(
            task_id='w_ec_dry',
            producer_task_id='prod',
            item_id='item_0',
            item_index=0,
            direction='postgres_to_gcs',
            item_config=pg_gcs_cfg,
            deferrable=True,
        )
        ecd_ctx, ecd_oe = _make_context(
            (pg_gcs_asset,), ti=SimpleNamespace(try_number=1)
        )
        ec_dry.execute_complete(
            ecd_ctx,
            event={
                'status': 'success',
                'payload': {**success_payload, 'dry_run': True},
            },
        )
        assert ec_dry.outlets == []
        assert ecd_oe.extra_for(pg_gcs_asset) == {}


# =============================================================================
# Part B — Real Airflow 3.4+ End-to-End Producer/Consumer DAG Tests (Subprocess)
# =============================================================================

_E2E_DAG_TEMPLATE = """
from pathlib import Path
from airflow.exceptions import AirflowSkipException
from airflow.sdk import DAG, Asset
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
        if 'zero' in name:
            return OperationSummary(
                operation_type='append',
                rows_loaded=0,
                duration_seconds=0.05,
                bytes_processed=0,
            )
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

# 1a. Successful @sql.append
dst_sql = Table(conn_id='pg_e2e', table_name='public.dst_sql')
with DAG(dag_id='prod_sql_ok', schedule=None, is_paused_upon_creation=False):
    @sql.append(output_table=dst_sql, source_conn='pg_e2e', source_table=src)
    def t_sql_ok():
        return 'SELECT id FROM public.src'
    t_sql_ok()

with DAG(dag_id='cons_sql_ok', schedule=[dst_sql.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_sql'), source_conn='pg_e2e')
    def t_cons_sql():
        return 'SELECT 1'
    t_cons_sql()

# 1b. Successful GCSToPostgresOperator
dst_gcs = Table(conn_id='pg_e2e', table_name='public.dst_gcs')
with DAG(dag_id='prod_gcs_ok', schedule=None, is_paused_upon_creation=False):
    GCSToPostgresOperator(
        task_id='t_gcs_ok',
        target_table_name='public.dst_gcs',
        bucket_name='bkt',
        object_name='ok.parquet',
        postgres_conn_id='pg_e2e',
    )

with DAG(dag_id='cons_gcs_ok', schedule=[dst_gcs.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_gcs'), source_conn='pg_e2e')
    def t_cons_gcs():
        return 'SELECT 1'
    t_cons_gcs()

# 2. Retry scenario
dst_retry = Table(conn_id='pg_e2e', table_name='public.dst_retry')
with DAG(dag_id='prod_retry', schedule=None, is_paused_upon_creation=False):
    @sql.append(output_table=dst_retry, source_conn='pg_e2e', source_table=src)
    def t_retry():
        return 'SELECT id FROM public.src'
    t_retry()

with DAG(dag_id='cons_retry', schedule=[dst_retry.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_retry'), source_conn='pg_e2e')
    def t_cons_retry():
        return 'SELECT 1'
    t_cons_retry()

# 3a. Dry-run @sql.append
dst_dry_sql = Table(conn_id='pg_e2e', table_name='public.dst_dry_sql')
with DAG(dag_id='prod_dry_sql', schedule=None, is_paused_upon_creation=False):
    @sql.append(output_table=dst_dry_sql, source_conn='pg_e2e', dry_run=True)
    def t_dry_sql():
        return 'SELECT 1'
    t_dry_sql()

with DAG(dag_id='cons_dry_sql', schedule=[dst_dry_sql.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_dry_sql'), source_conn='pg_e2e')
    def t_cons_dry_sql():
        return 'SELECT 1'
    t_cons_dry_sql()

# 3b. Dry-run GCSToPostgresOperator
dst_dry_gcs = Table(conn_id='pg_e2e', table_name='public.dst_dry_gcs')
with DAG(dag_id='prod_dry_gcs', schedule=None, is_paused_upon_creation=False):
    GCSToPostgresOperator(
        task_id='t_dry_gcs',
        target_table_name='public.dst_dry_gcs',
        bucket_name='bkt',
        object_name='dry.parquet',
        postgres_conn_id='pg_e2e',
        dry_run=True,
    )

with DAG(dag_id='cons_dry_gcs', schedule=[dst_dry_gcs.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_dry_gcs'), source_conn='pg_e2e')
    def t_cons_dry_gcs():
        return 'SELECT 1'
    t_cons_dry_gcs()

# 4. Failed write
dst_fail = Table(conn_id='pg_e2e', table_name='public.dst_fail')
with DAG(dag_id='prod_fail', schedule=None, is_paused_upon_creation=False):
    @sql.append(output_table=dst_fail, source_conn='pg_e2e')
    def t_fail():
        return 'SELECT 1'
    t_fail()

with DAG(dag_id='cons_fail', schedule=[dst_fail.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_fail'), source_conn='pg_e2e')
    def t_cons_fail():
        return 'SELECT 1'
    t_cons_fail()

# 5. Skipped task (AirflowSkipException)
dst_skip = Table(conn_id='pg_e2e', table_name='public.dst_skip')
with DAG(dag_id='prod_skip', schedule=None, is_paused_upon_creation=False):
    @sql.append(output_table=dst_skip, source_conn='pg_e2e')
    def t_skip():
        raise AirflowSkipException('skipping intentionally')
    t_skip()

with DAG(dag_id='cons_skip', schedule=[dst_skip.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_skip'), source_conn='pg_e2e')
    def t_cons_skip():
        return 'SELECT 1'
    t_cons_skip()

# 6. Zero-row real write
dst_zero = Table(conn_id='pg_e2e', table_name='public.dst_zero')
with DAG(dag_id='prod_zero', schedule=None, is_paused_upon_creation=False):
    @sql.append(output_table=dst_zero, source_conn='pg_e2e')
    def t_zero():
        return 'SELECT 1 WHERE false'
    t_zero()

with DAG(dag_id='cons_zero', schedule=[dst_zero.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_zero'), source_conn='pg_e2e')
    def t_cons_zero():
        return 'SELECT 1'
    t_cons_zero()

# 7. Explicit user-supplied outlets preserved on dry_run=True
dst_user_target = Table(conn_id='pg_e2e', table_name='public.dst_user_ignored')
user_explicit_asset = Asset(uri='airsql://database/pg_e2e/public.user_explicit')
with DAG(dag_id='prod_user_dry', schedule=None, is_paused_upon_creation=False):
    @sql.append(
        output_table=dst_user_target,
        source_conn='pg_e2e',
        dry_run=True,
        outlets=[user_explicit_asset],
    )
    def t_user_dry():
        return 'SELECT 1'
    t_user_dry()

with DAG(dag_id='cons_user_dry', schedule=[user_explicit_asset], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_user'), source_conn='pg_e2e')
    def t_cons_user():
        return 'SELECT 1'
    t_cons_user()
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
from airflow.models.asset import AssetDagRunQueue, AssetEvent, AssetModel
from airflow.utils.session import create_session

bag = DagBag(dag_folder=str(dags_dir))
assert not bag.import_errors, bag.import_errors
with create_session() as sess:
    sync_bag_to_db(bag, bundle_name='dags-folder', bundle_version=None, session=sess)
    sess.commit()

def _snapshot():
    with create_session() as sess:
        ev_rows = (
            sess.query(AssetEvent, AssetModel.uri)
            .join(AssetModel, AssetEvent.asset_id == AssetModel.id)
            .all()
        )
        q_rows = sess.query(AssetDagRunQueue).all()
        return {
            'events': [
                {
                    'uri': uri,
                    'extra': e.extra,
                    'source_dag_id': e.source_dag_id,
                    'source_task_id': e.source_task_id,
                }
                for e, uri in ev_rows
            ],
            'queues': [q.target_dag_id for q in q_rows],
        }

dr_retry_1 = bag.dags['prod_retry'].test()
snap_after_retry_1 = _snapshot()

states = {
    'prod_sql_ok': str(bag.dags['prod_sql_ok'].test().state),
    'prod_gcs_ok': str(bag.dags['prod_gcs_ok'].test().state),
    'prod_retry_1': str(dr_retry_1.state),
    'prod_retry_2': str(bag.dags['prod_retry'].test().state),
    'prod_dry_sql': str(bag.dags['prod_dry_sql'].test().state),
    'prod_dry_gcs': str(bag.dags['prod_dry_gcs'].test().state),
    'prod_fail': str(bag.dags['prod_fail'].test().state),
    'prod_skip': str(bag.dags['prod_skip'].test().state),
    'prod_zero': str(bag.dags['prod_zero'].test().state),
    'prod_user_dry': str(bag.dags['prod_user_dry'].test().state),
}
final_snap = _snapshot()
print('__E2E_JSON__:' + json.dumps({
    'states': states,
    'after_retry_1': snap_after_retry_1,
    'final': final_snap,
}))
"""


def _assert_e2e_payload(data: dict[str, Any]) -> None:
    states = data['states']
    assert states == {
        'prod_sql_ok': 'success',
        'prod_gcs_ok': 'success',
        'prod_retry_1': 'failed',
        'prod_retry_2': 'success',
        'prod_dry_sql': 'success',
        'prod_dry_gcs': 'success',
        'prod_fail': 'failed',
        'prod_skip': 'success',
        'prod_zero': 'success',
        'prod_user_dry': 'success',
    }

    assert data['after_retry_1']['events'] == []
    assert 'cons_retry' not in data['after_retry_1']['queues']

    events_by_uri: dict[str, list[dict[str, Any]]] = {}
    for ev in data['final']['events']:
        events_by_uri.setdefault(ev['uri'], []).append(ev)
    queues = set(data['final']['queues'])

    sql_evs = events_by_uri['airsql://database/pg_e2e/public.dst_sql']
    assert len(sql_evs) == 1
    assert sql_evs[0]['extra'] == {
        'operation': 'append',
        'rows': 7,
        'duration': 0.12,
        'bytes': 256,
    }
    assert 'SELECT' not in json.dumps(sql_evs[0]['extra'])
    assert 'cons_sql_ok' in queues

    gcs_evs = events_by_uri['airsql://database/pg_e2e/public.dst_gcs']
    assert len(gcs_evs) == 1
    assert gcs_evs[0]['extra'] == {
        'operation': 'gcs_to_postgres',
        'rows': 11,
        'duration': 0.34,
        'bytes': 512,
    }
    assert 'cons_gcs_ok' in queues

    retry_evs = events_by_uri['airsql://database/pg_e2e/public.dst_retry']
    assert len(retry_evs) == 1
    assert retry_evs[0]['extra'] == {
        'operation': 'append',
        'rows': 14,
        'duration': 0.25,
        'bytes': 512,
    }
    assert 'cons_retry' in queues

    for suppressed_uri, non_queued_consumer in (
        ('airsql://database/pg_e2e/public.dst_dry_sql', 'cons_dry_sql'),
        ('airsql://database/pg_e2e/public.dst_dry_gcs', 'cons_dry_gcs'),
        ('airsql://database/pg_e2e/public.dst_fail', 'cons_fail'),
        ('airsql://database/pg_e2e/public.dst_skip', 'cons_skip'),
    ):
        assert suppressed_uri not in events_by_uri
        assert non_queued_consumer not in queues

    zero_evs = events_by_uri['airsql://database/pg_e2e/public.dst_zero']
    assert len(zero_evs) == 1
    assert zero_evs[0]['extra']['rows'] == 0
    assert zero_evs[0]['extra']['operation'] == 'append'
    assert 'cons_zero' in queues

    user_evs = events_by_uri['airsql://database/pg_e2e/public.user_explicit']
    assert len(user_evs) == 1
    assert user_evs[0]['extra'] == {}
    assert 'cons_user_dry' in queues
    assert 'airsql://database/pg_e2e/public.dst_user_ignored' not in events_by_uri


class TestAirflow3ProducerConsumerE2E:
    """Real Airflow 3.4+ producer/consumer DAG tests in an isolated subprocess."""

    def test_all_seven_e2e_asset_event_and_consumer_queue_scenarios(
        self, tmp_path: Path
    ) -> None:
        dags_dir = tmp_path / 'dags'
        dags_dir.mkdir()
        marker_dir = tmp_path / 'markers'
        marker_dir.mkdir()
        (dags_dir / 'e2e_dags.py').write_text(
            _E2E_DAG_TEMPLATE.replace('__MARKER_DIR__', repr(str(marker_dir))),
            encoding='utf-8',
        )
        runner_file = tmp_path / 'run_e2e.py'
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
            timeout=90,
            check=False,
        )
        assert proc.returncode == 0, f'Subprocess failed:\n{proc.stderr}\n{proc.stdout}'

        payload_line = next(
            (
                line.removeprefix('__E2E_JSON__:')
                for line in proc.stdout.splitlines()
                if line.startswith('__E2E_JSON__:')
            ),
            None,
        )
        assert payload_line is not None, f'Missing JSON output:\n{proc.stdout}'
        _assert_e2e_payload(json.loads(payload_line))
