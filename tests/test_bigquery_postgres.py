"""Unit tests for BigQueryToPostgresOperator."""

from __future__ import annotations

from typing import Any, cast

import pytest
from airflow.sdk import Asset

from airsql.transfers import _common as cmn
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from tests.conftest import FakeBigQueryHook, FakeGCSHook


class TestBigQueryToPostgresContracts:
    """Verify defaults, strategy checks, Asset outlets, dry_run, and GCS cleanup."""

    def test_defaults_and_asset_outlet(self) -> None:
        op = BigQueryToPostgresOperator(
            task_id='bq_to_pg',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
        )
        assert cast('Any', op).grant_table_privileges is False
        assert op.outlets == [Asset(uri='airsql://postgres/public.dst')]

    def test_avro_export_format_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="Unsupported export_format 'avro'"):
            BigQueryToPostgresOperator(
                task_id='bad_fmt',
                source_project_dataset_table='proj.ds.src',
                postgres_conn_id='postgres_conn',
                destination_table='public.dst',
                gcs_bucket='staging-bkt',
                export_format='avro',
            )

    @pytest.mark.parametrize(
        'bad_kwargs',
        [
            {'replace': True, 'conflict_columns': ['id']},
            {'replace': True, 'partition_column': 'dt'},
            {'replace': True, 'delete_where': "dt = '2026-01-01'"},
        ],
    )
    def test_mutually_exclusive_strategies_raise_at_init(
        self, bad_kwargs: dict[str, Any]
    ) -> None:
        with pytest.raises(ValueError, match='mutually exclusive'):
            BigQueryToPostgresOperator(
                task_id='bad_strat',
                source_project_dataset_table='proj.ds.src',
                postgres_conn_id='postgres_conn',
                destination_table='public.dst',
                gcs_bucket='staging-bkt',
                **bad_kwargs,
            )

    def test_dry_run_exits_before_sensor_bq_or_gcs_io(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            cmn,
            'run_source_sensor',
            lambda *a, **kw: pytest.fail('Sensor must not run in dry_run'),
        )
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: pytest.fail(
                'BQ schema inspection must not run in dry_run'
            ),
        )
        op = BigQueryToPostgresOperator(
            task_id='dry_bq_pg',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            dry_run=True,
        )
        assert op.execute({}) == 'public.dst'

    def test_cleans_up_gcs_temp_files_in_finally_even_on_load_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bq_hook = FakeBigQueryHook()
        gcs_hook = FakeGCSHook()
        gcs_hook.store[('staging-bkt', 'tmp/data.parquet')] = b'dummy'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.bigquery_to_gcs.BigQueryToGCSOperator',
            lambda **kw: type('Ext', (), {'execute': lambda self, ctx: None})(),
        )
        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.GCSToPostgresOperator',
            lambda *a, **kw: type(
                'Ld',
                (),
                {
                    'execute': lambda self, ctx: (_ for _ in ()).throw(
                        RuntimeError('load boom')
                    )
                },
            )(),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        _ = bq_hook

        op = BigQueryToPostgresOperator(
            task_id='cleanup_test',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            gcs_temp_path='tmp/data.parquet',
        )

        with pytest.raises(RuntimeError, match='load boom'):
            op.execute({})

        assert ('staging-bkt', 'tmp/data.parquet') in gcs_hook.deleted
        assert ('staging-bkt', 'tmp/data.parquet') not in gcs_hook.store
