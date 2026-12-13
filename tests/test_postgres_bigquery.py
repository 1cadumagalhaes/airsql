"""Unit tests for PostgresToBigQueryOperator."""

from __future__ import annotations

from typing import Any

import pytest
from airflow.sdk import Asset

from airsql import modes
from airsql.transfers import _common as cmn
from airsql.transfers._pg_copy import ExportResult
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from tests.conftest import FakeBigQueryHook, FakeGCSHook, FakePGConn, FakePostgresHook


class TestPostgresToBigQueryContracts:
    """Verify Asset emission, dry_run, create_if_empty, and GCS cleanup."""

    def test_emits_bigquery_asset_outlet(self) -> None:
        op = PostgresToBigQueryOperator(
            task_id='pg_to_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
        )
        assert op.outlets == [Asset(uri='airsql://bigquery/proj.ds.dst')]

    def test_dry_run_exits_before_sensor_pg_bq_or_gcs_io(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            cmn,
            'run_source_sensor',
            lambda *a, **kw: pytest.fail('Sensor must not run in dry_run'),
        )
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator',
            lambda **kw: pytest.fail('PostgresToGCSOperator must not run in dry_run'),
        )
        op = PostgresToBigQueryOperator(
            task_id='dry_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            dry_run=True,
        )
        assert op.execute({}) == 'proj.ds.dst'

    def test_create_if_empty_creates_empty_bq_table_and_cleans_gcs_in_finally(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bq_hook = FakeBigQueryHook()
        gcs_hook = FakeGCSHook()
        gcs_hook.store[('staging-bkt', 'tmp/empty.csv')] = b'id,name\n'
        gcs_hook.store[('staging-bkt', 'tmp/empty.csv.schema.json')] = b'[]'

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('id', 23, None, None, None, None, None),
                        ('name', 25, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {'rows': [(23, 'int4', None, 'b'), (25, 'text', None, 'b')]}
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=0, rows_loaded=0, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                return 'gs://staging-bkt/tmp/empty.csv'

        _ = ExportResult
        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator', _FakeExt
        )
        monkeypatch.setattr(cmn, 'BigQueryHook', lambda *a, **kw: bq_hook)
        monkeypatch.setattr(cmn, 'PostgresHook', lambda *a, **kw: pg_hook)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.gcs_to_bigquery.GCSToBigQueryOperator',
            lambda **kw: pytest.fail(
                'GCSToBigQueryOperator must not load 0-row export'
            ),
        )

        op = PostgresToBigQueryOperator(
            task_id='empty_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='test-project.ds.dst',
            gcs_bucket='staging-bkt',
            gcs_temp_path='tmp/empty.csv',
            create_if_empty=True,
        )
        assert op.execute({}) == 'test-project.ds.dst'

        assert len(bq_hook.client.created_datasets) == 1
        assert len(bq_hook.client.created_tables) == 1
        created = bq_hook.client.created_tables[0]
        assert created.table_id == 'dst'
        assert [(f.name, f.field_type) for f in created.schema] == [
            ('id', 'INTEGER'),
            ('name', 'STRING'),
        ]
        assert ('staging-bkt', 'tmp/empty.csv') in gcs_hook.deleted
        assert ('staging-bkt', 'tmp/empty.csv.schema.json') in gcs_hook.deleted

    def test_rendered_template_fields_used_during_execute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_extract: list[dict[str, Any]] = []
        captured_load: list[dict[str, Any]] = []
        gcs_hook = FakeGCSHook()

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                captured_extract.append(kw)
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=3, rows_loaded=3, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                return f'gs://staging-bkt/{captured_extract[-1]["object_name"]}'

        class _FakeGcsBq:
            def __init__(self, **kw: Any) -> None:
                captured_load.append(kw)

            def execute(self, ctx: Any) -> None:
                _ = ctx

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator', _FakeExt
        )
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.gcs_to_bigquery.GCSToBigQueryOperator',
            _FakeGcsBq,
        )

        op = PostgresToBigQueryOperator(
            task_id='rendered_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            where="ds = '{{ ds }}'",
            destination_project_dataset_table='proj.ds.dst_{{ ts_nodash }}',
            gcs_bucket='staging-bkt',
            write_disposition='{{ params.disp }}',
        )
        op.render_template_fields({
            'ds': '2026-01-15',
            'ts_nodash': '20260115T000000',
            'params': {'disp': 'WRITE_APPEND'},
        })
        assert op.execute({}) == 'proj.ds.dst_20260115T000000'
        assert captured_extract[0]['where'] == "ds = '2026-01-15'"
        assert '20260115T000000' in captured_extract[0]['object_name']
        assert (
            captured_load[0]['destination_project_dataset_table']
            == 'proj.ds.dst_20260115T000000'
        )
        assert captured_load[0]['write_disposition'] == 'WRITE_APPEND'
