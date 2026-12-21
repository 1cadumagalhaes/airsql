"""Unit tests for PostgresToBigQueryOperator."""

from __future__ import annotations

import sys
import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.sdk import Asset
from google.api_core.exceptions import PreconditionFailed

from airsql import modes
from airsql.transfers import _common as cmn
from airsql.transfers._pg_copy import ExportResult
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from tests.conftest import FakeBigQueryHook, FakeGCSHook, FakePGConn, FakePostgresHook


def _make_pbq_gen_hook(
    store: dict[tuple[str, str], bytes],
    generations: dict[str, int],
    blob_deletes: list[tuple[str, int | None]],
    hook_deletes: list[tuple[str, str]] | None = None,
    upload_calls: list[tuple[str, int | None]] | None = None,
) -> Any:
    def _make_blob(b: str, o: str) -> Any:
        blob_ns = SimpleNamespace(generation=generations.get(o))

        def _upload_from_file(
            file_obj: Any,
            *,
            content_type: str = '',
            if_generation_match: int | None = None,
        ) -> None:
            _ = content_type
            if upload_calls is not None:
                upload_calls.append((o, if_generation_match))
            if if_generation_match == 0 and (b, o) in store:
                raise PreconditionFailed('concurrent object exists')
            store[(b, o)] = file_obj.read()
            generations[o] = 55
            blob_ns.generation = 55

        def _delete(*, if_generation_match: int | None = None) -> None:
            blob_deletes.append((o, if_generation_match))
            if generations.get(o) == if_generation_match:
                store.pop((b, o), None)

        blob_ns.upload_from_file = _upload_from_file
        blob_ns.delete = _delete
        return blob_ns

    return SimpleNamespace(
        list=lambda bucket_name, prefix='': sorted(
            o for (b, o) in store if b == bucket_name and o.startswith(prefix)
        ),
        get_conn=lambda: SimpleNamespace(
            bucket=lambda b: SimpleNamespace(
                get_blob=lambda o: _make_blob(b, o) if (b, o) in store else None,
                blob=lambda o: _make_blob(b, o),
            )
        ),
        delete=lambda bucket_name, object_name: (
            hook_deletes.append((bucket_name, object_name))
            if hook_deletes is not None
            else None
        ),
    )


class TestPostgresToBigQueryContracts:
    """Verify Asset emission, dry_run, create_if_empty, and GCS cleanup."""

    def test_emits_bigquery_asset_outlet(self, monkeypatch: pytest.MonkeyPatch) -> None:
        op = PostgresToBigQueryOperator(
            task_id='pg_to_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
        )
        assert op.inlets == [Asset(uri='airsql://database/postgres_conn/public.src')]
        assert op.outlets == [
            Asset(uri='airsql://database/google_cloud_default/proj.ds.dst')
        ]
        assert op.get_openlineage_facets_on_start() is None
        assert op.get_openlineage_facets_on_complete() is None

        sql_op = PostgresToBigQueryOperator(
            task_id='pg_to_bq_sql',
            postgres_conn_id='postgres_conn',
            sql='SELECT 1',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
        )
        assert sql_op.inlets == []
        assert sql_op.outlets == [
            Asset(uri='airsql://database/google_cloud_default/proj.ds.dst')
        ]

        disabled = PostgresToBigQueryOperator(
            task_id='pg_to_bq_disabled',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            emit_asset=False,
        )
        assert disabled.inlets == []
        assert disabled.outlets == []

        class FakeDataset:
            def __init__(
                self, namespace: str, name: str, facets: dict[str, Any] | None = None
            ) -> None:
                self.namespace = namespace
                self.name = name
                self.facets = facets or {}

        class FakeOperatorLineage:
            def __init__(self, inputs: list[Any], outputs: list[Any]) -> None:
                self.inputs = inputs
                self.outputs = outputs

        monkeypatch.setitem(sys.modules, 'openlineage', SimpleNamespace())
        monkeypatch.setitem(sys.modules, 'openlineage.client', SimpleNamespace())
        monkeypatch.setitem(
            sys.modules,
            'openlineage.client.event_v2',
            SimpleNamespace(Dataset=FakeDataset),
        )
        monkeypatch.setitem(
            sys.modules, 'airflow.providers.openlineage', SimpleNamespace()
        )
        monkeypatch.setitem(
            sys.modules, 'airflow.providers.openlineage.extractors', SimpleNamespace()
        )
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.openlineage.extractors.base',
            SimpleNamespace(OperatorLineage=FakeOperatorLineage),
        )
        lineage = cast('FakeOperatorLineage', op.get_openlineage_facets_on_start())
        assert isinstance(lineage, FakeOperatorLineage)
        assert (lineage.inputs[0].namespace, lineage.inputs[0].name) == (
            'airsql://database/postgres_conn',
            'public.src',
        )
        assert (lineage.outputs[0].namespace, lineage.outputs[0].name) == (
            'airsql://database/google_cloud_default',
            'proj.ds.dst',
        )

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
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        gcs_hook = _make_pbq_gen_hook(store, generations, blob_deletes)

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
                self.last_uploaded_objects: dict[str, object] = {}
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=0, rows_loaded=0, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                generations['tmp/empty.csv'] = 11
                generations['tmp/empty.csv.schema.json'] = 12
                store[('staging-bkt', 'tmp/empty.csv')] = b'id,name\n'
                store[('staging-bkt', 'tmp/empty.csv.schema.json')] = b'[]'
                self.last_uploaded_objects = {
                    'tmp/empty.csv': 11,
                    'tmp/empty.csv.schema.json': 12,
                }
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
        assert sorted(blob_deletes) == [
            ('tmp/empty.csv', 11),
            ('tmp/empty.csv.schema.json', 12),
        ]
        assert store == {}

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

    def test_normalize_types_forwarded_to_extract_and_empty_table_schema(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bq_hook = FakeBigQueryHook()
        gcs_hook = FakeGCSHook()
        captured_extract: list[dict[str, Any]] = []

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('ts_col', 1114, None, None, None, None, None),
                        ('num_col', 1700, None, None, None, None, None),
                        ('json_col', 3802, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {
                    'rows': [
                        (1114, 'timestamp', None, 'b'),
                        (1700, 'numeric', None, 'b'),
                        (3802, 'jsonb', None, 'b'),
                    ]
                }
            return {'rows': []}

        pg_hook = FakePostgresHook(
            'postgres_conn', FakePGConn(query_handler=_pg_handler)
        )

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                captured_extract.append(kw)
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=0, rows_loaded=0, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                return 'gs://staging-bkt/tmp/norm.csv'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator', _FakeExt
        )
        monkeypatch.setattr(cmn, 'BigQueryHook', lambda *a, **kw: bq_hook)
        monkeypatch.setattr(cmn, 'PostgresHook', lambda *a, **kw: pg_hook)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        op = PostgresToBigQueryOperator(
            task_id='norm_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='test-project.ds.dst',
            gcs_bucket='staging-bkt',
            gcs_temp_path='tmp/norm.csv',
            create_if_empty=True,
            normalize_types=True,
        )
        assert op.execute({}) == 'test-project.ds.dst'
        assert captured_extract[0]['normalize_types'] is True
        created = bq_hook.client.created_tables[0]
        assert [(f.name, f.field_type) for f in created.schema] == [
            ('ts_col', 'TIMESTAMP'),
            ('num_col', 'FLOAT64'),
            ('json_col', 'STRING'),
        ]

    def test_real_postgres_to_gcs_and_gcs_to_bigquery_constructor_binding(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_extractors: list[PostgresToGCSOperator] = []
        captured_loaders: list[GCSToBigQueryOperator] = []
        gcs_hook = FakeGCSHook()

        def _fake_ext_exec(self_ext: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            captured_extractors.append(self_ext)
            self_ext.last_summary = modes.OperationSummary(
                'export', rows_extracted=4, rows_loaded=4, format_used='csv'
            )
            return f'gs://{self_ext.bucket_name}/{self_ext.object_name}'

        def _fake_load_exec(self_load: GCSToBigQueryOperator, ctx: Any) -> None:
            _ = ctx
            captured_loaders.append(self_load)

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', _fake_ext_exec)
        monkeypatch.setattr(GCSToBigQueryOperator, 'execute', _fake_load_exec)

        op = PostgresToBigQueryOperator(
            task_id='real_bind_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcp_conn_id='gcp_conn',
            gcs_bucket='staging-bkt',
            schema_overrides={'id': 'STRING'},
            batch_size=500,
            shard_size_mb=10.0,
            use_copy=False,
            use_temp_file=True,
            write_disposition='WRITE_APPEND',
            partition_by='created_at',
            partition_type='DAY',
            cluster_fields=['id'],
            normalize_types=True,
        )
        assert op.execute({'run_id': 'r1'}) == 'proj.ds.dst'

        ext = captured_extractors[0]
        assert isinstance(ext, PostgresToGCSOperator)
        assert ext.postgres_conn_id == 'postgres_conn'
        assert ext.gcp_conn_id == 'gcp_conn'
        assert ext.bucket_name == 'staging-bkt'
        assert ext.source_table == 'public.src'
        assert ext.export_format == 'csv'
        assert ext.schema_overrides == {'id': 'STRING'}
        assert ext.normalize_types is True
        assert ext.batch_size == 500
        assert ext.shard_size_mb == 10.0
        assert ext.use_copy is False
        assert ext.use_temp_file is True

        loader = captured_loaders[0]
        assert isinstance(loader, GCSToBigQueryOperator)
        assert loader.deferrable is False
        assert loader.bucket == 'staging-bkt'
        assert loader.destination_project_dataset_table == 'proj.ds.dst'
        assert loader.write_disposition == 'WRITE_APPEND'
        assert loader.time_partitioning == {'type': 'DAY', 'field': 'created_at'}
        assert loader.cluster_fields == ['id']

    def test_maximum_bytes_billed_rejected_as_removed_knob(self) -> None:
        with pytest.raises(TypeError, match='maximum_bytes_billed'):
            PostgresToBigQueryOperator(
                task_id='removed_mbb',
                postgres_conn_id='postgres_conn',
                source_project_dataset_table='public.src',
                destination_project_dataset_table='proj.ds.dst',
                gcs_bucket='staging-bkt',
                maximum_bytes_billed=5_000_000,
            )

    def test_attempt_scoped_staging_paths_isolate_runs_maps_and_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        gcs_hook = _make_pbq_gen_hook(store, generations, blob_deletes)
        seen_paths: list[tuple[str, str | None]] = []

        def _fake_ext_exec(self_ext: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            seen_paths.append((self_ext.object_name, self_ext.schema_filename))
            gen_data = 200 + len(seen_paths) * 2
            generations[self_ext.object_name] = gen_data
            store[('staging-bkt', self_ext.object_name)] = b'id\n1\n'
            uploaded: dict[str, object] = {self_ext.object_name: gen_data}
            if self_ext.schema_filename:
                generations[self_ext.schema_filename] = gen_data + 1
                store[('staging-bkt', self_ext.schema_filename)] = b'[]'
                uploaded[self_ext.schema_filename] = gen_data + 1
            self_ext.last_uploaded_objects = uploaded
            self_ext.last_summary = modes.OperationSummary(
                'export', rows_extracted=1, rows_loaded=1, format_used='csv'
            )
            return f'gs://{self_ext.bucket_name}/{self_ext.object_name}'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', _fake_ext_exec)
        monkeypatch.setattr(GCSToBigQueryOperator, 'execute', lambda self_ld, ctx: None)

        op = PostgresToBigQueryOperator(
            task_id='scoped_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            cleanup_temp_files=False,
        )

        contexts: list[dict[str, Any]] = [
            {
                'dag_id': 'dag/pg',
                'run_id': 'run:1+00',
                'map_index': 0,
                'try_number': 1,
            },
            {
                'dag_id': 'dag/pg',
                'run_id': 'run:1+00',
                'map_index': 1,
                'try_number': 1,
            },
            {
                'dag_id': 'dag/pg',
                'run_id': 'run:1+00',
                'map_index': 0,
                'try_number': 2,
            },
            {
                'ti': SimpleNamespace(
                    dag_id='dag_ti',
                    task_id='t_ti',
                    run_id='run:2',
                    map_index=2,
                    try_number=3,
                )
            },
            {},
        ]
        for ctx in contexts:
            op.execute(cast('Any', ctx))

        obj_paths = [obj for obj, _ in seen_paths]
        assert len(set(obj_paths)) == len(contexts)
        assert 'dag_pg/scoped_pg_bq/run_1_00/map_0/try_1/' in obj_paths[0]
        assert 'dag_pg/scoped_pg_bq/run_1_00/map_1/try_1/' in obj_paths[1]
        assert 'dag_pg/scoped_pg_bq/run_1_00/map_0/try_2/' in obj_paths[2]
        assert 'dag_ti/t_ti/run_2/map_2/try_3/' in obj_paths[3]
        assert '/map_-1/try_1/' in obj_paths[4]

        # Cleanup on attempt (map_0, try_3) preserves other attempts' staging files.
        op.cleanup_temp_files = True
        op.execute(
            cast(
                'Any',
                {
                    'dag_id': 'dag/pg',
                    'run_id': 'run:1+00',
                    'map_index': 0,
                    'try_number': 3,
                },
            )
        )
        remaining = {obj for _, obj in store}
        assert not any('map_0/try_3/' in obj for obj in remaining)
        assert any('map_0/try_1/' in obj for obj in remaining)
        assert any('map_1/try_1/' in obj for obj in remaining)
        assert any('map_0/try_2/' in obj for obj in remaining)

    def test_explicit_staging_rejects_preexisting_objects_and_preserves_them(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gcs_hook = FakeGCSHook()
        gcs_hook.store[('staging-bkt', 'tmp/existing.csv')] = b'old'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator',
            lambda **kw: pytest.fail('Extract must not run on stale explicit path'),
        )

        op = PostgresToBigQueryOperator(
            task_id='stale_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            gcs_temp_path='tmp/existing.csv',
        )
        with pytest.raises(ValueError, match='already contains existing objects'):
            op.execute({})
        assert ('staging-bkt', 'tmp/existing.csv') in gcs_hook.store
        assert gcs_hook.deleted == []

    def test_cleanup_preserves_preexisting_generation_on_implicit_prefix(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base = 'temp/postgres_to_bq/dag_a/owned_pg/r1/map_-1/try_1/run_deadbeef'
        pre_obj = f'{base}/data.csv'
        generations: dict[str, int] = {pre_obj: 10}
        store: dict[tuple[str, str], bytes] = {('staging-bkt', pre_obj): b'pre'}
        deleted: list[tuple[str, str]] = []

        class _GenGCSHook:
            def list(self, bucket_name: str, prefix: str = '') -> Any:
                return sorted(
                    o for (b, o) in store if b == bucket_name and o.startswith(prefix)
                )

            def get_conn(self) -> Any:
                return SimpleNamespace(
                    bucket=lambda b: SimpleNamespace(
                        get_blob=lambda o: (
                            SimpleNamespace(generation=generations.get(o, 1))
                            if (b, o) in store
                            else None
                        )
                    )
                )

            def delete(self, bucket_name: str, object_name: str) -> None:
                deleted.append((bucket_name, object_name))
                store.pop((bucket_name, object_name), None)

        gen_hook = _GenGCSHook()

        monkeypatch.setattr(
            cmn.uuid, 'uuid4', lambda: uuid.UUID('deadbeef000000000000000000000000')
        )
        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gen_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator',
            lambda **kw: pytest.fail('Extract must not run on colliding implicit path'),
        )

        op = PostgresToBigQueryOperator(
            task_id='owned_pg',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            cleanup_temp_files=True,
        )
        with pytest.raises(ValueError, match='already contains existing objects'):
            op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        assert deleted == []
        assert ('staging-bkt', pre_obj) in store

    def test_explicit_schema_filename_preexisting_refused_and_never_deleted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gcs_hook = FakeGCSHook()
        gcs_hook.store[('staging-bkt', 'schemas/events.json')] = b'[{"name":"id"}]'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator',
            lambda **kw: pytest.fail(
                'PostgresToGCSOperator must not overwrite explicit schema_filename'
            ),
        )

        # Implicit gcs_temp_path + explicit pre-existing schema_filename -> refused
        op = PostgresToBigQueryOperator(
            task_id='protect_schema',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            schema_filename='schemas/events.json',
            cleanup_temp_files=True,
        )
        with pytest.raises(ValueError, match=r'schemas/events\.json'):
            op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        assert gcs_hook.store[('staging-bkt', 'schemas/events.json')] == (
            b'[{"name":"id"}]'
        )
        assert gcs_hook.deleted == []

        # Even if a pre-existing object's generation changes, owned_gcs_objects excludes it
        assert cmn.owned_gcs_objects(
            {'schemas/events.json': 1},
            {'schemas/events.json': 2, 'temp/data.csv': 7},
        ) == {'temp/data.csv': 7}

    def test_cleanup_uses_generation_match_for_data_and_explicit_schema(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        schema_obj = 'schemas/new_events.json'
        generations: dict[str, int] = {}
        store: dict[tuple[str, str], bytes] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        created_data: list[str] = []

        class _GenClientGCSHook:
            def list(self, bucket_name: str, prefix: str = '') -> Any:
                return sorted(
                    o for (b, o) in store if b == bucket_name and o.startswith(prefix)
                )

            def get_conn(self) -> Any:
                def _make_blob(b: str, o: str) -> Any:
                    def _delete(*, if_generation_match: int | None = None) -> None:
                        blob_deletes.append((o, if_generation_match))
                        store.pop((b, o), None)

                    return SimpleNamespace(
                        generation=generations.get(o, 1), delete=_delete
                    )

                return SimpleNamespace(
                    bucket=lambda b: SimpleNamespace(
                        get_blob=lambda o: (
                            _make_blob(b, o) if (b, o) in store else None
                        ),
                        blob=lambda o: _make_blob(b, o),
                    )
                )

        gen_hook = _GenClientGCSHook()

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                self.object_name = kw['object_name']
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=1, rows_loaded=1, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                created_data.append(self.object_name)
                generations[self.object_name] = 41
                generations[schema_obj] = 42
                store[('staging-bkt', self.object_name)] = b'id\n1\n'
                store[('staging-bkt', schema_obj)] = b'[{"name":"id"}]'
                self.last_uploaded_objects = {
                    self.object_name: 41,
                    schema_obj: 42,
                }
                return f'gs://staging-bkt/{self.object_name}'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gen_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator', _FakeExt
        )
        monkeypatch.setattr(GCSToBigQueryOperator, 'execute', lambda *a, **kw: None)

        op = PostgresToBigQueryOperator(
            task_id='gen_pg',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            schema_filename=schema_obj,
            cleanup_temp_files=True,
        )
        op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        assert sorted(blob_deletes) == [(schema_obj, 42), (created_data[0], 41)]
        assert store == {}

    def test_concurrent_replacement_during_bq_load_only_deletes_exported_generation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        generations: dict[str, int] = {}
        store: dict[tuple[str, str], bytes] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        created_data: list[str] = []

        class _RaceGCSHook:
            def list(self, bucket_name: str, prefix: str = '') -> Any:
                return sorted(
                    o for (b, o) in store if b == bucket_name and o.startswith(prefix)
                )

            def get_conn(self) -> Any:
                def _make_blob(b: str, o: str) -> Any:
                    def _delete(*, if_generation_match: int | None = None) -> None:
                        blob_deletes.append((o, if_generation_match))
                        if generations.get(o) == if_generation_match:
                            store.pop((b, o), None)

                    return SimpleNamespace(
                        generation=generations.get(o), delete=_delete
                    )

                return SimpleNamespace(
                    bucket=lambda b: SimpleNamespace(
                        get_blob=lambda o: (
                            _make_blob(b, o) if (b, o) in store else None
                        ),
                        blob=lambda o: _make_blob(b, o),
                    )
                )

        race_hook = _RaceGCSHook()

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                self.object_name = kw['object_name']
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_uploaded_objects: dict[str, object] = {}
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=1, rows_loaded=1, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                created_data.append(self.object_name)
                generations[self.object_name] = 41
                store[('staging-bkt', self.object_name)] = b'id\n1\n'
                self.last_uploaded_objects = {self.object_name: 41}
                return f'gs://staging-bkt/{self.object_name}'

        def _concurrent_overwrite_during_load(
            self_ld: GCSToBigQueryOperator, ctx: Any
        ) -> None:
            _ = (self_ld, ctx)
            # Concurrent writer replaces the staged object with generation 99 during BQ load
            generations[created_data[0]] = 99
            store[('staging-bkt', created_data[0])] = b'concurrent-replacement'

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: race_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator', _FakeExt
        )
        monkeypatch.setattr(
            GCSToBigQueryOperator, 'execute', _concurrent_overwrite_during_load
        )

        op = PostgresToBigQueryOperator(
            task_id='race_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            cleanup_temp_files=True,
        )
        op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        assert blob_deletes == [(created_data[0], 41)]
        assert all(gen != 99 for _, gen in blob_deletes)
        assert store[('staging-bkt', created_data[0])] == b'concurrent-replacement'

    def test_schema_upload_precondition_failed_leaves_foreign_gen99_untouched(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        schema_obj = 'schemas/concurrent.json'
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        hook_deletes: list[tuple[str, str]] = []
        upload_calls: list[tuple[str, int | None]] = []
        created_extractors: list[PostgresToGCSOperator] = []
        race_hook = _make_pbq_gen_hook(
            store, generations, blob_deletes, hook_deletes, upload_calls
        )

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'LIMIT 0' in sql_text:
                store[('staging-bkt', schema_obj)] = b'[{"foreign": 99}]'
                generations[schema_obj] = 99
                return {
                    'description': [('id', 23, None, None, None, None, None)],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {'rows': [(23, 'int4', None, 'b')]}
            return {'rows': []}

        pg_hook = FakePostgresHook(
            'postgres_conn', FakePGConn(query_handler=_pg_handler)
        )
        orig_ext_exec = PostgresToGCSOperator.execute

        def _spy_ext_exec(self_ext: PostgresToGCSOperator, ctx: Any) -> str:
            created_extractors.append(self_ext)
            return orig_ext_exec(self_ext, ctx)

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: race_hook)
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: race_hook
        )
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', _spy_ext_exec)

        op = PostgresToBigQueryOperator(
            task_id='schema_race_pg_bq',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            schema_filename=schema_obj,
            cleanup_temp_files=True,
        )
        with pytest.raises(PreconditionFailed):
            op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        assert len(created_extractors) == 1
        assert created_extractors[0].create_only is True
        assert created_extractors[0].last_uploaded_objects == {}
        assert upload_calls == [(schema_obj, 0)]
        assert blob_deletes == []
        assert hook_deletes == []
        assert store[('staging-bkt', schema_obj)] == b'[{"foreign": 99}]'
        assert generations[schema_obj] == 99

    def test_forwards_dataset_location_and_renders_new_template_fields(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_checks: list[tuple[str, str | None]] = []
        captured_extract: list[dict[str, Any]] = []
        captured_load: list[dict[str, Any]] = []
        gcs_hook = FakeGCSHook()

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                captured_extract.append(kw)
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=2, rows_loaded=2, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                return f'gs://staging-bkt/{captured_extract[-1]["object_name"]}'

        class _FakeGcsBq:
            def __init__(self, **kw: Any) -> None:
                captured_load.append(kw)

            def execute(self, ctx: Any) -> None:
                _ = ctx

        monkeypatch.setattr(
            cmn,
            'run_source_sensor',
            lambda d, ctx, tid, cid, src, chk=None, **kw: captured_checks.append((
                src,
                chk,
            )),
        )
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
            task_id='loc_and_tf',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.events_{{ ds_nodash }}',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            schema_filename='schemas/events_{{ ds_nodash }}.json',
            source_table_check_sql="SELECT COUNT(*) > 0 FROM public.events_{{ ds_nodash }} WHERE dt = '{{ ds }}'",
            dataset_location='EU',
        )
        op.render_template_fields({'ds': '2026-01-15', 'ds_nodash': '20260115'})
        assert op.execute({}) == 'proj.ds.dst'
        assert captured_checks == [
            (
                'SELECT * FROM "public"."events_20260115"',
                "SELECT COUNT(*) > 0 FROM public.events_20260115 WHERE dt = '2026-01-15'",
            )
        ]
        assert captured_extract[0]['source_table'] == 'public.events_20260115'
        assert captured_extract[0]['schema_filename'] == 'schemas/events_20260115.json'
        assert captured_load[0]['location'] == 'EU'
        assert captured_load[0]['schema_object'] == 'schemas/events_20260115.json'

    def test_dataset_location_connection_fallback_and_location_alias(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ensure_locs: list[str] = []
        load_locs: list[str | None] = []
        hook_locs: list[str | None] = [cast('Any', 'EU'), None]
        gcs_hook = FakeGCSHook()

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                self._obj = kw['object_name']
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=1, rows_loaded=1, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                return f'gs://staging-bkt/{self._obj}'

        class _FakeGcsBq:
            def __init__(self, **kw: Any) -> None:
                load_locs.append(kw.get('location'))

            def execute(self, ctx: Any) -> None:
                _ = ctx

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'BigQueryHook',
            lambda **kw: FakeBigQueryHook(
                gcp_conn_id=kw['gcp_conn_id'],
                location=cast('str', hook_locs.pop(0)),
            ),
        )
        monkeypatch.setattr(
            cmn,
            'ensure_bq_dataset',
            lambda cid, dst, loc, e_arg=None: ensure_locs.append(loc),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator', _FakeExt
        )
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.gcs_to_bigquery.GCSToBigQueryOperator',
            _FakeGcsBq,
        )

        op_conn = PostgresToBigQueryOperator(
            task_id='default_conn_loc',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.events',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
        )
        assert op_conn.execute({}) == 'proj.ds.dst'

        op_fallback = PostgresToBigQueryOperator(
            task_id='default_us_central1',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.events',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
        )
        assert op_fallback.execute({}) == 'proj.ds.dst'

        assert ensure_locs == ['EU', 'us-central1']
        assert load_locs == ['EU', 'us-central1']

        op_alias = PostgresToBigQueryOperator(
            task_id='alias_loc',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.events',
            destination_project_dataset_table='proj.ds.dst',
            gcs_bucket='staging-bkt',
            location='southamerica-east1',
        )
        assert op_alias.dataset_location == 'southamerica-east1'
        assert op_alias.location == 'southamerica-east1'

        with pytest.raises(
            ValueError, match='dataset_location and location must match'
        ):
            PostgresToBigQueryOperator(
                task_id='conflict_loc',
                postgres_conn_id='postgres_conn',
                source_project_dataset_table='public.events',
                destination_project_dataset_table='proj.ds.dst',
                gcs_bucket='staging-bkt',
                dataset_location='EU',
                location='US',
            )


# Types accepted by the BigQuery API in a table/load schema. `BIGINT` is not one
# of them: a load job fails with "Invalid value for type: BIGINT".
_BQ_VALID_SCHEMA_TYPES = frozenset({
    'STRING',
    'BYTES',
    'INTEGER',
    'INT64',
    'FLOAT',
    'FLOAT64',
    'NUMERIC',
    'BIGNUMERIC',
    'BOOLEAN',
    'BOOL',
    'TIMESTAMP',
    'DATE',
    'TIME',
    'DATETIME',
    'GEOGRAPHY',
    'JSON',
    'RECORD',
    'STRUCT',
})


class TestPostgresToBigQuerySchemaTypes:
    """PG -> BQ schema mapping must emit types BigQuery actually accepts."""

    def test_every_mapped_type_is_a_valid_bigquery_type(self) -> None:
        invalid = {
            pg: bq
            for pg, bq in cmn.PG_TO_BQ_TYPE_MAP.items()
            if bq not in _BQ_VALID_SCHEMA_TYPES
        }
        assert invalid == {}

    def test_bigint_maps_to_integer(self) -> None:
        specs = [
            cmn.PgColumnSpec('id', 20, 'int8', None, 'b'),
            cmn.PgColumnSpec('big_id', 20, 'bigint', None, 'b'),
        ]

        assert [(f['name'], f['type']) for f in cmn.build_bq_schema(specs)] == [
            ('id', 'INTEGER'),
            ('big_id', 'INTEGER'),
        ]

    def test_pg_timestamp_stays_timestamp_in_both_modes(self) -> None:
        specs = [
            cmn.PgColumnSpec('created_at', 1114, 'timestamp', None, 'b'),
            cmn.PgColumnSpec('seen_at', 1184, 'timestamptz', None, 'b'),
        ]

        expected = [('created_at', 'TIMESTAMP'), ('seen_at', 'TIMESTAMP')]
        assert [(f['name'], f['type']) for f in cmn.build_bq_schema(specs)] == expected
        assert [
            (f['name'], f['type'])
            for f in cmn.build_bq_schema(specs, normalize_types=True)
        ] == expected

    def test_schema_overrides_keep_legacy_datetime_targets_loadable(self) -> None:
        """A table created while 'timestamp' mapped to DATETIME can still be loaded.

        The 0.19.0 regression created DATETIME columns for pg `timestamp`; after
        the fix the generated schema says TIMESTAMP, which BigQuery refuses for
        such a table. `schema_overrides` is the supported per-column escape hatch.
        """
        specs = [cmn.PgColumnSpec('created_at', 1114, 'timestamp', None, 'b')]

        assert cmn.build_bq_schema(specs)[0]['type'] == 'TIMESTAMP'
        assert (
            cmn.build_bq_schema(specs, schema_overrides={'created_at': 'DATETIME'})[0][
                'type'
            ]
            == 'DATETIME'
        )
