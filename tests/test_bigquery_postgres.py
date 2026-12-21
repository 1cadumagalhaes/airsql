"""Unit tests for BigQueryToPostgresOperator."""

from __future__ import annotations

import re
import sys
import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers.bigquery_to_gcs import (
    BigQueryToGCSOperator,
)
from airflow.sdk import Asset
from google.api_core.exceptions import NotFound, PreconditionFailed

from airsql.table import Table
from airsql.transfers import _common as cmn
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from tests.conftest import FakeBigQueryHook, FakeGCSHook


def _make_bp_gen_hook(
    store: dict[tuple[str, str], bytes],
    generations: dict[str, int],
    blob_deletes: list[tuple[str, int | None]],
    hook_deletes: list[tuple[str, str]] | None = None,
) -> Any:
    def _make_blob(b: str, o: str) -> Any:
        def _delete(*, if_generation_match: int | None = None) -> None:
            blob_deletes.append((o, if_generation_match))
            if generations.get(o) == if_generation_match:
                store.pop((b, o), None)

        return SimpleNamespace(generation=generations.get(o), delete=_delete)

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
        assert op.inlets == [
            Asset(uri='airsql://database/google_cloud_default/proj.ds.src')
        ]
        assert op.outlets == [Asset(uri='airsql://database/postgres_conn/public.dst')]

    def test_asset_uri_parity_with_table_and_gcs_to_postgres(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        tbl_asset = Table(
            conn_id='postgres_conn', table_name='public.users', db_type='postgres'
        ).as_asset()
        bq_pg = BigQueryToPostgresOperator(
            task_id='bq_pg_parity',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.users',
            gcs_bucket='staging-bkt',
        )
        gcs_pg = GCSToPostgresOperator(
            task_id='gcs_pg_parity',
            target_table_name='public.users',
            bucket_name='staging-bkt',
            object_name='users.parquet',
            postgres_conn_id='postgres_conn',
        )
        assert tbl_asset == bq_pg.outlets[0] == gcs_pg.outlets[0]

        sql_op = BigQueryToPostgresOperator(
            task_id='bq_pg_sql',
            sql='SELECT 1',
            postgres_conn_id='postgres_conn',
            destination_table='public.users',
            gcs_bucket='staging-bkt',
        )
        assert sql_op.inlets == []
        assert sql_op.outlets == [tbl_asset]

        disabled = BigQueryToPostgresOperator(
            task_id='bq_pg_disabled',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.users',
            gcs_bucket='staging-bkt',
            emit_asset=False,
        )
        assert disabled.inlets == []
        assert disabled.outlets == []
        assert bq_pg.get_openlineage_facets_on_start() is None
        assert bq_pg.get_openlineage_facets_on_complete() is None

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
        lineage = cast('FakeOperatorLineage', bq_pg.get_openlineage_facets_on_start())
        assert isinstance(lineage, FakeOperatorLineage)
        assert (lineage.inputs[0].namespace, lineage.inputs[0].name) == (
            'airsql://database/google_cloud_default',
            'proj.ds.src',
        )
        assert (lineage.outputs[0].namespace, lineage.outputs[0].name) == (
            'airsql://database/postgres_conn',
            'public.users',
        )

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
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        gcs_hook = _make_bp_gen_hook(store, generations, blob_deletes)
        captured_uris: list[str] = []

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )

        def _fake_bq_to_gcs(**kw: Any) -> Any:
            captured_uris.extend(kw['destination_cloud_storage_uris'])
            concrete = (
                kw['destination_cloud_storage_uris'][0]
                .removeprefix('gs://staging-bkt/')
                .replace('*', '000000000000')
            )

            def _exec(self_ext: Any, ctx: Any) -> None:
                _ = (self_ext, ctx)
                generations[concrete] = 31
                store[('staging-bkt', concrete)] = b'dummy'

            return type('Ext', (), {'execute': _exec})()

        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.bigquery_to_gcs.BigQueryToGCSOperator',
            _fake_bq_to_gcs,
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

        assert len(captured_uris) == 1
        assert re.fullmatch(
            r'gs://staging-bkt/tmp/run_[0-9a-f]{8}/data-\*\.parquet',
            captured_uris[0],
        )
        concrete = (
            captured_uris[0]
            .removeprefix('gs://staging-bkt/')
            .replace('*', '000000000000')
        )
        assert blob_deletes == [(concrete, 31)]
        assert ('staging-bkt', concrete) not in store

    def test_explicit_gcs_temp_path_gets_fresh_execution_nonce(self) -> None:
        op = BigQueryToPostgresOperator(
            task_id='explicit_nonce',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            gcs_temp_path='tmp/user/data.parquet',
        )

        assert op._temp_path_isolated is False
        first = op._resolve_temp_path({}, 'parquet')
        second = op._resolve_temp_path({}, 'parquet')

        assert re.fullmatch(r'tmp/user/run_[0-9a-f]{8}/data\.parquet', first)
        assert re.fullmatch(r'tmp/user/run_[0-9a-f]{8}/data\.parquet', second)
        assert first != second
        assert re.fullmatch(
            r'tmp/user/run_[0-9a-f]{8}/data\.jsonl', op._resolve_temp_path({}, 'jsonl')
        )

    def test_rendered_template_fields_used_during_execute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_sqls: list[str] = []
        captured_load_args: list[tuple[str, str]] = []
        gcs_hook = FakeGCSHook()

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )

        def _fake_insert_job(**kw: Any) -> Any:
            sql_q = kw['configuration']['query']['query']
            captured_sqls.append(sql_q)
            uri_part = sql_q.split("uri='gs://staging-bkt/", 1)[1].split("'", 1)[0]
            concrete = uri_part.replace('*', '000000000000')
            return type(
                'Job',
                (),
                {
                    'execute': lambda self, ctx: gcs_hook.store.__setitem__(
                        ('staging-bkt', concrete), b'parquet'
                    )
                },
            )()

        def _fake_gcs_pg(*args: Any, **kw: Any) -> Any:
            assert not args
            captured_load_args.append((kw['target_table_name'], kw['object_name']))
            return type(
                'Ld', (), {'execute': lambda self, ctx: kw['target_table_name']}
            )()

        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.BigQueryInsertJobOperator',
            _fake_insert_job,
        )
        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.GCSToPostgresOperator',
            _fake_gcs_pg,
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        op = BigQueryToPostgresOperator(
            task_id='rendered_bq_pg',
            source_project_dataset_table='proj.ds.src',
            where="dt = '{{ ds }}'",
            postgres_conn_id='postgres_conn',
            destination_table='public.dst_{{ ds_nodash }}',
            gcs_bucket='staging-bkt',
        )
        op.render_template_fields({
            'ds': '2026-01-15',
            'ds_nodash': '20260115',
            'run_id': 'manual__2026',
        })
        assert op.execute({}) == 'public.dst_20260115'
        assert "dt = '2026-01-15'" in captured_sqls[0]
        assert 'manual__2026' in captured_sqls[0]
        assert captured_load_args[0][0] == 'public.dst_20260115'
        assert 'manual__2026' in captured_load_args[0][1]

    def test_real_gcs_to_postgres_operator_constructor_binding(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_extractors: list[BigQueryToGCSOperator] = []
        captured_loaders: list[GCSToPostgresOperator] = []
        gcs_hook = FakeGCSHook()

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64', 'v': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        def _fake_extract(self_ext: BigQueryToGCSOperator, ctx: Any) -> None:
            _ = ctx
            captured_extractors.append(self_ext)
            uri = self_ext.destination_cloud_storage_uris[0]
            obj = uri.removeprefix('gs://staging-bkt/').replace('*', '000000000000')
            gcs_hook.store[('staging-bkt', obj)] = b'id,v\n1,2\n'

        monkeypatch.setattr(BigQueryToGCSOperator, 'execute', _fake_extract)

        def _fake_load_exec(self_load: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            captured_loaders.append(self_load)
            return self_load.target_table_name

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fake_load_exec)

        op = BigQueryToPostgresOperator(
            task_id='real_bind_bq_pg',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcp_conn_id='gcp_conn',
            gcs_bucket='staging-bkt',
            export_format='csv',
            replace=False,
            conflict_columns=['id'],
            update_where='EXCLUDED.v > target.v',
            grant_table_privileges=True,
            create_if_missing=True,
            evolve_schema=True,
            primary_key=['id'],
            lock_timeout=5000,
            statement_timeout=30000,
            postgres_type_overrides={'id': 'BIGINT'},
            batch_size=250,
        )
        assert op.execute({'run_id': 'r1'}) == 'public.dst'

        ext = captured_extractors[0]
        assert isinstance(ext, BigQueryToGCSOperator)
        assert ext.deferrable is False
        assert ext.export_format == 'CSV'
        assert ext.print_header is True

        loader = captured_loaders[0]
        assert isinstance(loader, GCSToPostgresOperator)
        assert loader.target_table_name == 'public.dst'
        assert loader.bucket_name == 'staging-bkt'
        assert loader.postgres_conn_id == 'postgres_conn'
        assert loader.gcp_conn_id == 'gcp_conn'
        assert loader.conflict_columns == ['id']
        assert loader.replace is False
        assert loader.update_where == 'EXCLUDED.v > target.v'
        assert loader.grant_table_privileges is True
        assert loader.create_if_missing is True
        assert loader.evolve_schema is True
        assert loader.primary_key == ('id',)
        assert loader.lock_timeout == 5000
        assert loader.statement_timeout == 30000
        assert loader.postgres_type_overrides == {'id': 'BIGINT'}
        assert loader.batch_size == 250
        assert loader.source_schema == {'id': 'INT64', 'v': 'INT64'}

    @pytest.mark.parametrize(
        ('export_format', 'expect_header', 'expected_sql_fmt'),
        [
            ('csv', True, 'CSV'),
            ('parquet', False, 'PARQUET'),
            ('jsonl', False, 'JSON'),
        ],
    )
    def test_export_data_options_legacy_sql_deferrable_and_max_bytes_billed(
        self,
        monkeypatch: pytest.MonkeyPatch,
        export_format: str,
        expect_header: bool,
        expected_sql_fmt: str,
    ) -> None:
        captured_jobs: list[BigQueryInsertJobOperator] = []
        gcs_hook = FakeGCSHook()

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        def _fake_job(self_job: BigQueryInsertJobOperator, ctx: Any) -> None:
            _ = ctx
            captured_jobs.append(self_job)
            sql_q = self_job.configuration['query']['query']
            uri_part = sql_q.split("uri='gs://staging-bkt/", 1)[1].split("'", 1)[0]
            gcs_hook.store[('staging-bkt', uri_part.replace('*', '000000000000'))] = (
                b'data'
            )

        monkeypatch.setattr(BigQueryInsertJobOperator, 'execute', _fake_job)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'execute',
            lambda self_load, ctx: self_load.target_table_name,
        )

        op = BigQueryToPostgresOperator(
            task_id='export_opts',
            sql='SELECT id FROM proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            export_format=export_format,
            auto_detect_json_columns=False,
            maximum_bytes_billed=10_000_000,
        )
        assert op.execute({'run_id': 'r1'}) == 'public.dst'

        job = captured_jobs[0]
        assert isinstance(job, BigQueryInsertJobOperator)
        assert job.deferrable is False
        qcfg = job.configuration['query']
        assert qcfg['useLegacySql'] is False
        assert qcfg['maximumBytesBilled'] == '10000000'
        sql_text = qcfg['query']
        assert f"format='{expected_sql_fmt}'" in sql_text
        assert 'overwrite=false' in sql_text
        assert ('header=true' in sql_text) is expect_header

    def test_extract_job_api_uses_newline_delimited_json_and_forwards_mbb_to_sensor(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bq_hook = FakeBigQueryHook()
        orig_query = bq_hook.client.query

        def _query_with_max_results(*args: Any, **kwargs: Any) -> Any:
            orig_query(*args, **kwargs)
            return SimpleNamespace(result=lambda **kw: [(1,)])

        bq_hook.client.query = _query_with_max_results
        gcs_hook = FakeGCSHook()
        captured_extractors: list[BigQueryToGCSOperator] = []
        captured_jobs: list[BigQueryInsertJobOperator] = []

        monkeypatch.setattr(
            'airsql.sensors.bigquery.BigQuerySqlSensor._get_hook',
            lambda self_sensor: bq_hook,
        )
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        def _fake_ext(self_ext: BigQueryToGCSOperator, ctx: Any) -> None:
            _ = ctx
            captured_extractors.append(self_ext)
            obj = (
                self_ext
                .destination_cloud_storage_uris[0]
                .removeprefix('gs://staging-bkt/')
                .replace('*', '000000000000')
            )
            gcs_hook.store[('staging-bkt', obj)] = b'{"id": 1}\n'

        def _fake_job(self_job: BigQueryInsertJobOperator, ctx: Any) -> None:
            _ = ctx
            captured_jobs.append(self_job)
            sql_q = self_job.configuration['query']['query']
            uri_part = sql_q.split("uri='gs://staging-bkt/", 1)[1].split("'", 1)[0]
            gcs_hook.store[('staging-bkt', uri_part.replace('*', '000000000000'))] = (
                b'{"id": 1}\n'
            )

        monkeypatch.setattr(BigQueryToGCSOperator, 'execute', _fake_ext)
        monkeypatch.setattr(BigQueryInsertJobOperator, 'execute', _fake_job)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'execute',
            lambda self_load, ctx: self_load.target_table_name,
        )

        # Table extract (Extract Job API) -> NEWLINE_DELIMITED_JSON + sensor gets MBB
        op_tbl = BigQueryToPostgresOperator(
            task_id='tbl_mbb',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            export_format='jsonl',
            maximum_bytes_billed=5_000_000,
        )
        op_tbl.execute({'run_id': 'r1'})
        assert captured_extractors[0].export_format == 'NEWLINE_DELIMITED_JSON'
        assert bq_hook.client.queries[0][1].maximum_bytes_billed == 5_000_000

        # Query export -> sensor AND export job both receive maximum_bytes_billed
        op_sql = BigQueryToPostgresOperator(
            task_id='sql_mbb',
            sql='SELECT id FROM proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            export_format='jsonl',
            maximum_bytes_billed=7_000_000,
        )
        op_sql.execute({'run_id': 'r2'})
        assert bq_hook.client.queries[1][1].maximum_bytes_billed == 7_000_000
        assert (
            captured_jobs[0].configuration['query']['maximumBytesBilled'] == '7000000'
        )
        assert "format='JSON'" in captured_jobs[0].configuration['query']['query']

    @pytest.mark.parametrize(
        'bad_kwargs',
        [
            {'gcs_bucket': 'gs://staging-bkt'},
            {'gcs_bucket': 'bkt/sub'},
            {'gcs_bucket': ''},
            {'gcs_temp_path': "tmp/x', format='CSV'); --"},
            {'gcs_temp_path': 'tmp/bad\nline.parquet'},
            {'gcs_temp_path': 'tmp/bad;drop.parquet'},
            {'gcs_temp_path': 'gs://other-bkt/data.parquet'},
            {'gcs_temp_path': '/leading/slash.parquet'},
            {'gcs_temp_path': 'tmp/has space.parquet'},
        ],
    )
    def test_rejects_malformed_or_injectable_gcs_paths(
        self, monkeypatch: pytest.MonkeyPatch, bad_kwargs: dict[str, Any]
    ) -> None:
        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(
            BigQueryInsertJobOperator,
            'execute',
            lambda *a, **kw: pytest.fail('BigQuery job must not run on invalid URI'),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: FakeGCSHook())

        params: dict[str, Any] = {
            'task_id': 'bad_uri',
            'sql': 'SELECT 1 AS id',
            'postgres_conn_id': 'postgres_conn',
            'destination_table': 'public.dst',
            'gcs_bucket': 'staging-bkt',
        }
        params.update(bad_kwargs)
        op = BigQueryToPostgresOperator(**params)
        with pytest.raises(ValueError):
            op.execute({})

    @pytest.mark.parametrize('bad_limit', [0, -100, True])
    def test_invalid_maximum_bytes_billed_raises_value_error(
        self, bad_limit: Any
    ) -> None:
        with pytest.raises(ValueError, match='maximum_bytes_billed'):
            BigQueryToPostgresOperator(
                task_id='bad_mbb',
                source_project_dataset_table='proj.ds.src',
                postgres_conn_id='postgres_conn',
                destination_table='public.dst',
                gcs_bucket='staging-bkt',
                maximum_bytes_billed=bad_limit,
            )

    def test_attempt_scoped_staging_paths_isolate_runs_maps_and_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        gcs_hook = _make_bp_gen_hook(store, generations, blob_deletes)
        seen_objects: list[str] = []

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        def _fake_ext(self_ext: BigQueryToGCSOperator, ctx: Any) -> None:
            _ = ctx
            concrete = (
                self_ext
                .destination_cloud_storage_uris[0]
                .removeprefix('gs://staging-bkt/')
                .replace('*', '000000000000')
            )
            generations[concrete] = 50 + len(generations)
            store[('staging-bkt', concrete)] = b'parquet-bytes'

        monkeypatch.setattr(BigQueryToGCSOperator, 'execute', _fake_ext)

        def _fake_load_exec(self_load: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            assert isinstance(self_load.object_name, str)
            seen_objects.append(self_load.object_name)
            return self_load.target_table_name

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fake_load_exec)

        op = BigQueryToPostgresOperator(
            task_id='scoped_bq_pg',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            cleanup_temp_files=False,
        )

        contexts: list[dict[str, Any]] = [
            {
                'dag_id': 'dag/a',
                'run_id': 'run:1+00',
                'map_index': 0,
                'try_number': 1,
            },
            {
                'dag_id': 'dag/a',
                'run_id': 'run:1+00',
                'map_index': 1,
                'try_number': 1,
            },
            {
                'dag_id': 'dag/a',
                'run_id': 'run:1+00',
                'map_index': 0,
                'try_number': 2,
            },
            {
                'ti': SimpleNamespace(
                    dag_id='dag_b',
                    task_id='t_ti',
                    run_id='run:2',
                    map_index=3,
                    try_number=4,
                )
            },
            {},
        ]
        for ctx in contexts:
            op.execute(cast('Any', ctx))

        assert len(set(seen_objects)) == len(contexts)
        assert 'dag_a/scoped_bq_pg/run_1_00/map_0/try_1/' in seen_objects[0]
        assert 'dag_a/scoped_bq_pg/run_1_00/map_1/try_1/' in seen_objects[1]
        assert 'dag_a/scoped_bq_pg/run_1_00/map_0/try_2/' in seen_objects[2]
        assert 'dag_b/t_ti/run_2/map_3/try_4/' in seen_objects[3]
        assert '/map_-1/try_1/' in seen_objects[4]

        # Enabling cleanup on a specific attempt only deletes that attempt's objects.
        op.cleanup_temp_files = True
        op.execute(
            cast(
                'Any',
                {
                    'dag_id': 'dag/a',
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
        store: dict[tuple[str, str], bytes] = {
            ('staging-bkt', 'tmp/run_deadbeef/stale-000000000000.parquet'): b'stale'
        }
        generations: dict[str, int] = {
            'tmp/run_deadbeef/stale-000000000000.parquet': 10
        }
        blob_deletes: list[tuple[str, int | None]] = []
        gcs_hook = _make_bp_gen_hook(store, generations, blob_deletes)

        monkeypatch.setattr(
            cmn.uuid, 'uuid4', lambda: uuid.UUID('deadbeef000000000000000000000000')
        )
        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(
            BigQueryToGCSOperator,
            'execute',
            lambda *a, **kw: pytest.fail('Extract must not run on stale explicit path'),
        )

        op = BigQueryToPostgresOperator(
            task_id='stale_guard',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            gcs_temp_path='tmp/stale.parquet',
        )
        with pytest.raises(ValueError, match='already contains existing objects'):
            op.execute({})
        assert ('staging-bkt', 'tmp/run_deadbeef/stale-000000000000.parquet') in store
        assert blob_deletes == []

    def test_implicit_staging_scopes_load_and_cleanup_to_owned_generations(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base = 'temp/bq_to_postgres/dag_a/owned_test/r1/map_-1/try_1'
        pre_obj = f'{base}/data-preexisting.parquet'
        generations: dict[str, int] = {pre_obj: 10}
        store: dict[tuple[str, str], bytes] = {('staging-bkt', pre_obj): b'old'}
        blob_deletes: list[tuple[str, int | None]] = []
        loaded_objects: list[str | list[str]] = []
        created_objects: list[str] = []

        gen_hook = _make_bp_gen_hook(store, generations, blob_deletes)

        def _fake_extract(self_ext: Any, ctx: Any) -> None:
            _ = ctx
            new_obj = (
                self_ext
                .destination_cloud_storage_uris[0]
                .removeprefix('gs://staging-bkt/')
                .replace('*', '000000000000')
            )
            created_objects.append(new_obj)
            generations[new_obj] = 20
            store[('staging-bkt', new_obj)] = b'new-bytes'

        def _fake_load(self_ld: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            loaded_objects.append(self_ld.object_name)
            return self_ld.target_table_name

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gen_hook)
        monkeypatch.setattr(BigQueryToGCSOperator, 'execute', _fake_extract)
        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fake_load)

        op = BigQueryToPostgresOperator(
            task_id='owned_test',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            cleanup_temp_files=True,
        )
        op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        assert len(created_objects) == 1
        assert loaded_objects == created_objects
        assert blob_deletes == [(created_objects[0], 20)]
        assert ('staging-bkt', pre_obj) in store

    def test_empty_before_snapshot_passes_recorded_manifest_and_cleans_with_generation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        generations: dict[str, int] = {}
        store: dict[tuple[str, str], bytes] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        loaded_objects: list[str | list[str]] = []
        created_shards: list[str] = []

        def _make_blob(b: str, o: str) -> Any:
            def _delete(*, if_generation_match: int | None = None) -> None:
                blob_deletes.append((o, if_generation_match))
                store.pop((b, o), None)

            return SimpleNamespace(generation=generations.get(o, 1), delete=_delete)

        gen_hook = SimpleNamespace(
            list=lambda bucket_name, prefix='': sorted(
                o for (b, o) in store if b == bucket_name and o.startswith(prefix)
            ),
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(
                    get_blob=lambda o: _make_blob(b, o) if (b, o) in store else None,
                    blob=lambda o: _make_blob(b, o),
                )
            ),
        )

        def _fake_extract(self_ext: Any, ctx: Any) -> None:
            _ = ctx
            pat = self_ext.destination_cloud_storage_uris[0].removeprefix(
                'gs://staging-bkt/'
            )
            s0 = pat.replace('*', '000000000000')
            s1 = pat.replace('*', '000000000001')
            created_shards.extend([s0, s1])
            generations[s0] = 101
            generations[s1] = 102
            store[('staging-bkt', s0)] = b'shard0'
            store[('staging-bkt', s1)] = b'shard1'

        def _fake_load(self_ld: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            loaded_objects.append(self_ld.object_name)
            foreign = created_shards[0].replace('000000000000', 'foreign')
            store[('staging-bkt', foreign)] = b'foreign'
            return self_ld.target_table_name

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gen_hook)
        monkeypatch.setattr(BigQueryToGCSOperator, 'execute', _fake_extract)
        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fake_load)

        op = BigQueryToPostgresOperator(
            task_id='manifest_test',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            cleanup_temp_files=True,
        )
        op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        s0, s1 = created_shards
        foreign = s0.replace('000000000000', 'foreign')
        assert loaded_objects == [[s0, s1]]
        assert blob_deletes == [(s0, 101), (s1, 102)]
        assert ('staging-bkt', foreign) in store

    def test_cleanup_gcs_owned_ignores_not_found_and_precondition_failed(self) -> None:
        blob_deletes: list[tuple[str, int | None]] = []

        def _err_blob(o: str) -> Any:
            def _del(**kw: Any) -> None:
                if o == 'missing':
                    raise NotFound('gone')
                if o == 'stale':
                    raise PreconditionFailed('gen mismatch')
                blob_deletes.append((o, kw.get('if_generation_match')))

            return SimpleNamespace(delete=_del)

        err_hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(blob=_err_blob)
            ),
            delete=lambda **kw: None,
        )
        cmn.cleanup_gcs_owned(
            cast('Any', err_hook),
            'staging-bkt',
            {'missing': 1, 'stale': 2, 'ok': 3},
        )
        assert blob_deletes == [('ok', 3)]

    def test_implicit_staging_collision_fails_closed_never_loads_partial_manifest(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base = 'temp/bq_to_postgres/dag_a/bump_test/r1/map_-1/try_1/run_deadbeef'
        pre_obj = f'{base}/data-000000000000.parquet'
        new_obj = f'{base}/data-000000000001.parquet'
        generations: dict[str, int] = {pre_obj: 1}
        store: dict[tuple[str, str], bytes] = {('staging-bkt', pre_obj): b'v1'}
        blob_deletes: list[tuple[str, int | None]] = []

        class _BumpGCSHook:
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

        bump_hook = _BumpGCSHook()

        monkeypatch.setattr(
            cmn.uuid, 'uuid4', lambda: uuid.UUID('deadbeef000000000000000000000000')
        )
        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: bump_hook)
        monkeypatch.setattr(
            BigQueryToGCSOperator,
            'execute',
            lambda *a, **kw: pytest.fail('Extract must not run on implicit collision'),
        )
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'execute',
            lambda *a, **kw: pytest.fail('Load must not run on implicit collision'),
        )

        op = BigQueryToPostgresOperator(
            task_id='bump_test',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            cleanup_temp_files=True,
        )
        with pytest.raises(ValueError, match='already contains existing objects'):
            op.execute(cast('Any', {'dag_id': 'dag_a', 'run_id': 'r1'}))

        assert blob_deletes == []
        assert ('staging-bkt', pre_obj) in store

        # _select_load_object must also fail closed when pre_existing overlaps/collides
        with pytest.raises(ValueError, match='colliding pre-existing objects'):
            BigQueryToPostgresOperator._select_load_object(
                'staging-bkt',
                f'{base}/data-*.parquet',
                {pre_obj: 1},
                {new_obj: 99},
            )

    def test_explicit_gcs_temp_path_isolates_run_nonce_and_overwrite_false(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        foreign_obj = 'tmp/logical/data-000000000000.parquet'
        store: dict[tuple[str, str], bytes] = {
            ('staging-bkt', foreign_obj): b'existing-foreign'
        }
        generations: dict[str, int] = {foreign_obj: 55}
        blob_deletes: list[tuple[str, int | None]] = []
        captured_sqls: list[str] = []
        loaded_objects: list[str | list[str]] = []
        gcs_hook = _make_bp_gen_hook(store, generations, blob_deletes)

        def _fake_job(self_job: BigQueryInsertJobOperator, ctx: Any) -> None:
            _ = ctx
            sql_q = self_job.configuration['query']['query']
            captured_sqls.append(sql_q)
            uri_part = sql_q.split("uri='gs://staging-bkt/", 1)[1].split("'", 1)[0]
            concrete = uri_part.replace('*', '000000000000')
            generations[concrete] = 60 + len(captured_sqls)
            store[('staging-bkt', concrete)] = b'parquet-data'

        def _fake_load(self_ld: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            loaded_objects.append(self_ld.object_name)
            return self_ld.target_table_name

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)
        monkeypatch.setattr(BigQueryInsertJobOperator, 'execute', _fake_job)
        monkeypatch.setattr(GCSToPostgresOperator, 'execute', _fake_load)

        op = BigQueryToPostgresOperator(
            task_id='explicit_nonce_test',
            sql='SELECT id FROM proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            gcs_temp_path='tmp/logical/data.parquet',
            cleanup_temp_files=True,
        )
        op.execute({'run_id': 'r1'})
        op.execute({'run_id': 'r1'})

        assert len(captured_sqls) == 2
        assert len(loaded_objects) == 2
        assert loaded_objects[0] != loaded_objects[1]
        for sql_text, obj_name in zip(captured_sqls, loaded_objects, strict=True):
            assert 'overwrite=false' in sql_text
            assert 'overwrite=true' not in sql_text
            assert re.search(
                r"uri='gs://staging-bkt/tmp/logical/run_[0-9a-f]{8}/data-\*\.parquet'",
                sql_text,
            )
            assert isinstance(obj_name, str)
            assert re.fullmatch(
                r'tmp/logical/run_[0-9a-f]{8}/data-000000000000\.parquet',
                obj_name,
            )
        assert blob_deletes == [(loaded_objects[0], 61), (loaded_objects[1], 62)]
        assert store == {('staging-bkt', foreign_obj): b'existing-foreign'}

    def test_location_propagation_explicit_and_from_hook(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sensor_calls: list[dict[str, Any]] = []
        schema_calls: list[dict[str, Any]] = []
        job_locs: list[str | None] = []
        extract_locs: list[str | None] = []
        gcs_hook = FakeGCSHook()

        monkeypatch.setattr(
            cmn,
            'run_source_sensor',
            lambda *a, **kw: sensor_calls.append(dict(kw)),
        )
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: schema_calls.append(dict(kw)) or ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        def _fake_job(self_job: BigQueryInsertJobOperator, ctx: Any) -> None:
            _ = ctx
            job_locs.append(self_job.location)
            sql_q = self_job.configuration['query']['query']
            uri_part = sql_q.split("uri='gs://staging-bkt/", 1)[1].split("'", 1)[0]
            gcs_hook.store[('staging-bkt', uri_part.replace('*', '000000000000'))] = (
                b'data'
            )

        def _fake_ext(self_ext: BigQueryToGCSOperator, ctx: Any) -> None:
            _ = ctx
            extract_locs.append(self_ext.location)
            uri_part = (
                self_ext
                .destination_cloud_storage_uris[0]
                .removeprefix('gs://staging-bkt/')
                .replace('*', '000000000000')
            )
            gcs_hook.store[('staging-bkt', uri_part)] = b'data'

        monkeypatch.setattr(BigQueryInsertJobOperator, 'execute', _fake_job)
        monkeypatch.setattr(BigQueryToGCSOperator, 'execute', _fake_ext)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'execute',
            lambda self_ld, ctx: self_ld.target_table_name,
        )

        op_explicit = BigQueryToPostgresOperator(
            task_id='explicit_loc',
            sql='SELECT id FROM proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            location='EU',
        )
        assert op_explicit.execute({'run_id': 'r1'}) == 'public.dst'
        assert sensor_calls[-1]['location'] == 'EU'
        assert schema_calls[-1]['location'] == 'EU'
        assert job_locs == ['EU']

        hook_kwargs: list[dict[str, Any]] = []
        monkeypatch.setattr(
            cmn,
            'BigQueryHook',
            lambda **kw: (
                hook_kwargs.append(kw)
                or FakeBigQueryHook(
                    gcp_conn_id=kw['gcp_conn_id'], location='europe-west1'
                )
            ),
        )
        op_conn = BigQueryToPostgresOperator(
            task_id='conn_loc',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
        )
        assert op_conn.execute({'run_id': 'r2'}) == 'public.dst'
        assert hook_kwargs == [
            {'gcp_conn_id': 'google_cloud_default', 'use_legacy_sql': False}
        ]
        assert sensor_calls[-1]['location'] == 'europe-west1'
        assert schema_calls[-1]['location'] == 'europe-west1'
        assert extract_locs == ['europe-west1']

    def test_renders_update_where_and_source_table_check_sql(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_checks: list[str | None] = []
        captured_update_where: list[str | None] = []
        gcs_hook = FakeGCSHook()

        monkeypatch.setattr(
            cmn,
            'run_source_sensor',
            lambda d, ctx, tid, cid, src, chk=None, **kw: captured_checks.append(chk),
        )
        monkeypatch.setattr(
            cmn,
            'inspect_bigquery_schema',
            lambda *a, **kw: ({'id': 'INT64'}, set()),
        )
        monkeypatch.setattr(cmn, 'GCSHook', lambda gcp_conn_id: gcs_hook)

        def _fake_ext(self_ext: BigQueryToGCSOperator, ctx: Any) -> None:
            _ = ctx
            uri_part = (
                self_ext
                .destination_cloud_storage_uris[0]
                .removeprefix('gs://staging-bkt/')
                .replace('*', '000000000000')
            )
            gcs_hook.store[('staging-bkt', uri_part)] = b'data'

        monkeypatch.setattr(BigQueryToGCSOperator, 'execute', _fake_ext)
        monkeypatch.setattr(
            GCSToPostgresOperator,
            'execute',
            lambda self_ld, ctx: (
                captured_update_where.append(self_ld.update_where)
                or self_ld.target_table_name
            ),
        )

        op = BigQueryToPostgresOperator(
            task_id='tmpl_fields',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='staging-bkt',
            replace=False,
            conflict_columns=['id'],
            update_where="EXCLUDED.dt >= '{{ ds }}'",
            source_table_check_sql="SELECT COUNT(*) > 0 FROM proj.ds.src WHERE dt = '{{ ds }}'",
        )
        op.render_template_fields({'ds': '2026-01-15'})
        assert op.execute({}) == 'public.dst'
        assert (
            captured_checks[0]
            == "SELECT COUNT(*) > 0 FROM proj.ds.src WHERE dt = '2026-01-15'"
        )
        assert captured_update_where == ["EXCLUDED.dt >= '2026-01-15'"]

    def test_inspect_bigquery_schema_dry_run_sets_legacy_sql_false_and_location(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook_calls: list[dict[str, Any]] = []
        client_calls: list[dict[str, Any]] = []
        fake_hook = FakeBigQueryHook(project_id='p1', location='US')
        orig_get_client = fake_hook.get_client

        def _get_client(
            project_id: str | None = None, location: str | None = None
        ) -> Any:
            client_calls.append({'project_id': project_id, 'location': location})
            return orig_get_client(project_id=project_id, location=location)

        monkeypatch.setattr(fake_hook, 'get_client', _get_client)
        monkeypatch.setattr(
            cmn,
            'BigQueryHook',
            lambda **kw: hook_calls.append(kw) or fake_hook,
        )

        cmn.inspect_bigquery_schema('gcp_conn', sql_query='SELECT 1', location='EU')
        assert hook_calls[-1] == {
            'gcp_conn_id': 'gcp_conn',
            'use_legacy_sql': False,
            'location': 'EU',
        }
        assert client_calls[-1] == {'project_id': 'p1', 'location': 'EU'}
        q_sql, q_cfg, q_loc = fake_hook.client.queries[-1]
        assert q_sql == 'SELECT 1'
        assert q_cfg.dry_run is True
        assert q_cfg.use_query_cache is False
        assert q_cfg.use_legacy_sql is False
        assert q_loc == 'EU'

        cmn.inspect_bigquery_schema('gcp_conn', sql_query='SELECT 2')
        assert hook_calls[-1] == {
            'gcp_conn_id': 'gcp_conn',
            'use_legacy_sql': False,
        }
        assert client_calls[-1] == {'project_id': 'p1', 'location': 'US'}
        assert fake_hook.client.queries[-1][2] == 'US'
