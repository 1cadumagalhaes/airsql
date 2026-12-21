"""Unit tests for BigQueryCopyTableOperator and BigQueryLoadRecordsOperator."""

from __future__ import annotations

from typing import Any

import pytest
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.definitions.xcom_arg import PlainXComArg
from google.cloud import bigquery

import airsql.transfers.bigquery_ops as bq_ops
from airsql.enums import PartitionType
from airsql.table import Table
from airsql.transfers.bigquery_ops import (
    BigQueryCopyTableOperator,
    BigQueryLoadRecordsOperator,
)
from tests.conftest import FakeBigQueryHook, FakeBQClient, FakeBQJob


class _OpsBQClient(FakeBQClient):
    """FakeBQClient extended to record copy_table, load_table_from_json, and load_table_from_uri."""

    def __init__(self, project: str = 'test-project') -> None:
        super().__init__(project=project)
        self.copies: list[tuple[list[str], str, Any, str | None]] = []
        self.json_loads: list[tuple[list[dict[str, Any]], str, Any, str | None]] = []
        self.uri_loads: list[tuple[list[str], str, Any, str | None]] = []

    def copy_table(
        self,
        sources: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        src_list = [sources] if isinstance(sources, str) else list(sources)
        self.copies.append((src_list, destination, job_config, location))
        return FakeBQJob()

    def load_table_from_json(
        self,
        json_rows: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        self.json_loads.append((list(json_rows), destination, job_config, location))
        return FakeBQJob()

    def load_table_from_uri(
        self,
        source_uris: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        uri_list = [source_uris] if isinstance(source_uris, str) else list(source_uris)
        self.uri_loads.append((uri_list, destination, job_config, location))
        return FakeBQJob()


def _patch_bq_hook(
    monkeypatch: pytest.MonkeyPatch,
    *,
    project_id: str = 'test-project',
    location: str = 'us-central1',
) -> _OpsBQClient:
    client = _OpsBQClient(project=project_id)
    hook = FakeBigQueryHook(project_id=project_id, location=location, client=client)
    monkeypatch.setattr(bq_ops, 'BigQueryHook', lambda **kw: hook)
    return client


class TestBigQueryCopyTableOperator:
    """Verify single/multi-source copy, dry_run, assets, and OpenLineage."""

    def test_single_source_qualifies_two_part_tables_and_copies(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch, project_id='default-proj', location='US')
        op = BigQueryCopyTableOperator(
            task_id='copy_one',
            source_tables='raw.events',
            destination_table='mart.events',
            gcp_conn_id='gcp_conn',
        )
        assert op.template_fields == ('source_table_ids', 'destination_table_id')
        assert op.source_table_ids == ['raw.events']
        assert op.destination_table_id == 'mart.events'

        result = op.execute({})
        assert result == 'default-proj.mart.events'
        assert len(client.copies) == 1
        sources, dst, cfg, loc = client.copies[0]
        assert sources == ['default-proj.raw.events']
        assert dst == 'default-proj.mart.events'
        assert isinstance(cfg, bigquery.CopyJobConfig)
        assert cfg.write_disposition == 'WRITE_TRUNCATE'
        assert cfg.create_disposition == 'CREATE_IF_NEEDED'
        assert loc == 'US'

    def test_multi_source_table_models_and_custom_dispositions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch)
        src1 = Table(conn_id='gcp_conn', table_name='p1.d1.s1', db_type='bigquery')
        dst_tbl = Table(
            conn_id='gcp_conn',
            table_name='d3.target',
            project='p3',
            db_type='bigquery',
        )
        op = BigQueryCopyTableOperator(
            task_id='copy_many',
            source_tables=[src1, 'p2.d2.s2'],
            destination_table=dst_tbl,
            gcp_conn_id='gcp_conn',
            write_disposition='WRITE_APPEND',
            create_disposition='CREATE_NEVER',
            location='EU',
        )
        result = op.execute({})
        assert result == 'p3.d3.target'
        sources, dst, cfg, loc = client.copies[0]
        assert sources == ['p1.d1.s1', 'p2.d2.s2']
        assert dst == 'p3.d3.target'
        assert cfg.write_disposition == 'WRITE_APPEND'
        assert cfg.create_disposition == 'CREATE_NEVER'
        assert loc == 'EU'

    def test_dry_run_skips_bigquery_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch)
        op = BigQueryCopyTableOperator(
            task_id='copy_dry',
            source_tables='p.d.s',
            destination_table='p.d.t',
            dry_run=True,
        )
        assert op.execute({}) == 'p.d.t'
        assert client.copies == []

    def test_assets_and_openlineage_hooks(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        src_tbl = Table(conn_id='gcp_conn', table_name='p1.d1.s1', db_type='bigquery')
        op = BigQueryCopyTableOperator(
            task_id='copy_assets',
            source_tables=[src_tbl, 'p2.d2.s2', 'p2.d2.s2'],
            destination_table='p3.d3.dst',
            gcp_conn_id='gcp_conn',
            emit_asset=True,
        )
        assert [a.uri for a in op.inlets] == [
            'airsql://database/gcp_conn/p1.d1.s1',
            'airsql://database/gcp_conn/p2.d2.s2',
        ]
        assert [a.uri for a in op.outlets] == ['airsql://database/gcp_conn/p3.d3.dst']

        captured: list[tuple[list[str], list[str]]] = []
        monkeypatch.setattr(
            bq_ops,
            'build_openlineage_facets',
            lambda ins, outs: (
                captured.append(([a.uri for a in ins], [a.uri for a in outs]))
                or {'mock': True}
            ),
        )
        assert op.get_openlineage_facets_on_start() == {'mock': True}
        assert op.get_openlineage_facets_on_complete() == {'mock': True}
        assert len(captured) == 2

        no_emit = BigQueryCopyTableOperator(
            task_id='copy_no_asset',
            source_tables='p1.d1.s1',
            destination_table='p3.d3.dst',
            emit_asset=False,
        )
        assert no_emit.inlets == []
        assert no_emit.outlets == []

    def test_validation_errors(self) -> None:
        with pytest.raises(ValueError, match='empty'):
            BigQueryCopyTableOperator(
                task_id='bad_empty', source_tables=[], destination_table='p.d.t'
            )
        with pytest.raises(ValueError, match='write_disposition'):
            BigQueryCopyTableOperator(
                task_id='bad_wd',
                source_tables='p.d.s',
                destination_table='p.d.t',
                write_disposition='BAD',
            )

    def test_inherits_conn_id_and_location_from_table_with_overrides(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook_calls: list[dict[str, Any]] = []
        client_calls: list[dict[str, Any]] = []
        client = _OpsBQClient(project='p-default')
        hook = FakeBigQueryHook(project_id='p-default', location='US', client=client)
        orig_get_client = hook.get_client

        def _get_client(
            project_id: str | None = None, location: str | None = None
        ) -> Any:
            client_calls.append({'project_id': project_id, 'location': location})
            return orig_get_client(project_id=project_id, location=location)

        monkeypatch.setattr(hook, 'get_client', _get_client)
        monkeypatch.setattr(
            bq_ops, 'BigQueryHook', lambda **kw: hook_calls.append(kw) or hook
        )

        src_eu = Table(
            conn_id='bq_src',
            table_name='p1.d1.s1',
            location='EU',
            db_type='bigquery',
        )
        dst_tbl = Table(
            conn_id='bq_dst',
            table_name='p2.d2.t2',
            location='europe-west1',
            db_type='bigquery',
        )

        # Inherits conn_id and location from destination Table
        op_dst = BigQueryCopyTableOperator(
            task_id='inherit_dst',
            source_tables=src_eu,
            destination_table=dst_tbl,
        )
        assert op_dst.gcp_conn_id == 'bq_dst'
        assert op_dst.location == 'europe-west1'
        assert [a.uri for a in op_dst.outlets] == ['airsql://database/bq_dst/p2.d2.t2']
        op_dst.execute({})
        assert hook_calls[-1] == {
            'gcp_conn_id': 'bq_dst',
            'use_legacy_sql': False,
            'location': 'europe-west1',
        }
        assert client_calls[-1] == {'project_id': None, 'location': 'europe-west1'}
        assert client.copies[-1][3] == 'europe-west1'

        # String destination inherits conn_id and unique location from source Table
        op_src = BigQueryCopyTableOperator(
            task_id='inherit_src',
            source_tables=[src_eu, 'p1.d1.s2'],
            destination_table='p2.d2.t3',
        )
        assert op_src.gcp_conn_id == 'bq_src'
        assert op_src.location == 'EU'
        op_src.execute({})
        assert client.copies[-1][3] == 'EU'

        # Conflicting source Table locations fall back to hook.location
        src_us = Table(
            conn_id='bq_other',
            table_name='p1.d1.s3',
            location='US',
            db_type='bigquery',
        )
        op_mixed = BigQueryCopyTableOperator(
            task_id='mixed_locs',
            source_tables=[src_eu, src_us],
            destination_table='p2.d2.t4',
        )
        assert op_mixed.location is None
        with caplog.at_level('WARNING'):
            BigQueryCopyTableOperator(
                task_id='mixed_locs_warn',
                source_tables=[src_eu, src_us],
                destination_table='p2.d2.t4',
            )
        assert 'Conflicting source_tables locations' in caplog.text
        op_mixed.execute({})
        assert hook_calls[-1] == {
            'gcp_conn_id': 'bq_src',
            'use_legacy_sql': False,
        }
        assert client.copies[-1][3] == 'US'

        # Explicit gcp_conn_id and location override Table metadata
        op_ovr = BigQueryCopyTableOperator(
            task_id='override_meta',
            source_tables=src_eu,
            destination_table=dst_tbl,
            gcp_conn_id='bq_override',
            location='asia-east1',
        )
        assert op_ovr.gcp_conn_id == 'bq_override'
        assert op_ovr.location == 'asia-east1'
        assert [a.uri for a in op_ovr.outlets] == ['airsql://database/bq_dst/p2.d2.t2']
        op_ovr.execute({})
        assert hook_calls[-1] == {
            'gcp_conn_id': 'bq_override',
            'use_legacy_sql': False,
            'location': 'asia-east1',
        }


class TestBigQueryLoadRecordsOperator:
    """Verify JSON record loads, empty records, GCS URI loads, configs, and validation."""

    def test_loads_json_records_with_schema_partition_and_cluster(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch, project_id='my-proj', location='us-east1')
        dst = Table(
            conn_id='gcp_conn', table_name='analytics.events', db_type='bigquery'
        )
        records = [
            {'id': 1, 'event_date': '2026-01-01', 'tenant_id': 't1'},
            {'id': 2, 'event_date': '2026-01-02', 'tenant_id': 't2'},
        ]
        op = BigQueryLoadRecordsOperator(
            task_id='load_json',
            destination_table=dst,
            records=records,
            gcp_conn_id='gcp_conn',
            write_disposition='WRITE_APPEND',
            create_disposition='CREATE_IF_NEEDED',
            schema_fields=[
                {'name': 'id', 'type': 'INT64', 'mode': 'REQUIRED'},
                {'name': 'event_date', 'type': 'DATE'},
                {'name': 'tenant_id', 'type': 'STRING'},
            ],
            partition_by='event_date',
            partition_type='DAY',
            cluster_fields=['tenant_id'],
        )
        assert op.template_fields == ('destination_table_id', 'records', 'source_uris')
        assert [a.uri for a in op.outlets] == [
            'airsql://database/gcp_conn/analytics.events'
        ]
        assert op.inlets == []

        result = op.execute({})
        assert result == 'my-proj.analytics.events'
        assert len(client.json_loads) == 1
        loaded_rows, target, cfg, loc = client.json_loads[0]
        assert loaded_rows == records
        assert target == 'my-proj.analytics.events'
        assert loc == 'us-east1'
        assert isinstance(cfg, bigquery.LoadJobConfig)
        assert cfg.source_format == 'NEWLINE_DELIMITED_JSON'
        assert cfg.write_disposition == 'WRITE_APPEND'
        assert [f.name for f in cfg.schema] == ['id', 'event_date', 'tenant_id']
        assert cfg.time_partitioning.field == 'event_date'
        assert cfg.time_partitioning.type_ == 'DAY'
        assert cfg.clustering_fields == ['tenant_id']

    def test_empty_records_skips_bigquery_load(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch)
        op = BigQueryLoadRecordsOperator(
            task_id='load_empty',
            destination_table='p.d.t',
            records=[],
        )
        assert op.execute({}) == 'p.d.t'
        assert client.json_loads == []

    def test_loads_from_gcs_uris_and_sets_inlet_outlets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch)
        uris = ['gs://raw-bucket/part-000.parquet', 'gs://raw-bucket/part-001.parquet']
        op = BigQueryLoadRecordsOperator(
            task_id='load_uris',
            destination_table='p.d.tbl',
            source_uris=uris,
            source_format='PARQUET',
            gcp_conn_id='gcp_conn',
            location='EU',
        )
        assert [a.uri for a in op.inlets] == uris
        assert [a.uri for a in op.outlets] == ['airsql://database/gcp_conn/p.d.tbl']

        result = op.execute({})
        assert result == 'p.d.tbl'
        assert len(client.uri_loads) == 1
        loaded_uris, target, cfg, loc = client.uri_loads[0]
        assert loaded_uris == uris
        assert target == 'p.d.tbl'
        assert cfg.source_format == 'PARQUET'
        assert loc == 'EU'

    def test_dry_run_skips_bigquery_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch)
        op = BigQueryLoadRecordsOperator(
            task_id='load_dry',
            destination_table='p.d.t',
            records=[{'id': 1}],
            dry_run=True,
        )
        assert op.execute({}) == 'p.d.t'
        assert client.json_loads == []
        assert client.uri_loads == []

    def test_mutual_exclusivity_and_validation(self) -> None:
        with pytest.raises(ValueError, match='exactly one'):
            BigQueryLoadRecordsOperator(task_id='neither', destination_table='p.d.t')

        with pytest.raises(ValueError, match='exactly one'):
            BigQueryLoadRecordsOperator(
                task_id='empty_uris', destination_table='p.d.t', source_uris=[]
            )

        with pytest.raises(ValueError, match='exactly one'):
            BigQueryLoadRecordsOperator(
                task_id='both',
                destination_table='p.d.t',
                records=[],
                source_uris=['gs://b/o.jsonl'],
            )

        bad_uri: Any = 'gs://b/o.jsonl'
        with pytest.raises(TypeError, match='sequence'):
            BigQueryLoadRecordsOperator(
                task_id='str_uri',
                destination_table='p.d.t',
                source_uris=bad_uri,
            )

        with pytest.raises(ValueError, match='partition_type'):
            BigQueryLoadRecordsOperator(
                task_id='bad_part',
                destination_table='p.d.t',
                records=[{'a': 1}],
                partition_by='dt',
                partition_type='WEEK',
            )

        with pytest.raises(ValueError, match='cluster_fields'):
            BigQueryLoadRecordsOperator(
                task_id='bad_cluster',
                destination_table='p.d.t',
                records=[{'a': 1}],
                cluster_fields=[''],
            )

    def test_openlineage_and_emit_asset_false(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        op = BigQueryLoadRecordsOperator(
            task_id='ol_test',
            destination_table='p.d.t',
            source_uris=['gs://b/file.json'],
            emit_asset=False,
        )
        assert op.inlets == []
        assert op.outlets == []
        monkeypatch.setattr(bq_ops, 'build_openlineage_facets', lambda i, o: (i, o))
        assert op.get_openlineage_facets_on_start() == ([], [])
        assert op.get_openlineage_facets_on_complete() == ([], [])

    def test_accepts_plain_xcom_arg_and_validates_at_runtime(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch, project_id='my-proj')
        with DAG('test_xcom_dag', schedule=None):
            upstream = BaseOperator(task_id='produce_records')
            xcom_arg = upstream.output
            assert isinstance(xcom_arg, PlainXComArg)
            op = BigQueryLoadRecordsOperator(
                task_id='load_xcom',
                destination_table='ds.tbl',
                records=xcom_arg,
            )

        assert op.records is xcom_arg
        with pytest.raises(TypeError, match='sequence of mappings'):
            op.execute({})

        op.records = [{'id': 1, 'name': 'alice'}]
        assert op.execute({}) == 'my-proj.ds.tbl'
        assert len(client.json_loads) == 1
        assert client.json_loads[0][0] == [{'id': 1, 'name': 'alice'}]

    def test_renders_templated_records_and_validates_runtime_elements(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _patch_bq_hook(monkeypatch, project_id='my-proj')
        with DAG('test_tmpl_dag', schedule=None, render_template_as_native_obj=True):
            op = BigQueryLoadRecordsOperator(
                task_id='load_tmpl',
                destination_table='ds.tbl',
                records='{{ params.rows }}',
            )

        assert op.records == '{{ params.rows }}'
        with pytest.raises(TypeError, match='sequence of mappings'):
            op.execute({})

        op.render_template_fields({'params': {'rows': [{'id': 7}]}})
        assert op.execute({}) == 'my-proj.ds.tbl'
        assert client.json_loads[0][0] == [{'id': 7}]

        bad_records: Any = ['not-a-mapping']
        op.records = bad_records
        with pytest.raises(TypeError, match='mapping'):
            op.execute({})

    def test_inherits_table_metadata_and_allows_explicit_overrides(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook_calls: list[dict[str, Any]] = []
        client_calls: list[dict[str, Any]] = []
        client = _OpsBQClient(project='my-proj')
        hook = FakeBigQueryHook(project_id='my-proj', location='US', client=client)
        orig_get_client = hook.get_client

        def _get_client(
            project_id: str | None = None, location: str | None = None
        ) -> Any:
            client_calls.append({'project_id': project_id, 'location': location})
            return orig_get_client(project_id=project_id, location=location)

        monkeypatch.setattr(hook, 'get_client', _get_client)
        monkeypatch.setattr(
            bq_ops, 'BigQueryHook', lambda **kw: hook_calls.append(kw) or hook
        )

        dst = Table(
            conn_id='bq_team',
            table_name='analytics.events',
            db_type='bigquery',
            location='EU',
            schema_fields=[
                {'name': 'id', 'type': 'INT64', 'mode': 'REQUIRED'},
                {'name': 'ts', 'type': 'TIMESTAMP'},
            ],
            partition_by='ts',
            partition_type=PartitionType.HOUR,
            cluster_by=['id'],
        )
        op = BigQueryLoadRecordsOperator(
            task_id='inherit_load',
            destination_table=dst,
            records=[{'id': 1, 'ts': '2026-01-01T00:00:00Z'}],
        )
        assert op.gcp_conn_id == 'bq_team'
        assert op.location == 'EU'
        assert op.partition_by == 'ts'
        assert op.partition_type == 'HOUR'
        assert op.cluster_fields == ['id']
        assert [a.uri for a in op.outlets] == [
            'airsql://database/bq_team/analytics.events'
        ]

        op.execute({})
        assert hook_calls[-1] == {
            'gcp_conn_id': 'bq_team',
            'use_legacy_sql': False,
            'location': 'EU',
        }
        assert client_calls[-1] == {'project_id': None, 'location': 'EU'}
        _, _, cfg, loc = client.json_loads[-1]
        assert loc == 'EU'
        assert [f.name for f in cfg.schema] == ['id', 'ts']
        assert cfg.time_partitioning.field == 'ts'
        assert cfg.time_partitioning.type_ == 'HOUR'
        assert cfg.clustering_fields == ['id']

        op_ovr = BigQueryLoadRecordsOperator(
            task_id='override_load',
            destination_table=dst,
            records=[{'id': 2, 'ts': '2026-01-01T01:00:00Z'}],
            gcp_conn_id='bq_override',
            location='US',
            schema_fields=[{'name': 'id', 'type': 'INT64'}],
            partition_by='other_ts',
            partition_type='DAY',
            cluster_fields=[],
        )
        assert op_ovr.gcp_conn_id == 'bq_override'
        assert op_ovr.location == 'US'
        assert op_ovr.partition_by == 'other_ts'
        assert op_ovr.partition_type == 'DAY'
        assert op_ovr.cluster_fields is None
        assert [a.uri for a in op_ovr.outlets] == [
            'airsql://database/bq_team/analytics.events'
        ]
        op_ovr.execute({})
        assert hook_calls[-1] == {
            'gcp_conn_id': 'bq_override',
            'use_legacy_sql': False,
            'location': 'US',
        }
        _, _, ovr_cfg, ovr_loc = client.json_loads[-1]
        assert ovr_loc == 'US'
        assert [f.name for f in ovr_cfg.schema] == ['id']
        assert ovr_cfg.time_partitioning.field == 'other_ts'
        assert ovr_cfg.time_partitioning.type_ == 'DAY'
        assert ovr_cfg.clustering_fields is None
