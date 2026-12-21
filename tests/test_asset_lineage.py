"""Comprehensive tests for Issue #23 deterministic asset lineage and OpenLineage."""

from __future__ import annotations

import subprocess
import sys
from types import SimpleNamespace
from typing import Any, cast

import pandas as pd
import pytest
from airflow.sdk import DAG, Asset
from airflow.sdk.bases.hook import BaseHook

import airsql._lineage as lineage_mod
from airsql._extras import MissingExtraError
from airsql._lineage import (
    _parse_asset_uri,
    build_column_lineage_facet,
    build_openlineage_facets,
    build_openlineage_facets_from_sql,
    is_transient_staging_uri,
)
from airsql.analysis import StagingSourceMapping, trace_staged_column_lineage
from airsql.decorators import sql
from airsql.operators import (
    DataFrameToTableOperator,
    SQLCheckOperator,
    SQLToTableOperator,
    _SQLExportOperator,
    _SQLLoadOperator,
    collect_inlet_assets,
)
from airsql.table import Table, build_asset_uri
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


class _FakeSchemaField:
    def __init__(self, name: str, type: str) -> None:
        self.name = name
        self.type = type


class _FakeSchemaDatasetFacet:
    def __init__(self, fields: list[_FakeSchemaField]) -> None:
        self.fields = fields


class _FakeDataset:
    def __init__(
        self,
        namespace: str,
        name: str,
        facets: dict[str, Any] | None = None,
    ) -> None:
        self.namespace = namespace
        self.name = name
        self.facets = facets or {}


class _FakeOperatorLineage:
    def __init__(
        self,
        inputs: list[_FakeDataset],
        outputs: list[_FakeDataset],
    ) -> None:
        self.inputs = inputs
        self.outputs = outputs


def _fake_ol_deps() -> tuple[Any, Any, Any, Any]:
    return (
        _FakeDataset,
        _FakeOperatorLineage,
        _FakeSchemaDatasetFacet,
        _FakeSchemaField,
    )


def _schema_dict(dataset: _FakeDataset) -> dict[str, str]:
    facet = dataset.facets.get('schema')
    if facet is None:
        return {}
    return {field.name: field.type for field in facet.fields}


def _asset_uris(assets: Any) -> list[str]:
    return [a.uri for a in (assets or ()) if hasattr(a, 'uri')]


def _build_decorated_op(decorator: Any, dag_id: str) -> Any:
    def _task_fn() -> str:
        return 'SELECT 1'

    _task_fn.__name__ = dag_id
    with DAG(dag_id=dag_id, schedule=None):
        task_arg = decorator(_task_fn)()
    return task_arg.operator


class TestDeterministicAssetURIs:
    """Verify Asset URI generation is pure, canonical, and connection-isolated."""

    def test_get_asset_uri_and_as_asset_avoid_connection_lookup(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _boom(cls: Any, conn_id: str) -> Any:
            raise AssertionError(f'must never be called for {conn_id}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
        tbl = Table(conn_id='custom_wh', table_name='analytics.orders')

        assert tbl.get_asset_uri() == 'airsql://database/custom_wh/analytics.orders'
        assert tbl.as_asset() == Asset(
            uri='airsql://database/custom_wh/analytics.orders'
        )

    @pytest.mark.parametrize(
        'conn_id',
        ['pg_like_bq', 'bq_prod', 'mysql_wh', 'warehouse'],
    )
    @pytest.mark.parametrize('db_type', [None, 'postgres', 'bigquery'])
    def test_no_conn_id_substring_guessing(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_id: str,
        db_type: Any,
    ) -> None:
        def _boom(cls: Any, cid: str) -> Any:
            raise AssertionError(f'must never be called for {cid}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
        tbl = Table(conn_id=conn_id, table_name='analytics.orders', db_type=db_type)
        expected = f'airsql://database/{conn_id}/analytics.orders'

        assert tbl.get_asset_uri() == expected
        assert tbl.as_asset().uri == expected

    def test_bigquery_project_normalization_and_postgres_override(self) -> None:
        two_part = Table(conn_id='bq', table_name='ds.tbl', project='p1')
        assert two_part.get_asset_uri() == 'airsql://database/bq/p1.ds.tbl'
        assert (
            two_part.get_asset_uri(dialect='bigquery')
            == 'airsql://database/bq/p1.ds.tbl'
        )

        # Table.project is documented as a BigQuery project override:
        # 3-part names replace the leading project instead of double-prepending.
        three_part = Table(conn_id='bq', table_name='p1.ds.tbl', project='p2')
        assert three_part.get_asset_uri() == 'airsql://database/bq/p2.ds.tbl'
        assert 'p2.p1.ds.tbl' not in three_part.get_asset_uri()

        assert (
            build_asset_uri('postgres', 'pg', 'public.tbl', project='ignored')
            == 'airsql://database/pg/public.tbl'
        )
        pg_tbl = Table(conn_id='pg', table_name='public.tbl', project='ignored')
        assert (
            pg_tbl.get_asset_uri(dialect='postgres')
            == 'airsql://database/pg/public.tbl'
        )

    def test_connection_isolation_for_identical_table_names(self) -> None:
        primary = Table(conn_id='pg_primary', table_name='public.orders')
        analytics = Table(conn_id='pg_analytics', table_name='public.orders')

        assert primary.get_asset_uri() != analytics.get_asset_uri()
        assert primary.as_asset() != analytics.as_asset()
        assert primary.get_asset_uri() == 'airsql://database/pg_primary/public.orders'
        assert (
            analytics.get_asset_uri() == 'airsql://database/pg_analytics/public.orders'
        )


class TestCrossOperatorURIParityAndEmitAsset:
    """Verify canonical URI parity and emit_asset behavior across operators."""

    def test_decorator_uri_parity_postgres_and_bigquery(self) -> None:
        pg_src = Table(conn_id='pg_wh', table_name='public.orders', db_type='postgres')
        pg_dst = Table(
            conn_id='pg_wh', table_name='public.orders_out', db_type='postgres'
        )
        bq_dst = Table(
            conn_id='bq_wh',
            table_name='ds.orders_out',
            project='proj',
            db_type='bigquery',
        )
        expected_pg_src = 'airsql://database/pg_wh/public.orders'
        expected_pg_dst = 'airsql://database/pg_wh/public.orders_out'
        expected_bq_dst = 'airsql://database/bq_wh/proj.ds.orders_out'

        assert pg_src.as_asset().uri == expected_pg_src

        # Decorators (note: DDL decorator is @sql.ddl; there is no @sql.create).
        dec_ops = [
            _build_decorated_op(
                sql.append(output_table=pg_dst, source_table=pg_src),
                'parity_append',
            ),
            _build_decorated_op(
                sql.replace(output_table=pg_dst, sources={'src': pg_src}),
                'parity_replace',
            ),
            _build_decorated_op(
                sql.merge(
                    output_table=pg_dst,
                    conflict_columns=['id'],
                    source_table=pg_src,
                ),
                'parity_merge',
            ),
            _build_decorated_op(
                sql.ddl(output_table=pg_dst, source_table=pg_src),
                'parity_ddl',
            ),
        ]
        for op in dec_ops:
            assert _asset_uris(op.inlets) == [expected_pg_src]
            assert _asset_uris(op.outlets) == [expected_pg_dst]

        df_dec_op = _build_decorated_op(
            sql.dataframe(source_conn='pg_wh', source_table=pg_src),
            'parity_dataframe',
        )
        assert _asset_uris(df_dec_op.inlets) == [expected_pg_src]

        export_dec_op = _build_decorated_op(
            sql.export(path='gs://bkt/orders.parquet', source_table=pg_src),
            'parity_export',
        )
        assert _asset_uris(export_dec_op.inlets) == [expected_pg_src]

        load_dec_op = _build_decorated_op(
            sql.load(output_table=bq_dst, path='gs://bkt/orders.parquet'),
            'parity_load',
        )
        assert _asset_uris(load_dec_op.outlets) == [expected_bq_dst]

    def test_operator_and_transfer_uri_parity_postgres_and_bigquery(self) -> None:
        pg_dst = Table(
            conn_id='pg_wh', table_name='public.orders_out', db_type='postgres'
        )
        bq_src = Table(
            conn_id='bq_wh',
            table_name='ds.orders',
            project='proj',
            db_type='bigquery',
        )
        bq_dst = Table(
            conn_id='bq_wh',
            table_name='ds.orders_out',
            project='proj',
            db_type='bigquery',
        )
        expected_pg_src = 'airsql://database/pg_wh/public.orders'
        expected_pg_dst = 'airsql://database/pg_wh/public.orders_out'
        expected_bq_src = 'airsql://database/bq_wh/proj.ds.orders'
        expected_bq_dst = 'airsql://database/bq_wh/proj.ds.orders_out'

        assert bq_src.as_asset().uri == expected_bq_src

        # Direct SQL / DataFrame operators.
        sql_op = SQLToTableOperator(
            task_id='sql_to_table',
            sql='SELECT 1',
            output_table=bq_dst,
            source_table=bq_src,
        )
        assert _asset_uris(sql_op.inlets) == [expected_bq_src]
        assert _asset_uris(sql_op.outlets) == [expected_bq_dst]

        df_op = DataFrameToTableOperator(
            task_id='df_to_table',
            dataframe=pd.DataFrame({'id': [1]}),
            output_table=pg_dst,
        )
        assert _asset_uris(df_op.outlets) == [expected_pg_dst]

        chk_op = SQLCheckOperator(
            task_id='sql_check',
            sql='SELECT 1',
            source_conn='pg_wh',
            source_table=Table(
                conn_id='pg_wh', table_name='public.orders', db_type='postgres'
            ),
        )
        assert _asset_uris(chk_op.inlets) == [expected_pg_src]

        load_op = _SQLLoadOperator(
            task_id='sql_load',
            output_table=pg_dst,
            path='gs://bkt/in.parquet',
        )
        assert _asset_uris(load_op.outlets) == [expected_pg_dst]

        export_op = _SQLExportOperator(
            task_id='sql_export',
            sql='SELECT 1',
            path='gs://bkt/out.parquet',
            source_table=bq_src,
        )
        assert _asset_uris(export_op.inlets) == [expected_bq_src]

        # Transfer operators.
        gcs_pg = GCSToPostgresOperator(
            task_id='gcs_pg',
            target_table_name='public.orders_out',
            bucket_name='bkt',
            object_name='orders.parquet',
            postgres_conn_id='pg_wh',
        )
        assert _asset_uris(gcs_pg.outlets) == [expected_pg_dst]

        pg_gcs = PostgresToGCSOperator(
            task_id='pg_gcs',
            postgres_conn_id='pg_wh',
            bucket_name='bkt',
            object_name='orders.parquet',
            source_table='public.orders',
        )
        assert _asset_uris(pg_gcs.inlets) == [expected_pg_src]

        bq_pg = BigQueryToPostgresOperator(
            task_id='bq_pg',
            source_project_dataset_table='proj.ds.orders',
            postgres_conn_id='pg_wh',
            destination_table='public.orders_out',
            gcp_conn_id='bq_wh',
            gcs_bucket='bkt',
        )
        assert _asset_uris(bq_pg.inlets) == [expected_bq_src]
        assert _asset_uris(bq_pg.outlets) == [expected_pg_dst]

        pg_bq = PostgresToBigQueryOperator(
            task_id='pg_bq',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.orders',
            destination_project_dataset_table='proj.ds.orders_out',
            gcp_conn_id='bq_wh',
            gcs_bucket='bkt',
        )
        assert _asset_uris(pg_bq.inlets) == [expected_pg_src]
        assert _asset_uris(pg_bq.outlets) == [expected_bq_dst]

        bq_copy = BigQueryCopyTableOperator(
            task_id='bq_copy',
            source_tables=bq_src,
            destination_table=bq_dst,
            gcp_conn_id='bq_wh',
        )
        assert _asset_uris(bq_copy.inlets) == [expected_bq_src]
        assert _asset_uris(bq_copy.outlets) == [expected_bq_dst]

        bq_load = BigQueryLoadRecordsOperator(
            task_id='bq_load',
            destination_table=bq_dst,
            records=[{'id': 1}],
            gcp_conn_id='bq_wh',
        )
        assert _asset_uris(bq_load.outlets) == [expected_bq_dst]

        multi = MultiTransferOperator(
            task_id='multi',
            transfers=[
                {
                    'direction': 'bigquery_to_postgres',
                    'source_project_dataset_table': 'proj.ds.orders',
                    'postgres_conn_id': 'pg_wh',
                    'destination_table': 'public.orders_out',
                    'gcp_conn_id': 'bq_wh',
                    'gcs_bucket': 'bkt',
                }
            ],
        )
        assert _asset_uris(multi.inlets) == [expected_bq_src]
        assert _asset_uris(multi.outlets) == [expected_pg_dst]

        watcher = MultiTransferWatcherSensor(
            task_id='watcher',
            producer_task_id='multi',
            item_id='item_0',
            item_index=0,
            direction='bigquery_to_postgres',
            item_config={
                'source_project_dataset_table': 'proj.ds.orders',
                'postgres_conn_id': 'pg_wh',
                'destination_table': 'public.orders_out',
                'gcp_conn_id': 'bq_wh',
                'gcs_bucket': 'bkt',
            },
            deferrable=False,
        )
        assert _asset_uris(watcher.inlets) == [expected_bq_src]
        assert _asset_uris(watcher.outlets) == [expected_pg_dst]

    def test_emit_asset_false_omits_auto_assets_and_preserves_explicit(self) -> None:
        user_in = [Asset(uri='airsql://database/u_in/public.keep_in')]
        user_out = [Asset(uri='airsql://database/u_out/public.keep_out')]

        def _make_all(emit: bool, **extra: Any) -> list[Any]:
            return [
                GCSToPostgresOperator(
                    task_id='gcs_pg',
                    target_table_name='public.dst',
                    bucket_name='bkt',
                    object_name='file.parquet',
                    postgres_conn_id='pg_wh',
                    emit_asset=emit,
                    **extra,
                ),
                PostgresToGCSOperator(
                    task_id='pg_gcs',
                    postgres_conn_id='pg_wh',
                    bucket_name='bkt',
                    object_name='file.parquet',
                    source_table='public.src',
                    emit_asset=emit,
                    **extra,
                ),
                BigQueryToPostgresOperator(
                    task_id='bq_pg',
                    source_project_dataset_table='proj.ds.src',
                    postgres_conn_id='pg_wh',
                    destination_table='public.dst',
                    gcp_conn_id='bq_wh',
                    gcs_bucket='bkt',
                    emit_asset=emit,
                    **extra,
                ),
                PostgresToBigQueryOperator(
                    task_id='pg_bq',
                    postgres_conn_id='pg_wh',
                    source_project_dataset_table='public.src',
                    destination_project_dataset_table='proj.ds.dst',
                    gcp_conn_id='bq_wh',
                    gcs_bucket='bkt',
                    emit_asset=emit,
                    **extra,
                ),
                BigQueryCopyTableOperator(
                    task_id='bq_copy',
                    source_tables='proj.ds.src',
                    destination_table='proj.ds.dst',
                    gcp_conn_id='bq_wh',
                    emit_asset=emit,
                    **extra,
                ),
                BigQueryLoadRecordsOperator(
                    task_id='bq_load',
                    destination_table='proj.ds.dst',
                    records=[{'id': 1}],
                    gcp_conn_id='bq_wh',
                    emit_asset=emit,
                    **extra,
                ),
                MultiTransferOperator(
                    task_id='multi',
                    transfers=[
                        {
                            'direction': 'gcs_to_postgres',
                            'target_table_name': 'public.dst',
                            'bucket_name': 'bkt',
                            'object_name': 'file.parquet',
                            'postgres_conn_id': 'pg_wh',
                        }
                    ],
                    emit_asset=emit,
                    **extra,
                ),
                MultiTransferWatcherSensor(
                    task_id='watcher',
                    producer_task_id='multi',
                    item_id='item_0',
                    item_index=0,
                    direction='gcs_to_postgres',
                    item_config={
                        'target_table_name': 'public.dst',
                        'bucket_name': 'bkt',
                        'object_name': 'file.parquet',
                        'postgres_conn_id': 'pg_wh',
                    },
                    emit_asset=emit,
                    deferrable=False,
                    **extra,
                ),
            ]

        for op in _make_all(False):
            assert list(op.inlets or ()) == [], type(op).__name__
            assert list(op.outlets or ()) == [], type(op).__name__

        for op in _make_all(False, inlets=user_in, outlets=user_out):
            assert _asset_uris(op.inlets) == _asset_uris(user_in), type(op).__name__
            assert _asset_uris(op.outlets) == _asset_uris(user_out), type(op).__name__

    def test_dataframe_to_table_auto_outlets_and_explicit_override(self) -> None:
        dst = Table(conn_id='pg_wh', table_name='public.df_dst')
        custom = [Asset(uri='airsql://database/pg_wh/public.custom_out')]

        auto_op = DataFrameToTableOperator(
            task_id='df_auto',
            dataframe=pd.DataFrame({'a': [1]}),
            output_table=dst,
        )
        assert auto_op.outlets == [dst.as_asset()]

        explicit_op = DataFrameToTableOperator(
            task_id='df_explicit',
            dataframe=pd.DataFrame({'a': [1]}),
            output_table=dst,
            outlets=custom,
        )
        assert explicit_op.outlets == custom


class TestTransientStagingFiltering:
    """Verify transient staging URI detection and filtering across APIs."""

    @pytest.mark.parametrize(
        ('uri', 'expected'),
        [
            ('airsql://database/pg/public._airsql_xstg_123', True),
            ('airsql://database/pg/public._airsql_xjoin_abc', True),
            ('airsql://postgres/pg/public._airsql_xstg_tmp', True),
            ('airsql://bigquery/bq/proj.ds._airsql_xjoin_tmp', True),
            ('airsql://database/pg/public.orders', False),
            ('airsql://postgres/pg/public.users', False),
            ('airsql://bigquery/bq/proj.ds.events', False),
            ('gs://bucket/path/orders.parquet', False),
        ],
    )
    def test_is_transient_staging_uri(self, uri: str, expected: bool) -> None:
        assert is_transient_staging_uri(uri) is expected

    def test_collect_inlet_assets_filters_transient_tables(self) -> None:
        keep = Table(conn_id='pg', table_name='public.orders')
        stg = Table(conn_id='pg', table_name='public._airsql_xstg_42')
        xjoin = Table(conn_id='bq', table_name='ds._airsql_xjoin_99', project='p')

        assets = collect_inlet_assets([keep, stg, xjoin, keep])
        assert assets == [keep.as_asset()]

    def test_build_openlineage_facets_filters_transient_and_deduplicates(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', _fake_ol_deps)
        a1 = Asset(uri='airsql://database/pg/public.first')
        a2 = Asset(uri='airsql://database/pg/public.second')
        stg = Asset(uri='airsql://database/pg/public._airsql_xstg_1')
        xjoin = Asset(uri='airsql://bigquery/bq/p.ds._airsql_xjoin_2')

        lineage = cast(
            '_FakeOperatorLineage',
            build_openlineage_facets(
                [a1, stg, a2, a1, xjoin], [xjoin, a2, stg, a1, a2]
            ),
        )
        assert [d.name for d in lineage.inputs] == ['public.first', 'public.second']
        assert [d.name for d in lineage.outputs] == ['public.second', 'public.first']

    @pytest.mark.parametrize('op_kind', ['gcs_pg', 'pg_gcs', 'bq_copy', 'bq_load'])
    def test_inferred_and_explicit_transient_filtering_with_non_asset_objects(
        self, op_kind: str
    ) -> None:
        stg_in = Asset(uri='airsql://database/pg/public._airsql_xstg_in')
        stg_out = Asset(uri='airsql://database/bq/p.ds._airsql_xjoin_out')
        keep_in = Asset(uri='airsql://database/pg/public.real_in')
        keep_out = Asset(uri='airsql://database/bq/p.ds.real_out')
        opaque = object()
        non_str_uri = SimpleNamespace(uri=123)

        def _build(
            *, emit: bool = True, transient_default: bool = False, **kw: Any
        ) -> Any:
            if op_kind == 'gcs_pg':
                return GCSToPostgresOperator(
                    task_id='t',
                    target_table_name=(
                        'public._airsql_xstg_dst' if transient_default else 'public.dst'
                    ),
                    bucket_name='bkt',
                    object_name=(
                        '_airsql_xjoin_src.parquet'
                        if transient_default
                        else 'src.parquet'
                    ),
                    postgres_conn_id='pg_wh',
                    emit_asset=emit,
                    **kw,
                )
            if op_kind == 'pg_gcs':
                return PostgresToGCSOperator(
                    task_id='t',
                    postgres_conn_id='pg_wh',
                    bucket_name='bkt',
                    object_name=(
                        '_airsql_xjoin_out.parquet'
                        if transient_default
                        else 'out.parquet'
                    ),
                    source_table=(
                        'public._airsql_xstg_src' if transient_default else 'public.src'
                    ),
                    emit_asset=emit,
                    **kw,
                )
            if op_kind == 'bq_copy':
                return BigQueryCopyTableOperator(
                    task_id='t',
                    source_tables=(
                        'p.ds._airsql_xstg_src' if transient_default else 'p.ds.src'
                    ),
                    destination_table=(
                        'p.ds._airsql_xjoin_dst' if transient_default else 'p.ds.dst'
                    ),
                    gcp_conn_id='bq_wh',
                    emit_asset=emit,
                    **kw,
                )
            return BigQueryLoadRecordsOperator(
                task_id='t',
                destination_table=(
                    'p.ds._airsql_xstg_dst' if transient_default else 'p.ds.dst'
                ),
                source_uris=(
                    ['gs://bkt/_airsql_xjoin_in.json']
                    if transient_default
                    else ['gs://bkt/in.json']
                ),
                gcp_conn_id='bq_wh',
                emit_asset=emit,
                **kw,
            )

        inferred = _build(transient_default=True)
        assert list(inferred.inlets or ()) == []
        assert list(inferred.outlets or ()) == []

        for emit in (True, False):
            explicit = _build(
                emit=emit,
                inlets=[stg_in, keep_in, opaque, non_str_uri],
                outlets=[stg_out, keep_out, opaque, non_str_uri],
            )
            assert explicit.inlets == [keep_in, opaque, non_str_uri]
            assert explicit.outlets == [keep_out, opaque, non_str_uri]

    @pytest.mark.parametrize('op_kind', ['bq_pg', 'pg_bq'])
    def test_bq_pg_and_pg_bq_strip_transient_when_emit_asset_true(
        self, op_kind: str
    ) -> None:
        stg_in = Asset(uri='airsql://database/bq/p.ds._airsql_xstg_in')
        stg_out = Asset(uri='airsql://database/pg/public._airsql_xjoin_out')
        keep_in = Asset(uri='airsql://database/bq/p.ds.real_in')
        keep_out = Asset(uri='airsql://database/pg/public.real_out')

        def _build(*, transient_default: bool = False, **kw: Any) -> Any:
            if op_kind == 'bq_pg':
                return BigQueryToPostgresOperator(
                    task_id='t',
                    source_project_dataset_table=(
                        'p.ds._airsql_xstg_src' if transient_default else 'p.ds.src'
                    ),
                    postgres_conn_id='pg_wh',
                    destination_table=(
                        'public._airsql_xjoin_dst'
                        if transient_default
                        else 'public.dst'
                    ),
                    gcp_conn_id='bq_wh',
                    gcs_bucket='bkt',
                    **kw,
                )
            return PostgresToBigQueryOperator(
                task_id='t',
                postgres_conn_id='pg_wh',
                source_project_dataset_table=(
                    'public._airsql_xstg_src' if transient_default else 'public.src'
                ),
                destination_project_dataset_table=(
                    'p.ds._airsql_xjoin_dst' if transient_default else 'p.ds.dst'
                ),
                gcp_conn_id='bq_wh',
                gcs_bucket='bkt',
                **kw,
            )

        inferred = _build(transient_default=True)
        assert inferred.inlets == []
        assert inferred.outlets == []

        explicit = _build(inlets=[stg_in, keep_in], outlets=[stg_out, keep_out])
        assert explicit.inlets == [keep_in]
        assert explicit.outlets == [keep_out]

    def test_bq_pg_strips_explicit_transient_when_emit_false_and_keeps_non_assets(
        self,
    ) -> None:
        stg = Asset(uri='airsql://database/pg/public._airsql_xstg_1')
        keep = Asset(uri='airsql://database/pg/public.keep')
        opaque = object()
        non_str = SimpleNamespace(uri=123)
        op = BigQueryToPostgresOperator(
            task_id='t',
            source_project_dataset_table='p.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst',
            gcp_conn_id='bq_wh',
            gcs_bucket='bkt',
            emit_asset=False,
            inlets=[stg, keep, opaque, non_str],
            outlets=[stg, keep, opaque, non_str],
        )
        assert op.inlets == [keep, opaque, non_str]
        assert op.outlets == [keep, opaque, non_str]

    def test_pg_bq_strips_explicit_transient_when_emit_false_and_keeps_non_assets(
        self,
    ) -> None:
        stg = Asset(uri='airsql://database/bq/p.ds._airsql_xjoin_1')
        keep = Asset(uri='airsql://database/bq/p.ds.keep')
        opaque = object()
        non_str = SimpleNamespace(uri=123)
        op = PostgresToBigQueryOperator(
            task_id='t',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='p.ds.dst',
            gcp_conn_id='bq_wh',
            gcs_bucket='bkt',
            emit_asset=False,
            inlets=[stg, keep, opaque, non_str],
            outlets=[stg, keep, opaque, non_str],
        )
        assert op.inlets == [keep, opaque, non_str]
        assert op.outlets == [keep, opaque, non_str]

    def test_multi_transfer_strips_inferred_transient_uris(self) -> None:
        op = MultiTransferOperator(
            task_id='multi_transient',
            transfers=[
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public._airsql_xstg_dst',
                    'bucket_name': 'bkt',
                    'object_name': '_airsql_xjoin_in.parquet',
                    'postgres_conn_id': 'pg_wh',
                }
            ],
        )
        assert op.inlets == []
        assert op.outlets == []

    @pytest.mark.parametrize('emit_asset', [True, False])
    def test_multi_transfer_strips_explicit_transient_uris(
        self, emit_asset: bool
    ) -> None:
        stg = Asset(uri='airsql://database/pg/public._airsql_xstg_1')
        keep = Asset(uri='airsql://database/pg/public.keep')
        opaque = object()
        non_str = SimpleNamespace(uri=123)
        op = MultiTransferOperator(
            task_id='multi_explicit',
            transfers=[
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.dst',
                    'bucket_name': 'bkt',
                    'object_name': 'in.parquet',
                    'postgres_conn_id': 'pg_wh',
                }
            ],
            emit_asset=emit_asset,
            inlets=[stg, keep, opaque, non_str],
            outlets=[stg, keep, opaque, non_str],
        )
        assert op.inlets == [keep, opaque, non_str]
        assert op.outlets == [keep, opaque, non_str]


class TestOpenLineageFacetsAndLazyImport:
    """Verify lazy OpenLineage imports, graceful fallback, and schema facets."""

    def test_import_and_instantiation_do_not_import_openlineage(self) -> None:
        code = (
            'import sys\n'
            'import airsql\n'
            'from airsql.table import Table\n'
            'from airsql.operators import SQLToTableOperator, SQLCheckOperator\n'
            'from airsql.transfers import GCSToPostgresOperator, PostgresToGCSOperator\n'
            "src = Table(conn_id='pg', table_name='public.src')\n"
            "dst = Table(conn_id='pg', table_name='public.dst')\n"
            "SQLToTableOperator(task_id='s', sql='SELECT 1', source_table=src, output_table=dst)\n"
            "SQLCheckOperator(task_id='c', sql='SELECT 1', source_conn='pg', source_table=src)\n"
            "GCSToPostgresOperator(task_id='g', target_table_name='public.dst', bucket_name='b', object_name='f.parquet', postgres_conn_id='pg')\n"
            "PostgresToGCSOperator(task_id='p', postgres_conn_id='pg', bucket_name='b', object_name='f.parquet', source_table='public.src')\n"
            'bad = [m for m in sys.modules if m == "openlineage" or m.startswith("openlineage.") or m == "airflow.providers.openlineage" or m.startswith("airflow.providers.openlineage.")]\n'
            'assert not bad, f"Unexpected OpenLineage imports: {bad}"\n'
        )
        proc = subprocess.run(  # noqa: S603
            [sys.executable, '-c', code],
            check=True,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 0

    def test_missing_openlineage_returns_none_without_raising(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', lambda: None)
        src = Table(conn_id='pg', table_name='public.src')
        dst = Table(conn_id='pg', table_name='public.dst')

        assert build_openlineage_facets([src.as_asset()], [dst.as_asset()]) is None

        op = SQLToTableOperator(
            task_id='sql_missing_ol',
            sql='SELECT 1',
            source_table=src,
            output_table=dst,
        )
        assert op.get_openlineage_facets_on_start() is None
        assert op.get_openlineage_facets_on_complete() is None

    def test_sql_and_dataframe_operators_emit_dataset_and_schema_facets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', _fake_ol_deps)

        src = Table(
            conn_id='pg_wh',
            table_name='public.src',
            schema_fields=[
                {'name': 'id', 'type': 'INTEGER'},
                {'name': 'name', 'type': 'TEXT'},
            ],
        )
        dst = Table(
            conn_id='bq_wh',
            table_name='ds.dst',
            project='proj',
            schema_fields=[{'name': 'id', 'type': 'INT64'}],
        )

        sql_op = SQLToTableOperator(
            task_id='sql_ol',
            sql='SELECT id, name FROM public.src',
            source_table=src,
            output_table=dst,
        )
        sql_ol = cast('_FakeOperatorLineage', sql_op.get_openlineage_facets_on_start())
        assert (sql_ol.inputs[0].namespace, sql_ol.inputs[0].name) == (
            'airsql://database/pg_wh',
            'public.src',
        )
        assert _schema_dict(sql_ol.inputs[0]) == {'id': 'INTEGER', 'name': 'TEXT'}
        assert (sql_ol.outputs[0].namespace, sql_ol.outputs[0].name) == (
            'airsql://database/bq_wh',
            'proj.ds.dst',
        )
        assert _schema_dict(sql_ol.outputs[0]) == {'id': 'INT64'}

        df_out = Table(conn_id='pg_wh', table_name='public.df_out')
        df_op = DataFrameToTableOperator(
            task_id='df_ol',
            dataframe=pd.DataFrame({'user_id': [1, 2], 'amount': [10.5, 20.0]}),
            output_table=df_out,
        )
        df_op._resolve_dataframe(cast('Any', {}))
        df_ol = cast('_FakeOperatorLineage', df_op.get_openlineage_facets_on_complete())
        assert (df_ol.outputs[0].namespace, df_ol.outputs[0].name) == (
            'airsql://database/pg_wh',
            'public.df_out',
        )
        df_schema = _schema_dict(df_ol.outputs[0])
        assert set(df_schema) == {'user_id', 'amount'}
        assert 'int' in df_schema['user_id']
        assert 'float' in df_schema['amount']

        chk_op = SQLCheckOperator(
            task_id='chk_ol',
            sql='SELECT COUNT(*) FROM public.src',
            source_conn='pg_wh',
            source_table=src,
        )
        chk_ol = cast('_FakeOperatorLineage', chk_op.get_openlineage_facets_on_start())
        assert (chk_ol.inputs[0].namespace, chk_ol.inputs[0].name) == (
            'airsql://database/pg_wh',
            'public.src',
        )
        assert _schema_dict(chk_ol.inputs[0]) == {'id': 'INTEGER', 'name': 'TEXT'}

        load_op = _SQLLoadOperator(
            task_id='load_ol',
            output_table=dst,
            path='gs://bkt/data.parquet',
        )
        load_ol = cast(
            '_FakeOperatorLineage', load_op.get_openlineage_facets_on_complete()
        )
        assert (load_ol.inputs[0].namespace, load_ol.inputs[0].name) == (
            'gs://bkt',
            'data.parquet',
        )
        assert (load_ol.outputs[0].namespace, load_ol.outputs[0].name) == (
            'airsql://database/bq_wh',
            'proj.ds.dst',
        )
        assert _schema_dict(load_ol.outputs[0]) == {'id': 'INT64'}

    def test_transfer_operators_emit_dataset_and_schema_facets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', _fake_ol_deps)

        bq_load = BigQueryLoadRecordsOperator(
            task_id='bq_load_ol',
            destination_table='proj.ds.loaded',
            records=[{'id': 1, 'label': 'a'}],
            gcp_conn_id='bq_wh',
            schema_fields=[
                {'name': 'id', 'type': 'INT64'},
                {'name': 'label', 'type': 'STRING'},
            ],
        )
        bq_load_ol = cast(
            '_FakeOperatorLineage', bq_load.get_openlineage_facets_on_complete()
        )
        assert (bq_load_ol.outputs[0].namespace, bq_load_ol.outputs[0].name) == (
            'airsql://database/bq_wh',
            'proj.ds.loaded',
        )
        assert _schema_dict(bq_load_ol.outputs[0]) == {'id': 'INT64', 'label': 'STRING'}

        gcs_pg = GCSToPostgresOperator(
            task_id='gcs_pg_ol',
            target_table_name='public.events',
            bucket_name='bkt',
            object_name='events.parquet',
            postgres_conn_id='pg_wh',
            source_schema={'id': 'INT64', 'payload': 'STRING'},
            postgres_type_overrides={'payload': 'JSONB'},
        )
        gcs_pg_ol = cast(
            '_FakeOperatorLineage', gcs_pg.get_openlineage_facets_on_start()
        )
        assert (gcs_pg_ol.inputs[0].namespace, gcs_pg_ol.inputs[0].name) == (
            'gs://bkt',
            'events.parquet',
        )
        assert _schema_dict(gcs_pg_ol.inputs[0]) == {'id': 'INT64', 'payload': 'STRING'}
        assert (gcs_pg_ol.outputs[0].namespace, gcs_pg_ol.outputs[0].name) == (
            'airsql://database/pg_wh',
            'public.events',
        )
        assert _schema_dict(gcs_pg_ol.outputs[0]) == {
            'id': 'BIGINT',
            'payload': 'JSONB',
        }

        pg_gcs = PostgresToGCSOperator(
            task_id='pg_gcs_ol',
            postgres_conn_id='pg_wh',
            bucket_name='bkt',
            object_name='events.csv',
            source_table='public.events',
            schema_overrides={'id': 'INT64', 'name': 'STRING'},
        )
        pg_gcs_ol = cast(
            '_FakeOperatorLineage', pg_gcs.get_openlineage_facets_on_start()
        )
        assert _schema_dict(pg_gcs_ol.inputs[0]) == {'id': 'INT64', 'name': 'STRING'}
        assert _schema_dict(pg_gcs_ol.outputs[0]) == {'id': 'INT64', 'name': 'STRING'}

        bq_pg = BigQueryToPostgresOperator(
            task_id='bq_pg_ol',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='pg_wh',
            destination_table='public.dst',
            gcp_conn_id='bq_wh',
            gcs_bucket='bkt',
            postgres_type_overrides={'meta': 'JSONB'},
        )
        bq_pg._last_bq_schema = {'id': 'INT64', 'meta': 'STRING'}
        bq_pg_ol = cast(
            '_FakeOperatorLineage', bq_pg.get_openlineage_facets_on_complete()
        )
        assert _schema_dict(bq_pg_ol.inputs[0]) == {'id': 'INT64', 'meta': 'STRING'}
        assert _schema_dict(bq_pg_ol.outputs[0]) == {'id': 'BIGINT', 'meta': 'JSONB'}

        pg_bq = PostgresToBigQueryOperator(
            task_id='pg_bq_ol',
            postgres_conn_id='pg_wh',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.dst',
            gcp_conn_id='bq_wh',
            gcs_bucket='bkt',
            schema_overrides={'amount': 'numeric'},
        )
        pg_bq._last_schema = {'id': 'INTEGER', 'amount': 'FLOAT64'}
        pg_bq_ol = cast(
            '_FakeOperatorLineage', pg_bq.get_openlineage_facets_on_complete()
        )
        assert (pg_bq_ol.outputs[0].namespace, pg_bq_ol.outputs[0].name) == (
            'airsql://database/bq_wh',
            'proj.ds.dst',
        )
        assert _schema_dict(pg_bq_ol.outputs[0]) == {
            'id': 'INTEGER',
            'amount': 'NUMERIC',
        }

        child_cfg = {
            'target_table_name': 'public.events',
            'bucket_name': 'bkt',
            'object_name': 'events.parquet',
            'postgres_conn_id': 'pg_wh',
            'source_schema': {'id': 'INT64', 'meta': 'STRING'},
            'postgres_type_overrides': {'meta': 'JSONB'},
        }
        multi = MultiTransferOperator(
            task_id='multi_ol',
            transfers=[{'direction': 'gcs_to_postgres', **child_cfg}],
        )
        multi_ol = cast('_FakeOperatorLineage', multi.get_openlineage_facets_on_start())
        assert _schema_dict(multi_ol.outputs[0]) == {'id': 'BIGINT', 'meta': 'JSONB'}

        watcher = MultiTransferWatcherSensor(
            task_id='watcher_ol',
            producer_task_id='multi_ol',
            item_id='item_0',
            item_index=0,
            direction='gcs_to_postgres',
            item_config=child_cfg,
            deferrable=False,
        )
        watcher_ol = cast(
            '_FakeOperatorLineage', watcher.get_openlineage_facets_on_complete()
        )
        assert _schema_dict(watcher_ol.outputs[0]) == {'id': 'BIGINT', 'meta': 'JSONB'}

    @pytest.mark.parametrize(
        ('uri', 'expected'),
        [
            (
                'airsql://database/conn/proj.ds.tbl',
                ('airsql://database/conn', 'proj.ds.tbl'),
            ),
            (
                'airsql://postgres/conn/public.tbl',
                ('airsql://postgres/conn', 'public.tbl'),
            ),
            (
                'airsql://bigquery/conn/proj.ds.tbl',
                ('airsql://bigquery/conn', 'proj.ds.tbl'),
            ),
            ('gs://bucket/path/file.parquet', ('gs://bucket', 'path/file.parquet')),
            ('s3://bucket/path/file.parquet', ('s3://bucket', 'path/file.parquet')),
        ],
    )
    def test_parse_asset_uri_backwards_compatibility(
        self, uri: str, expected: tuple[str, str]
    ) -> None:
        assert _parse_asset_uri(uri) == expected


class _FakeTransformation:
    def __init__(self, *, type: str, subtype: str = '') -> None:
        self.type = type
        self.subtype = subtype


class _FakeInputField:
    def __init__(
        self,
        *,
        namespace: str,
        name: str,
        field: str,
        transformations: list[Any] | None = None,
    ) -> None:
        self.namespace = namespace
        self.name = name
        self.field = field
        self.transformations = transformations or []


class _FakeFields:
    def __init__(
        self,
        *,
        inputFields: list[Any],
        transformationDescription: str = '',
        transformationType: str = '',
    ) -> None:
        self.inputFields = inputFields
        self.transformationDescription = transformationDescription
        self.transformationType = transformationType


class _FakeColumnLineageDatasetFacet:
    def __init__(self, *, fields: dict[str, Any]) -> None:
        self.fields = fields


def _fake_ol_column_deps() -> tuple[Any, Any, Any, Any]:
    return (
        _FakeColumnLineageDatasetFacet,
        _FakeFields,
        _FakeInputField,
        _FakeTransformation,
    )


class TestOpenLineageColumnLineageFacets:
    """Tests for OpenLineage ColumnLineageDatasetFacet & staged SQL extraction."""

    def test_build_column_lineage_facet_and_openlineage_facets_map_staged_columns(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', _fake_ol_deps)
        monkeypatch.setattr(
            lineage_mod, '_import_openlineage_column_lineage', _fake_ol_column_deps
        )

        pg_orders = Table(
            conn_id='pg',
            table_name='public.orders',
            db_type='postgres',
            schema_fields=[
                {'name': 'id', 'type': 'INTEGER'},
                {'name': 'user_id', 'type': 'INTEGER'},
                {'name': 'amount', 'type': 'NUMERIC'},
            ],
        )
        bq_users = Table(
            conn_id='bq',
            table_name='ds.users',
            project='proj',
            db_type='bigquery',
            schema_fields=[
                {'name': 'id', 'type': 'INT64'},
                {'name': 'country', 'type': 'STRING'},
            ],
        )
        bq_out = Table(
            conn_id='bq',
            table_name='ds.out',
            project='proj',
            db_type='bigquery',
            schema_fields=[
                {'name': 'id', 'type': 'INT64'},
                {'name': 'total_amount', 'type': 'NUMERIC'},
                {'name': 'country', 'type': 'STRING'},
            ],
        )
        sql_text = (
            'WITH staged_orders AS ('
            'SELECT id, user_id, amount FROM proj.ds._airsql_xjoin_orders'
            ') '
            'SELECT o.id, o.amount * 1.1 AS total_amount, u.country '
            'FROM staged_orders AS o '
            'JOIN proj.ds._airsql_xstg_users AS u ON o.user_id = u.id'
        )
        mappings = [
            StagingSourceMapping(
                staging_table='proj.ds._airsql_xjoin_orders',
                source_table=pg_orders,
                binding_name='pg_orders',
                source_dialect='postgres',
                mode='staged',
            ),
            StagingSourceMapping(
                staging_table='proj.ds._airsql_xstg_users',
                source_table=bq_users,
                binding_name='bq_users',
                source_dialect='bigquery',
                mode='staged',
            ),
        ]
        traced = trace_staged_column_lineage(
            sql_text,
            dialect='bigquery',
            staging_mappings=mappings,
            strict=False,
        )

        direct_facet = cast(
            '_FakeColumnLineageDatasetFacet',
            build_column_lineage_facet(traced),
        )
        assert set(direct_facet.fields) == {'id', 'total_amount', 'country'}

        ol = cast(
            '_FakeOperatorLineage',
            build_openlineage_facets(
                [
                    pg_orders.as_asset(),
                    bq_users.as_asset(),
                    Asset(uri='airsql://database/bq/proj.ds._airsql_xjoin_orders'),
                    Asset(uri='airsql://database/bq/proj.ds._airsql_xstg_users'),
                ],
                [bq_out.as_asset()],
                schemas={
                    bq_out.get_asset_uri(): {
                        'id': 'INT64',
                        'total_amount': 'NUMERIC',
                        'country': 'STRING',
                    }
                },
                column_lineage=traced,
            ),
        )
        assert [(ds.namespace, ds.name) for ds in ol.inputs] == [
            ('airsql://database/pg', 'public.orders'),
            ('airsql://database/bq', 'proj.ds.users'),
        ]
        out_facets = ol.outputs[0].facets
        assert 'schema' in out_facets
        assert 'columnLineage' in out_facets
        col_facet = cast('_FakeColumnLineageDatasetFacet', out_facets['columnLineage'])

        id_entry = col_facet.fields['id']
        assert id_entry.transformationType == 'IDENTITY'
        assert id_entry.transformationDescription == ''
        assert len(id_entry.inputFields) == 1
        assert (
            id_entry.inputFields[0].namespace,
            id_entry.inputFields[0].name,
            id_entry.inputFields[0].field,
        ) == ('airsql://database/pg', 'public.orders', 'id')
        assert id_entry.inputFields[0].transformations[0].type == 'DIRECT'
        assert id_entry.inputFields[0].transformations[0].subtype == 'IDENTITY'

        amt_entry = col_facet.fields['total_amount']
        assert amt_entry.transformationType == 'TRANSFORMATION'
        assert amt_entry.transformationDescription == ''
        assert (
            amt_entry.inputFields[0].namespace,
            amt_entry.inputFields[0].name,
            amt_entry.inputFields[0].field,
        ) == ('airsql://database/pg', 'public.orders', 'amount')
        assert amt_entry.inputFields[0].transformations[0].type == 'DIRECT'
        assert amt_entry.inputFields[0].transformations[0].subtype == 'TRANSFORMATION'

        country_entry = col_facet.fields['country']
        assert country_entry.transformationType == 'IDENTITY'
        assert country_entry.transformationDescription == ''
        assert (
            country_entry.inputFields[0].namespace,
            country_entry.inputFields[0].name,
            country_entry.inputFields[0].field,
        ) == ('airsql://database/bq', 'proj.ds.users', 'country')

        serialized_text = repr({
            k: (
                v.transformationType,
                v.transformationDescription,
                [(f.namespace, f.name, f.field) for f in v.inputFields],
            )
            for k, v in col_facet.fields.items()
        })
        assert '_airsql_xjoin_' not in serialized_text
        assert '_airsql_xstg_' not in serialized_text
        assert '1.1' not in serialized_text
        assert 'SELECT' not in serialized_text

    def test_build_column_lineage_facet_defense_in_depth_filters_transient_edges(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            lineage_mod, '_import_openlineage_column_lineage', _fake_ol_column_deps
        )

        transient_only = [
            {
                'output_column': 'bad_xjoin',
                'source': 'proj.ds._airsql_xjoin_tmp',
                'source_column': 'x',
                'source_uri': 'airsql://database/bq/proj.ds._airsql_xjoin_tmp',
                'transformation': 'direct',
            },
            {
                'output_column': 'bad_xstg',
                'source': 'proj.ds._airsql_xstg_tmp',
                'source_column': 'y',
                'transformation': 'direct',
            },
        ]
        assert (
            build_column_lineage_facet(
                transient_only, default_namespace='airsql://database/bq'
            )
            is None
        )

        mixed_edges = [
            *transient_only,
            {
                'output_column': 'id',
                'source': 'public.orders',
                'source_column': 'id',
                'source_uri': 'airsql://database/pg/public.orders',
                'transformation': 'direct',
            },
        ]
        facet = cast(
            '_FakeColumnLineageDatasetFacet',
            build_column_lineage_facet(
                mixed_edges, default_namespace='airsql://database/bq'
            ),
        )
        assert list(facet.fields) == ['id']

    def test_build_column_lineage_facet_omits_uncertain_edges(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            lineage_mod, '_import_openlineage_column_lineage', _fake_ol_column_deps
        )

        uncertain_only = [
            {
                'output_column': 'u1',
                'source': 'public.orders',
                'source_column': 'id',
                'source_uri': 'airsql://database/pg/public.orders',
                'transformation': 'unknown',
            },
            {
                'output_column': 'u2',
                'source': 'public.orders',
                'source_column': 'id',
                'transformation': 'direct',
            },
        ]
        assert build_column_lineage_facet(uncertain_only) is None

        mixed = [
            *uncertain_only,
            {
                'output_column': 'ok_id',
                'source': 'public.orders',
                'source_column': 'id',
                'source_uri': 'airsql://database/pg/public.orders',
                'transformation': 'direct',
            },
        ]
        facet = cast(
            '_FakeColumnLineageDatasetFacet', build_column_lineage_facet(mixed)
        )
        assert list(facet.fields) == ['ok_id']

    def test_build_column_lineage_facet_minimal_stub_fallback(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _MinimalInputField:
            def __init__(self, *, namespace: str, name: str, field: str) -> None:
                self.namespace = namespace
                self.name = name
                self.field = field

        class _MinimalFields:
            def __init__(self, *, inputFields: list[Any]) -> None:
                self.inputFields = inputFields

        monkeypatch.setattr(
            lineage_mod,
            '_import_openlineage_column_lineage',
            lambda: (
                _FakeColumnLineageDatasetFacet,
                _MinimalFields,
                _MinimalInputField,
                None,
            ),
        )
        facet = cast(
            '_FakeColumnLineageDatasetFacet',
            build_column_lineage_facet([
                {
                    'output_column': 'id',
                    'source': 'public.orders',
                    'source_column': 'id',
                    'source_uri': 'airsql://database/pg/public.orders',
                    'transformation': 'direct',
                }
            ]),
        )
        entry = facet.fields['id']
        assert type(entry) is _MinimalFields
        assert (
            entry.inputFields[0].namespace,
            entry.inputFields[0].name,
            entry.inputFields[0].field,
        ) == ('airsql://database/pg', 'public.orders', 'id')

    def test_import_openlineage_column_lineage_rejects_create_no_op(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def create_no_op(*_args: Any, **_kwargs: Any) -> None:
            return None

        compat_mod = SimpleNamespace(
            ColumnLineageDatasetFacet=create_no_op,
            Fields=create_no_op,
            InputField=create_no_op,
            Transformation=create_no_op,
        )

        def _fake_import_all_noop(name: str) -> Any:
            if name == 'airflow.providers.common.compat.openlineage.facet':
                return compat_mod
            raise ModuleNotFoundError(name, name=name)

        monkeypatch.setattr(lineage_mod, 'import_module', _fake_import_all_noop)
        assert lineage_mod._import_openlineage_column_lineage() is None

        compat_partial = SimpleNamespace(
            ColumnLineageDatasetFacet=_FakeColumnLineageDatasetFacet,
            Fields=_FakeFields,
            InputField=_FakeInputField,
            Transformation=create_no_op,
        )

        def _fake_import_partial(name: str) -> Any:
            if name == 'airflow.providers.common.compat.openlineage.facet':
                return compat_partial
            raise ModuleNotFoundError(name, name=name)

        monkeypatch.setattr(lineage_mod, 'import_module', _fake_import_partial)
        deps = lineage_mod._import_openlineage_column_lineage()
        assert deps == (
            _FakeColumnLineageDatasetFacet,
            _FakeFields,
            _FakeInputField,
            None,
        )

    def test_build_openlineage_facets_from_sql_unavailable_ol_skips_analysis(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', lambda: None)
        import airsql.analysis._staging_lineage as staging_mod  # noqa: PLC0415

        def _boom(*_args: object, **_kwargs: object) -> None:
            raise AssertionError('trace_staged_column_lineage must not be called')

        monkeypatch.setattr(staging_mod, 'trace_staged_column_lineage', _boom)
        assert (
            build_openlineage_facets_from_sql(
                'SELECT id FROM public.orders',
                dialect='postgres',
                inputs=[],
                outputs=[],
            )
            is None
        )

        script = (
            'import sys\n'
            'class _BlockOL:\n'
            '    def find_spec(self, fullname, path, target=None):\n'
            "        if fullname == 'openlineage' or fullname.startswith('openlineage.') or fullname.startswith('airflow.providers.openlineage'):\n"
            '            raise ModuleNotFoundError(fullname, name=fullname)\n'
            '        return None\n'
            'sys.meta_path.insert(0, _BlockOL())\n'
            'from airsql._lineage import build_openlineage_facets_from_sql\n'
            'from airsql.table import Table\n'
            "src = Table(conn_id='pg', table_name='public.orders')\n"
            "dst = Table(conn_id='pg', table_name='public.out')\n"
            'res = build_openlineage_facets_from_sql(\n'
            "    'SELECT id FROM public.orders', dialect='postgres', inputs=[src.as_asset()], outputs=[dst.as_asset()]\n"
            ')\n'
            'assert res is None\n'
            "assert 'sqlglot' not in sys.modules\n"
            "assert 'airsql.analysis' not in sys.modules\n"
        )
        proc = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            check=True,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 0

    def test_build_openlineage_facets_from_sql_missing_sqlglot_retains_dataset_facets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', _fake_ol_deps)
        monkeypatch.setattr(
            lineage_mod, '_import_openlineage_column_lineage', _fake_ol_column_deps
        )
        import airsql.analysis as analysis_mod  # noqa: PLC0415

        def _missing_sqlglot(*_args: object, **_kwargs: object) -> None:
            raise MissingExtraError(
                package='sqlglot', extra='analysis', feature='SQL analysis'
            )

        monkeypatch.setattr(analysis_mod, 'analyze_sql', _missing_sqlglot)
        src = Table(
            conn_id='pg',
            table_name='public.orders',
            schema_fields=[{'name': 'id', 'type': 'INTEGER'}],
        )
        dst = Table(
            conn_id='bq',
            table_name='ds.out',
            project='proj',
            schema_fields=[{'name': 'id', 'type': 'INT64'}],
        )
        ol = cast(
            '_FakeOperatorLineage',
            build_openlineage_facets_from_sql(
                'SELECT id FROM public.orders',
                dialect='postgres',
                inputs=[src.as_asset()],
                outputs=[dst.as_asset()],
                schemas={
                    src.get_asset_uri(): {'id': 'INTEGER'},
                    dst.get_asset_uri(): {'id': 'INT64'},
                },
            ),
        )
        assert (ol.inputs[0].namespace, ol.inputs[0].name) == (
            'airsql://database/pg',
            'public.orders',
        )
        assert _schema_dict(ol.inputs[0]) == {'id': 'INTEGER'}
        assert (ol.outputs[0].namespace, ol.outputs[0].name) == (
            'airsql://database/bq',
            'proj.ds.out',
        )
        assert _schema_dict(ol.outputs[0]) == {'id': 'INT64'}
        assert 'columnLineage' not in ol.outputs[0].facets

    def test_build_openlineage_facets_from_sql_unparseable_secret_sql_retains_schema(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', _fake_ol_deps)
        monkeypatch.setattr(
            lineage_mod, '_import_openlineage_column_lineage', _fake_ol_column_deps
        )
        src = Table(
            conn_id='pg',
            table_name='public.orders',
            schema_fields=[{'name': 'id', 'type': 'INTEGER'}],
        )
        dst = Table(
            conn_id='pg',
            table_name='public.out',
            schema_fields=[{'name': 'id', 'type': 'INTEGER'}],
        )
        bad_sql = (
            "SELECT ??? FROM 'postgresql://alice:s3cr3t@host/db' "
            "WHERE api_key = 'sk_live_999' AND tag = 'UNPATTERNED_OL_SECRET_111'"
        )
        ol = cast(
            '_FakeOperatorLineage',
            build_openlineage_facets_from_sql(
                bad_sql,
                dialect='postgres',
                inputs=[src.as_asset()],
                outputs=[dst.as_asset()],
                schemas={
                    src.get_asset_uri(): {'id': 'INTEGER'},
                    dst.get_asset_uri(): {'id': 'INTEGER'},
                },
            ),
        )
        assert _schema_dict(ol.inputs[0]) == {'id': 'INTEGER'}
        assert _schema_dict(ol.outputs[0]) == {'id': 'INTEGER'}
        assert 'columnLineage' not in ol.outputs[0].facets
        dumped = repr([ol.inputs[0].facets, ol.outputs[0].facets])
        assert 's3cr3t' not in dumped
        assert 'sk_live_999' not in dumped
        assert 'UNPATTERNED_OL_SECRET_111' not in dumped
        assert 'SELECT ???' not in dumped

    def test_build_openlineage_facets_from_sql_valid_staged_sql_merges_and_emits(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(lineage_mod, '_import_openlineage', _fake_ol_deps)
        monkeypatch.setattr(
            lineage_mod, '_import_openlineage_column_lineage', _fake_ol_column_deps
        )
        pg_orders = Table(
            conn_id='pg',
            table_name='public.orders',
            db_type='postgres',
            schema_fields=[
                {'name': 'id', 'type': 'INTEGER'},
                {'name': 'user_id', 'type': 'INTEGER'},
                {'name': 'amount', 'type': 'NUMERIC'},
            ],
        )
        bq_users = Table(
            conn_id='bq',
            table_name='ds.users',
            project='proj',
            db_type='bigquery',
            schema_fields=[
                {'name': 'id', 'type': 'INT64'},
                {'name': 'country', 'type': 'STRING'},
            ],
        )
        bq_out = Table(
            conn_id='bq',
            table_name='ds.out',
            project='proj',
            db_type='bigquery',
            schema_fields=[
                {'name': 'id', 'type': 'INT64'},
                {'name': 'gross_amount', 'type': 'NUMERIC'},
                {'name': 'country', 'type': 'STRING'},
            ],
        )
        sql_text = (
            'WITH o AS ('
            'SELECT id, user_id, amount FROM proj.ds._airsql_xjoin_orders '
            "WHERE tag != 'UNPATTERNED_OL_SECRET_222' "
            "AND dsn != 'postgresql://alice:s3cr3t@host/db'"
            ') '
            'SELECT o.id, o.amount * 1.25 AS gross_amount, u.country '
            'FROM o JOIN proj.ds.users AS u ON o.user_id = u.id'
        )
        ol = cast(
            '_FakeOperatorLineage',
            build_openlineage_facets_from_sql(
                sql_text,
                dialect='bigquery',
                inputs=[Asset(uri='airsql://database/bq/proj.ds._airsql_xjoin_orders')],
                outputs=[bq_out.as_asset()],
                schemas={
                    bq_out.get_asset_uri(): {
                        'id': 'INT64',
                        'gross_amount': 'NUMERIC',
                        'country': 'STRING',
                    }
                },
                analysis_schema={
                    'public.orders': {
                        'id': 'INTEGER',
                        'user_id': 'INTEGER',
                        'amount': 'NUMERIC',
                    },
                    'proj.ds.users': {'id': 'INT64', 'country': 'STRING'},
                },
                table_bindings={'bq_users': bq_users},
                staging_mappings=[
                    StagingSourceMapping(
                        staging_table='proj.ds._airsql_xjoin_orders',
                        source_table=pg_orders,
                        binding_name='pg_orders',
                        source_dialect='postgres',
                        mode='staged',
                    )
                ],
            ),
        )
        assert {(ds.namespace, ds.name) for ds in ol.inputs} == {
            ('airsql://database/pg', 'public.orders'),
            ('airsql://database/bq', 'proj.ds.users'),
        }
        assert all(
            not is_transient_staging_uri(f'{ds.namespace}/{ds.name}')
            for ds in ol.inputs
        )
        out_facets = ol.outputs[0].facets
        assert 'schema' in out_facets
        assert 'columnLineage' in out_facets
        col_facet = cast('_FakeColumnLineageDatasetFacet', out_facets['columnLineage'])
        assert set(col_facet.fields) == {'id', 'gross_amount', 'country'}
        assert col_facet.fields['id'].transformationType == 'IDENTITY'
        assert (
            col_facet.fields['id'].inputFields[0].namespace,
            col_facet.fields['id'].inputFields[0].name,
            col_facet.fields['id'].inputFields[0].field,
        ) == ('airsql://database/pg', 'public.orders', 'id')
        assert col_facet.fields['gross_amount'].transformationType == 'TRANSFORMATION'
        assert (
            col_facet.fields['gross_amount'].inputFields[0].namespace,
            col_facet.fields['gross_amount'].inputFields[0].name,
            col_facet.fields['gross_amount'].inputFields[0].field,
        ) == ('airsql://database/pg', 'public.orders', 'amount')
        assert (
            col_facet.fields['country'].inputFields[0].namespace,
            col_facet.fields['country'].inputFields[0].name,
            col_facet.fields['country'].inputFields[0].field,
        ) == ('airsql://database/bq', 'proj.ds.users', 'country')

        for item in col_facet.fields.values():
            assert item.transformationDescription == ''
        dumped = repr([
            (ds.namespace, ds.name, ds.facets) for ds in (*ol.inputs, *ol.outputs)
        ])
        assert '_airsql_xjoin_' not in dumped
        assert '1.25' not in dumped
        assert 's3cr3t' not in dumped
        assert 'UNPATTERNED_OL_SECRET_222' not in dumped
        assert 'SELECT' not in dumped

    def test_import_and_instantiation_leave_openlineage_and_sqlglot_unloaded(
        self,
    ) -> None:
        code = (
            'import sys\n'
            'import airsql\n'
            'import airsql._lineage\n'
            'import airsql.analysis\n'
            'from airsql.table import Table\n'
            'from airsql.operators import SQLToTableOperator, SQLCheckOperator\n'
            'from airsql.transfers import GCSToPostgresOperator, PostgresToGCSOperator\n'
            "src = Table(conn_id='pg', table_name='public.src')\n"
            "dst = Table(conn_id='pg', table_name='public.dst')\n"
            "SQLToTableOperator(task_id='s', sql='SELECT 1', source_table=src, output_table=dst)\n"
            "SQLCheckOperator(task_id='c', sql='SELECT 1', source_conn='pg', source_table=src)\n"
            "GCSToPostgresOperator(task_id='g', target_table_name='public.dst', bucket_name='b', object_name='f.parquet', postgres_conn_id='pg')\n"
            "PostgresToGCSOperator(task_id='p', postgres_conn_id='pg', bucket_name='b', object_name='f.parquet', source_table='public.src')\n"
            'bad = [\n'
            '    m for m in sys.modules\n'
            '    if m == "openlineage" or m.startswith("openlineage.")\n'
            '    or m == "airflow.providers.openlineage" or m.startswith("airflow.providers.openlineage.")\n'
            '    or m == "sqlglot" or m.startswith("sqlglot.")\n'
            ']\n'
            'assert not bad, f"Unexpected lazy-dependency imports: {bad}"\n'
        )
        proc = subprocess.run(  # noqa: S603
            [sys.executable, '-c', code],
            check=True,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 0
