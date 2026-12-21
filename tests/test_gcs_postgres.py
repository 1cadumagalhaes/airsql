"""Unit tests for GCSToPostgresOperator and load_gcs_to_postgres."""

from __future__ import annotations

import datetime
import io
import sys
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from airflow.sdk import Asset

from airsql import modes
from airsql.table import Table
from airsql.transfers import _common as cmn
from airsql.transfers._pg_copy import (
    _csv_has_data_rows,
    _part_bounds,
    _partition_name,
    load_gcs_to_postgres,
)
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from tests.conftest import FakeGCSHook, FakePGConn, FakePostgresHook


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


class TestGCSToPostgresContracts:
    """Verify defaults, format checks, mutually exclusive strategies, and dry_run."""

    def test_bq_to_pg_type_map_maps_int64_and_integer_to_bigint(self) -> None:
        assert cmn.BQ_TO_PG_TYPE_MAP['INT64'] == 'BIGINT'
        assert cmn.BQ_TO_PG_TYPE_MAP['INTEGER'] == 'BIGINT'

    def test_grant_table_privileges_defaults_to_false(self) -> None:
        op = GCSToPostgresOperator(
            task_id='load_gcs',
            target_table_name='public.dst',
            bucket_name='my-bucket',
            object_name='data.parquet',
            postgres_conn_id='postgres_conn',
        )
        assert op.grant_table_privileges is False

    def test_avro_format_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match=r"Unsupported format 'data\.avro'"):
            cmn.detect_file_format('data.avro')

        pg_hook = FakePostgresHook()
        gcs_hook = FakeGCSHook()
        with pytest.raises(ValueError, match=r"Unsupported format 'data\.avro'"):
            load_gcs_to_postgres(
                cast('Any', pg_hook),
                cast('Any', gcs_hook),
                'public.dst',
                'my-bucket',
                'data.avro',
                modes.LoadAppend(),
                modes.RequireExisting(),
            )

    @pytest.mark.parametrize(
        'bad_kwargs',
        [
            {'replace': True, 'conflict_columns': ['id']},
            {'replace': True, 'partition_column': 'dt'},
            {'replace': True, 'delete_where': "dt = '2026-01-01'"},
            {'conflict_columns': ['id'], 'partition_column': 'dt'},
            {'partition_column': 'dt', 'delete_where': "dt = '2026-01-01'"},
            {'update_where': 'EXCLUDED.v > target.v'},
        ],
    )
    def test_mutually_exclusive_strategies_raise_at_init(
        self, bad_kwargs: dict[str, Any]
    ) -> None:
        with pytest.raises(ValueError):
            GCSToPostgresOperator(
                task_id='bad_strat',
                target_table_name='public.dst',
                bucket_name='my-bucket',
                object_name='data.parquet',
                postgres_conn_id='postgres_conn',
                **bad_kwargs,
            )

    def test_dry_run_exits_before_pg_or_gcs_io(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook',
            lambda *a, **kw: pytest.fail(
                'PostgresHook must not be constructed in dry_run'
            ),
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook',
            lambda *a, **kw: pytest.fail('GCSHook must not be constructed in dry_run'),
        )
        op = GCSToPostgresOperator(
            task_id='dry_load',
            target_table_name='public.dst',
            bucket_name='my-bucket',
            object_name='data.parquet',
            postgres_conn_id='postgres_conn',
            dry_run=True,
        )
        assert op.execute({}) == 'public.dst'

        summary = load_gcs_to_postgres(
            'postgres_conn',
            'google_cloud_default',
            'public.dst',
            'my-bucket',
            'data.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
            dry_run=True,
        )
        assert summary.dry_run is True
        assert summary.rows_loaded == 0

    def test_emits_inlets_outlets_and_openlineage_facets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        op = GCSToPostgresOperator(
            task_id='load_gcs_assets',
            target_table_name='public.users',
            bucket_name='my-bucket',
            object_name='path/users.parquet',
            postgres_conn_id='postgres_conn',
        )
        expected_table_asset = Table(
            conn_id='postgres_conn', table_name='public.users', db_type='postgres'
        ).as_asset()
        assert op.inlets == [Asset(uri='gs://my-bucket/path/users.parquet')]
        assert op.outlets == [expected_table_asset]
        assert op.get_openlineage_facets_on_start() is None
        assert op.get_openlineage_facets_on_complete() is None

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

        on_start = cast('FakeOperatorLineage', op.get_openlineage_facets_on_start())
        on_complete = cast(
            'FakeOperatorLineage', op.get_openlineage_facets_on_complete(object())
        )
        assert isinstance(on_start, FakeOperatorLineage)
        assert isinstance(on_complete, FakeOperatorLineage)
        assert (on_start.inputs[0].namespace, on_start.inputs[0].name) == (
            'gs://my-bucket',
            'path/users.parquet',
        )
        assert (on_start.outputs[0].namespace, on_start.outputs[0].name) == (
            'airsql://database/postgres_conn',
            'public.users',
        )

    def test_emit_asset_false_and_preserves_explicit_inlets_outlets(self) -> None:
        disabled = GCSToPostgresOperator(
            task_id='no_assets',
            target_table_name='public.users',
            bucket_name='my-bucket',
            object_name='users.parquet',
            postgres_conn_id='postgres_conn',
            emit_asset=False,
        )
        assert disabled.inlets == []
        assert disabled.outlets == []

        custom_in = [Asset(uri='gs://custom/in.parquet')]
        custom_out = [Asset(uri='airsql://postgres/other/public.custom')]
        preserved = GCSToPostgresOperator(
            task_id='custom_assets',
            target_table_name='public.users',
            bucket_name='my-bucket',
            object_name='users.parquet',
            postgres_conn_id='postgres_conn',
            inlets=custom_in,
            outlets=custom_out,
        )
        assert preserved.inlets == custom_in
        assert preserved.outlets == custom_out


class TestGCSToPostgresExecution:
    """Verify Parquet/CSV COPY loading, upsert, and grant_table_privileges=False."""

    def test_loads_parquet_via_copy_without_grant_by_default(self) -> None:
        tbl = pa.table({'id': [1, 2], 'name': ['a', 'b']})
        gcs = FakeGCSHook()
        gcs.store[('my-bucket', 'data.parquet')] = _parquet_bytes(tbl)

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('name', 'text')]}
            return {'rowcount': 2}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_in_rowcount = 2
        pg = FakePostgresHook('postgres_conn', pg_conn)

        summary = load_gcs_to_postgres(
            cast('Any', pg),
            cast('Any', gcs),
            'public.dst',
            'my-bucket',
            'data.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )

        assert summary.rows_loaded == 2
        sqls = [q for q, _ in pg_conn.executed]
        assert not any('GRANT ALL PRIVILEGES' in q for q in sqls)
        assert len(pg_conn.copy_statements) == 1
        assert b'1,"a"\n2,"b"\n' in pg_conn.copy_in_data[0]

    def test_csv_fallback_preserves_leading_zeros_and_jsonl_union_keys(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('my-bucket', 'codes.csv')] = (
            b'code,extra_col\n007,ignored\n008,ignored\n'
        )
        gcs.store[('my-bucket', 'events.jsonl')] = (
            b'{"id": 1}\n{"id": 2, "extra": "hi"}\n'
        )

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('code', 'text'), ('id', 'int8'), ('extra', 'text')]}
            return {'rowcount': 2}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_in_rowcount = 2
        pg = FakePostgresHook('postgres_conn', pg_conn)

        load_gcs_to_postgres(
            cast('Any', pg),
            cast('Any', gcs),
            'public.dst',
            'my-bucket',
            'codes.csv',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert b'"007"\n"008"\n' in pg_conn.copy_in_data[0]

        load_gcs_to_postgres(
            cast('Any', pg),
            cast('Any', gcs),
            'public.dst',
            'my-bucket',
            'events.jsonl',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert b'1,\n2,"hi"\n' in pg_conn.copy_in_data[1]

    def test_pre_destructive_validation_blocks_truncate_and_delete(self) -> None:
        gcs = FakeGCSHook()
        bad_cols = pa.table({'unrelated': [1, 2]})
        bad_type = pa.table({'id': pa.array([[1], [2]], type=pa.list_(pa.int64()))})
        no_key = pa.table({'name': ['alice', 'bob']})
        empty_tbl = pa.table({'unrelated': pa.array([], type=pa.int64())})
        gcs.store[('bkt', 'bad_cols.parquet')] = _parquet_bytes(bad_cols)
        gcs.store[('bkt', 'bad_type.parquet')] = _parquet_bytes(bad_type)
        gcs.store[('bkt', 'no_key.parquet')] = _parquet_bytes(no_key)
        gcs.store[('bkt', 'empty.parquet')] = _parquet_bytes(empty_tbl)

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('name', 'text'), ('dt', 'date')]}
            return {'rowcount': 0}

        for obj, strat in (
            ('bad_cols.parquet', modes.LoadReplace()),
            ('bad_type.parquet', modes.LoadDeleteInsert("dt = '2026-01-01'")),
            ('no_key.parquet', modes.LoadUpsert(conflict_columns=('id',))),
            ('no_key.parquet', modes.LoadPartitionSwap(column='dt')),
        ):
            pg_conn = FakePGConn(query_handler=_handler)
            pg = FakePostgresHook('postgres_conn', pg_conn)
            with pytest.raises(ValueError):
                load_gcs_to_postgres(
                    cast('Any', pg),
                    cast('Any', gcs),
                    'public.dst',
                    'bkt',
                    obj,
                    strat,
                    modes.RequireExisting(),
                )
            sqls = [q for q, _ in pg_conn.executed]
            assert not any('TRUNCATE' in q for q in sqls)
            assert not any('DELETE FROM' in q for q in sqls)
            assert not any('CREATE TEMP TABLE' in q for q in sqls)

        # Empty incoming file preserves no-op behavior without TRUNCATE
        pg_conn = FakePGConn(query_handler=_handler)
        pg = FakePostgresHook('postgres_conn', pg_conn)
        summary = load_gcs_to_postgres(
            cast('Any', pg),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'empty.parquet',
            modes.LoadReplace(),
            modes.RequireExisting(),
        )
        assert summary.rows_loaded == 0
        assert not any('TRUNCATE' in q for q, _ in pg_conn.executed)

    def test_wildcard_inspect_skips_empty_and_header_only_shards(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'csv/part-000.csv')] = b'id,name\n'
        gcs.store[('bkt', 'csv/part-001.csv')] = b'id,name\n1,alice\n'
        gcs.store[('bkt', 'pq/part-000.parquet')] = _parquet_bytes(
            pa.table({
                'id': pa.array([], type=pa.int64()),
                'name': pa.array([], type=pa.string()),
            })
        )
        gcs.store[('bkt', 'pq/part-001.parquet')] = _parquet_bytes(
            pa.table({'id': [10, 20], 'name': ['x', 'y']})
        )
        gcs.store[('bkt', 'all_empty/part-000.csv')] = b'id,name\n'
        gcs.store[('bkt', 'all_empty/part-001.csv')] = b''

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('name', 'text')]}
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_in_rowcount = 1
        pg = FakePostgresHook('postgres_conn', pg_conn)
        s_csv = load_gcs_to_postgres(
            cast('Any', pg),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'csv/part-*.csv',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert s_csv.rows_loaded == 1
        assert b'1,alice\n' in pg_conn.copy_in_data[0]

        pg_conn2 = FakePGConn(query_handler=_handler)
        pg_conn2.copy_in_rowcount = 2
        pg2 = FakePostgresHook('postgres_conn', pg_conn2)
        s_pq = load_gcs_to_postgres(
            cast('Any', pg2),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'pq/part-*.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert s_pq.rows_loaded == 2
        assert b'10,"x"\n20,"y"\n' in b''.join(pg_conn2.copy_in_data)

        pg_conn3 = FakePGConn(query_handler=_handler)
        pg3 = FakePostgresHook('postgres_conn', pg_conn3)
        s_emp = load_gcs_to_postgres(
            cast('Any', pg3),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'all_empty/part-*.csv',
            modes.LoadReplace(),
            modes.RequireExisting(),
        )
        assert s_emp.rows_loaded == 0
        assert not any('TRUNCATE' in q for q, _ in pg_conn3.executed)

    def test_exact_bigint_and_numeric_fidelity_and_rejections(self) -> None:
        gcs = FakeGCSHook()
        big_int = 9007199254740993  # 2^53 + 1; corrupted by float64
        num_str = '12345678901.123456789'  # NUMERIC(20,9)
        gcs.store[('bkt', 'exact.csv')] = (
            f'id,amt,extra_ignored\n{big_int},{num_str},x\n'.encode()
        )
        gcs.store[('bkt', 'exact.jsonl')] = (
            f'{{"id": {big_int}, "amt": {num_str}}}\n'.encode()
        )
        gcs.store[('bkt', 'exact.parquet')] = _parquet_bytes(
            pa.table({
                'id': pa.array([big_int], type=pa.int64()),
                'amt': pa.array([Decimal(num_str)], type=pa.decimal128(20, 9)),
            })
        )
        gcs.store[('bkt', 'frac.jsonl')] = b'{"id": 1.5, "amt": 1.0}\n'
        gcs.store[('bkt', 'overflow.jsonl')] = (
            f'{{"id": {1 << 63}, "amt": 1.0}}\n'.encode()
        )

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('amt', 'numeric')]}
            return {'rowcount': 1}

        for obj in ('exact.csv', 'exact.jsonl', 'exact.parquet'):
            pg_conn = FakePGConn(query_handler=_handler)
            pg_conn.copy_in_rowcount = 1
            pg = FakePostgresHook('postgres_conn', pg_conn)
            load_gcs_to_postgres(
                cast('Any', pg),
                cast('Any', gcs),
                'public.dst',
                'bkt',
                obj,
                modes.LoadAppend(),
                modes.RequireExisting(),
            )
            payload = pg_conn.copy_in_data[0]
            assert str(big_int).encode() in payload
            assert num_str.encode() in payload

        for bad_obj in ('frac.jsonl', 'overflow.jsonl'):
            pg_conn = FakePGConn(query_handler=_handler)
            pg = FakePostgresHook('postgres_conn', pg_conn)
            with pytest.raises(ValueError):
                load_gcs_to_postgres(
                    cast('Any', pg),
                    cast('Any', gcs),
                    'public.dst',
                    'bkt',
                    bad_obj,
                    modes.LoadAppend(),
                    modes.RequireExisting(),
                )

    def test_sparse_jsonl_reconciles_across_batches_and_shards(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'sparse-0.jsonl')] = b'\n'
        gcs.store[('bkt', 'sparse-1.jsonl')] = b'{"id": 1}\n{"id": 2, "extra": "hi"}\n'
        gcs.store[('bkt', 'sparse-2.jsonl')] = b'{"id": 3, "note": "tail"}\n'

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('extra', 'text'), ('note', 'text')]}
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_handler)
        pg = FakePostgresHook('postgres_conn', pg_conn)

        summary = load_gcs_to_postgres(
            cast('Any', pg),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'sparse-*.jsonl',
            modes.LoadUpsert(conflict_columns=('id',)),
            modes.RequireExisting(),
            batch_size=1,
        )
        assert summary.rows_loaded == 3
        combined = b''.join(pg_conn.copy_in_data)
        assert b'1,,\n' in combined
        assert b'2,"hi",\n' in combined
        assert b'3,,"tail"\n' in combined
        upsert_sqls = [q for q, _ in pg_conn.executed if 'ON CONFLICT' in q]
        assert len(upsert_sqls) == 1
        assert '"extra"' in upsert_sqls[0]
        assert '"note"' in upsert_sqls[0]

    def test_create_table_keeps_source_schema_columns_omitted_by_jsonl(
        self,
    ) -> None:
        gcs = FakeGCSHook()
        # BigQuery's JSON export omits NULL-valued fields, so a column that is
        # NULL in every row (e.g. user_audiencia_agg.campanhas) never appears in
        # the JSONL stream. The explicit source schema must still create it.
        gcs.store[('bkt', 'agg.jsonl')] = (
            b'{"user_id":"u1","client_id":"c1","audiencias":"[1]"}\n'
            b'{"user_id":"u2","client_id":"c2","audiencias":"[2]"}\n'
        )

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(False,)]}
            if 'information_schema.columns' in sql_text:
                return {
                    'rows': [
                        ('user_id', 'text'),
                        ('client_id', 'text'),
                        ('audiencias', 'json'),
                        ('ga_id', 'text'),
                        ('campanhas', 'json'),
                    ]
                }
            return {'rowcount': 2}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_in_rowcount = 2
        summary = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
            cast('Any', gcs),
            'public.process_usuario_audiencia_agg_stage',
            'bkt',
            'agg.jsonl',
            modes.LoadReplace(),
            modes.CreateTable(
                create_if_empty=True,
                source_schema={
                    'user_id': 'STRING',
                    'ga_id': 'STRING',
                    'client_id': 'STRING',
                    'audiencias': 'STRING',
                    'campanhas': 'JSON',
                },
                type_overrides={'audiencias': 'JSON', 'campanhas': 'JSON'},
            ),
        )
        assert summary.rows_loaded == 2
        creates = [q for q, _ in pg_conn.executed if q.startswith('CREATE TABLE')]
        assert len(creates) == 1
        assert '"ga_id" TEXT' in creates[0]
        assert '"campanhas" JSON' in creates[0]
        assert any(
            'COPY' in q and '"campanhas"' in q and '"ga_id"' in q
            for q in pg_conn.copy_statements
        )

    def test_partition_swap_null_rejection_and_63_byte_names(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'ts.parquet')] = _parquet_bytes(
            pa.table({
                'id': [1, 2],
                'ts': pa.array(
                    [
                        datetime.datetime(2026, 6, 1, 8, 30, tzinfo=datetime.UTC),
                        datetime.datetime(2026, 6, 1, 19, 45, tzinfo=datetime.UTC),
                    ],
                    type=pa.timestamp('us', tz='UTC'),
                ),
            })
        )

        def _null_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('ts', 'timestamptz')]}
            if 'IS NULL' in sql_text:
                return {'rows': [(True,)]}
            return {'rowcount': 0}

        pg_null = FakePGConn(query_handler=_null_handler)
        with pytest.raises(ValueError, match='NULL'):
            load_gcs_to_postgres(
                cast('Any', FakePostgresHook('postgres_conn', pg_null)),
                cast('Any', gcs),
                'public.events',
                'bkt',
                'ts.parquet',
                modes.LoadPartitionSwap(column='ts', pg_type='TIMESTAMPTZ'),
                modes.RequireExisting(),
            )
        assert not any('ATTACH PARTITION' in q for q, _ in pg_null.executed)

        long_tbl = 'a_' * 30 + 'tabela_ação'
        p1 = _partition_name(long_tbl, '2026-06-01')
        p2 = _partition_name(long_tbl, '2026-06-02')
        assert len(p1.encode('utf-8')) <= 63
        assert len(p2.encode('utf-8')) <= 63
        assert p1 != p2
        assert p1 == _partition_name(long_tbl, '2026-06-01')

    def test_partition_swap_timestamp_day_bounds(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'ts.parquet')] = _parquet_bytes(
            pa.table({
                'id': [1, 2],
                'ts': pa.array(
                    [
                        datetime.datetime(2026, 6, 1, 8, 30, tzinfo=datetime.UTC),
                        datetime.datetime(2026, 6, 1, 19, 45, tzinfo=datetime.UTC),
                    ],
                    type=pa.timestamp('us', tz='UTC'),
                ),
            })
        )

        def _ts_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('ts', 'timestamptz')]}
            if 'IS NULL' in sql_text:
                return {'rows': [(False,)]}
            if 'date_trunc' in sql_text:
                return {
                    'rows': [
                        (datetime.datetime(2026, 6, 1, 0, 0, tzinfo=datetime.UTC),)
                    ]
                }
            if 'FROM pg_inherits' in sql_text:
                return {'rows': []}
            return {'rowcount': 2}

        pg_ts = FakePGConn(query_handler=_ts_handler)
        pg_ts.copy_in_rowcount = 2
        load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_ts)),
            cast('Any', gcs),
            'public.events',
            'bkt',
            'ts.parquet',
            modes.LoadPartitionSwap(column='ts', pg_type='TIMESTAMPTZ'),
            modes.RequireExisting(),
        )
        sqls = [q for q, _ in pg_ts.executed]
        assert any("date_trunc('day', \"ts\", 'UTC')" in q for q in sqls)
        inserts = [q for q in sqls if q.startswith('INSERT INTO')]
        assert len(inserts) == 1
        assert '>=' in inserts[0]
        assert '<' in inserts[0]
        attaches = [q for q in sqls if 'ATTACH PARTITION' in q]
        assert len(attaches) == 1
        assert '2026-06-01 00:00:00+00:00' in attaches[0]
        assert '2026-06-02 00:00:00+00:00' in attaches[0]

        s0, s1, _ = _part_bounds('2026-06-01T14:22:33.123456', 'TIMESTAMP')
        assert (s0, s1) == ('2026-06-01 00:00:00', '2026-06-02 00:00:00')

    def test_signed_partition_names_and_bound_verification_before_detach(
        self,
    ) -> None:
        p_neg = _partition_name('events', '-1')
        p_pos = _partition_name('events', '1')
        assert p_neg != p_pos
        assert 'neg_1' in p_neg
        assert len(p_neg.encode('utf-8')) <= 63
        assert len(p_pos.encode('utf-8')) <= 63

        gcs = FakeGCSHook()
        gcs.store[('bkt', 'neg.parquet')] = _parquet_bytes(pa.table({'id': [-1]}))

        def _mismatch_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int4')]}
            if 'IS NULL' in sql_text:
                return {'rows': [(False,)]}
            if 'SELECT DISTINCT' in sql_text:
                return {'rows': [(-1,)]}
            if 'FROM pg_inherits' in sql_text:
                return {'rows': [('public', p_neg, 'FOR VALUES FROM (1) TO (2)')]}
            return {'rowcount': 1}

        pg_mismatch = FakePGConn(query_handler=_mismatch_handler)
        pg_mismatch.copy_in_rowcount = 1
        with pytest.raises(ValueError, match='do not match expected'):
            load_gcs_to_postgres(
                cast('Any', FakePostgresHook('postgres_conn', pg_mismatch)),
                cast('Any', gcs),
                'public.events',
                'bkt',
                'neg.parquet',
                modes.LoadPartitionSwap(column='id', pg_type='INTEGER'),
                modes.RequireExisting(),
            )
        sqls = [q for q, _ in pg_mismatch.executed]
        assert not any('DETACH PARTITION' in q for q in sqls)
        assert not any('DROP TABLE' in q for q in sqls)

        def _match_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'FROM pg_inherits' in sql_text:
                return {'rows': [('public', p_neg, 'FOR VALUES FROM (-1) TO (0)')]}
            return _mismatch_handler(sql_text, params)

        pg_match = FakePGConn(query_handler=_match_handler)
        pg_match.copy_in_rowcount = 1
        load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_match)),
            cast('Any', gcs),
            'public.events',
            'bkt',
            'neg.parquet',
            modes.LoadPartitionSwap(column='id', pg_type='INTEGER'),
            modes.RequireExisting(),
        )
        match_sqls = [q for q, _ in pg_match.executed]
        assert any('DETACH PARTITION' in q for q in match_sqls)
        assert any('ATTACH PARTITION' in q for q in match_sqls)

    def test_csv_blank_trailing_lines_skip_destructive_and_guard_zero_copy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'blank_only.csv')] = b'id,other\n\n'
        gcs.store[('bkt', 'ws_only.csv')] = b'id,other\n   \n'

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8')]}
            return {'rowcount': 0}

        for obj in ('blank_only.csv', 'ws_only.csv'):
            for strat in (
                modes.LoadReplace(),
                modes.LoadDeleteInsert('id > 0'),
            ):
                pg_conn = FakePGConn(query_handler=_handler)
                summary = load_gcs_to_postgres(
                    cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
                    cast('Any', gcs),
                    'public.dst',
                    'bkt',
                    obj,
                    strat,
                    modes.RequireExisting(),
                )
                assert summary.rows_loaded == 0
                sqls = [q for q, _ in pg_conn.executed]
                assert not any('TRUNCATE' in q for q in sqls)
                assert not any('DELETE FROM' in q for q in sqls)

        # Defense-in-depth: if preflight says has_rows=True yet 0 rows copy, raise before commit
        gcs.store[('bkt', 'one_row.csv')] = b'id\n1\n'
        monkeypatch.setattr(
            'airsql.transfers._pg_copy._stream_obj',
            lambda *a, **kw: (['id'], 0, 0),
        )
        for strat in (
            modes.LoadReplace(),
            modes.LoadDeleteInsert('id > 0'),
            modes.LoadUpsert(conflict_columns=('id',)),
            modes.LoadPartitionSwap(column='id'),
        ):
            pg_conn = FakePGConn(query_handler=_handler)
            with pytest.raises(ValueError, match='0 rows were copied'):
                load_gcs_to_postgres(
                    cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
                    cast('Any', gcs),
                    'public.dst',
                    'bkt',
                    'one_row.csv',
                    strat,
                    modes.RequireExisting(),
                )
            assert pg_conn.commits == 0

    def test_wildcard_upsert_header_only_shard_then_populated_shard(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'up/part-000.csv')] = b'id\n'
        gcs.store[('bkt', 'up/part-001.csv')] = b'id,note\n1,hello\n'
        gcs.store[('bkt', 'bad_up/part-000.csv')] = b'id,note\n1,hello\n'
        gcs.store[('bkt', 'bad_up/part-001.csv')] = b'note\nmissing_id\n'

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('note', 'text')]}
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_in_rowcount = 1
        summary = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'up/part-*.csv',
            modes.LoadUpsert(conflict_columns=('id',)),
            modes.RequireExisting(),
        )
        assert summary.rows_loaded == 1
        upsert_sqls = [q for q, _ in pg_conn.executed if 'ON CONFLICT' in q]
        assert len(upsert_sqls) == 1
        assert '"note"' in upsert_sqls[0]
        assert b'1,hello\n' in b''.join(pg_conn.copy_in_data)

        pg_bad = FakePGConn(query_handler=_handler)
        with pytest.raises(ValueError, match='Conflict columns missing'):
            load_gcs_to_postgres(
                cast('Any', FakePostgresHook('postgres_conn', pg_bad)),
                cast('Any', gcs),
                'public.dst',
                'bkt',
                'bad_up/part-*.csv',
                modes.LoadUpsert(conflict_columns=('id',)),
                modes.RequireExisting(),
            )
        assert not any('CREATE TEMP TABLE' in q for q, _ in pg_bad.executed)

    def test_jsonl_nested_decimals_and_standalone_empty_objects(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'dec.jsonl')] = (
            b'{"id": 1, "v": {"cost": 12.34, "tags": [1.5, true, null]}}\n'
        )
        gcs.store[('bkt', 'nan.jsonl')] = b'{"id": 1, "v": {"cost": NaN}}\n'
        gcs.store[('bkt', 'empty_obj_mixed.jsonl')] = (
            b'{}\n{"id": 1, "note": "ok"}\n{}\n'
        )
        gcs.store[('bkt', 'only_empty_obj.jsonl')] = b'{}\n{}\n'

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('v', 'jsonb'), ('note', 'text')]}
            return {'rowcount': 1}

        pg_dec = FakePGConn(query_handler=_handler)
        pg_dec.copy_in_rowcount = 1
        s_dec = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_dec)),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'dec.jsonl',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert s_dec.rows_loaded == 1
        payload = pg_dec.copy_in_data[0].decode('utf-8')
        assert '""cost"": 12.34' in payload
        assert '[1.5, true, null]' in payload

        pg_nan = FakePGConn(query_handler=_handler)
        with pytest.raises(ValueError, match='Non-finite'):
            load_gcs_to_postgres(
                cast('Any', FakePostgresHook('postgres_conn', pg_nan)),
                cast('Any', gcs),
                'public.dst',
                'bkt',
                'nan.jsonl',
                modes.LoadAppend(),
                modes.RequireExisting(),
            )

        pg_mix = FakePGConn(query_handler=_handler)
        s_mix = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_mix)),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'empty_obj_mixed.jsonl',
            modes.LoadAppend(),
            modes.RequireExisting(),
            batch_size=1,
        )
        assert s_mix.rows_loaded == 3
        combined = b''.join(pg_mix.copy_in_data)
        assert combined.count(b',\n') == 2
        assert b'1,"ok"\n' in combined

        pg_only = FakePGConn(query_handler=_handler)
        with pytest.raises(ValueError, match='0 columns'):
            load_gcs_to_postgres(
                cast('Any', FakePostgresHook('postgres_conn', pg_only)),
                cast('Any', gcs),
                'public.dst',
                'bkt',
                'only_empty_obj.jsonl',
                modes.LoadReplace(),
                modes.RequireExisting(),
            )
        assert not any('TRUNCATE' in q for q, _ in pg_only.executed)

    def test_before_insert_trigger_zero_rowcount_aborts_csv_fallback_and_jsonl(
        self,
    ) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'fallback.csv')] = b'id,extra\n1,a\n'
        gcs.store[('bkt', 'fast.csv')] = b'id\n1\n'
        gcs.store[('bkt', 'rows.jsonl')] = b'{"id": 1}\n'
        gcs.store[('bkt', 'rows.parquet')] = _parquet_bytes(pa.table({'id': [1]}))

        class _RollbackTrackingConn(FakePGConn):
            def __init__(self, query_handler: Any) -> None:
                super().__init__(query_handler=query_handler)
                self.exit_exc_types: list[type[BaseException] | None] = []

            def __exit__(self, *args: object) -> None:
                self.exit_exc_types.append(cast('Any', args[0] if args else None))

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8')]}
            if 'IS NULL' in sql_text:
                return {'rows': [(False,)]}
            return {'rowcount': 0}

        for obj in ('fallback.csv', 'fast.csv', 'rows.jsonl', 'rows.parquet'):
            for strat in (
                modes.LoadReplace(),
                modes.LoadDeleteInsert('id > 0'),
                modes.LoadUpsert(conflict_columns=('id',)),
                modes.LoadPartitionSwap(column='id', pg_type='BIGINT'),
            ):
                pg_conn = _RollbackTrackingConn(query_handler=_handler)
                pg_conn.copy_in_rowcount = 0
                with pytest.raises(ValueError, match='0 rows were copied'):
                    load_gcs_to_postgres(
                        cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
                        cast('Any', gcs),
                        'public.dst',
                        'bkt',
                        obj,
                        strat,
                        modes.RequireExisting(),
                    )
                assert pg_conn.commits == 0
                assert pg_conn.exit_exc_types == [ValueError]
                sqls = [q for q, _ in pg_conn.executed]
                assert not any('ON CONFLICT' in q for q in sqls)
                assert not any('ATTACH PARTITION' in q for q in sqls)

    def test_partition_swap_detaches_and_drops_legacy_named_partition_by_bounds(
        self,
    ) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'legacy.parquet')] = _parquet_bytes(
            pa.table({'id': [1], 'dt': [datetime.date(2026, 1, 1)]})
        )
        new_part = _partition_name('events', '2026-01-01')
        seen_regclass_args: list[Any] = []

        def _legacy_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('dt', 'date')]}
            if 'IS NULL' in sql_text:
                return {'rows': [(False,)]}
            if 'SELECT DISTINCT' in sql_text:
                return {'rows': [(datetime.date(2026, 1, 1),)]}
            if 'FROM pg_inherits' in sql_text:
                seen_regclass_args.append(params)
                return {
                    'rows': [
                        (
                            'public',
                            'events_20260101',
                            "FOR VALUES FROM ('2026-01-01') TO ('2026-01-02')",
                        ),
                        (
                            'public',
                            'events_20260102',
                            "FOR VALUES FROM ('2026-01-02') TO ('2026-01-03')",
                        ),
                    ]
                }
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_legacy_handler)
        pg_conn.copy_in_rowcount = 1
        load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
            cast('Any', gcs),
            'public.events',
            'bkt',
            'legacy.parquet',
            modes.LoadPartitionSwap(column='dt', pg_type='DATE'),
            modes.RequireExisting(),
        )
        assert seen_regclass_args == [('"public"."events"',)]
        sqls = [q for q, _ in pg_conn.executed]
        detach_idx = next(i for i, q in enumerate(sqls) if 'DETACH PARTITION' in q)
        drop_idx = next(i for i, q in enumerate(sqls) if 'DROP TABLE IF EXISTS' in q)
        attach_idx = next(i for i, q in enumerate(sqls) if 'ATTACH PARTITION' in q)
        assert detach_idx < drop_idx < attach_idx
        assert '"public"."events_20260101"' in sqls[detach_idx]
        assert '"public"."events_20260101"' in sqls[drop_idx]
        assert f'"public"."{new_part}"' in sqls[attach_idx]
        assert not any('events_20260102' in q for q in sqls)

        # If target-named child is also attached with mismatching bounds, fail before DDL
        def _collision_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'FROM pg_inherits' in sql_text:
                return {
                    'rows': [
                        (
                            'public',
                            'events_20260101',
                            "FOR VALUES FROM ('2026-01-01') TO ('2026-01-02')",
                        ),
                        (
                            'public',
                            new_part,
                            "FOR VALUES FROM ('2026-01-05') TO ('2026-01-06')",
                        ),
                    ]
                }
            return _legacy_handler(sql_text, params)

        pg_bad = FakePGConn(query_handler=_collision_handler)
        pg_bad.copy_in_rowcount = 1
        with pytest.raises(ValueError, match='do not match expected'):
            load_gcs_to_postgres(
                cast('Any', FakePostgresHook('postgres_conn', pg_bad)),
                cast('Any', gcs),
                'public.events',
                'bkt',
                'legacy.parquet',
                modes.LoadPartitionSwap(column='dt', pg_type='DATE'),
                modes.RequireExisting(),
            )
        assert not any('DETACH PARTITION' in q for q, _ in pg_bad.executed)
        assert not any('DROP TABLE' in q for q, _ in pg_bad.executed)

    def test_csv_preflight_quotes_whitespace_and_large_fields(self) -> None:
        large_csv = b'name\n' + b'x' * 140_000 + b'\n'
        large_fallback_csv = b'name,extra\n' + b'x' * 140_000 + b',y\n'

        assert _csv_has_data_rows(io.BytesIO(b'id,other\n\n')) is False
        assert _csv_has_data_rows(io.BytesIO(b'id,other\n  \r\n')) is False
        assert _csv_has_data_rows(io.BytesIO(b'"col\n""1""",other\n\n')) is False
        assert _csv_has_data_rows(io.BytesIO(b'name\n""\n')) is True
        assert _csv_has_data_rows(io.BytesIO(b'name\n" "\n')) is True
        assert _csv_has_data_rows(io.BytesIO(b'"col\n""1""",other\n""\n')) is True
        assert _csv_has_data_rows(io.BytesIO(large_csv)) is True

        gcs = FakeGCSHook()
        gcs.store[('bkt', 'blank.csv')] = b'id,other\n\n'
        gcs.store[('bkt', 'quoted_empty.csv')] = b'name\n""\n'
        gcs.store[('bkt', 'quoted_space.csv')] = b'name\n" "\n'
        gcs.store[('bkt', 'large_fast.csv')] = large_csv
        gcs.store[('bkt', 'large_fallback.csv')] = large_fallback_csv

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('name', 'text')]}
            return {'rowcount': 1}

        pg_blank = FakePGConn(query_handler=_handler)
        s_blank = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_blank)),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'blank.csv',
            modes.LoadReplace(),
            modes.RequireExisting(),
        )
        assert s_blank.rows_loaded == 0
        assert not any('TRUNCATE' in q for q, _ in pg_blank.executed)

        for obj in (
            'quoted_empty.csv',
            'quoted_space.csv',
            'large_fast.csv',
            'large_fallback.csv',
        ):
            pg_conn = FakePGConn(query_handler=_handler)
            pg_conn.copy_in_rowcount = 1
            summary = load_gcs_to_postgres(
                cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
                cast('Any', gcs),
                'public.dst',
                'bkt',
                obj,
                modes.LoadReplace(),
                modes.RequireExisting(),
            )
            assert summary.rows_loaded == 1
            assert any('TRUNCATE' in q for q, _ in pg_conn.executed)

    def test_explicit_object_list_loads_without_wildcard_expansion(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'part-000.parquet')] = _parquet_bytes(pa.table({'id': [1]}))
        gcs.store[('bkt', 'part-001.parquet')] = _parquet_bytes(pa.table({'id': [2]}))
        gcs.store[('bkt', 'part-999-foreign.parquet')] = _parquet_bytes(
            pa.table({'id': [999]})
        )

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8')]}
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_in_rowcount = 1
        op = GCSToPostgresOperator(
            task_id='load_manifest',
            target_table_name='public.dst',
            bucket_name='bkt',
            object_name=['part-000.parquet', 'part-001.parquet'],
            postgres_conn_id='postgres_conn',
        )
        assert op.inlets == [
            Asset(uri='gs://bkt/part-000.parquet'),
            Asset(uri='gs://bkt/part-001.parquet'),
        ]
        summary = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            ['part-000.parquet', 'part-001.parquet'],
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert summary.rows_loaded == 2
        combined = b''.join(pg_conn.copy_in_data)
        assert b'1\n' in combined
        assert b'2\n' in combined
        assert b'999' not in combined

    def test_multiline_quoted_csv_header_fast_copy_and_arrow_fallback(self) -> None:
        gcs = FakeGCSHook()
        fast_payload = b'"col\n1",col2\n1,a\n'
        fallback_payload = b'"col\n1",col2,extra\n007,a,x\n'
        gcs.store[('bkt', 'multiline_fast.csv')] = fast_payload
        gcs.store[('bkt', 'multiline_fallback.csv')] = fallback_payload

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('col\n1', 'text'), ('col2', 'text')]}
            return {'rowcount': 1}

        pg_fast = FakePGConn(query_handler=_handler)
        pg_fast.copy_in_rowcount = 1
        fast_summary = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_fast)),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'multiline_fast.csv',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert fast_summary.rows_loaded == 1
        assert fast_summary.bytes_processed == len(fast_payload)
        assert b''.join(pg_fast.copy_in_data) == fast_payload
        assert '"col\n1"' in pg_fast.copy_statements[0]

        pg_fb = FakePGConn(query_handler=_handler)
        pg_fb.copy_in_rowcount = 1
        fb_summary = load_gcs_to_postgres(
            cast('Any', FakePostgresHook('postgres_conn', pg_fb)),
            cast('Any', gcs),
            'public.dst',
            'bkt',
            'multiline_fallback.csv',
            modes.LoadAppend(),
            modes.RequireExisting(),
        )
        assert fb_summary.rows_loaded == 1
        fb_data = b''.join(pg_fb.copy_in_data)
        assert b'"007","a"\n' in fb_data

    def test_renders_templated_update_where_before_execute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_strategies: list[modes.LoadStrategy] = []

        def _fake_load(
            pg: Any,
            gcs: Any,
            tbl: str,
            bkt: str,
            obj: Any,
            strat: modes.LoadStrategy,
            tc: Any,
            bsz: int,
            gp: bool,
            lto: Any,
            sto: Any,
            *,
            log: Any = None,
        ) -> modes.OperationSummary:
            _ = (pg, gcs, tbl, bkt, obj, tc, bsz, gp, lto, sto, log)
            captured_strategies.append(strat)
            return modes.OperationSummary('load', rows_loaded=1, format_used='parquet')

        monkeypatch.setattr(
            'airsql.transfers.gcs_postgres.load_gcs_to_postgres', _fake_load
        )
        op = GCSToPostgresOperator(
            task_id='tmpl_update_where',
            target_table_name='public.dst',
            bucket_name='my-bucket',
            object_name='data.parquet',
            postgres_conn_id='postgres_conn',
            conflict_columns=['id'],
            update_where="EXCLUDED.dt >= '{{ ds }}'",
        )
        assert 'update_where' in op.template_fields
        op.render_template_fields({'ds': '2026-01-15'})
        assert op.update_where == "EXCLUDED.dt >= '2026-01-15'"
        assert op.execute({}) == 'public.dst'
        assert isinstance(captured_strategies[0], modes.LoadUpsert)
        assert captured_strategies[0].update_where == "EXCLUDED.dt >= '2026-01-15'"
