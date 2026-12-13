"""Unit tests for GCSToPostgresOperator and load_gcs_to_postgres."""

from __future__ import annotations

import io
from typing import Any, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from airsql import modes
from airsql.transfers import _common as cmn
from airsql.transfers._pg_copy import load_gcs_to_postgres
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
