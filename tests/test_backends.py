"""Unit tests for Table, backend resolution, PostgresBackend, and BigQueryBackend."""

from __future__ import annotations

import datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk import Asset
from airflow.sdk.bases.hook import BaseHook
from google.cloud import bigquery as bq
from pydantic import ValidationError

from airsql import modes
from airsql.backends import resolve_backend, resolve_update_columns
from airsql.backends.bigquery import BigQueryBackend, _merge_sql
from airsql.backends.postgres import PostgresBackend
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakePGConn, FakePostgresHook

if TYPE_CHECKING:
    import pandas as pd


class TestTableContract:
    """Verify Table immutability, pure __str__, dialect detection, and Assets."""

    def test_str_is_pure_without_io(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _boom(cls: Any, conn_id: str) -> None:
            raise AssertionError(f'Unexpected I/O for {conn_id}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
        t1 = Table(conn_id='pg', table_name='analytics.orders')
        t2 = Table(conn_id='bq', table_name='ds.orders', project='my-proj')
        assert str(t1) == 'analytics.orders'
        assert str(t2) == '`my-proj.ds.orders`'

    def test_frozen_and_forbid_extra_kwargs(self) -> None:
        with pytest.raises(ValidationError):
            cast('Any', Table)(conn_id='pg', table_name='public.t', unknown_field=123)

        tbl = Table(conn_id='pg', table_name='public.t')
        with pytest.raises(ValidationError):
            cast('Any', tbl).table_name = 'public.other'

    def test_sql_substring_in_conn_id_not_misclassified_as_postgres(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _missing(cls: Any, conn_id: str) -> None:
            raise RuntimeError(f'Missing {conn_id}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_missing))
        t_sql = Table(conn_id='analytics_sql_conn', table_name='ds.t')
        assert t_sql.resolve_dialect() is None
        assert not t_sql.is_postgres
        assert not t_sql.is_bigquery

        t_pg = Table(conn_id='my_postgres_db', table_name='public.t')
        assert t_pg.resolve_dialect() == 'postgres'

        t_bq = Table(conn_id='my_gcp_conn', table_name='ds.t')
        assert t_bq.resolve_dialect() == 'bigquery'

    def test_as_asset_produces_real_airflow_assets(
        self, conn_registry: dict[str, str]
    ) -> None:
        pg_table = Table(conn_id='postgres_conn', table_name='public.users')
        bq_table = Table(conn_id='bigquery_conn', table_name='analytics.events')

        pg_asset = pg_table.as_asset()
        bq_asset = bq_table.as_asset()

        assert isinstance(pg_asset, Asset)
        assert isinstance(bq_asset, Asset)
        assert pg_asset.uri == 'airsql://postgres/public.users'
        assert bq_asset.uri == 'airsql://bigquery/analytics.events'

    def test_bigquery_table_id_variants(self) -> None:
        assert (
            Table(conn_id='bq', table_name='ds.tbl').bigquery_table_id('proj')
            == 'proj.ds.tbl'
        )
        assert (
            Table(conn_id='bq', table_name='p1.ds.tbl').bigquery_table_id('p2')
            == 'p1.ds.tbl'
        )
        assert (
            Table(
                conn_id='bq', table_name='p1.ds.tbl', project='override'
            ).bigquery_table_id()
            == 'override.ds.tbl'
        )
        with pytest.raises(ValueError, match='Invalid BigQuery table name'):
            Table(conn_id='bq', table_name='only_one_part').bigquery_table_id()


class TestResolveBackend:
    """Verify resolve_backend maps Airflow connection types accurately."""

    @pytest.mark.parametrize(
        ('conn_id', 'expected_cls'),
        [
            ('postgres_conn', PostgresBackend),
            ('pg_src', PostgresBackend),
            ('bigquery_conn', BigQueryBackend),
            ('gcpbq_conn', BigQueryBackend),
            ('gcp_conn', BigQueryBackend),
        ],
    )
    def test_resolves_supported_conn_types(
        self, conn_registry: dict[str, str], conn_id: str, expected_cls: type
    ) -> None:
        backend = resolve_backend(conn_id)
        assert isinstance(backend, expected_cls)

    def test_rejects_unsupported_conn_type(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            BaseHook,
            'get_connection',
            classmethod(
                lambda cls, cid: SimpleNamespace(conn_id=cid, conn_type='mysql')
            ),
        )
        with pytest.raises(ValueError, match="Unsupported connection type 'mysql'"):
            resolve_backend('mysql_conn')


class TestPostgresBackend:
    """Verify PostgresBackend WriteModes, quoting, UUID temp tables, and dry_run."""

    def test_drop_table_quotes_schema_and_table(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )

        bk.drop_table(Table(conn_id='postgres_conn', table_name='analytics.user'))

        assert conn.commits == 1
        assert conn.executed == [('DROP TABLE IF EXISTS "analytics"."user"', None)]

    def test_execute_ddl_and_dry_run(self, monkeypatch: pytest.MonkeyPatch) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )

        dry_summary = bk.execute_ddl('CREATE TABLE t (id INT)', dry_run=True)
        assert dry_summary.dry_run is True
        assert conn.executed == []
        assert conn.commits == 0

        real_summary = bk.execute_ddl('CREATE TABLE t (id INT)', dry_run=False)
        assert real_summary.dry_run is False
        assert conn.executed == [('CREATE TABLE t (id INT)', None)]
        assert conn.commits == 1

    def test_execute_sql_to_table_dry_run_runs_explain_without_commit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        summary = bk.execute_sql_to_table(
            'SELECT 1 AS id', target, modes.Append(), dry_run=True
        )

        assert summary.dry_run is True
        assert conn.commits == 0
        assert conn.executed == [('EXPLAIN SELECT 1 AS id', None)]

    @pytest.mark.parametrize(
        ('mode', 'table_exists', 'expected_fragment'),
        [
            (
                modes.Append(),
                True,
                'INSERT INTO "public"."dst" SELECT * FROM (SELECT 1 AS id) AS _src',
            ),
            (modes.Append(), False, 'CREATE TABLE "public"."dst" AS SELECT 1 AS id'),
            (
                modes.Replace(truncate=False),
                True,
                'DROP TABLE IF EXISTS "public"."dst"',
            ),
            (
                modes.Replace(truncate=True),
                True,
                'TRUNCATE TABLE "public"."dst" RESTART IDENTITY',
            ),
        ],
    )
    def test_execute_sql_to_table_write_modes(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: modes.WriteMode,
        table_exists: bool,
        expected_fragment: str,
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(table_exists,)]}
            return {'rowcount': 3}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        summary = bk.execute_sql_to_table('SELECT 1 AS id', target, mode)

        assert summary.dry_run is False
        assert conn.commits == 1
        sqls = [q for q, _ in conn.executed]
        assert any(expected_fragment in q for q in sqls)
        assert not any('CASCADE' in q for q in sqls)

    def test_replace_partitioned_table_omits_cascade(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(
            conn_id='postgres_conn',
            table_name='public.part_dst',
            postgres_partition_by='dt',
        )
        bk.execute_sql_to_table(
            'SELECT CURRENT_DATE AS dt', target, modes.Replace(truncate=False)
        )
        sqls = [q for q, _ in conn.executed]
        assert 'DROP TABLE IF EXISTS "public"."part_dst"' in sqls
        assert not any('CASCADE' in q for q in sqls)

    def test_fail_if_exists_raises_when_table_present(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [(True,)]} if 'information_schema.tables' in sql_text else None
            )
        )
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        with pytest.raises(ValueError, match='already exists'):
            bk.execute_sql_to_table('SELECT 1', target, modes.FailIfExists())

    def test_write_dataframe_merge_uses_uuid_temp_table_and_upsert(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.columns' in sql_text:
                return {
                    'rows': [('id', 'integer'), ('name', 'text'), ('value', 'integer')]
                }
            return {'rowcount': len(sample_df)}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        summary = bk.write_dataframe(
            sample_df,
            target,
            modes.Merge(conflict_columns=('id',)),
        )

        assert summary.rows_loaded == 3
        sqls = [q for q, _ in conn.executed]
        assert any(
            'CREATE TEMP TABLE "_airsql_stg_' in q and 'ON COMMIT DROP' in q
            for q in sqls
        )
        assert any('ON CONFLICT ("id") DO UPDATE SET' in q for q in sqls)
        assert len(conn.copy_statements) == 1
        assert 'COPY "_airsql_stg_' in conn.copy_statements[0]

    def test_write_dataframe_rejects_execute_ddl_and_honors_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        with pytest.raises(TypeError, match='ExecuteDDL'):
            bk.write_dataframe(sample_df, target, modes.ExecuteDDL())

        summary = bk.write_dataframe(sample_df, target, modes.Append(), dry_run=True)
        assert summary.dry_run is True
        assert conn.executed == []
        assert conn.copy_statements == []


class TestBigQueryBackend:
    """Verify BigQueryBackend WriteModes, empty update_columns guard, UUID temp tables, and dry_run."""

    def test_merge_sql_omits_when_matched_when_update_columns_empty(self) -> None:
        stmt = _merge_sql(
            'proj.ds.tbl',
            '`proj.ds.tmp`',
            ['id', 'created_at'],
            ('id',),
            [],
            None,
        )
        assert 'WHEN MATCHED' not in stmt
        assert (
            'WHEN NOT MATCHED THEN INSERT (`id`, `created_at`) VALUES (source.`id`, source.`created_at`)'
            in stmt
        )

    def test_resolve_update_columns_excludes_conflict_and_audit_cols(self) -> None:
        cols = resolve_update_columns(
            ['id', 'name', 'created_at', 'updated_at'],
            ['id', 'name', 'created_at', 'updated_at'],
            ('id',),
            None,
        )
        assert cols == ['name']

    def test_execute_ddl_passes_dry_run_to_query_job_config(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)

        summary = bk.execute_ddl('CREATE TABLE ds.t (id INT64)', dry_run=True)

        assert summary.dry_run is True
        assert summary.bytes_processed == 1024
        assert len(hook.client.queries) == 1
        _, cfg, _ = hook.client.queries[0]
        assert cfg.dry_run is True

    def test_drop_table_uses_client_delete_table(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)

        bk.drop_table(Table(conn_id='bigquery_conn', table_name='ds.tbl'))

        assert hook.client.deleted_tables == ['test-project.ds.tbl']

    def test_write_dataframe_merge_creates_and_cleans_up_uuid_temp_table(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        hook = FakeBigQueryHook()
        hook.client.tables['test-project.ds.tbl'] = bq.Table(
            'test-project.ds.tbl',
            schema=[
                bq.SchemaField('id', 'INT64'),
                bq.SchemaField('name', 'STRING'),
                bq.SchemaField('value', 'INT64'),
            ],
        )
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')

        summary = bk.write_dataframe(
            sample_df,
            target,
            modes.Merge(conflict_columns=('id',)),
        )

        assert summary.rows_loaded == 3
        assert len(hook.client.loads) == 1
        _, tmp_id, cfg, _ = hook.client.loads[0]
        assert tmp_id.startswith('test-project.ds.tbl_tmp_')
        assert cfg.write_disposition == 'WRITE_TRUNCATE'
        assert hook.client.deleted_tables == [tmp_id]
        merge_sql, _, _ = hook.client.queries[-1]
        assert 'MERGE `test-project.ds.tbl` AS target' in merge_sql
        assert 'WHEN MATCHED THEN UPDATE SET' in merge_sql

    def test_write_dataframe_write_modes_and_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        hook = FakeBigQueryHook()
        hook.client.tables['test-project.ds.tbl'] = bq.Table('test-project.ds.tbl')
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')

        dry = bk.write_dataframe(sample_df, target, modes.Append(), dry_run=True)
        assert dry.dry_run is True
        assert hook.client.loads == []

        bk.write_dataframe(sample_df, target, modes.FailIfExists())
        assert hook.client.loads[-1][2].write_disposition == 'WRITE_EMPTY'

        bk.write_dataframe(sample_df, target, modes.Replace(truncate=True))
        assert hook.client.loads[-1][2].write_disposition == 'WRITE_TRUNCATE'

    def test_query_parameters_handle_date_and_datetime(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        bk.execute_ddl(
            'SELECT @d, @ts',
            params={
                'd': datetime.date(2026, 1, 15),
                'ts': datetime.datetime(2026, 1, 15, 12, 0, tzinfo=datetime.UTC),
            },
        )
        _, cfg, _ = hook.client.queries[0]
        types = {p.name: p.type_ for p in cfg.query_parameters}
        assert types == {'d': 'DATE', 'ts': 'TIMESTAMP'}
