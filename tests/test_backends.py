"""Unit tests for Table, backend resolution, PostgresBackend, and BigQueryBackend."""

from __future__ import annotations

import datetime
import decimal
import sys
from types import SimpleNamespace
from typing import Any, cast

import airflow.providers.google.cloud.hooks.bigquery as bq_hook_mod
import pandas as pd
import pytest
from airflow.sdk import Asset
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.serde import deserialize, serialize
from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery as bq
from psycopg.sql import Identifier
from pydantic import ValidationError

import airsql
from airsql import modes
from airsql._lineage import build_openlineage_facets
from airsql.backends import resolve_backend, resolve_update_columns
from airsql.backends.bigquery import (
    BigQueryBackend,
    _merge_sql,
    _mode_fingerprint,
    _qp,
)
from airsql.backends.postgres import PostgresBackend, _copy_df, is_session_temp
from airsql.enums import PartitionType
from airsql.schema import (
    CanonicalType,
    ColumnSpec,
    SchemaContract,
    SchemaContractError,
    SchemaDiff,
)
from airsql.table import Table, build_asset_uri
from tests.conftest import (
    FakeBigQueryHook,
    FakeBQClient,
    FakeBQJob,
    FakePGConn,
    FakePostgresHook,
)


class TestTableContract:
    """Verify Table immutability, pure __str__, dialect detection, and Assets."""

    def test_str_is_pure_without_io(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _boom(cls: Any, conn_id: str) -> None:
            raise AssertionError(f'Unexpected I/O for {conn_id}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
        t1 = Table(conn_id='pg', table_name='analytics.orders')
        t2 = Table(conn_id='bq', table_name='ds.orders', project='my-proj')
        t3 = Table(conn_id='bq', table_name='old-proj.ds.orders', project='my-proj')
        assert str(t1) == 'analytics.orders'
        assert str(t2) == '`my-proj.ds.orders`'
        assert str(t3) == '`my-proj.ds.orders`'

    def test_frozen_and_forbid_extra_kwargs(self) -> None:
        with pytest.raises(ValidationError):
            cast('Any', Table)(conn_id='pg', table_name='public.t', unknown_field=123)

        tbl = Table(conn_id='pg', table_name='public.t')
        with pytest.raises(ValidationError):
            cast('Any', tbl).table_name = 'public.other'

    def test_deterministic_dialect_via_db_type_and_conn_type(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _boom(cls: Any, conn_id: str) -> None:
            raise AssertionError(f'Unexpected I/O for {conn_id}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
        t_pg = Table(conn_id='custom_id', table_name='public.t', db_type='postgres')
        t_bq = Table(conn_id='custom_id', table_name='ds.t', db_type='bigquery')
        assert t_pg.resolve_dialect() == 'postgres'
        assert t_pg.is_postgres
        assert t_bq.resolve_dialect() == 'bigquery'
        assert t_bq.is_bigquery

        def _missing(cls: Any, conn_id: str) -> None:
            raise RuntimeError(f'Missing {conn_id}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_missing))
        assert (
            Table(conn_id='my_postgres_db', table_name='public.t').resolve_dialect()
            is None
        )
        assert Table(conn_id='my_gcp_conn', table_name='ds.t').resolve_dialect() is None

        monkeypatch.setattr(
            BaseHook,
            'get_connection',
            classmethod(
                lambda cls, cid: SimpleNamespace(conn_id=cid, conn_type='postgresql')
            ),
        )
        assert (
            Table(conn_id='opaque_conn', table_name='public.t').resolve_dialect()
            == 'postgres'
        )

    def test_as_asset_and_build_asset_uri(self, conn_registry: dict[str, str]) -> None:
        pg_table = Table(conn_id='postgres_conn', table_name='public.users')
        bq_table = Table(conn_id='bigquery_conn', table_name='analytics.events')

        pg_asset = pg_table.as_asset()
        bq_asset = bq_table.as_asset()

        assert isinstance(pg_asset, Asset)
        assert isinstance(bq_asset, Asset)
        assert pg_asset.uri == 'airsql://database/postgres_conn/public.users'
        assert bq_asset.uri == 'airsql://database/bigquery_conn/analytics.events'
        assert (
            build_asset_uri('bigquery', 'bq', 'ds.tbl', project='p1')
            == 'airsql://database/bq/p1.ds.tbl'
        )
        assert (
            build_asset_uri('bigquery', 'bq', 'old.ds.tbl', project='p2')
            == 'airsql://database/bq/p2.ds.tbl'
        )
        assert (
            build_asset_uri('postgres', 'pg', 'public.tbl', project='ignored')
            == 'airsql://database/pg/public.tbl'
        )

    def test_temp_schema_and_temporary_mode_names(self) -> None:
        t_schema = Table(
            conn_id='postgres_conn',
            table_name='public.stage_orders',
            temporary=True,
            temp_schema='scratch',
        )
        assert t_schema.split_postgres_name() == ('scratch', 'stage_orders')
        assert t_schema.effective_postgres_name() == ('scratch', 'stage_orders')
        assert not is_session_temp(t_schema)

        t_session = Table(
            conn_id='postgres_conn',
            table_name='public.stage_orders',
            temporary=True,
            temp_schema='scratch',
            temporary_mode='session',
        )
        assert t_session.split_postgres_name() == ('public', 'stage_orders')
        assert t_session.effective_postgres_name() == (None, 'stage_orders')
        assert is_session_temp(t_session)

    def test_pandas_3_dataframe_airflow_serde_roundtrip(self) -> None:
        assert int(pd.__version__.split('.')[0]) >= 3
        assert airsql.DeleteInsert is modes.DeleteInsert
        df = pd.DataFrame({'id': [1, 2], 'name': ['alice', 'bob']})
        serialized = cast('dict[str, Any]', serialize(df))
        restored = deserialize(serialized)
        assert isinstance(restored, pd.DataFrame)
        assert restored.equals(df)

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

    def test_forwards_location_to_bigquery_backend(
        self, conn_registry: dict[str, str]
    ) -> None:
        backend = resolve_backend('bigquery_conn', location='EU')
        assert isinstance(backend, BigQueryBackend)
        assert backend.location == 'EU'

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
        assert real_summary.rows_extracted == 0
        assert real_summary.rows_loaded == 0
        assert conn.executed == [('CREATE TABLE t (id INT)', None)]
        assert conn.commits == 1

        conn.default_rowcount = 7
        counted_summary = bk.execute_ddl('DELETE FROM t WHERE id > 0', dry_run=False)
        assert counted_summary.rows_extracted == 7
        assert counted_summary.rows_loaded == 7

        conn.default_rowcount = -1
        neg_summary = bk.execute_ddl('CREATE INDEX idx_t ON t (id)', dry_run=False)
        assert neg_summary.rows_extracted == 0
        assert neg_summary.rows_loaded == 0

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
        assert conn.rollbacks == 1
        assert conn.executed == [
            ('SET LOCAL TRANSACTION READ ONLY', None),
            ('EXPLAIN SELECT 1 AS id', None),
        ]

    def test_append_sql_inserts_by_column_name_with_serial_target_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target_cols = [
            ('id', 'bigint'),
            ('table_name', 'text'),
            ('action', 'text'),
            ('payload', 'text'),
            ('updated_at', 'timestamp without time zone'),
            ('created_at', 'timestamp without time zone'),
            ('actor', 'text'),
        ]
        src_cols = ['table_name', 'action', 'payload', 'updated_at', 'created_at']
        sql = (
            'SELECT table_name, action, payload, updated_at, created_at '
            'FROM analytics.audit'
        )

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': target_cols}
            if sql_text.startswith('SELECT * FROM (') and sql_text.endswith(
                'WHERE false'
            ):
                return {'description': [SimpleNamespace(name=c) for c in src_cols]}
            return {'rowcount': 5}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='analytics.table_update_log')

        summary = bk.execute_sql_to_table(sql, target, modes.Append())

        assert summary.rows_loaded == 5
        inserts = [q for q, _ in conn.executed if q.startswith('INSERT INTO')]
        assert len(inserts) == 1
        named = ', '.join(f'"{c}"' for c in src_cols)
        expected = (
            f'INSERT INTO "analytics"."table_update_log" ({named}) '  # noqa: S608
            f'SELECT {named} FROM ({sql}) AS _src'
        )
        assert inserts[0] == expected
        assert '"id"' not in inserts[0]
        assert '"actor"' not in inserts[0]

    def test_append_sql_raises_when_no_source_column_matches_target(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'bigint')]}
            return {'description': [SimpleNamespace(name='other')], 'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        with pytest.raises(ValueError, match='No incoming columns match'):
            bk.execute_sql_to_table('SELECT 1 AS other', target, modes.Append())

        assert not any(q.startswith('INSERT INTO') for q, _ in conn.executed)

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

    def test_session_temp_table_and_schema_creation_and_session_affinity(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if (
                'pg_my_temp_schema()' in sql_text
                and 'information_schema.tables' in sql_text
            ):
                return {'rows': [(False,)]}
            if (
                'pg_my_temp_schema()' in sql_text
                and 'information_schema.columns' in sql_text
            ):
                return {'rows': [('id', 'integer')]}
            return {'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        rollbacks = 0

        def _rollback() -> None:
            nonlocal rollbacks
            rollbacks += 1

        cast('Any', conn).rollback = _rollback
        hook_calls = 0

        def _hook() -> FakePostgresHook:
            nonlocal hook_calls
            hook_calls += 1
            return FakePostgresHook('postgres_conn', conn)

        bk = PostgresBackend(
            'postgres_conn', lock_timeout=2000, statement_timeout='10s'
        )
        monkeypatch.setattr(bk, '_get_hook', _hook)

        tmp_session = Table(
            conn_id='postgres_conn',
            table_name='public.sess_tmp',
            temporary=True,
            temporary_mode='session',
        )
        with bk.session(), bk.session():
            bk.execute_sql_to_table('SELECT 1 AS id', tmp_session, modes.Append())
            schema = bk.get_table_schema(tmp_session)
            assert schema == {'id': 'integer'}

        assert hook_calls == 1
        assert conn.commits == 1
        sqls = [q for q, _ in conn.executed]
        assert any('CREATE TEMP TABLE "sess_tmp" AS SELECT 1 AS id' in q for q in sqls)
        assert any("set_config('lock_timeout'" in q for q, _ in conn.executed)
        assert any("set_config('statement_timeout'" in q for q, _ in conn.executed)

        with pytest.raises(RuntimeError, match='boom'), bk.session():
            raise RuntimeError('boom')
        assert rollbacks == 1

        schema_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [(False,)]}
                if 'information_schema.tables' in sql_text
                else {'rowcount': 1}
            )
        )
        bk2 = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk2, '_get_hook', lambda: FakePostgresHook('postgres_conn', schema_conn)
        )
        tmp_schema = Table(
            conn_id='postgres_conn',
            table_name='public.stg_tmp',
            temporary=True,
            temp_schema='scratch',
        )
        bk2.execute_sql_to_table('SELECT 1 AS id', tmp_schema, modes.Append())
        schema_sqls = [q for q, _ in schema_conn.executed]
        assert 'CREATE SCHEMA IF NOT EXISTS "scratch"' in schema_sqls
        assert 'CREATE TABLE "scratch"."stg_tmp" AS SELECT 1 AS id' in schema_sqls

    def test_delete_insert_sql_and_dataframe(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        exists_flag = True

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(exists_flag,)]}
            return {'rowcount': 2}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')
        mode = modes.DeleteInsert(where="dt = '2026-01-15'")

        bk.execute_sql_to_table('SELECT 1 AS id', target, mode)
        sqls = [q for q, _ in conn.executed]
        assert 'DELETE FROM "public"."dst" WHERE dt = \'2026-01-15\'' in sqls
        assert (
            'INSERT INTO "public"."dst" SELECT * FROM (SELECT 1 AS id) AS _src' in sqls
        )

        conn.executed.clear()
        exists_flag = False
        bk.write_dataframe(sample_df, target, mode)
        df_sqls = [q for q, _ in conn.executed]
        assert any('CREATE TABLE "public"."dst"' in q for q in df_sqls)
        assert len(conn.copy_statements) == 1

    def test_read_records_and_read_scalar_without_pandas(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _boom_df(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError('pandas.DataFrame must not be called')

        monkeypatch.setattr(pd, 'DataFrame', _boom_df)
        desc = [SimpleNamespace(name='id'), SimpleNamespace(name='name')]
        rows: list[tuple[Any, ...]] = [(1, 'alice'), (2, 'bob')]
        conn = FakePGConn(
            query_handler=lambda s, p: {'description': desc, 'rows': rows}
        )
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )

        assert bk.read_records('SELECT id, name FROM t') == [
            {'id': 1, 'name': 'alice'},
            {'id': 2, 'name': 'bob'},
        ]
        assert bk.read_records('SELECT id, name FROM t', as_dict=False) == [
            (1, 'alice'),
            (2, 'bob'),
        ]
        assert bk.read_scalar('SELECT id FROM t') == 1

        rows.clear()
        assert bk.read_records('SELECT id FROM t') == []
        assert bk.read_scalar('SELECT id FROM t') is None
        sc_op_rows = [(0,)]
        rows.clear()
        rows.extend(sc_op_rows)
        assert bk.read_scalar('SELECT 0') == 0

    def test_cur_commits_false_rolls_back_and_dry_run_rejects_multi_stmt(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        bk.read_scalar('SELECT 1')
        assert conn.rollbacks == 1
        assert conn.commits == 0

        for bad_sql in (
            'SELECT 1; DROP TABLE public.dst',
            'SELECT 1; -- trailing\nDELETE FROM public.dst',
            'SELECT 1;;',
            '; SELECT 1',
        ):
            conn.executed.clear()
            with pytest.raises(ValueError, match='Multi-statement SQL'):
                bk.execute_sql_to_table(bad_sql, target, modes.Append(), dry_run=True)
            assert conn.executed == []

        for ok_sql in (
            'SELECT 1;',
            "SELECT ';' AS s; -- ok",
            "SELECT E'a\\';b' AS s",
            'SELECT "a;b" FROM public.src',
            'SELECT $$a;b$$ AS s',
            'SELECT $tag$a;b$tag$ AS s',
            'SELECT 1 /* outer /* ; */ ; */',
        ):
            conn.executed.clear()
            summary = bk.execute_sql_to_table(
                ok_sql, target, modes.Append(), dry_run=True
            )
            assert summary.dry_run is True
            assert conn.executed[0] == ('SET LOCAL TRANSACTION READ ONLY', None)
            assert conn.executed[1][0].startswith('EXPLAIN ')

    def test_delete_insert_passes_bound_query_params_to_delete(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn(
            query_handler=lambda s, p: (
                {'rows': [(True,)]}
                if 'information_schema.tables' in s
                else {'rowcount': 1}
            )
        )
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')
        mode = modes.DeleteInsert(where='dt = %(dt)s')
        qp = {'dt': '2026-01-15'}

        bk.execute_sql_to_table('SELECT %(dt)s AS dt', target, mode, params=qp)
        delete_calls = [
            (q, p)
            for q, p in conn.executed
            if q.startswith('DELETE FROM "public"."dst"')
        ]
        assert delete_calls == [
            ('DELETE FROM "public"."dst" WHERE dt = %(dt)s', {'dt': '2026-01-15'})
        ]

    def test_session_temp_safety_when_absent_and_present(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        sess_exists = False

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if (
                'pg_my_temp_schema()' in sql_text
                and 'information_schema.tables' in sql_text
            ):
                return {'rows': [('pg_temp_7',)] if sess_exists else []}
            if (
                'pg_my_temp_schema()' in sql_text
                and 'information_schema.columns' in sql_text
            ):
                return {
                    'rows': [('id', 'integer'), ('name', 'text'), ('value', 'integer')]
                }
            return {'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        sess_tbl = Table(
            conn_id='postgres_conn',
            table_name='public.sess_tmp',
            temporary=True,
            temporary_mode='session',
        )

        # Absent session temp: drop_table is a no-op, Replace/DeleteInsert skip DROP/TRUNCATE/DELETE, Merge raises
        bk.drop_table(sess_tbl)
        assert not any('DROP TABLE' in q for q, _ in conn.executed)

        for mode in (
            modes.Replace(truncate=False),
            modes.Replace(truncate=True),
            modes.DeleteInsert(where='id = 1'),
        ):
            conn.executed.clear()
            bk.execute_sql_to_table('SELECT 1 AS id', sess_tbl, mode)
            sqls = [q for q, _ in conn.executed]
            assert not any(
                k in q for q in sqls for k in ('DROP TABLE', 'TRUNCATE', 'DELETE FROM')
            )

        conn.executed.clear()
        with pytest.raises(ValueError, match='does not exist'):
            bk.execute_sql_to_table(
                'SELECT 1 AS id',
                sess_tbl,
                modes.Merge(conflict_columns=('id',), pre_truncate=True),
            )
        assert not any('TRUNCATE' in q for q, _ in conn.executed)

        # Existing session temp: all DDL/DML qualified with resolved pg_temp_7 schema
        sess_exists = True
        conn.executed.clear()
        bk.drop_table(sess_tbl)
        assert ('DROP TABLE IF EXISTS "pg_temp_7"."sess_tmp"', None) in conn.executed

        conn.executed.clear()
        bk.execute_sql_to_table(
            'SELECT 1 AS id', sess_tbl, modes.Replace(truncate=True)
        )
        sqls = [q for q, _ in conn.executed]
        assert 'TRUNCATE TABLE "pg_temp_7"."sess_tmp" RESTART IDENTITY' in sqls
        assert (
            'INSERT INTO "pg_temp_7"."sess_tmp" SELECT * FROM (SELECT 1 AS id) AS _src'
            in sqls
        )

        conn.executed.clear()
        bk.execute_sql_to_table(
            'SELECT 1 AS id',
            sess_tbl,
            modes.DeleteInsert(where='id = %(id)s'),
            params={'id': 1},
        )
        assert (
            'DELETE FROM "pg_temp_7"."sess_tmp" WHERE id = %(id)s',
            {'id': 1},
        ) in conn.executed

        conn.executed.clear()
        bk.write_dataframe(
            sample_df,
            sess_tbl,
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
        )
        df_sqls = [q for q, _ in conn.executed]
        assert 'TRUNCATE TABLE "pg_temp_7"."sess_tmp" RESTART IDENTITY' in df_sqls
        assert any(
            '(LIKE "pg_temp_7"."sess_tmp" INCLUDING DEFAULTS)' in q for q in df_sqls
        )
        assert any('INSERT INTO "pg_temp_7"."sess_tmp" AS target' in q for q in df_sqls)

        bk.write_dataframe(sample_df, sess_tbl, modes.Replace(truncate=True))
        assert 'COPY "pg_temp_7"."sess_tmp"' in conn.copy_statements[-1]

    def test_partitioned_sql_uses_randomized_probe_and_to_regclass(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [('dt', 'date')]} if 'to_regclass(' in sql_text else None
            )
        )
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        part_tbl = Table(
            conn_id='postgres_conn',
            table_name='public.part_dst',
            postgres_partition_by='dt',
        )
        bk.execute_sql_to_table('SELECT CURRENT_DATE AS dt', part_tbl, modes.Append())
        probe_create = next(
            q for q, _ in conn.executed if 'CREATE TEMP TABLE "_airsql_probe_' in q
        )
        probe_reg = next((q, p) for q, p in conn.executed if 'to_regclass(%s)' in q)
        assert probe_reg[1] is not None
        assert probe_reg[1][0].startswith('pg_temp._airsql_probe_')
        probe_short = probe_reg[1][0].removeprefix('pg_temp.')
        assert f'CREATE TEMP TABLE "{probe_short}"' in probe_create

    def test_table_exists_for_regular_schema_and_session_temp(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        exists_flag = True

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if (
                'pg_my_temp_schema()' in sql_text
                and 'information_schema.tables' in sql_text
            ):
                return {'rows': [('pg_temp_3',)] if exists_flag else []}
            if 'information_schema.tables' in sql_text:
                return {'rows': [(exists_flag,)]}
            return None

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )

        reg = Table(conn_id='postgres_conn', table_name='public.dst')
        sess = Table(
            conn_id='postgres_conn',
            table_name='public.tmp',
            temporary=True,
            temporary_mode='session',
        )
        assert bk.table_exists(reg) is True
        assert bk.table_exists(sess) is True
        exists_flag = False
        assert bk.table_exists(reg) is False
        assert bk.table_exists(sess) is False

    def test_write_dataframe_merge_pre_dml_validation_and_staging_order(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'integer'), ('label', 'text')]}
            return {'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        # Astra exact probe: target (id, label), df (other), Merge(('id',), pre_truncate=True)
        with pytest.raises(ValueError, match='No incoming columns match'):
            bk.write_dataframe(
                pd.DataFrame({'other': [1]}),
                target,
                modes.Merge(('id',), pre_truncate=True),
            )
        sqls = [q for q, _ in conn.executed]
        assert not any('TRUNCATE' in q for q in sqls)
        assert not any('CREATE TEMP TABLE' in q for q in sqls)
        assert conn.copy_statements == []

        # Missing conflict column in source DataFrame
        conn.executed.clear()
        with pytest.raises(ValueError, match='Conflict columns not found in source'):
            bk.write_dataframe(
                pd.DataFrame({'label': ['a']}),
                target,
                modes.Merge(('id',), pre_truncate=True),
            )
        assert not any('TRUNCATE' in q for q, _ in conn.executed)

        # Missing conflict column in target table
        conn.executed.clear()
        with pytest.raises(ValueError, match='Conflict columns not found in target'):
            bk.write_dataframe(
                pd.DataFrame({'id': [1], 'key': [2], 'label': ['a']}),
                target,
                modes.Merge(('key',), pre_truncate=True),
            )
        assert not any('TRUNCATE' in q for q, _ in conn.executed)

        # update_columns validated against common columns
        conn.executed.clear()
        with pytest.raises(ValueError, match='Update columns not found in source'):
            bk.write_dataframe(
                pd.DataFrame({'id': [1], 'extra': ['x']}),
                target,
                modes.Merge(('id',), update_columns=('extra',), pre_truncate=True),
            )
        assert not any('TRUNCATE' in q for q, _ in conn.executed)

        # Mismatched non-empty columns on Replace(truncate=True) & DeleteInsert fail before DML
        for bad_df in (
            pd.DataFrame({'other': [1]}),
            pd.DataFrame(columns=['other']),
        ):
            for m in (modes.Replace(truncate=True), modes.DeleteInsert(where='id = 1')):
                conn.executed.clear()
                with pytest.raises(ValueError, match='No incoming columns match'):
                    bk.write_dataframe(bad_df, target, m)
                assert not any(
                    'TRUNCATE' in q or 'DELETE FROM' in q for q, _ in conn.executed
                )

    def test_write_dataframe_merge_staging_before_truncate_and_rollback(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'integer'), ('label', 'text')]}
            return {'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        # Merge(pre_truncate=True) stages temp table & COPY FIRST, then TRUNCATE, then INSERT
        valid_df = pd.DataFrame({'id': [1], 'label': ['ok']})
        bk.write_dataframe(valid_df, target, modes.Merge(('id',), pre_truncate=True))
        sqls = [q for q, _ in conn.executed]
        tmp_idx = next(
            i for i, q in enumerate(sqls) if 'CREATE TEMP TABLE "_airsql_stg_' in q
        )
        trunc_idx = next(i for i, q in enumerate(sqls) if 'TRUNCATE TABLE' in q)
        ins_idx = next(i for i, q in enumerate(sqls) if 'ON CONFLICT ("id")' in q)
        assert tmp_idx < trunc_idx < ins_idx

        # COPY failure during staging rolls back and NEVER runs TRUNCATE
        conn.executed.clear()
        conn.rollbacks = 0
        conn.commits = 0
        monkeypatch.setattr(
            'airsql.backends.postgres._copy_df',
            lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('copy failed')),
        )
        with pytest.raises(RuntimeError, match='copy failed'):
            bk.write_dataframe(
                valid_df, target, modes.Merge(('id',), pre_truncate=True)
            )
        assert not any('TRUNCATE' in q for q, _ in conn.executed)
        assert conn.rollbacks == 1
        assert conn.commits == 0

    def test_dry_run_inside_active_session_uses_independent_rollback_connection(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        session_conn = FakePGConn()
        dry_conn = FakePGConn()
        conns = [session_conn, dry_conn]
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conns.pop(0))
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        with bk.session():
            summary = bk.execute_sql_to_table(
                'SELECT 1 AS id', target, modes.Append(), dry_run=True
            )
            assert summary.dry_run is True
            bk.execute_sql_to_table('SELECT 2 AS id', target, modes.Append())

        assert dry_conn.executed == [
            ('SET LOCAL TRANSACTION READ ONLY', None),
            ('EXPLAIN SELECT 1 AS id', None),
        ]
        assert dry_conn.rollbacks == 1
        assert dry_conn.closes == 1
        assert dry_conn.commits == 0

        sess_sqls = [q for q, _ in session_conn.executed]
        assert not any('READ ONLY' in q for q in sess_sqls)
        assert session_conn.rollbacks == 0
        assert session_conn.commits == 1

    def test_write_dataframe_rejects_zero_col_unmatched_orig_and_zero_row_pre_truncate_postgres(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'integer'), ('updated_at', 'timestamp')]}
            return {'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        # (a) Zero-column DataFrame with index=[0, 1] + Replace(truncate=True)
        with pytest.raises(ValueError, match='no columns'):
            bk.write_dataframe(
                pd.DataFrame(index=[0, 1]), target, modes.Replace(truncate=True)
            )
        assert not any('TRUNCATE' in q for q, _ in conn.executed)
        assert conn.commits == 0

        # (b) Zero-column DataFrame([{}]) + DeleteInsert('TRUE')
        conn.executed.clear()
        with pytest.raises(ValueError, match='no columns'):
            bk.write_dataframe(
                pd.DataFrame([{}]), target, modes.DeleteInsert(where='TRUE')
            )
        assert not any('DELETE' in q for q, _ in conn.executed)
        assert conn.commits == 0

        # (c) Unmatched original columns with timestamp_column='updated_at'
        for mode in (
            modes.Replace(truncate=True),
            modes.DeleteInsert(where='TRUE'),
            modes.Append(),
            modes.Merge(('id',), pre_truncate=True),
        ):
            conn.executed.clear()
            with pytest.raises(ValueError, match='No incoming columns match'):
                bk.write_dataframe(
                    pd.DataFrame({'other': [5]}),
                    target,
                    mode,
                    timestamp_column='updated_at',
                )
            assert not any(
                k in q for q, _ in conn.executed for k in ('TRUNCATE', 'DELETE')
            )
            assert conn.copy_statements == []

        # Positive: matched original column + timestamp_column includes updated_at in copy
        conn.executed.clear()
        bk.write_dataframe(
            pd.DataFrame({'id': [1]}),
            target,
            modes.Replace(truncate=True),
            timestamp_column='updated_at',
        )
        assert 'COPY "public"."dst" ("id", "updated_at")' in conn.copy_statements[-1]

        # (d) Valid-schema 0-row Merge(pre_truncate=True) refuses TRUNCATE after staging
        conn.executed.clear()
        conn.commits = 0
        empty_valid = pd.DataFrame({
            'id': pd.Series([], dtype='int64'),
            'updated_at': pd.Series([], dtype='object'),
        })
        with pytest.raises(ValueError, match='pre_truncate'):
            bk.write_dataframe(
                empty_valid, target, modes.Merge(('id',), pre_truncate=True)
            )
        assert not any('TRUNCATE' in q for q, _ in conn.executed)
        assert conn.commits == 0

        # Valid-schema 0-row Merge(pre_truncate=False) returns 0 cleanly
        conn.executed.clear()
        summary = bk.write_dataframe(
            empty_valid, target, modes.Merge(('id',), pre_truncate=False)
        )
        assert summary.rows_loaded == 0

    def test_before_insert_return_null_zero_rowcount_rolls_back_destructive_modes(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.columns' in sql_text:
                return {
                    'rows': [('id', 'integer'), ('name', 'text'), ('value', 'integer')]
                }
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'ON CONFLICT' in sql_text:
                return {'rowcount': 0}
            return {'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        # _copy_df respects authoritative cur.rowcount == 0 vs unknown (-1 -> len(df))
        conn.copy_in_rowcount = 0
        with conn.cursor() as cur:
            assert (
                _copy_df(
                    cast('Any', cur), sample_df, Identifier('public', 'dst'), ['id']
                )
                == 0
            )
        conn.copy_in_rowcount = -1
        with conn.cursor() as cur:
            assert _copy_df(
                cast('Any', cur), sample_df, Identifier('public', 'dst'), ['id']
            ) == len(sample_df)

        # Probes 1 & 2: Replace(truncate=True) and DeleteInsert('TRUE') with copy_in_rowcount=0
        for mode, sql_kw in (
            (modes.Replace(truncate=True), 'TRUNCATE TABLE'),
            (modes.DeleteInsert(where='TRUE'), 'DELETE FROM'),
        ):
            conn.copy_in_rowcount = 0
            conn.executed.clear()
            conn.commits = 0
            conn.rollbacks = 0
            with pytest.raises(ValueError, match='Refusing to commit'):
                bk.write_dataframe(sample_df, target, mode)
            assert any(sql_kw in q for q, _ in conn.executed)
            assert (conn.commits, conn.rollbacks) == (0, 1)

        # Probe 3a: Merge(('id',), pre_truncate=True) with staged COPY > 0 and ON CONFLICT rowcount == 0
        conn.copy_in_rowcount = len(sample_df)
        conn.executed.clear()
        conn.commits = 0
        conn.rollbacks = 0
        with pytest.raises(ValueError, match='Refusing to commit Merge'):
            bk.write_dataframe(
                sample_df, target, modes.Merge(('id',), pre_truncate=True)
            )
        assert any('TRUNCATE TABLE' in q for q, _ in conn.executed)
        assert (conn.commits, conn.rollbacks) == (0, 1)

        # Probe 3b: Merge(('id',), pre_truncate=True) with copy_in_rowcount == 0
        conn.copy_in_rowcount = 0
        conn.executed.clear()
        conn.commits = 0
        conn.rollbacks = 0
        with pytest.raises(ValueError, match='pre_truncate'):
            bk.write_dataframe(
                sample_df, target, modes.Merge(('id',), pre_truncate=True)
            )
        assert not any('TRUNCATE TABLE' in q for q, _ in conn.executed)
        assert (conn.commits, conn.rollbacks) == (0, 1)

    def test_session_savepoints_roll_back_rejected_destructive_modes(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.columns' in sql_text:
                return {
                    'rows': [('id', 'integer'), ('name', 'text'), ('value', 'integer')]
                }
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'ON CONFLICT' in sql_text:
                return {'rowcount': 0}
            return {'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        with bk.session():
            for mode, destructive_kw, copy_rc in (
                (modes.Replace(truncate=True), 'TRUNCATE TABLE', 0),
                (modes.DeleteInsert(where='TRUE'), 'DELETE FROM', 0),
                (
                    modes.Merge(('id',), pre_truncate=True),
                    'TRUNCATE TABLE',
                    len(sample_df),
                ),
            ):
                conn.executed.clear()
                conn.copy_in_rowcount = copy_rc
                with pytest.raises(ValueError, match='Refusing to commit'):
                    bk.write_dataframe(sample_df, target, mode)
                sqls = [q for q, _ in conn.executed]
                sp_idx = next(
                    i for i, q in enumerate(sqls) if q.startswith('SAVEPOINT ')
                )
                sp_name = sqls[sp_idx].split(' ', 1)[1]
                dest_idx = next(i for i, q in enumerate(sqls) if destructive_kw in q)
                rb_idx = sqls.index(f'ROLLBACK TO SAVEPOINT {sp_name}')
                rel_idx = sqls.index(f'RELEASE SAVEPOINT {sp_name}')
                assert sp_idx < dest_idx < rb_idx < rel_idx

            # Subsequent operation in the same session still commits cleanly
            conn.executed.clear()
            conn.copy_in_rowcount = len(sample_df)
            bk.write_dataframe(sample_df, target, modes.Append())
            sqls = [q for q, _ in conn.executed]
            sp_idx = next(i for i, q in enumerate(sqls) if q.startswith('SAVEPOINT '))
            sp_name = sqls[sp_idx].split(' ', 1)[1]
            assert f'RELEASE SAVEPOINT {sp_name}' in sqls
            assert not any(q.startswith('ROLLBACK TO SAVEPOINT') for q in sqls)

        assert (conn.commits, conn.rollbacks) == (1, 0)

    def test_session_defers_on_table_created_until_commit_and_discards_on_rollback(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [(False,)]}
                if 'information_schema.tables' in sql_text
                else {'rowcount': 1}
            )
        )
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        sql_tbl = Table(conn_id='postgres_conn', table_name='public.new_sql')
        df_tbl = Table(conn_id='postgres_conn', table_name='public.new_df')

        events: list[str] = []
        with bk.session():
            bk.execute_sql_to_table(
                'SELECT 1 AS id',
                sql_tbl,
                modes.Append(),
                on_table_created=lambda: events.append('sql'),
            )
            bk.write_dataframe(
                sample_df,
                df_tbl,
                modes.Append(),
                on_table_created=lambda: events.append('df'),
            )
            assert events == []
            assert conn.commits == 0

        assert conn.commits == 1
        assert events == ['sql', 'df']

        # Rollback discards queued callbacks without running them
        events.clear()
        conn.commits = 0
        conn.rollbacks = 0

        def _aborted_session() -> None:
            with bk.session():
                bk.execute_sql_to_table(
                    'SELECT 1 AS id',
                    sql_tbl,
                    modes.Append(),
                    on_table_created=lambda: events.append('sql_aborted'),
                )
                bk.write_dataframe(
                    sample_df,
                    df_tbl,
                    modes.Append(),
                    on_table_created=lambda: events.append('df_aborted'),
                )
                assert events == []
                raise RuntimeError('outer abort')

        with pytest.raises(RuntimeError, match='outer abort'):
            _aborted_session()

        assert (conn.commits, conn.rollbacks) == (0, 1)
        assert events == []

        # A subsequent empty session does not replay discarded callbacks
        with bk.session():
            pass
        assert events == []

    @pytest.mark.parametrize(
        ('sql', 'expected_core', 'src_cols'),
        [
            ('SELECT 1 AS id', 'SELECT 1 AS id', ['id']),
            ('SELECT 1 AS id;', 'SELECT 1 AS id', ['id']),
            ('SELECT 1 AS id;\n   ', 'SELECT 1 AS id', ['id']),
            ('SELECT 1 AS id; -- trailing comment', 'SELECT 1 AS id', ['id']),
            (
                "SELECT 1 AS id, ';' AS s;\n   ",
                "SELECT 1 AS id, ';' AS s",
                ['id', 's'],
            ),
        ],
    )
    def test_sql_to_table_normalizes_trailing_trivia_for_append_and_merge(
        self,
        monkeypatch: pytest.MonkeyPatch,
        sql: str,
        expected_core: str,
        src_cols: list[str],
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'bigint'), ('s', 'text')]}
            if sql_text.startswith('SELECT * FROM ('):
                return {'description': [SimpleNamespace(name=c) for c in src_cols]}
            return {'rowcount': 2}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        bk.execute_sql_to_table(sql, target, modes.Append())
        probe = next(q for q, _ in conn.executed if q.startswith('SELECT * FROM ('))
        insert = next(q for q, _ in conn.executed if q.startswith('INSERT INTO'))
        assert probe == (
            f'SELECT * FROM ({expected_core}) AS _src WHERE false'  # noqa: S608
        )
        named = ', '.join(f'"{c}"' for c in src_cols)
        assert insert == (
            f'INSERT INTO "public"."dst" ({named}) SELECT {named} '  # noqa: S608
            f'FROM ({expected_core}) AS _src'
        )
        assert '-- trailing comment' not in probe
        assert '-- trailing comment' not in insert
        if ';' not in expected_core:
            assert ';' not in probe
            assert ';' not in insert

        conn.executed.clear()
        bk.execute_sql_to_table(sql, target, modes.Merge(conflict_columns=('id',)))
        merge_probe = next(
            q for q, _ in conn.executed if q.startswith('SELECT * FROM (')
        )
        merge_stmt = next(q for q, _ in conn.executed if q.startswith('WITH _src AS'))
        assert merge_probe == (
            f'SELECT * FROM ({expected_core}) AS _src WHERE false'  # noqa: S608
        )
        assert merge_stmt.startswith(f'WITH _src AS ({expected_core}) INSERT INTO ')
        assert '-- trailing comment' not in merge_stmt
        if ';' not in expected_core:
            assert ';' not in merge_probe
            assert ';' not in merge_stmt

    @pytest.mark.parametrize(
        ('sql', 'expected_core'),
        [
            ('SELECT 1 AS id;', 'SELECT 1 AS id'),
            ('SELECT 1 AS id;\n   ', 'SELECT 1 AS id'),
            ('SELECT 1 AS id; -- trailing comment', 'SELECT 1 AS id'),
            ("SELECT ';' AS s;\n   ", "SELECT ';' AS s"),
        ],
    )
    def test_sql_to_table_dry_run_explains_normalized_single_statement(
        self,
        monkeypatch: pytest.MonkeyPatch,
        sql: str,
        expected_core: str,
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        summary = bk.execute_sql_to_table(sql, target, modes.Append(), dry_run=True)

        assert summary.dry_run is True
        assert conn.executed == [
            ('SET LOCAL TRANSACTION READ ONLY', None),
            (f'EXPLAIN {expected_core}', None),
        ]

    @pytest.mark.parametrize(
        'bad_sql',
        [
            'SELECT 1; DROP TABLE public.dst',
            'SELECT 1;;',
            '; SELECT 1',
        ],
    )
    def test_sql_to_table_rejects_multi_statement_in_write_path(
        self, monkeypatch: pytest.MonkeyPatch, bad_sql: str
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        with pytest.raises(ValueError, match='Multi-statement SQL'):
            bk.execute_sql_to_table(bad_sql, target, modes.Append(), dry_run=False)

        assert conn.executed == []

    @pytest.mark.parametrize(
        ('sql', 'expected'),
        [
            ('CREATE TABLE t (id INT);', 'CREATE TABLE t (id INT)'),
            ('CREATE TABLE t (id INT);\n   ', 'CREATE TABLE t (id INT)'),
            (
                'ALTER TABLE t ADD COLUMN b INT; CREATE VIEW v AS SELECT 1;\n',
                'ALTER TABLE t ADD COLUMN b INT; CREATE VIEW v AS SELECT 1',
            ),
        ],
    )
    def test_execute_ddl_normalizes_trailing_semicolon_and_keeps_multi_stmt(
        self, monkeypatch: pytest.MonkeyPatch, sql: str, expected: str
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )

        bk.execute_ddl(sql)

        assert conn.executed == [(expected, None)]

    def test_capture_target_snapshot_and_acquire_replace_lock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        missing_conn = FakePGConn(
            query_handler=lambda sql_text, _p: (
                {'rows': [(False,)]}
                if 'information_schema.tables' in sql_text
                else {'rows': []}
            )
        )
        missing_bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            missing_bk,
            '_get_hook',
            lambda: FakePostgresHook('postgres_conn', missing_conn),
        )
        assert missing_bk.capture_target_snapshot(target) == {
            'exists': False,
            'oid': None,
            'relkind': None,
        }

        existing_conn = FakePGConn(
            query_handler=lambda sql_text, _p: (
                {'rows': [(True,)]}
                if 'information_schema.tables' in sql_text
                else {'rows': [(4321, 'r')]}
                if 'FROM pg_class c' in sql_text
                else {'rows': [(True,)]}
                if 'pg_try_advisory_xact_lock' in sql_text
                else {'rows': []}
            )
        )
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', existing_conn)
        )
        assert bk.capture_target_snapshot(target) == {
            'exists': True,
            'oid': 4321,
            'relkind': 'r',
        }

        with bk.session():
            oid = bk.acquire_replace_lock(
                target, modes.Replace(reader_safe=True, writer_lock='fail_fast')
            )
        assert oid == 4321
        assert any(
            'pg_try_advisory_xact_lock' in sql_text
            for sql_text, _ in existing_conn.executed
        )

        contended_conn = FakePGConn(
            query_handler=lambda sql_text, _p: (
                {'rows': [(4321, 'r')]}
                if 'FROM pg_class c' in sql_text
                else {'rows': [(False,)]}
                if 'pg_try_advisory_xact_lock' in sql_text
                else {'rows': []}
            )
        )
        contended_bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            contended_bk,
            '_get_hook',
            lambda: FakePostgresHook('postgres_conn', contended_conn),
        )
        with (
            contended_bk.session(),
            pytest.raises(modes.ConcurrentSnapshotReplaceError),
        ):
            contended_bk.acquire_replace_lock(
                target, modes.Replace(reader_safe=True, writer_lock='fail_fast')
            )

    def test_materialize_staged_candidate_projection_raw_and_contract(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_conn', table_name='public.dst')
        cand = Table(
            conn_id='postgres_conn',
            table_name='_airsql_stg_dst',
            temporary=True,
            temporary_mode='session',
        )

        def _handler(sql_text: str, _p: Any) -> dict[str, Any]:
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'bigint'), ('name', 'text')]}
            if sql_text.startswith('SELECT * FROM ('):
                return {
                    'description': [
                        SimpleNamespace(name='name', type_code=25),
                        SimpleNamespace(name='id', type_code=20),
                        SimpleNamespace(name='extra', type_code=20),
                    ]
                }
            if 'FROM pg_attribute a' in sql_text:
                return {
                    'rows': [
                        ('id', 'bigint', False, False, None),
                        ('name', 'text', True, False, None),
                    ]
                }
            if sql_text.startswith('CREATE TEMP TABLE'):
                return {'rowcount': 3}
            return {'rows': []}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )

        # project_to_target=True projects matched target columns
        rows, cols, warnings = bk.materialize_staged_candidate(
            'SELECT name, id, extra FROM public.src',
            cand,
            target=target,
            mode=modes.Replace(),
            project_to_target=True,
        )
        assert rows == 3
        assert cols == ['name', 'id']
        assert warnings == ()
        create_sql = next(
            q for q, _ in conn.executed if q.startswith('CREATE TEMP TABLE')
        )
        assert (
            'SELECT "name", "id" FROM (SELECT name, id, extra FROM public.src)'
            in create_sql
        )

        # project_to_target=False with no contract materializes raw query
        conn.executed.clear()
        raw_rows, raw_cols, raw_warnings = bk.materialize_staged_candidate(
            'SELECT 1 AS id, 2 AS extra',
            cand,
            target=target,
            mode=modes.Replace(),
            project_to_target=False,
        )
        assert raw_rows == 3
        assert raw_cols == []
        assert raw_warnings == ()
        raw_create = next(
            q for q, _ in conn.executed if q.startswith('CREATE TEMP TABLE')
        )
        assert raw_create.endswith('AS SELECT 1 AS id, 2 AS extra')

        # schema_contract evaluates allow_target_ddl=False and rejects columns_to_add
        conn.executed.clear()
        with pytest.raises(SchemaContractError, match='target DDL is forbidden'):
            bk.materialize_staged_candidate(
                'SELECT name, id, extra FROM public.src',
                cand,
                target=target,
                mode=modes.Replace(),
                schema_contract=SchemaContract.evolve(),
            )
        assert not any(q.startswith('CREATE TEMP TABLE') for q, _ in conn.executed)

    def test_run_staged_check_uses_savepoint_in_session_and_tightest_timeout(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conn = FakePGConn(
            query_handler=lambda sql_text, _p: (
                {'description': [SimpleNamespace(name='ok')], 'rows': [(True,)]}
                if sql_text.startswith('SELECT 1')
                else {'rows': []}
            )
        )
        bk = PostgresBackend('postgres_conn', statement_timeout='10s')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )

        # Outside session: no SAVEPOINT, tightest statement_timeout applied
        res_out = bk.run_staged_check(
            'SELECT 1', timeout_seconds=1.5, statement_timeout='5s'
        )
        assert res_out == [(True,)]
        sqls_out = [q for q, _ in conn.executed]
        assert not any(q.startswith('SAVEPOINT') for q in sqls_out)
        assert (
            "SELECT set_config('statement_timeout', %s, true)",
            ('1500',),
        ) in conn.executed

        # Inside session: SAVEPOINT + tightest timeout + ROLLBACK TO SAVEPOINT + RELEASE SAVEPOINT
        conn.executed.clear()
        with bk.session():
            res_in = bk.run_staged_check(
                'SELECT 1', timeout_seconds=20.0, statement_timeout='2s'
            )
        assert res_in == [(True,)]
        sqls_in = [q for q, _ in conn.executed]
        sp_save = next(q for q in sqls_in if q.startswith('SAVEPOINT _airsql_chk_'))
        sp_name = sp_save.split()[1]
        assert (
            "SELECT set_config('statement_timeout', %s, true)",
            ('2s',),
        ) in conn.executed
        assert f'ROLLBACK TO SAVEPOINT {sp_name}' in sqls_in
        assert f'RELEASE SAVEPOINT {sp_name}' in sqls_in
        assert (
            sqls_in.index(sp_save)
            < sqls_in.index('SELECT 1')
            < sqls_in.index(f'ROLLBACK TO SAVEPOINT {sp_name}')
            < sqls_in.index(f'RELEASE SAVEPOINT {sp_name}')
        )

    @staticmethod
    def _promote_conn(
        *,
        target_exists: bool = True,
        oid: int = 100,
        insert_rows: int = 2,
    ) -> FakePGConn:
        def _h(sql_text: str, params: Any) -> dict[str, Any]:
            res: dict[str, Any] = {'rows': [], 'rowcount': 0}
            if 'SELECT table_schema FROM information_schema.tables' in sql_text:
                res = {'rows': [('pg_temp_1',)]}
            elif 'information_schema.tables' in sql_text:
                exists = target_exists if (params and params[1] == 'dst') else True
                res = {'rows': [(exists,)]}
            elif 'FROM pg_class c' in sql_text:
                res = {'rows': [(oid, 'r')]}
            elif sql_text.startswith('INSERT INTO'):
                res = {'rowcount': insert_rows}
            return res

        return FakePGConn(query_handler=_h)

    def test_promote_staged_candidate_in_place_and_empty_guard(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_conn', table_name='public.dst')
        sess_cand = Table(
            conn_id='postgres_conn',
            table_name='_airsql_stg_dst',
            temporary=True,
            temporary_mode='session',
        )

        # 1. allow_empty_snapshot=False rejects 0 rows before any SQL
        empty_conn = self._promote_conn()
        bk_empty = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_empty, '_get_hook', lambda: FakePostgresHook('postgres_conn', empty_conn)
        )
        with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
            bk_empty.promote_staged_candidate(
                sess_cand,
                target,
                mode=modes.Replace(reader_safe=True, allow_empty_snapshot=False),
                strategy='in_place',
                cols=['id'],
                staged_rows=0,
            )
        assert empty_conn.executed == []

        # 2. in_place reader_safe uses DELETE + INSERT (no TRUNCATE)
        rs_conn = self._promote_conn(oid=100, insert_rows=2)
        bk_rs = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_rs, '_get_hook', lambda: FakePostgresHook('postgres_conn', rs_conn)
        )
        loaded = bk_rs.promote_staged_candidate(
            sess_cand,
            target,
            mode=modes.Replace(reader_safe=True),
            strategy='in_place',
            cols=['id'],
            staged_rows=2,
            expected_oid=100,
        )
        assert loaded == 2
        rs_sqls = [q for q, _ in rs_conn.executed]
        assert any(q.startswith('DELETE FROM "public"."dst"') for q in rs_sqls)
        assert any(q.startswith('INSERT INTO "public"."dst"') for q in rs_sqls)
        assert not any('TRUNCATE' in q.upper() for q in rs_sqls)

        # 3. in_place truncate uses TRUNCATE + INSERT
        trunc_conn = self._promote_conn(oid=100, insert_rows=2)
        bk_trunc = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_trunc, '_get_hook', lambda: FakePostgresHook('postgres_conn', trunc_conn)
        )
        bk_trunc.promote_staged_candidate(
            sess_cand,
            target,
            mode=modes.Replace(truncate=True),
            strategy='in_place',
            cols=['id'],
            staged_rows=2,
            expected_oid=100,
        )
        trunc_sqls = [q for q, _ in trunc_conn.executed]
        assert 'TRUNCATE TABLE "public"."dst" RESTART IDENTITY' in trunc_sqls
        assert any(q.startswith('INSERT INTO "public"."dst"') for q in trunc_sqls)

        # 4. expected_oid mismatch raises ConcurrentSnapshotReplaceError
        drift_conn = self._promote_conn(oid=999)
        bk_drift = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_drift, '_get_hook', lambda: FakePostgresHook('postgres_conn', drift_conn)
        )
        with pytest.raises(modes.ConcurrentSnapshotReplaceError):
            bk_drift.promote_staged_candidate(
                sess_cand,
                target,
                mode=modes.Replace(reader_safe=True),
                strategy='in_place',
                cols=['id'],
                staged_rows=2,
                expected_oid=100,
            )

    def test_promote_staged_candidate_swap_and_create_guards(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_conn', table_name='public.dst')
        sess_cand = Table(
            conn_id='postgres_conn',
            table_name='_airsql_stg_dst',
            temporary=True,
            temporary_mode='session',
        )
        schema_cand = Table(
            conn_id='postgres_conn', table_name='staging._airsql_stg_dst'
        )
        bk_guard = PostgresBackend('postgres_conn')

        for bad_cand, bad_mode in (
            (schema_cand, modes.Replace(reader_safe=True)),
            (schema_cand, modes.Replace(truncate=True)),
            (sess_cand, modes.Replace(truncate=False)),
        ):
            with pytest.raises(ValueError, match='Swap promotion requires'):
                bk_guard.promote_staged_candidate(
                    bad_cand,
                    target,
                    mode=bad_mode,
                    strategy='swap',
                    cols=['id'],
                    staged_rows=2,
                )

        swap_conn = self._promote_conn(oid=100)
        bk_swap = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_swap, '_get_hook', lambda: FakePostgresHook('postgres_conn', swap_conn)
        )
        swap_loaded = bk_swap.promote_staged_candidate(
            schema_cand,
            target,
            mode=modes.Replace(truncate=False),
            strategy='swap',
            cols=['id'],
            staged_rows=5,
            expected_oid=100,
        )
        assert swap_loaded == 5
        swap_sqls = [q for q, _ in swap_conn.executed]
        assert any(
            'ALTER TABLE "staging"."_airsql_stg_dst" SET SCHEMA "public"' in q
            for q in swap_sqls
        )
        assert any(
            'ALTER TABLE "public"."dst" RENAME TO "_airsql_bak_' in q for q in swap_sqls
        )
        assert any(
            'ALTER TABLE "public"."_airsql_stg_dst" RENAME TO "dst"' in q
            for q in swap_sqls
        )
        drop_bak = next(
            q for q in swap_sqls if q.startswith('DROP TABLE "public"."_airsql_bak_')
        )
        assert 'CASCADE' not in drop_bak.upper()

        exists_conn = self._promote_conn(target_exists=True)
        bk_exists = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_exists,
            '_get_hook',
            lambda: FakePostgresHook('postgres_conn', exists_conn),
        )
        with pytest.raises(modes.ConcurrentSnapshotReplaceError):
            bk_exists.promote_staged_candidate(
                sess_cand,
                target,
                mode=modes.Replace(truncate=False),
                strategy='create',
                cols=['id'],
                staged_rows=2,
            )

    def test_scd2_dry_run_and_write_dataframe_rejection(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')
        mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('tier',),
            effective_at='2026-01-01T00:00:00Z',
        )

        with pytest.raises(TypeError, match='SCD2 mode is not supported'):
            bk.write_dataframe(sample_df, target, mode)
        assert conn.executed == []
        assert conn.copy_statements == []

        summary = bk.execute_sql_to_table(
            "SELECT 1 AS id, 'gold' AS tier",
            target,
            mode,
            dry_run=True,
        )
        assert summary.dry_run is True
        assert summary.operation_type == 'scd2'
        assert conn.commits == 0
        assert conn.rollbacks == 1
        assert conn.executed == [
            ('SET LOCAL TRANSACTION READ ONLY', None),
            ("EXPLAIN SELECT 1 AS id, 'gold' AS tier", None),
        ]

    def test_scd2_initial_and_incremental_execution(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('tier',),
            effective_at='2026-01-01T00:00:00Z',
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        def _make_handler(*, exists: bool) -> Any:
            def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
                _ = params
                result: dict[str, Any] = {'rowcount': 0}
                if 'FROM pg_attribute' in sql_text:
                    result = {'rows': [('id', 'integer'), ('tier', 'text')]}
                elif 'information_schema.tables' in sql_text:
                    result = {'rows': [(exists,)]}
                elif 'information_schema.columns' in sql_text:
                    result = {
                        'rows': [
                            ('id', 'integer'),
                            ('tier', 'text'),
                            ('valid_from', 'timestamp with time zone'),
                            ('valid_to', 'timestamp with time zone'),
                            ('is_current', 'boolean'),
                        ]
                    }
                elif sql_text.startswith('SELECT COUNT(*)'):
                    result = {'rows': [(0,)]}
                elif sql_text.startswith('UPDATE '):
                    result = {'rowcount': 1}
                elif sql_text.startswith('INSERT INTO '):
                    result = {'rowcount': 2}
                return result

            return _handler

        init_conn = FakePGConn(query_handler=_make_handler(exists=False))
        bk_init = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_init, '_get_hook', lambda: FakePostgresHook('postgres_conn', init_conn)
        )
        created_events: list[str] = []
        init_summary = bk_init.execute_sql_to_table(
            "SELECT 1 AS id, 'gold' AS tier",
            target,
            mode,
            on_table_created=lambda: created_events.append('created'),
        )
        assert init_summary.operation_type == 'scd2'
        assert init_summary.rows_loaded == 2
        assert init_conn.commits == 1
        assert created_events == ['created']
        init_sqls = [q for q, _ in init_conn.executed]
        assert any('CREATE TABLE "public"."dst"' in q for q in init_sqls)
        assert any('INSERT INTO "public"."dst"' in q for q in init_sqls)

        inc_conn = FakePGConn(query_handler=_make_handler(exists=True))
        bk_inc = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk_inc, '_get_hook', lambda: FakePostgresHook('postgres_conn', inc_conn)
        )
        inc_created: list[str] = []
        inc_summary = bk_inc.execute_sql_to_table(
            "SELECT 1 AS id, 'platinum' AS tier",
            target,
            mode,
            on_table_created=lambda: inc_created.append('created'),
        )
        assert inc_summary.operation_type == 'scd2'
        assert inc_summary.rows_loaded == 3
        assert inc_conn.commits == 1
        assert inc_created == []
        inc_sqls = [q for q, _ in inc_conn.executed]
        assert any(
            'LOCK TABLE "public"."dst" IN SHARE ROW EXCLUSIVE MODE' in q
            for q in inc_sqls
        )
        assert any('UPDATE "public"."dst" AS t SET' in q for q in inc_sqls)
        assert any('INSERT INTO "public"."dst"' in q for q in inc_sqls)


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
        hook.client.query_handler = lambda sql, cfg, loc: FakeBQJob(
            num_dml_affected_rows=3
        )
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')

        assert bk.table_exists(target) is True
        assert (
            bk.table_exists(Table(conn_id='bigquery_conn', table_name='ds.missing'))
            is False
        )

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

        with pytest.raises(ValueError, match='already exists'):
            bk.write_dataframe(sample_df, target, modes.FailIfExists())
        assert hook.client.loads == []
        assert hook.client.queries == []

        bk.write_dataframe(sample_df, target, modes.Replace(truncate=True))
        assert hook.client.loads[-1][2].write_disposition == 'WRITE_TRUNCATE'

        # FailIfExists against absent table claims exclusively and uses WRITE_EMPTY
        new_target = Table(conn_id='bigquery_conn', table_name='ds.new_tbl')
        bk.write_dataframe(sample_df, new_target, modes.FailIfExists())
        assert len(hook.client.created_tables) == 1
        assert hook.client.loads[-1][2].write_disposition == 'WRITE_EMPTY'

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

    def test_array_query_parameters_job_timeout_and_priority(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        params = _qp({
            'ids': [1, 2, 3],
            'tags': (None, 'a', 'b'),
            'empty': [],
            'flag': True,
        })
        by_name = {p.name: p for p in params}
        assert isinstance(by_name['ids'], bq.ArrayQueryParameter)
        assert by_name['ids'].array_type == 'INT64'
        assert by_name['ids'].values == [1, 2, 3]
        assert isinstance(by_name['tags'], bq.ArrayQueryParameter)
        assert by_name['tags'].array_type == 'STRING'
        assert isinstance(by_name['empty'], bq.ArrayQueryParameter)
        assert by_name['empty'].array_type == 'STRING'
        assert isinstance(by_name['flag'], bq.ScalarQueryParameter)
        assert by_name['flag'].type_ == 'BOOL'

        hook = FakeBigQueryHook()
        bk = BigQueryBackend('bigquery_conn', job_timeout_ms=15000, priority='BATCH')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        bk.execute_ddl('SELECT 1', params={'ids': [10, 20]})
        _, cfg, _ = hook.client.queries[0]
        assert str(cfg.job_timeout_ms) == '15000'
        assert cfg.priority == 'BATCH'
        assert isinstance(cfg.query_parameters[0], bq.ArrayQueryParameter)

    def test_bigquery_delete_insert_sql_and_dataframe(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        hook = FakeBigQueryHook()
        hook.client.tables['test-project.ds.tbl'] = bq.Table('test-project.ds.tbl')
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')
        mode = modes.DeleteInsert(where="dt = '2026-01-15'")

        bk.execute_sql_to_table('SELECT 1 AS id', target, mode)
        assert len(hook.client.queries) == 1
        sql_tx = hook.client.queries[0][0]
        assert sql_tx.startswith('BEGIN TRANSACTION;\n')
        assert "DELETE FROM `test-project.ds.tbl` WHERE dt = '2026-01-15';" in sql_tx
        assert 'INSERT INTO `test-project.ds.tbl` SELECT 1 AS id;' in sql_tx
        assert sql_tx.endswith('\nCOMMIT TRANSACTION;')

        hook.client.queries.clear()
        bk.write_dataframe(sample_df, target, mode)
        assert len(hook.client.loads) == 1
        _, tmp_id, tmp_cfg, _ = hook.client.loads[0]
        assert tmp_id.startswith('test-project.ds.tbl_tmp_')
        assert tmp_cfg.write_disposition == 'WRITE_TRUNCATE'
        assert hook.client.deleted_tables == [tmp_id]
        assert len(hook.client.queries) == 1
        df_tx = hook.client.queries[0][0]
        tx_lines = df_tx.splitlines()
        assert len(tx_lines) == 4
        assert tx_lines[0] == 'BEGIN TRANSACTION;'
        assert (
            tx_lines[1] == "DELETE FROM `test-project.ds.tbl` WHERE dt = '2026-01-15';"
        )
        assert tx_lines[2].startswith(
            'INSERT INTO `test-project.ds.tbl` SELECT * FROM `'
        )
        assert tx_lines[2].endswith(f'{tmp_id}`;')
        assert tx_lines[3] == 'COMMIT TRANSACTION;'

        hook.client.tables.pop('test-project.ds.tbl')
        hook.client.queries.clear()
        hook.client.loads.clear()
        bk.execute_sql_to_table('SELECT 1 AS id', target, mode)
        assert len(hook.client.queries) == 1
        assert 'BEGIN TRANSACTION' not in hook.client.queries[0][0]
        assert hook.client.queries[0][1].write_disposition == 'WRITE_APPEND'
        assert hook.client.queries[0][1].create_disposition == 'CREATE_IF_NEEDED'

        hook.client.queries.clear()
        bk.write_dataframe(sample_df, target, mode)
        assert hook.client.queries == []
        assert hook.client.loads[-1][2].write_disposition == 'WRITE_APPEND'
        assert hook.client.loads[-1][2].create_disposition == 'CREATE_IF_NEEDED'

    def test_bigquery_read_records_and_read_scalar_without_pandas(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        schema = [bq.SchemaField('id', 'INT64'), bq.SchemaField('name', 'STRING')]
        non_empty_job = FakeBQJob(rows=[(1, 'alice'), (2, 'bob')], schema=schema)
        empty_job = FakeBQJob(rows=[], schema=schema)

        def _boom_df(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError('pandas.DataFrame must not be called')

        monkeypatch.setattr(pd, 'DataFrame', _boom_df)
        hook.client.query_handler = lambda sql, cfg, loc: non_empty_job
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)

        assert bk.read_records('SELECT id, name FROM ds.t') == [
            {'id': 1, 'name': 'alice'},
            {'id': 2, 'name': 'bob'},
        ]
        assert bk.read_records('SELECT id, name FROM ds.t', as_dict=False) == [
            (1, 'alice'),
            (2, 'bob'),
        ]
        assert bk.read_scalar('SELECT id FROM ds.t') == 1

        hook.client.query_handler = lambda sql, cfg, loc: empty_job
        assert bk.read_records('SELECT id FROM ds.t') == []
        assert bk.read_scalar('SELECT id FROM ds.t') is None

    def test_bigquery_merge_pre_truncate_atomic_tx_and_prevalidation(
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

        # Invalid update_columns must fail BEFORE any destructive DML runs
        with pytest.raises(ValueError, match='not found'):
            bk.write_dataframe(
                sample_df,
                target,
                modes.Merge(
                    conflict_columns=('id',),
                    update_columns=('missing_col',),
                    pre_truncate=True,
                ),
            )
        assert hook.client.queries == []

        # Empty conflict_columns must fail BEFORE any destructive DML runs
        with pytest.raises(ValueError, match='conflict_columns'):
            bk.write_dataframe(
                sample_df,
                target,
                modes.Merge(conflict_columns=(), pre_truncate=True),
            )
        assert hook.client.queries == []

        # Valid pre_truncate=True runs atomic script transaction (DELETE WHERE TRUE + MERGE)
        hook.client.query_handler = lambda sql, cfg, loc: FakeBQJob(
            total_bytes_processed=2048, num_dml_affected_rows=5
        )
        summary = bk.write_dataframe(
            sample_df,
            target,
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
        )
        assert len(hook.client.queries) == 1
        tx_sql = hook.client.queries[0][0]
        assert tx_sql.startswith(
            'BEGIN TRANSACTION;\nDELETE FROM `test-project.ds.tbl` WHERE TRUE;\n'
        )
        assert 'MERGE `test-project.ds.tbl` AS target' in tx_sql
        assert tx_sql.endswith('\nCOMMIT TRANSACTION;')
        assert 'TRUNCATE TABLE' not in tx_sql
        assert summary.rows_loaded == 5
        assert summary.bytes_processed == 2048

    def test_bigquery_maximum_bytes_billed_schema_from_api_repr_and_dml_metrics(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        resolved = resolve_backend('bigquery_conn', maximum_bytes_billed=1_000_000)
        assert isinstance(resolved, BigQueryBackend)
        assert resolved.maximum_bytes_billed == 1_000_000

        hook = FakeBigQueryHook()
        hook.client.query_handler = lambda sql, cfg, loc: FakeBQJob(
            total_bytes_processed=4096, num_dml_affected_rows=7
        )
        monkeypatch.setattr(resolved, '_get_hook', lambda: hook)

        summary = resolved.execute_sql_to_table(
            'SELECT 1 AS id',
            Table(conn_id='bigquery_conn', table_name='ds.out'),
            modes.Append(),
        )
        _, cfg, _ = hook.client.queries[0]
        assert cfg.maximum_bytes_billed == 1_000_000
        assert summary.rows_loaded == 7
        assert summary.rows_extracted == 7
        assert summary.bytes_processed == 4096

        rich_target = Table(
            conn_id='bigquery_conn',
            table_name='ds.rich',
            schema_fields=[
                {
                    'name': 'id',
                    'type': 'INT64',
                    'mode': 'REQUIRED',
                    'description': 'pk',
                },
                {
                    'name': 'meta',
                    'type': 'RECORD',
                    'mode': 'NULLABLE',
                    'fields': [{'name': 'k', 'type': 'STRING'}],
                },
            ],
        )
        resolved.write_dataframe(sample_df, rich_target, modes.Append())
        _, _, load_cfg, _ = hook.client.loads[0]
        assert load_cfg.schema[0].mode == 'REQUIRED'
        assert load_cfg.schema[0].description == 'pk'
        assert load_cfg.schema[1].field_type == 'RECORD'
        assert load_cfg.schema[1].fields[0].name == 'k'

    def test_bigquery_dml_none_affected_rows_does_not_substitute_input_count(
        self,
        monkeypatch: pytest.MonkeyPatch,
        sample_df: pd.DataFrame,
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
        hook.client.query_handler = lambda sql, cfg, loc: FakeBQJob(
            total_bytes_processed=1024, num_dml_affected_rows=None
        )
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')

        summary_merge = bk.write_dataframe(
            sample_df,
            target,
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
        )
        assert summary_merge.rows_loaded == 0
        assert summary_merge.rows_extracted == len(sample_df)
        assert any(
            'num_dml_affected_rows' in w for w in summary_merge.validation_warnings
        )

        summary_sql = bk.execute_sql_to_table(
            'SELECT 1 AS id',
            target,
            modes.DeleteInsert(where='id = 1'),
        )
        assert summary_sql.rows_loaded == 0
        assert summary_sql.rows_extracted == 0
        assert any(
            'num_dml_affected_rows' in w for w in summary_sql.validation_warnings
        )

    def test_write_dataframe_rejects_zero_col_unmatched_orig_and_zero_row_pre_truncate_bigquery(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        hook.client.tables['test-project.ds.tbl'] = bq.Table(
            'test-project.ds.tbl',
            schema=[
                bq.SchemaField('id', 'INT64'),
                bq.SchemaField('updated_at', 'TIMESTAMP'),
            ],
        )
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')

        # (a) Zero-column DataFrame(index=[0, 1]) + Replace(truncate=True)
        with pytest.raises(ValueError, match='no columns'):
            bk.write_dataframe(
                pd.DataFrame(index=[0, 1]), target, modes.Replace(truncate=True)
            )
        assert hook.client.loads == []
        assert hook.client.queries == []

        # (b) Zero-column DataFrame([{}]) + DeleteInsert('TRUE')
        with pytest.raises(ValueError, match='no columns'):
            bk.write_dataframe(
                pd.DataFrame([{}]), target, modes.DeleteInsert(where='TRUE')
            )
        assert hook.client.loads == []
        assert hook.client.queries == []

        # (c) Unmatched original columns with timestamp_column='updated_at'
        for mode in (
            modes.Replace(truncate=True),
            modes.DeleteInsert(where='TRUE'),
            modes.Append(),
            modes.Merge(('id',), pre_truncate=True),
        ):
            hook.client.loads.clear()
            hook.client.queries.clear()
            with pytest.raises(ValueError, match='No incoming columns match'):
                bk.write_dataframe(
                    pd.DataFrame({'other': [5]}),
                    target,
                    mode,
                    timestamp_column='updated_at',
                )
            assert hook.client.loads == []
            assert hook.client.queries == []

        # Positive: matched original column + timestamp_column includes updated_at in load
        bk.write_dataframe(
            pd.DataFrame({'id': [1]}),
            target,
            modes.Replace(truncate=True),
            timestamp_column='updated_at',
        )
        assert len(hook.client.loads) == 1
        assert list(hook.client.loads[0][0].columns) == ['id', 'updated_at']

        # (d) Valid-schema 0-row Merge(pre_truncate=True) refuses TRUNCATE/DELETE after staging
        hook.client.loads.clear()
        hook.client.queries.clear()
        hook.client.deleted_tables.clear()
        empty_valid = pd.DataFrame({
            'id': pd.Series([], dtype='int64'),
            'updated_at': pd.Series([], dtype='object'),
        })
        with pytest.raises(ValueError, match='pre_truncate'):
            bk.write_dataframe(
                empty_valid, target, modes.Merge(('id',), pre_truncate=True)
            )
        assert len(hook.client.loads) == 1
        assert len(hook.client.deleted_tables) == 1
        assert hook.client.queries == []

    def test_bigquery_concurrent_creator_conflict_never_fires_or_deletes(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        base_client = FakeBQClient()
        base_client.tables['test-project.ds.dst'] = bq.Table('test-project.ds.dst')
        with pytest.raises(Conflict, match='already exists'):
            base_client.create_table(bq.Table('test-project.ds.dst'), exists_ok=False)

        class _RacingBQClient(FakeBQClient):
            def create_table(self, tbl: bq.Table, exists_ok: bool = True) -> bq.Table:
                key = f'{tbl.project}.{tbl.dataset_id}.{tbl.table_id}'
                self.tables[key] = bq.Table(key)
                return super().create_table(tbl, exists_ok=exists_ok)

        target = Table(conn_id='bigquery_conn', table_name='ds.dst')

        # Concurrent creator probe (SQL Append)
        sql_race_client = _RacingBQClient()
        sql_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=sql_race_client)
        )
        sql_created: list[bool] = []
        sql_bk.execute_sql_to_table(
            'SELECT 1 AS id',
            target,
            modes.Append(),
            on_table_created=lambda: sql_created.append(True),
        )
        assert sql_created == []
        assert sql_race_client.deleted_tables == []
        assert sql_race_client.queries[0][1].write_disposition == 'WRITE_APPEND'

        # Concurrent creator probe (DataFrame Append)
        df_race_client = _RacingBQClient()
        df_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            df_bk, '_get_hook', lambda: FakeBigQueryHook(client=df_race_client)
        )
        df_created: list[bool] = []
        df_bk.write_dataframe(
            sample_df,
            target,
            modes.Append(),
            on_table_created=lambda: df_created.append(True),
        )
        assert df_created == []
        assert df_race_client.deleted_tables == []
        assert df_race_client.loads[0][2].write_disposition == 'WRITE_APPEND'

        # Concurrent creator on FailIfExists -> raises ValueError without callback or delete_table
        fail_client = _RacingBQClient()
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=fail_client)
        )
        fail_created: list[bool] = []
        with pytest.raises(ValueError, match='already exists'):
            sql_bk.execute_sql_to_table(
                'SELECT 1 AS id',
                target,
                modes.FailIfExists(),
                on_table_created=lambda: fail_created.append(True),
            )
        assert fail_created == []
        assert fail_client.deleted_tables == []
        assert fail_client.queries == []

        # Concurrent creator on DeleteInsert -> transactional DELETE+INSERT, no callback, no delete_table
        di_client = _RacingBQClient()
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=di_client)
        )
        di_created: list[bool] = []
        sql_bk.execute_sql_to_table(
            'SELECT 1 AS id',
            target,
            modes.DeleteInsert(where='id = 1'),
            on_table_created=lambda: di_created.append(True),
        )
        assert di_created == []
        assert di_client.deleted_tables == []
        assert 'BEGIN TRANSACTION;' in di_client.queries[0][0]

    def test_bigquery_exclusive_claim_lifecycle_and_failure_cleanup(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        class _MissingDatasetClient(FakeBQClient):
            def __init__(self) -> None:
                super().__init__()
                self.need_ds = True

            def create_table(self, tbl: bq.Table, exists_ok: bool = True) -> bq.Table:
                if self.need_ds:
                    self.need_ds = False
                    raise NotFound('Dataset missing')
                return super().create_table(tbl, exists_ok=exists_ok)

        df_bk = BigQueryBackend('bigquery_conn')
        sql_bk = BigQueryBackend('bigquery_conn')
        target = Table(conn_id='bigquery_conn', table_name='ds.dst')

        own_client = _MissingDatasetClient()
        monkeypatch.setattr(
            df_bk, '_get_hook', lambda: FakeBigQueryHook(client=own_client)
        )
        part_target = Table(
            conn_id='bigquery_conn',
            table_name='ds.part_dst',
            partition_by='dt',
            partition_type=PartitionType.DAY,
            cluster_by=['id'],
        )
        own_created: list[bool] = []
        df_bk.write_dataframe(
            sample_df,
            part_target,
            modes.Append(),
            on_table_created=lambda: own_created.append(True),
        )
        assert len(own_client.created_datasets) == 1
        assert len(own_client.created_tables) == 1
        claimed_tbl = own_client.created_tables[0]
        assert claimed_tbl.time_partitioning is not None
        assert claimed_tbl.time_partitioning.field == 'dt'
        assert claimed_tbl.clustering_fields == ['id']
        assert [(f.name, f.field_type) for f in claimed_tbl.schema] == [
            ('id', 'INT64'),
            ('name', 'STRING'),
            ('value', 'INT64'),
        ]
        assert own_client.loads[0][2].write_disposition == 'WRITE_APPEND'
        assert own_created == [True]

        # Failure during SQL write job deletes empty shell and never calls on_table_created
        fail_job_client = FakeBQClient()
        fail_job_client.query_handler = lambda sql, cfg, loc: FakeBQJob(
            error=RuntimeError('bq query boom')
        )
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=fail_job_client)
        )
        boom_created: list[bool] = []
        with pytest.raises(RuntimeError, match='bq query boom'):
            sql_bk.execute_sql_to_table(
                'SELECT 1 AS id',
                target,
                modes.Append(),
                on_table_created=lambda: boom_created.append(True),
            )
        assert boom_created == []
        assert fail_job_client.deleted_tables == ['test-project.ds.dst']
        assert 'test-project.ds.dst' not in fail_job_client.tables

        # Failure during DataFrame load deletes empty shell and never calls on_table_created
        fail_df_client = FakeBQClient()
        monkeypatch.setattr(
            fail_df_client,
            'load_table_from_dataframe',
            lambda *a, **kw: FakeBQJob(error=RuntimeError('bq load boom')),
        )
        monkeypatch.setattr(
            df_bk, '_get_hook', lambda: FakeBigQueryHook(client=fail_df_client)
        )
        with pytest.raises(RuntimeError, match='bq load boom'):
            df_bk.write_dataframe(
                sample_df,
                target,
                modes.Append(),
                on_table_created=lambda: boom_created.append(True),
            )
        assert boom_created == []
        assert fail_df_client.deleted_tables == ['test-project.ds.dst']
        assert 'test-project.ds.dst' not in fail_df_client.tables

    def test_bigquery_append_never_promotes_to_truncate_and_probes_never_delete(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        target = Table(conn_id='bigquery_conn', table_name='ds.dst')

        # Probe 1: post-acquisition foreign replacement (SQL + DataFrame, success and failure)
        class _ForeignReplaceClient(FakeBQClient):
            def create_table(self, tbl: bq.Table, exists_ok: bool = True) -> bq.Table:
                res = super().create_table(tbl, exists_ok=exists_ok)
                foreign = bq.Table('test-project.ds.dst')
                foreign._properties['creationTime'] = '1900000000000'
                foreign._properties['numRows'] = '7'
                self.tables['test-project.ds.dst'] = foreign
                return res

        sql_client = _ForeignReplaceClient()
        sql_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=sql_client)
        )
        sql_created: list[bool] = []
        sql_bk.execute_sql_to_table(
            'SELECT 1 AS id',
            target,
            modes.Append(),
            on_table_created=lambda: sql_created.append(True),
        )
        assert sql_client.queries[0][1].write_disposition == 'WRITE_APPEND'
        assert sql_created == []
        assert sql_client.deleted_tables == []

        df_fail_client = _ForeignReplaceClient()
        monkeypatch.setattr(
            df_fail_client,
            'load_table_from_dataframe',
            lambda *a, **kw: FakeBQJob(error=RuntimeError('load boom')),
        )
        df_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            df_bk, '_get_hook', lambda: FakeBigQueryHook(client=df_fail_client)
        )
        df_created: list[bool] = []
        with pytest.raises(RuntimeError, match='load boom'):
            df_bk.write_dataframe(
                sample_df,
                target,
                modes.Append(),
                on_table_created=lambda: df_created.append(True),
            )
        assert df_created == []
        assert df_fail_client.deleted_tables == []

        # Probe 2: interleaved concurrent WRITE_APPEND between claim and write
        class _InterleavedAppendClient(FakeBQClient):
            def create_table(self, tbl: bq.Table, exists_ok: bool = True) -> bq.Table:
                res = super().create_table(tbl, exists_ok=exists_ok)
                res._properties['numRows'] = '5'
                return res

        interleaved_client = _InterleavedAppendClient()
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=interleaved_client)
        )
        sql_bk.execute_sql_to_table(
            'SELECT 1 AS id',
            target,
            modes.Append(),
            on_table_created=lambda: sql_created.append(True),
        )
        assert interleaved_client.queries[0][1].write_disposition == 'WRITE_APPEND'
        assert interleaved_client.deleted_tables == []

        interleaved_fail = _InterleavedAppendClient()
        interleaved_fail.query_handler = lambda *a: FakeBQJob(
            error=RuntimeError('append boom')
        )
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=interleaved_fail)
        )
        with pytest.raises(RuntimeError, match='append boom'):
            sql_bk.execute_sql_to_table(
                'SELECT 1 AS id',
                target,
                modes.Append(),
                on_table_created=lambda: sql_created.append(True),
            )
        assert interleaved_fail.deleted_tables == []
        assert 'test-project.ds.dst' in interleaved_fail.tables

    def test_fail_if_exists_rejects_existing_empty_table(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        target = Table(conn_id='bigquery_conn', table_name='ds.dst')
        sql_bk = BigQueryBackend('bigquery_conn')
        df_bk = BigQueryBackend('bigquery_conn')

        empty_client = FakeBQClient()
        empty_tbl = bq.Table('test-project.ds.dst')
        empty_tbl._properties['numRows'] = '0'
        empty_client.tables['test-project.ds.dst'] = empty_tbl
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=empty_client)
        )
        monkeypatch.setattr(
            df_bk, '_get_hook', lambda: FakeBigQueryHook(client=empty_client)
        )

        with pytest.raises(ValueError, match='already exists'):
            sql_bk.execute_sql_to_table('SELECT 1 AS id', target, modes.FailIfExists())
        assert empty_client.queries == []
        assert empty_client.created_tables == []
        assert empty_client.deleted_tables == []

        with pytest.raises(ValueError, match='already exists'):
            df_bk.write_dataframe(sample_df, target, modes.FailIfExists())
        assert empty_client.loads == []
        assert empty_client.created_tables == []
        assert empty_client.deleted_tables == []

    def test_fail_if_exists_populates_partitioned_schema_and_preserves_populated_shell(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='bigquery_conn', table_name='ds.dst')
        sql_bk = BigQueryBackend('bigquery_conn')
        df_bk = BigQueryBackend('bigquery_conn')

        # Absent partitioned/clustered table with on_table_created=None claims with schema & uses WRITE_EMPTY
        part_target = Table(
            conn_id='bigquery_conn',
            table_name='ds.part_fail',
            partition_by='dt',
            partition_type=PartitionType.DAY,
            cluster_by=['id'],
        )
        sql_part_client = FakeBQClient()
        sql_part_client.default_schema = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('dt', 'DATE'),
        ]
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=sql_part_client)
        )
        sql_bk.execute_sql_to_table(
            'SELECT 1 AS id, CURRENT_DATE() AS dt', part_target, modes.FailIfExists()
        )
        assert len(sql_part_client.created_tables) == 1
        claimed_sql_tbl = sql_part_client.created_tables[0]
        assert [(f.name, f.field_type) for f in claimed_sql_tbl.schema] == [
            ('id', 'INT64'),
            ('dt', 'DATE'),
        ]
        assert claimed_sql_tbl.time_partitioning is not None
        assert claimed_sql_tbl.clustering_fields == ['id']
        assert sql_part_client.queries[-1][1].write_disposition == 'WRITE_EMPTY'

        df_part_client = FakeBQClient()
        monkeypatch.setattr(
            df_bk, '_get_hook', lambda: FakeBigQueryHook(client=df_part_client)
        )
        df_part_input = pd.DataFrame({
            'id': [1],
            'dt': [datetime.date(2026, 1, 15)],
        })
        df_bk.write_dataframe(df_part_input, part_target, modes.FailIfExists())
        assert len(df_part_client.created_tables) == 1
        claimed_df_tbl = df_part_client.created_tables[0]
        assert [(f.name, f.field_type) for f in claimed_df_tbl.schema] == [
            ('id', 'INT64'),
            ('dt', 'DATE'),
        ]
        assert df_part_client.loads[-1][2].write_disposition == 'WRITE_EMPTY'

        # Concurrent writer populates claimed empty shell before WRITE_EMPTY job fails -> never deletes
        class _PopulatedBeforeFailClient(FakeBQClient):
            def create_table(self, tbl: bq.Table, exists_ok: bool = True) -> bq.Table:
                res = super().create_table(tbl, exists_ok=exists_ok)
                res._properties['numRows'] = '3'
                return res

        race_fail_client = _PopulatedBeforeFailClient()
        race_fail_client.query_handler = lambda *a: FakeBQJob(
            error=Conflict('Already populated')
        )
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=race_fail_client)
        )
        with pytest.raises(Conflict, match='Already populated'):
            sql_bk.execute_sql_to_table('SELECT 1 AS id', target, modes.FailIfExists())
        assert race_fail_client.deleted_tables == []
        assert 'test-project.ds.dst' in race_fail_client.tables

    def test_bigquery_location_precedence_and_hook_omits_unset_location(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook_kwargs: list[dict[str, Any]] = []
        client_calls: list[tuple[str | None, str | None]] = []

        class _SpyHook:
            def __init__(self, **kwargs: Any) -> None:
                hook_kwargs.append(kwargs)
                self.project_id = 'conn-project'
                self.location = 'EU'
                self._client = FakeBQClient(project='conn-project')

            def get_client(
                self, project_id: str | None = None, location: str | None = None
            ) -> FakeBQClient:
                client_calls.append((project_id, location))
                return self._client

        monkeypatch.setattr(bq_hook_mod, 'BigQueryHook', _SpyHook)

        bk_default = BigQueryBackend('bigquery_conn')
        hook_default = bk_default._get_hook()
        assert 'location' not in hook_kwargs[-1]
        assert hook_default.location == 'EU'

        bk_explicit = BigQueryBackend('bigquery_conn', location='asia-east1')
        bk_explicit._get_hook()
        assert hook_kwargs[-1]['location'] == 'asia-east1'

        # Read paths: self.location > hook.location > 'us-central1'
        client_df = FakeBQClient()
        client_df.default_df = pd.DataFrame({'id': [1]})
        hook_eu = FakeBigQueryHook(location='EU', client=client_df)
        get_client_locs: list[str | None] = []
        orig_get_client = hook_eu.get_client

        def _rec_get_client(
            project_id: str | None = None, location: str | None = None
        ) -> FakeBQClient:
            get_client_locs.append(location)
            return orig_get_client(project_id=project_id, location=location)

        monkeypatch.setattr(hook_eu, 'get_client', _rec_get_client)
        monkeypatch.setattr(bk_default, '_get_hook', lambda: hook_eu)

        bk_default.read_dataframe('SELECT 1')
        bk_default.read_records('SELECT 1')
        bk_default.read_scalar('SELECT 1')
        assert [loc for _, _, loc in client_df.queries] == ['EU', 'EU', 'EU']
        assert get_client_locs == ['EU', 'EU', 'EU']

        # Fallback to 'us-central1' when both self.location and hook.location are None
        hook_none = FakeBigQueryHook(location=cast('str', None), client=FakeBQClient())
        bk_none = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk_none, '_get_hook', lambda: hook_none)
        bk_none.read_scalar('SELECT 1')
        assert hook_none.client.queries[-1][2] == 'us-central1'

        # Precedence on execute_ddl & execute_sql_to_table(ExecuteDDL):
        # target.location > explicit location > self.location > hook.location > 'us-central1'
        ddl_client = FakeBQClient()
        hook_ddl = FakeBigQueryHook(location='EU', client=ddl_client)
        bk_loc = BigQueryBackend('bigquery_conn', location='US')
        monkeypatch.setattr(bk_loc, '_get_hook', lambda: hook_ddl)

        bk_loc.execute_ddl('CREATE TABLE ds.t1 (id INT64)')
        assert ddl_client.queries[-1][2] == 'US'

        bk_loc.execute_ddl('CREATE TABLE ds.t2 (id INT64)', location='asia-northeast1')
        assert ddl_client.queries[-1][2] == 'asia-northeast1'

        ddl_target = Table(
            conn_id='bigquery_conn',
            table_name='ds.t3',
            project='target-proj',
            location='southamerica-east1',
        )
        bk_loc.execute_sql_to_table(
            'CREATE TABLE ds.t3 (id INT64)', ddl_target, modes.ExecuteDDL()
        )
        assert ddl_client.queries[-1][2] == 'southamerica-east1'

    def test_query_parameters_handle_decimal_and_bytes(self) -> None:
        params = _qp({
            'price': decimal.Decimal('12.34'),
            'payload': b'\x00\x01',
            'prices': [decimal.Decimal('1.5'), decimal.Decimal('2.5')],
            'blobs': [b'a', b'b'],
        })
        by_name = {p.name: p for p in params}
        assert isinstance(by_name['price'], bq.ScalarQueryParameter)
        assert by_name['price'].type_ == 'NUMERIC'
        assert isinstance(by_name['payload'], bq.ScalarQueryParameter)
        assert by_name['payload'].type_ == 'BYTES'
        assert isinstance(by_name['prices'], bq.ArrayQueryParameter)
        assert by_name['prices'].array_type == 'NUMERIC'
        assert isinstance(by_name['blobs'], bq.ArrayQueryParameter)
        assert by_name['blobs'].array_type == 'BYTES'

    def test_capture_target_snapshot_missing_and_existing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = FakeBQClient(project='proj')
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakeBigQueryHook(project_id='proj', client=client)
        )
        target = Table(conn_id='bigquery_conn', table_name='ds.dst', project='proj')

        assert bk.capture_target_snapshot(target) == {
            'exists': False,
            'table_id': 'proj.ds.dst',
            'etag': None,
            'modified': None,
            'created': None,
            'num_rows': None,
        }

        tbl = bq.Table('proj.ds.dst', schema=[bq.SchemaField('id', 'INT64')])
        tbl._properties['etag'] = 'etag-v1'
        tbl._properties['creationTime'] = '1700000000000'
        tbl._properties['lastModifiedTime'] = '1700000060000'
        tbl._properties['numRows'] = '42'
        client.tables['proj.ds.dst'] = tbl

        snap = bk.capture_target_snapshot(target)
        assert snap['exists'] is True
        assert snap['table_id'] == 'proj.ds.dst'
        assert snap['etag'] == 'etag-v1'
        assert snap['created'] is not None
        assert snap['modified'] is not None
        assert snap['num_rows'] == 42

    def test_materialize_staged_candidate_forbids_target_ddl_and_add_columns(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = FakeBQClient(project='proj')
        client.tables['proj.ds.dst'] = bq.Table(
            'proj.ds.dst', schema=[bq.SchemaField('id', 'INT64')]
        )
        client.default_schema = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('extra', 'STRING'),
        ]
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakeBigQueryHook(project_id='proj', client=client)
        )
        target = Table(conn_id='bigquery_conn', table_name='ds.dst', project='proj')
        cand = Table(conn_id='bigquery_conn', table_name='ds.cand', project='proj')

        add_col_calls: list[Any] = []
        monkeypatch.setattr(
            'airsql.backends.bigquery._add_bq_columns',
            lambda *a, **kw: add_col_calls.append((a, kw)),
        )

        seen_allow_ddl: list[bool] = []
        orig_plan = bk._sql_contract_plan

        def _spy_plan(
            ctx: Any,
            sql: str,
            tgt: Table,
            mode: modes.WriteMode,
            contract: SchemaContract,
            qp: Any,
            *,
            allow_target_ddl: bool = True,
        ) -> Any:
            seen_allow_ddl.append(allow_target_ddl)
            return orig_plan(
                ctx,
                sql,
                tgt,
                mode,
                contract,
                qp,
                allow_target_ddl=allow_target_ddl,
            )

        monkeypatch.setattr(bk, '_sql_contract_plan', _spy_plan)

        with pytest.raises(SchemaContractError, match='target DDL is forbidden'):
            bk.materialize_staged_candidate(
                'SELECT 1 AS id, "x" AS extra',
                cand,
                target=target,
                mode=modes.Replace(),
                schema_contract=SchemaContract.evolve(),
            )
        assert seen_allow_ddl == [False]
        assert add_col_calls == []

        # Also verify explicit plan.add_columns guard rejects without calling _add_bq_columns
        fake_plan = SimpleNamespace(
            add_columns=(
                ColumnSpec(
                    name='extra',
                    raw_type='STRING',
                    canonical_type=CanonicalType.STRING,
                    nullable=True,
                ),
            ),
            diff=SchemaDiff(
                changes=(),
                matched_columns=('id',),
                columns_to_add=(),
                ignored_source_columns=(),
                omitted_defaulted_columns=(),
                cast_columns={},
            ),
            query_sql='SELECT 1 AS id',
        )
        monkeypatch.setattr(bk, '_sql_contract_plan', lambda *a, **kw: fake_plan)
        with pytest.raises(SchemaContractError):
            bk.materialize_staged_candidate(
                'SELECT 1 AS id',
                cand,
                target=target,
                mode=modes.Replace(),
                schema_contract=SchemaContract.compatible(),
            )
        assert add_col_calls == []

    def test_run_staged_check_applies_tightest_timeout_and_cancels_on_timeout(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = FakeBQClient(project='proj')
        result_timeouts: list[float | None] = []
        cancel_calls: list[str] = []

        class _TimeoutJob(FakeBQJob):
            def __init__(self, *, fail_timeout: bool = False) -> None:
                super().__init__(rows=[(True,)])
                self._fail_timeout = fail_timeout

            def result(
                self, timeout: float | None = None, *, max_results: int | None = None
            ) -> Any:
                _ = max_results
                result_timeouts.append(timeout)
                if self._fail_timeout:
                    raise TimeoutError('query timed out')
                return super().result(timeout=timeout)

            def cancel(self) -> None:
                cancel_calls.append('cancelled')

        client.query_handler = lambda *_a: _TimeoutJob(fail_timeout=False)
        bk = BigQueryBackend('bigquery_conn', job_timeout_ms=5000)
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakeBigQueryHook(project_id='proj', client=client)
        )

        rows = bk.run_staged_check(
            'SELECT TRUE', timeout_seconds=1.2, job_timeout_ms=3000
        )
        assert rows == [(True,)]
        assert int(client.queries[-1][1].job_timeout_ms) == 1200
        assert result_timeouts[-1] == pytest.approx(1.2)

        client.query_handler = lambda *_a: _TimeoutJob(fail_timeout=True)
        with pytest.raises(TimeoutError, match='query timed out'):
            bk.run_staged_check('SELECT TRUE', timeout_seconds=2.0)
        assert cancel_calls == ['cancelled']

    def test_promote_staged_candidate_detects_drift_enforces_empty_and_copies(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = FakeBQClient(project='proj')
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakeBigQueryHook(project_id='proj', client=client)
        )
        target = Table(conn_id='bigquery_conn', table_name='ds.dst', project='proj')
        cand = Table(conn_id='bigquery_conn', table_name='ds.cand', project='proj')

        cand_tbl = bq.Table('proj.ds.cand', schema=[bq.SchemaField('id', 'INT64')])
        cand_tbl._properties['numRows'] = '3'
        client.tables['proj.ds.cand'] = cand_tbl

        tgt_tbl = bq.Table('proj.ds.dst', schema=[bq.SchemaField('id', 'INT64')])
        tgt_tbl._properties['etag'] = 'etag-1'
        tgt_tbl._properties['creationTime'] = '1700000000000'
        tgt_tbl._properties['lastModifiedTime'] = '1700000010000'
        tgt_tbl._properties['numRows'] = '2'
        client.tables['proj.ds.dst'] = tgt_tbl

        snap = bk.capture_target_snapshot(target)

        # allow_empty_snapshot=False rejects 0 rows before copy_table
        with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
            bk.promote_staged_candidate(
                cand,
                target,
                mode=modes.Replace(allow_empty_snapshot=False),
                expected_snapshot=snap,
                staged_rows=0,
            )
        assert client.copies == []

        # Drift on etag, modified, created, and existence raises ConcurrentSnapshotReplaceError
        for field_prop, new_val in (
            ('etag', 'etag-2'),
            ('lastModifiedTime', '1700000099000'),
            ('creationTime', '1700000500000'),
        ):
            orig_val = tgt_tbl._properties[field_prop]
            tgt_tbl._properties[field_prop] = new_val
            with pytest.raises(modes.ConcurrentSnapshotReplaceError):
                bk.promote_staged_candidate(
                    cand,
                    target,
                    mode=modes.Replace(),
                    expected_snapshot=snap,
                    staged_rows=3,
                )
            tgt_tbl._properties[field_prop] = orig_val

        with pytest.raises(modes.ConcurrentSnapshotReplaceError):
            bk.promote_staged_candidate(
                cand,
                target,
                mode=modes.Replace(),
                expected_snapshot={'exists': False},
                staged_rows=3,
            )
        assert client.copies == []

        # Valid snapshot promotes via copy_table(..., WRITE_TRUNCATE)
        loaded, _ = bk.promote_staged_candidate(
            cand,
            target,
            mode=modes.Replace(),
            expected_snapshot=snap,
            staged_rows=3,
        )
        assert loaded == 3
        assert len(client.copies) == 1
        src_copied, dst_copied, copy_cfg, _ = client.copies[0]
        assert (src_copied, dst_copied) == ('proj.ds.cand', 'proj.ds.dst')
        assert copy_cfg.write_disposition == 'WRITE_TRUNCATE'

    def test_scd2_mode_fingerprint_and_write_dataframe_rejection(
        self, monkeypatch: pytest.MonkeyPatch, sample_df: pd.DataFrame
    ) -> None:
        hook = FakeBigQueryHook()
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')
        mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('tier',),
            open_valid_to='2099-12-31T00:00:00Z',
            effective_at_column='updated_at',
            duplicate_key_policy='deduplicate_latest',
            late_arrival_policy='ignore',
            deduplicate_order_by=('seq',),
        )

        assert _mode_fingerprint(mode) == {
            'type': 'SCD2',
            'business_keys': ['id'],
            'tracked_columns': ['tier'],
            'valid_from_column': 'valid_from',
            'valid_to_column': 'valid_to',
            'open_valid_to': '2099-12-31T00:00:00+00:00',
            'is_current_column': 'is_current',
            'effective_at': None,
            'effective_at_column': 'updated_at',
            'duplicate_key_policy': 'deduplicate_latest',
            'late_arrival_policy': 'ignore',
            'deduplicate_order_by': ['seq'],
        }

        with pytest.raises(TypeError, match='SCD2 mode is not supported'):
            bk.write_dataframe(sample_df, target, mode)
        assert hook.client.loads == []
        assert hook.client.queries == []

    def test_scd2_execute_sql_to_table_dry_run_initial_and_incremental(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        probe_schema = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('tier', 'STRING'),
        ]

        def _query_handler(sql: str, cfg: Any, loc: str | None) -> FakeBQJob:
            _ = loc
            if getattr(cfg, 'dry_run', False):
                return FakeBQJob(schema=probe_schema, total_bytes_processed=2048)
            return FakeBQJob(num_dml_affected_rows=4, total_bytes_processed=512)

        hook.client.query_handler = _query_handler
        bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='ds.tbl')
        mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('tier',),
            effective_at='2026-01-01T00:00:00Z',
        )

        dry_summary = bk.execute_sql_to_table(
            "SELECT 1 AS id, 'gold' AS tier",
            target,
            mode,
            dry_run=True,
        )
        assert dry_summary.dry_run is True
        assert dry_summary.operation_type == 'scd2'
        assert dry_summary.bytes_processed == 2048
        assert len(hook.client.queries) == 1
        assert hook.client.queries[0][1].dry_run is True

        hook.client.queries.clear()
        created_events: list[str] = []
        init_summary = bk.execute_sql_to_table(
            "SELECT 1 AS id, 'gold' AS tier",
            target,
            mode,
            on_table_created=lambda: created_events.append('created'),
        )
        assert init_summary.dry_run is False
        assert init_summary.operation_type == 'scd2'
        assert init_summary.rows_loaded == 4
        assert created_events == ['created']
        assert len(hook.client.queries) == 2
        init_script = hook.client.queries[1][0]
        assert 'CREATE TEMP TABLE _airsql_scd2_raw AS' in init_script
        assert 'CREATE TABLE `test-project.ds.tbl` AS' in init_script
        assert 'BEGIN TRANSACTION;' not in init_script

        hook.client.queries.clear()
        hook.client.tables['test-project.ds.tbl'] = bq.Table(
            'test-project.ds.tbl',
            schema=[
                bq.SchemaField('id', 'INT64'),
                bq.SchemaField('tier', 'STRING'),
                bq.SchemaField('valid_from', 'TIMESTAMP'),
                bq.SchemaField('valid_to', 'TIMESTAMP'),
                bq.SchemaField('is_current', 'BOOL'),
            ],
        )
        inc_created: list[str] = []
        inc_summary = bk.execute_sql_to_table(
            "SELECT 1 AS id, 'platinum' AS tier",
            target,
            mode,
            on_table_created=lambda: inc_created.append('created'),
        )
        assert inc_summary.operation_type == 'scd2'
        assert inc_summary.rows_loaded == 4
        assert inc_created == []
        assert len(hook.client.queries) == 2
        inc_script = hook.client.queries[1][0]
        assert inc_script.startswith('BEGIN\n  BEGIN TRANSACTION;\n')
        assert 'CREATE TEMP TABLE _airsql_scd2_actions AS' in inc_script
        assert 'MERGE `test-project.ds.tbl` AS target' in inc_script
        assert 'COMMIT TRANSACTION;' in inc_script


class TestLineageFacets:
    """Verify optional OpenLineage facet generation and graceful fallback."""

    def test_returns_none_when_openlineage_not_installed(self) -> None:
        assets = [Asset(uri='airsql://postgres/pg_conn/public.users')]
        assert build_openlineage_facets(assets, assets) is None

    def test_builds_datasets_and_schema_facets_with_mocked_openlineage(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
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

        class FakeSchemaField:
            def __init__(self, name: str, type: str) -> None:
                self.name = name
                self.type = type

        class FakeSchemaDatasetFacet:
            def __init__(self, fields: list[Any]) -> None:
                self.fields = fields

        monkeypatch.setitem(sys.modules, 'openlineage', SimpleNamespace())
        monkeypatch.setitem(sys.modules, 'openlineage.client', SimpleNamespace())
        monkeypatch.setitem(
            sys.modules,
            'openlineage.client.event_v2',
            SimpleNamespace(Dataset=FakeDataset),
        )
        monkeypatch.setitem(
            sys.modules, 'openlineage.client.facet_v2', SimpleNamespace()
        )
        monkeypatch.setitem(
            sys.modules,
            'openlineage.client.facet_v2.schema_dataset',
            SimpleNamespace(
                SchemaDatasetFacet=FakeSchemaDatasetFacet,
                SchemaField=FakeSchemaField,
            ),
        )
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.openlineage',
            SimpleNamespace(),
        )
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.openlineage.extractors',
            SimpleNamespace(),
        )
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.openlineage.extractors.base',
            SimpleNamespace(OperatorLineage=FakeOperatorLineage),
        )

        in_assets = [
            Asset(uri='airsql://postgres/pg_conn/public.src'),
            Asset(uri='gs://my-bucket/path/file.parquet'),
        ]
        out_assets = [Asset(uri='airsql://bigquery/bq_conn/proj.ds.dst')]
        lineage = cast(
            'FakeOperatorLineage',
            build_openlineage_facets(
                in_assets,
                out_assets,
                schemas={'public.src': {'id': 'INT64'}},
            ),
        )
        assert isinstance(lineage, FakeOperatorLineage)
        assert (lineage.inputs[0].namespace, lineage.inputs[0].name) == (
            'airsql://postgres/pg_conn',
            'public.src',
        )
        assert lineage.inputs[0].facets['schema'].fields[0].name == 'id'
        assert (lineage.inputs[1].namespace, lineage.inputs[1].name) == (
            'gs://my-bucket',
            'path/file.parquet',
        )
        assert (lineage.outputs[0].namespace, lineage.outputs[0].name) == (
            'airsql://bigquery/bq_conn',
            'proj.ds.dst',
        )


class TestDataFrameEngineValidation:
    """Verify default df_type='pandas' and invalid df_type rejection on backends."""

    def test_backends_reject_invalid_df_type(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        pg = PostgresBackend('postgres_conn')
        bq = BigQueryBackend('bigquery_conn')
        with pytest.raises(ValueError, match='Unsupported df_type'):
            pg.read_dataframe('SELECT 1', df_type='spark')  # ty: ignore[no-matching-overload]
        with pytest.raises(ValueError, match='Unsupported df_type'):
            bq.read_dataframe('SELECT 1', df_type='spark')  # ty: ignore[no-matching-overload]

    def test_postgres_default_read_dataframe_preserves_pandas(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        pg_conn = FakePGConn(
            query_handler=lambda sql_q, p: {
                'description': [SimpleNamespace(name='id')],
                'rows': [(1,)],
            }
        )
        pg = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            pg, '_get_hook', lambda: FakePostgresHook(pg.conn_id, pg_conn)
        )
        frame = pg.read_dataframe('SELECT 1 AS id')
        assert isinstance(frame, pd.DataFrame)
        assert list(frame.columns) == ['id']
        assert frame['id'].tolist() == [1]
