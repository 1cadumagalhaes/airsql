"""Unit tests for AirSQL operators against real Airflow 3 BaseOperator contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator as BaseSQLCheckOperator,
)
from airflow.sdk import BaseOperator

from airsql import modes
from airsql.backends.postgres import PostgresBackend
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameMergeOperator,
    SQLAppendOperator,
    SQLCheckOperator,
    SQLDataFrameOperator,
    SQLMergeOperator,
    SQLQueryOperator,
    SQLReplaceOperator,
    SQLToTableOperator,
    SQLTruncateOperator,
)
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakePGConn, FakePostgresHook

if TYPE_CHECKING:
    import pandas as pd


class TestBaseOperatorIntegration:
    """Verify real Airflow 3 BaseOperator inheritance and dynamic task mapping kwargs."""

    def test_operators_inherit_real_airflow_base_operator(self) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        op = SQLAppendOperator(
            task_id='t_append',
            sql='SELECT 1',
            output_table=dst,
            source_conn='postgres_conn',
        )
        assert isinstance(op, BaseOperator)

        chk = SQLCheckOperator(
            task_id='t_check',
            sql='SELECT 1',
            source_conn='postgres_conn',
        )
        assert isinstance(chk, BaseSQLCheckOperator)

    def test_dynamic_task_mapping_kwargs_accepted_by_real_base_operator(self) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        op_append = SQLAppendOperator(
            task_id='mapped_append',
            sql="SELECT '{{ task.entidade }}' AS ent",
            output_table=dst,
            source_conn='postgres_conn',
            entidade='orders',
            map_index_template='{{ task.entidade }}',
        )
        assert cast('Any', op_append).entidade == 'orders'
        assert op_append.map_index_template == '{{ task.entidade }}'
        assert op_append.dynamic_params == {'entidade': 'orders'}

        op_replace = SQLReplaceOperator(
            task_id='mapped_replace',
            sql='SELECT 1',
            output_table=dst,
            source_conn='postgres_conn',
            entidade='users',
            map_index_template='{{ task.entidade }}',
        )
        assert cast('Any', op_replace).entidade == 'users'
        assert op_replace.dynamic_params == {'entidade': 'users'}


class TestSQLToTableExecution:
    """Verify server-side SQL execution, cross-DB transfer, DDL, and dry_run."""

    def test_same_db_executes_server_side_without_read_dataframe(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [(True,)]}
                if 'information_schema.tables' in sql_text
                else {'rowcount': 4}
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, conn),
        )
        monkeypatch.setattr(
            PostgresBackend,
            'read_dataframe',
            lambda self, sql, **kw: pytest.fail(
                'read_dataframe must not be called for same-DB SQL'
            ),
        )

        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        op = SQLAppendOperator(
            task_id='same_db',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='postgres_conn',
        )
        res = op.execute({})

        assert res == 'public.dst'
        assert conn.commits == 1
        assert any(
            'INSERT INTO "public"."dst" SELECT * FROM (SELECT 1 AS id) AS _src' in q
            for q, _ in conn.executed
        )

    def test_cross_db_transfers_dataframe_and_respects_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _: {
                'description': [type('D', (), {'name': 'id'})()],
                'rows': [(1,), (2,)],
            }
        )
        bq_hook = FakeBigQueryHook()
        monkeypatch.setattr(
            'airsql.backends.postgres.PostgresBackend._get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        monkeypatch.setattr(
            'airsql.backends.bigquery.BigQueryBackend._get_hook',
            lambda self: bq_hook,
        )

        dst = Table(conn_id='bigquery_conn', table_name='ds.dst')

        dry_op = SQLAppendOperator(
            task_id='cross_dry',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='postgres_conn',
            dry_run_flag=True,
        )
        assert dry_op.execute({}) == 'ds.dst'
        assert pg_conn.executed == []
        assert bq_hook.client.loads == []

        real_op = SQLAppendOperator(
            task_id='cross_real',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='postgres_conn',
        )
        assert real_op.execute({}) == 'ds.dst'
        assert len(bq_hook.client.loads) == 1
        loaded_df, tid, _, _ = bq_hook.client.loads[0]
        assert tid == 'test-project.ds.dst'
        assert loaded_df['id'].tolist() == [1, 2]

    def test_temporary_table_dropped_in_finally(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [(False,)]}
                if 'information_schema.tables' in sql_text
                else {'rowcount': 1}
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, conn),
        )

        tmp_dst = Table(
            conn_id='postgres_conn', table_name='public.tmp_tbl', temporary=True
        )
        op = SQLAppendOperator(
            task_id='temp_op',
            sql='SELECT 1 AS id',
            output_table=tmp_dst,
            source_conn='postgres_conn',
        )
        op.execute({})

        sqls = [q for q, _ in conn.executed]
        assert any('DROP TABLE IF EXISTS "public"."tmp_tbl"' in q for q in sqls)

    def test_ddl_mode_without_output_table(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        conn = FakePGConn()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, conn),
        )
        op = SQLToTableOperator(
            task_id='ddl_op',
            sql='CREATE INDEX idx_t ON public.t (id)',
            source_conn='postgres_conn',
            mode=modes.ExecuteDDL(),
        )
        assert op.execute({}) == 'ddl'
        assert conn.executed == [('CREATE INDEX idx_t ON public.t (id)', None)]

    def test_missing_source_conn_or_output_table_raises(
        self, conn_registry: dict[str, str]
    ) -> None:
        with pytest.raises(ValueError, match='source_conn is required'):
            SQLDataFrameOperator(task_id='no_src', sql='SELECT 1').execute({})

        with pytest.raises(ValueError, match='output_table is required'):
            SQLToTableOperator(
                task_id='no_dst', sql='SELECT 1', source_conn='postgres_conn'
            ).execute({})


class TestCompatibilityAndDataFrameOperators:
    """Verify compatibility wrappers, DataFrame operators, and SQLCheckOperator rendering."""

    def test_sql_query_truncate_and_merge_modes(self) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        assert isinstance(
            SQLQueryOperator(
                task_id='q1', sql='SELECT 1', output_table=dst, pre_truncate=True
            ).mode,
            modes.Replace,
        )
        assert SQLTruncateOperator(
            task_id='q2', sql='SELECT 1', output_table=dst
        ).mode == modes.Replace(truncate=True)
        merge_op = SQLMergeOperator(
            task_id='q3',
            sql='SELECT 1',
            output_table=dst,
            conflict_columns=['id'],
            update_columns=['name'],
            pre_truncate=True,
        )
        assert merge_op.mode == modes.Merge(('id',), ('name',), True, None)

    def test_dataframe_load_and_merge_operators(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        with pytest.raises(ValueError, match='Invalid if_exists'):
            DataFrameLoadOperator(
                task_id='bad_df',
                dataframe=sample_df,
                output_table=dst,
                if_exists='invalid',
            )

        conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [('id', 'integer'), ('name', 'text'), ('value', 'integer')]}
                if 'information_schema.columns' in sql_text
                else {'rowcount': 3}
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, conn),
        )

        op = DataFrameMergeOperator(
            task_id='df_merge',
            dataframe=sample_df,
            output_table=dst,
            conflict_columns=['id'],
        )
        assert op.execute({}) == 'public.dst'
        assert len(conn.copy_statements) == 1

    def test_sql_check_operator_renders_and_sanitizes_template_vars(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        op = SQLCheckOperator(
            task_id='chk',
            sql="SELECT COUNT(*) FROM tbl WHERE ds = '{{ ds }}' AND opt = '{{ opt }}'",
            source_conn='postgres_conn',
            template_vars={'opt': 'None'},
        )
        op.render_template_fields({'ds': '2026-01-15', 'params': {'x': 'null'}})
        assert op.template_vars['opt'] is None
        assert "ds = '2026-01-15'" in op.sql

        called: list[Any] = []
        monkeypatch.setattr(
            BaseSQLCheckOperator, 'execute', lambda self, ctx: called.append(ctx)
        )
        op.execute({'ds': '2026-01-15'})
        assert len(called) == 1

    def test_dry_run_does_not_drop_temporary_tables(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dropped: list[Any] = []
        pg_conn = FakePGConn()
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', pg_conn)
        )
        monkeypatch.setattr(bk, 'drop_table', dropped.append)
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda cid: bk)

        tmp_tbl = Table(
            conn_id='postgres_conn', table_name='public.tmp', temporary=True
        )
        SQLAppendOperator(
            task_id='dry_sql_tmp',
            sql='SELECT 1',
            output_table=tmp_tbl,
            source_conn='postgres_conn',
            dry_run_flag=True,
        ).execute({})
        DataFrameLoadOperator(
            task_id='dry_df_tmp',
            dataframe=sample_df,
            output_table=tmp_tbl,
            dry_run_flag=True,
        ).execute({})
        assert dropped == []
