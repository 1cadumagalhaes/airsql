"""PostgreSQL 16 integration tests for PostgresBackend, @sql.* decorators, and core operators."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pandas as pd
import pytest
from sqlalchemy import text

from airsql import Table, modes, sql
from airsql.backends.postgres import PostgresBackend
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameMergeOperator,
    DataFrameToTableOperator,
    SQLToTableOperator,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration


class TestDDLAndDryRun:
    """@sql.ddl (ExecuteDDL) and dry_run EXPLAIN behavior against real PG 16."""

    def test_ddl_create_alter_view_and_dry_run_explain(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()

        @sql.ddl(source_conn='postgres_default')
        def create_base() -> str:
            return """
                CREATE TABLE public.accounts (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL
                )
            """

        @sql.ddl(source_conn='postgres_default')
        def alter_and_view() -> str:
            return """
                ALTER TABLE public.accounts ADD COLUMN balance INTEGER DEFAULT 0;
                CREATE VIEW public.active_accounts AS
                SELECT id, name, balance FROM public.accounts WHERE balance >= 0;
            """

        op1 = create_base()
        assert op1.execute({}) == 'ddl'
        op2 = alter_and_view()
        assert op2.execute({}) == 'ddl'

        with pg_engine.connect() as conn:
            cols = (
                conn
                .execute(
                    text("""
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'accounts'
                ORDER BY ordinal_position
            """)
                )
                .scalars()
                .all()
            )
            view_exists = conn.execute(
                text("SELECT to_regclass('public.active_accounts') IS NOT NULL")
            ).scalar_one()
        assert cols == ['id', 'name', 'balance']
        assert view_exists is True

        # dry_run=True on @sql.ddl skips DDL execution
        @sql.ddl(source_conn='postgres_default', dry_run=True)
        def dry_ddl() -> str:
            return 'CREATE TABLE public.should_not_exist (id INT)'

        dry_ddl().execute({})
        with pg_engine.connect() as conn:
            missing = conn.execute(
                text("SELECT to_regclass('public.should_not_exist') IS NOT NULL")
            ).scalar_one()
        assert missing is False

        # dry_run=True on @sql.query executes EXPLAIN and creates no target table
        target = Table(conn_id='postgres_default', table_name='public.explain_target')

        @sql.query(output_table=target, source_conn='postgres_default', dry_run=True)
        def dry_query() -> str:
            return 'SELECT id, name FROM public.accounts'

        dry_query().execute({})
        with pg_engine.connect() as conn:
            target_exists = conn.execute(
                text("SELECT to_regclass('public.explain_target') IS NOT NULL")
            ).scalar_one()
        assert target_exists is False


class TestServerSideSQLDecorators:
    """Server-side @sql.query, @sql.append, @sql.replace, and @sql.merge."""

    def test_query_append_replace_truncate_and_merge(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()

        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.src_events (
                    id INTEGER PRIMARY KEY,
                    status TEXT NOT NULL,
                    amount INTEGER NOT NULL
                );
                INSERT INTO public.src_events VALUES
                    (1, 'open', 10),
                    (2, 'closed', 20);
            """)
            )

        dst = Table(conn_id='postgres_default', table_name='public.dst_events')

        @sql.query(output_table=dst, source_conn='postgres_default')
        def initial_load() -> str:
            return 'SELECT id, status, amount FROM public.src_events WHERE id = 1'

        initial_load().execute({})

        @sql.append(output_table=dst, source_conn='postgres_default')
        def append_second() -> str:
            return 'SELECT id, status, amount FROM public.src_events WHERE id = 2'

        append_second().execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, status, amount FROM public.dst_events ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'open', 10), (2, 'closed', 20)]

        # method='replace' drops & recreates
        @sql.replace(output_table=dst, source_conn='postgres_default', method='replace')
        def replace_all() -> str:
            return 'SELECT id, status, amount FROM public.src_events WHERE id = 1'

        replace_all().execute({})
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, status, amount FROM public.dst_events ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'open', 10)]

        # Add PK constraint to verify method='truncate' preserves table & constraints
        with pg_engine.begin() as conn:
            conn.execute(text('ALTER TABLE public.dst_events ADD PRIMARY KEY (id)'))

        @sql.replace(
            output_table=dst, source_conn='postgres_default', method='truncate'
        )
        def truncate_and_load() -> str:
            return 'SELECT id, status, amount FROM public.src_events'

        truncate_and_load().execute({})
        with pg_engine.connect() as conn:
            pk_count = conn.execute(
                text("""
                SELECT count(*) FROM pg_constraint
                WHERE conrelid = 'public.dst_events'::regclass AND contype = 'p'
            """)
            ).scalar_one()
            rows = conn.execute(
                text('SELECT id, status, amount FROM public.dst_events ORDER BY id')
            ).fetchall()
        assert pk_count == 1
        assert rows == [(1, 'open', 10), (2, 'closed', 20)]

        # @sql.merge: update id=2, insert id=3, leave id=1 untouched
        @sql.merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_default',
        )
        def merge_updates() -> str:
            return """
                SELECT 1 AS id, 'open' AS status, 10 AS amount
                UNION ALL
                SELECT 2 AS id, 'settled' AS status, 25 AS amount
                UNION ALL
                SELECT 3 AS id, 'new' AS status, 30 AS amount
            """

        merge_updates().execute({})
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, status, amount FROM public.dst_events ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'open', 10), (2, 'settled', 25), (3, 'new', 30)]


class TestDataFrameOperatorsAndBackend:
    """DataFrameLoadOperator, DataFrameMergeOperator, and PostgresBackend rowcounts."""

    def test_dataframe_load_and_merge_exact_rowcounts(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()

        tbl = Table(conn_id='postgres_default', table_name='public.df_metrics')
        df_init = pd.DataFrame({'id': [1, 2], 'val': ['a', 'b'], 'score': [10, 20]})

        DataFrameLoadOperator(
            task_id='df_load',
            dataframe=df_init,
            output_table=tbl,
            if_exists='replace',
        ).execute({})

        # if_exists='fail' raises ValueError when table exists
        with pytest.raises(ValueError, match='already exists'):
            DataFrameLoadOperator(
                task_id='df_fail',
                dataframe=df_init,
                output_table=tbl,
                if_exists='fail',
            ).execute({})

        with pg_engine.begin() as conn:
            conn.execute(text('ALTER TABLE public.df_metrics ADD PRIMARY KEY (id)'))

        backend = PostgresBackend('postgres_default')

        # Merging identical DataFrame returns exact 0 modified rows
        res_zero = backend.write_dataframe(
            df_init, tbl, modes.Merge(conflict_columns=('id',))
        )
        assert res_zero.rows_loaded == 0

        # Merging 1 unchanged + 1 updated + 1 inserted returns exact 2 modified rows
        df_delta = pd.DataFrame({
            'id': [1, 2, 3],
            'val': ['a', 'b-updated', 'c'],
            'score': [10, 25, 30],
        })
        res_delta = backend.write_dataframe(
            df_delta, tbl, modes.Merge(conflict_columns=('id',))
        )
        assert res_delta.rows_loaded == 2

        # Also exercise DataFrameMergeOperator end-to-end
        df_op = pd.DataFrame({'id': [3, 4], 'val': ['c', 'd'], 'score': [30, 40]})
        DataFrameMergeOperator(
            task_id='df_merge_op',
            dataframe=df_op,
            output_table=tbl,
            conflict_columns=['id'],
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, val, score FROM public.df_metrics ORDER BY id')
            ).fetchall()
        assert rows == [
            (1, 'a', 10),
            (2, 'b-updated', 25),
            (3, 'c', 30),
            (4, 'd', 40),
        ]

    def test_temporary_table_auto_cleanup(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()

        temp_sql_tbl = Table(
            conn_id='postgres_default',
            table_name='public.temp_sql_out',
            temporary=True,
        )
        SQLToTableOperator(
            task_id='temp_sql',
            sql='SELECT 1 AS id',
            output_table=temp_sql_tbl,
            source_conn='postgres_default',
        ).execute({})

        temp_df_tbl = Table(
            conn_id='postgres_default',
            table_name='public.temp_df_out',
            temporary=True,
        )
        DataFrameToTableOperator(
            task_id='temp_df',
            dataframe=pd.DataFrame({'id': [1, 2]}),
            output_table=temp_df_tbl,
        ).execute({})

        with pg_engine.connect() as conn:
            sql_exists = conn.execute(
                text("SELECT to_regclass('public.temp_sql_out') IS NOT NULL")
            ).scalar_one()
            df_exists = conn.execute(
                text("SELECT to_regclass('public.temp_df_out') IS NOT NULL")
            ).scalar_one()
        assert sql_exists is False
        assert df_exists is False
