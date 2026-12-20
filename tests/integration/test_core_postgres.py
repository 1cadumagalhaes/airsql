"""PostgreSQL 16 integration tests for PostgresBackend, @sql.* decorators, and core operators."""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING, Any, cast

import pandas as pd
import psycopg
import pytest
from sqlalchemy import text

from airsql import Table, modes, sql
from airsql.backends.postgres import PostgresBackend
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameMergeOperator,
    DataFrameToTableOperator,
    SQLAppendOperator,
    SQLDeleteInsertOperator,
    SQLQueryOperator,
    SQLToTableOperator,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

    from tests.integration.conftest import RealPostgresHook


def _op(arg: object) -> Any:
    """Return the operator wrapped by a decorator-built ``XComArg``."""
    return cast('Any', arg).operator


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

        op1 = _op(create_base())
        assert op1.execute({}) == 'ddl'
        op2 = _op(alter_and_view())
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

        _op(dry_ddl()).execute({})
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

        _op(dry_query()).execute({})
        with pg_engine.connect() as conn:
            target_exists = conn.execute(
                text("SELECT to_regclass('public.explain_target') IS NOT NULL")
            ).scalar_one()
        assert target_exists is False

    def test_dry_run_rollback_read_only_and_multi_statement_rejection(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()

        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.dry_sentinel (
                    id INTEGER PRIMARY KEY,
                    val TEXT NOT NULL
                );
                INSERT INTO public.dry_sentinel (id, val) VALUES (1, 'keep');
            """)
            )

        backend = PostgresBackend('postgres_default')
        target = Table(conn_id='postgres_default', table_name='public.dry_target')

        # execute_sql_to_table(..., dry_run=True) does not persist target table or rows
        summary = backend.execute_sql_to_table(
            "SELECT 99 AS id, 'dry' AS val",
            target,
            modes.Append(),
            dry_run=True,
        )
        assert summary.dry_run is True
        assert (
            backend.read_scalar("SELECT to_regclass('public.dry_target') IS NOT NULL")
            is False
        )

        # Mutating query (e.g. EXPLAIN (ANALYZE) INSERT) fails under SET LOCAL TRANSACTION READ ONLY
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            backend.execute_sql_to_table(
                "(ANALYZE) INSERT INTO public.dry_sentinel (id, val) VALUES (2, 'mutated')",
                target,
                modes.Append(),
                dry_run=True,
            )

        # Multi-statement SQL is rejected before hitting Postgres when dry_run=True
        with pytest.raises(ValueError, match='Multi-statement SQL'):
            backend.execute_sql_to_table(
                'SELECT 1 AS id; DROP TABLE public.dry_sentinel',
                target,
                modes.Append(),
                dry_run=True,
            )

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, val FROM public.dry_sentinel ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'keep')]

    def test_dry_run_inside_active_session_does_not_mutate_transaction(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        backend = PostgresBackend('postgres_default')
        writes_tbl = Table(conn_id='postgres_default', table_name='public.sess_writes')
        dry_target = Table(
            conn_id='postgres_default', table_name='public.sess_dry_target'
        )

        with backend.session():
            backend.execute_sql_to_table(
                "SELECT 1 AS id, 'first' AS note",
                writes_tbl,
                modes.Append(),
            )
            summary = backend.execute_sql_to_table(
                'SELECT 1 AS id',
                dry_target,
                modes.Replace(),
                dry_run=True,
            )
            assert summary.dry_run is True
            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'second' AS note",
                writes_tbl,
                modes.Append(),
            )

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, note FROM public.sess_writes ORDER BY id')
            ).fetchall()
            dry_exists = conn.execute(
                text("SELECT to_regclass('public.sess_dry_target') IS NOT NULL")
            ).scalar_one()
        assert rows == [(1, 'first'), (2, 'second')]
        assert dry_exists is False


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

        _op(initial_load()).execute({})

        @sql.append(output_table=dst, source_conn='postgres_default')
        def append_second() -> str:
            return 'SELECT id, status, amount FROM public.src_events WHERE id = 2'

        _op(append_second()).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, status, amount FROM public.dst_events ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'open', 10), (2, 'closed', 20)]

        # method='replace' drops & recreates
        @sql.replace(output_table=dst, source_conn='postgres_default', method='replace')
        def replace_all() -> str:
            return 'SELECT id, status, amount FROM public.src_events WHERE id = 1'

        _op(replace_all()).execute({})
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

        _op(truncate_and_load()).execute({})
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

        _op(merge_updates()).execute({})
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, status, amount FROM public.dst_events ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'open', 10), (2, 'settled', 25), (3, 'new', 30)]


class TestTrailingSemicolons:
    """Issue #51: trailing semicolons/comments normalized before SQL wrapping."""

    @pytest.mark.parametrize(
        ('suffix', 'tag_expr', 'expected_tag'),
        [
            (';', "'first'", 'first'),
            (';\n   ', "'first'", 'first'),
            (';\n   ', "';'", ';'),
        ],
    )
    def test_query_merge_dry_run_and_multi_statement_rejection(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        suffix: str,
        tag_expr: str,
        expected_tag: str,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.semi_src (
                    id INTEGER PRIMARY KEY,
                    status TEXT NOT NULL,
                    amount INTEGER NOT NULL
                );
                INSERT INTO public.semi_src VALUES
                    (1, 'open', 10),
                    (2, 'closed', 20),
                    (3, 'new', 30);
                CREATE TABLE public.semi_dst (
                    id INTEGER PRIMARY KEY,
                    status TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    tag TEXT NOT NULL
                );
                INSERT INTO public.semi_dst VALUES (1, 'open', 10, 'seed');
                CREATE TABLE public.semi_sentinel (
                    id INTEGER PRIMARY KEY,
                    val TEXT NOT NULL
                );
                INSERT INTO public.semi_sentinel VALUES (1, 'keep');
            """)
            )

        dst = Table(conn_id='postgres_default', table_name='public.semi_dst')

        # Appends into an existing table with source column order differing from
        # the target, so a positional INSERT would fail type checks.
        append_sql = (
            f'SELECT status, id, amount, {tag_expr} AS tag '  # noqa: S608
            f'FROM public.semi_src WHERE id = 2{suffix}'
        )

        @sql.query(output_table=dst, source_conn='postgres_default')
        def append_row() -> str:
            return append_sql

        _op(append_row()).execute({})
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, status, amount, tag FROM public.semi_dst ORDER BY id')
            ).fetchall()
        assert rows == [
            (1, 'open', 10, 'seed'),
            (2, 'closed', 20, expected_tag),
        ]

        merge_sql = (
            f"SELECT 2 AS id, 'settled' AS status, 25 AS amount, {tag_expr} AS tag "
            'UNION ALL '
            "SELECT 3 AS id, 'fresh' AS status, 30 AS amount, 'merged' AS tag"
            f'{suffix}'
        )

        @sql.merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_default',
        )
        def merge_rows() -> str:
            return merge_sql

        _op(merge_rows()).execute({})
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, status, amount, tag FROM public.semi_dst ORDER BY id')
            ).fetchall()
        assert rows == [
            (1, 'open', 10, 'seed'),
            (2, 'settled', 25, expected_tag),
            (3, 'fresh', 30, 'merged'),
        ]

        # dry_run through @sql.query and backend must create/mutate nothing.
        dry_target = Table(conn_id='postgres_default', table_name='public.semi_dry')
        dry_sql = (
            f"SELECT 99 AS id, 'dry' AS status, 0 AS amount, 'dry' AS tag "  # noqa: S608
            f'FROM public.semi_src LIMIT 1{suffix}'
        )

        @sql.query(
            output_table=dry_target,
            source_conn='postgres_default',
            dry_run=True,
        )
        def dry_query() -> str:
            return dry_sql

        _op(dry_query()).execute({})

        backend = PostgresBackend('postgres_default')
        summary = backend.execute_sql_to_table(
            dry_sql, dry_target, modes.Append(), dry_run=True
        )
        assert summary.dry_run is True

        @sql.query(
            output_table=dst,
            source_conn='postgres_default',
            dry_run=True,
        )
        def dry_existing() -> str:
            return dry_sql

        _op(dry_existing()).execute({})
        with pg_engine.connect() as conn:
            dry_exists = conn.execute(
                text("SELECT to_regclass('public.semi_dry') IS NOT NULL")
            ).scalar_one()
            rows = conn.execute(
                text('SELECT id, status, amount, tag FROM public.semi_dst ORDER BY id')
            ).fetchall()
        assert dry_exists is False
        assert rows == [
            (1, 'open', 10, 'seed'),
            (2, 'settled', 25, expected_tag),
            (3, 'fresh', 30, 'merged'),
        ]

        # Multi-statement SQL is rejected before running; no target/sentinel changes.
        for bad_sql in (
            'SELECT 1 AS id; DROP TABLE public.semi_sentinel',
            'SELECT 1 AS id;;',
            '; SELECT 1 AS id',
        ):
            with pytest.raises(ValueError, match='Multi-statement SQL'):
                backend.execute_sql_to_table(
                    bad_sql, dst, modes.Replace(truncate=True), dry_run=False
                )
        with pg_engine.connect() as conn:
            sentinel = conn.execute(
                text('SELECT id, val FROM public.semi_sentinel ORDER BY id')
            ).fetchall()
            rows = conn.execute(
                text('SELECT id, status, amount, tag FROM public.semi_dst ORDER BY id')
            ).fetchall()
        assert sentinel == [(1, 'keep')]
        assert rows == [
            (1, 'open', 10, 'seed'),
            (2, 'settled', 25, expected_tag),
            (3, 'fresh', 30, 'merged'),
        ]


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

    def test_append_sql_into_wider_table_keeps_serial_and_defaults(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        """Append must target columns by name, not by position.

        The query emits 5 of the table's 7 columns, in a different order than the
        target: a positional `SELECT *` insert fails (id is bigint, the first
        source column is a payload) instead of letting the id/defaults fill in.
        """
        pg_reset()

        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.table_update_log (
                    id BIGSERIAL PRIMARY KEY,
                    table_name TEXT NOT NULL,
                    action TEXT NOT NULL,
                    payload JSONB,
                    updated_at TIMESTAMP,
                    created_at TIMESTAMP NOT NULL,
                    actor TEXT DEFAULT 'airsql'
                );
                INSERT INTO public.table_update_log
                    (table_name, action, payload, updated_at, created_at, actor)
                VALUES ('accounts', 'update', '{}', '2024-01-02 03:04:05',
                        '2024-01-02 03:04:05', 'seed');
            """)
            )

        src = """
            SELECT created_at, payload, table_name, action, updated_at
            FROM public.table_update_log
        """
        target = Table(conn_id='postgres_default', table_name='public.table_update_log')
        summary = PostgresBackend('postgres_default').execute_sql_to_table(
            src, target, modes.Append()
        )

        assert summary.rows_loaded == 1
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, table_name, action, payload, actor '
                    'FROM public.table_update_log ORDER BY id'
                )
            ).fetchall()
        assert rows == [
            (1, 'accounts', 'update', {}, 'seed'),
            (2, 'accounts', 'update', {}, 'airsql'),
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

    def test_dataframe_merge_mismatched_columns_preserves_target_with_pre_truncate(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.p0b_target (
                    id BIGINT PRIMARY KEY,
                    label TEXT
                );
                INSERT INTO public.p0b_target (id, label) VALUES
                    (1, 'sentinel-1'),
                    (2, 'sentinel-2');
            """)
            )

        target = Table(conn_id='postgres_default', table_name='public.p0b_target')
        backend = PostgresBackend('postgres_default')

        with pytest.raises(ValueError):
            backend.write_dataframe(
                pd.DataFrame({'other': ['x']}),
                target,
                modes.Merge(conflict_columns=('id',), pre_truncate=True),
            )

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, label FROM public.p0b_target ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'sentinel-1'), (2, 'sentinel-2')]

    def test_dataframe_destructive_guards_preserve_sentinel(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.p02_guard_target (
                    id BIGINT PRIMARY KEY,
                    updated_at TIMESTAMPTZ
                );
                INSERT INTO public.p02_guard_target (id, updated_at)
                VALUES (1, '2026-01-01T00:00:00Z');
            """)
            )

        target = Table(conn_id='postgres_default', table_name='public.p02_guard_target')
        backend = PostgresBackend('postgres_default')

        with pytest.raises(ValueError):
            backend.write_dataframe(
                pd.DataFrame(index=[0, 1]),
                target,
                modes.Replace(truncate=True),
            )

        with pytest.raises(ValueError):
            backend.write_dataframe(
                pd.DataFrame([{}]),
                target,
                modes.DeleteInsert('TRUE'),
            )

        with pytest.raises(ValueError):
            backend.write_dataframe(
                pd.DataFrame({'other': [5]}),
                target,
                modes.Replace(truncate=True),
                timestamp_column='updated_at',
            )

        with pytest.raises(ValueError):
            backend.write_dataframe(
                pd.DataFrame({'id': pd.Series(dtype='int64')}),
                target,
                modes.Merge(('id',), pre_truncate=True),
            )

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, updated_at FROM public.p02_guard_target ORDER BY id')
            ).fetchall()
        assert rows == [(1, datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC))]

    def test_before_insert_trigger_suppressing_rows_aborts_destructive_writes(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.p0b_trigger_target (
                    id BIGINT PRIMARY KEY,
                    label TEXT
                );
                INSERT INTO public.p0b_trigger_target (id, label)
                VALUES (1, 'keep');
                CREATE FUNCTION public.suppress_p0b_insert()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    RETURN NULL;
                END;
                $$;
                CREATE TRIGGER trg_suppress_p0b_insert
                BEFORE INSERT ON public.p0b_trigger_target
                FOR EACH ROW
                EXECUTE FUNCTION public.suppress_p0b_insert();
            """)
            )

        target = Table(
            conn_id='postgres_default', table_name='public.p0b_trigger_target'
        )
        backend = PostgresBackend('postgres_default')
        df = pd.DataFrame({'id': [2], 'label': ['new']})

        for mode in (
            modes.Replace(truncate=True),
            modes.DeleteInsert('TRUE'),
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
        ):
            with pytest.raises(ValueError, match='Refusing to commit'):
                backend.write_dataframe(df, target, mode)

            with pg_engine.connect() as conn:
                rows = conn.execute(
                    text('SELECT id, label FROM public.p0b_trigger_target ORDER BY id')
                ).fetchall()
            assert rows == [(1, 'keep')]


class TestTemporaryTablesAndSessions:
    """#19: Schema-scoped temp tables with temp_schema and session-scoped TEMP TABLEs."""

    def test_schema_scoped_temp_table_auto_creates_schema_writes_and_drops(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(text('DROP SCHEMA IF EXISTS tmp_airsql CASCADE'))

        tbl = Table(
            conn_id='postgres_default',
            table_name='public.t_schema_tmp',
            temporary=True,
            temp_schema='tmp_airsql',
            temporary_mode='schema',
        )

        try:
            # Backend write creates tmp_airsql schema and writes rows into tmp_airsql.t_schema_tmp
            backend = PostgresBackend('postgres_default')
            summary = backend.execute_sql_to_table(
                "SELECT 1 AS id, 'alpha' AS label",
                tbl,
                modes.Append(),
            )
            assert summary.rows_loaded == 1

            with pg_engine.connect() as conn:
                rows = conn.execute(
                    text('SELECT id, label FROM tmp_airsql.t_schema_tmp')
                ).fetchall()
                in_public = conn.execute(
                    text("SELECT to_regclass('public.t_schema_tmp') IS NOT NULL")
                ).scalar_one()
            assert rows == [(1, 'alpha')]
            assert in_public is False

            # Drop schema again and verify @sql.query / SQLQueryOperator auto-creates, writes, and drops
            with pg_engine.begin() as conn:
                conn.execute(text('DROP SCHEMA IF EXISTS tmp_airsql CASCADE'))

            @sql.query(output_table=tbl, source_conn='postgres_default')
            def build_schema_tmp() -> str:
                return "SELECT 10 AS id, 'beta' AS label"

            _op(build_schema_tmp()).execute({})
            SQLQueryOperator(
                task_id='schema_tmp_op',
                sql="SELECT 20 AS id, 'gamma' AS label",
                output_table=tbl,
                source_conn='postgres_default',
            ).execute({})

            with pg_engine.connect() as conn:
                schema_exists = conn.execute(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'tmp_airsql')"
                    )
                ).scalar_one()
                tmp_tbl_exists = conn.execute(
                    text("SELECT to_regclass('tmp_airsql.t_schema_tmp') IS NOT NULL")
                ).scalar_one()
                pub_tbl_exists = conn.execute(
                    text("SELECT to_regclass('public.t_schema_tmp') IS NOT NULL")
                ).scalar_one()
            assert schema_exists is True
            assert tmp_tbl_exists is False
            assert pub_tbl_exists is False
        finally:
            with pg_engine.begin() as conn:
                conn.execute(text('DROP SCHEMA IF EXISTS tmp_airsql CASCADE'))

    def test_session_scoped_temp_table_lifecycle(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        sess_tbl = Table(
            conn_id='postgres_default',
            table_name='public.t_sess_tmp',
            temporary=True,
            temporary_mode='session',
        )
        backend = PostgresBackend('postgres_default')

        with backend.session():
            backend.execute_sql_to_table(
                "SELECT 1 AS id, 'inside' AS label UNION ALL SELECT 2, 'session'",
                sess_tbl,
                modes.Append(),
            )
            pg_temp_schema = backend.read_scalar(
                'SELECT table_schema FROM information_schema.tables '
                "WHERE table_schema LIKE 'pg_temp_%' AND table_name = 't_sess_tmp'"
            )
            assert isinstance(pg_temp_schema, str)
            assert pg_temp_schema.startswith('pg_temp_')

            assert backend.read_scalar('SELECT count(*) FROM t_sess_tmp') == 2
            assert backend.read_records(
                'SELECT id, label FROM t_sess_tmp ORDER BY id',
                as_dict=False,
            ) == [(1, 'inside'), (2, 'session')]
            assert (
                backend.read_scalar(
                    "SELECT to_regclass('public.t_sess_tmp') IS NOT NULL"
                )
                is False
            )

        # Fresh connection after exiting backend.session() does not see the temp table
        assert (
            backend.read_scalar(
                'SELECT EXISTS (SELECT 1 FROM information_schema.tables '
                "WHERE table_schema LIKE 'pg_temp_%' AND table_name = 't_sess_tmp')"
            )
            is False
        )
        with pg_engine.connect() as conn:
            assert (
                conn.execute(
                    text("SELECT to_regclass('t_sess_tmp') IS NOT NULL")
                ).scalar_one()
                is False
            )

    def test_session_temp_preserves_permanent_namesake(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()

        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.shared_name (
                    id INTEGER PRIMARY KEY,
                    label TEXT NOT NULL
                );
                INSERT INTO public.shared_name (id, label) VALUES
                    (1, 'perm-1'),
                    (2, 'perm-2');
            """)
            )

        sess_tbl = Table(
            conn_id='postgres_default',
            table_name='shared_name',
            temporary=True,
            temporary_mode='session',
        )
        backend = PostgresBackend('postgres_default')

        # Dropping a non-existent session temp table must leave public.shared_name intact
        backend.drop_table(sess_tbl)
        assert backend.read_records(
            'SELECT id, label FROM public.shared_name ORDER BY id',
            as_dict=False,
        ) == [(1, 'perm-1'), (2, 'perm-2')]

        with backend.session():
            backend.execute_sql_to_table(
                "SELECT 10 AS id, 'temp-init' AS label",
                sess_tbl,
                modes.Append(),
            )
            assert backend.read_records(
                'SELECT id, label FROM shared_name ORDER BY id',
                as_dict=False,
            ) == [(10, 'temp-init')]

            backend.execute_sql_to_table(
                "SELECT 20 AS id, 'temp-replaced' AS label",
                sess_tbl,
                modes.Replace(truncate=False),
            )
            assert backend.read_records(
                'SELECT id, label FROM shared_name ORDER BY id',
                as_dict=False,
            ) == [(20, 'temp-replaced')]

            backend.execute_sql_to_table(
                "SELECT 21 AS id, 'temp-trunc' AS label",
                sess_tbl,
                modes.Replace(truncate=True),
            )
            assert backend.read_records(
                'SELECT id, label FROM shared_name ORDER BY id',
                as_dict=False,
            ) == [(21, 'temp-trunc')]

            backend.execute_sql_to_table(
                "SELECT 30 AS id, 'temp-di' AS label",
                sess_tbl,
                modes.DeleteInsert(where='id = 21'),
            )
            assert backend.read_records(
                'SELECT id, label FROM shared_name ORDER BY id',
                as_dict=False,
            ) == [(30, 'temp-di')]

            backend.drop_table(sess_tbl)
            temp_exists = backend.read_scalar(
                'SELECT EXISTS (SELECT 1 FROM information_schema.tables '
                'WHERE table_schema = (SELECT nspname FROM pg_namespace '
                'WHERE oid = pg_my_temp_schema()) '
                "AND table_name = 'shared_name')"
            )
            assert temp_exists is False
            assert backend.read_records(
                'SELECT id, label FROM public.shared_name ORDER BY id',
                as_dict=False,
            ) == [(1, 'perm-1'), (2, 'perm-2')]

        with pg_engine.connect() as conn:
            perm_rows = conn.execute(
                text('SELECT id, label FROM public.shared_name ORDER BY id')
            ).fetchall()
        assert perm_rows == [(1, 'perm-1'), (2, 'perm-2')]

    def test_schema_temp_fail_if_exists_preserves_preexisting_table(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.sentinel_p0a (
                    id INTEGER PRIMARY KEY,
                    label TEXT NOT NULL
                );
                INSERT INTO public.sentinel_p0a (id, label) VALUES
                    (1, 'keep-1'),
                    (2, 'keep-2');
            """)
            )

        temp_target = Table(
            conn_id='postgres_default',
            table_name='public.sentinel_p0a',
            temporary=True,
        )

        with pytest.raises(ValueError, match='already exists'):
            SQLToTableOperator(
                task_id='p0a_sql_fail',
                sql="SELECT 99 AS id, 'overwrite' AS label",
                output_table=temp_target,
                source_conn='postgres_default',
                mode=modes.FailIfExists(),
            ).execute({})

        with pg_engine.connect() as conn:
            rows_after_sql = conn.execute(
                text('SELECT id, label FROM public.sentinel_p0a ORDER BY id')
            ).fetchall()
        assert rows_after_sql == [(1, 'keep-1'), (2, 'keep-2')]

        with pytest.raises(ValueError, match='already exists'):
            DataFrameToTableOperator(
                task_id='p0a_df_fail',
                dataframe=pd.DataFrame({'id': [99], 'label': ['overwrite']}),
                output_table=temp_target,
                mode=modes.FailIfExists(),
            ).execute({})

        with pg_engine.connect() as conn:
            rows_after_df = conn.execute(
                text('SELECT id, label FROM public.sentinel_p0a ORDER BY id')
            ).fetchall()
        assert rows_after_df == [(1, 'keep-1'), (2, 'keep-2')]

    @staticmethod
    def _create_concurrent_p0a_namesake(pg_engine: Engine) -> None:
        with pg_engine.begin() as conn:
            rolled_back = conn.execute(
                text("SELECT to_regclass('tmp_airsql.p0a_rollback_test') IS NULL")
            ).scalar_one()
            assert rolled_back is True
            conn.execute(text('CREATE SCHEMA IF NOT EXISTS tmp_airsql'))
            conn.execute(
                text("""
                CREATE TABLE tmp_airsql.p0a_rollback_test (
                    id BIGINT PRIMARY KEY,
                    label TEXT NOT NULL
                );
                INSERT INTO tmp_airsql.p0a_rollback_test (id, label)
                VALUES (99, 'concurrent-keep');
            """)
            )

    def test_schema_temp_rollback_after_create_preserves_concurrent_namesake(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(text('DROP SCHEMA IF EXISTS tmp_airsql CASCADE'))

        target = Table(
            conn_id='postgres_default',
            table_name='tmp_airsql.p0a_rollback_test',
            temporary=True,
            temp_schema='tmp_airsql',
            temporary_mode='schema',
        )
        copy_saw_created_in_tx = False
        on_created_callbacks: list[bool] = []
        drop_calls: list[Table] = []

        def _failing_copy_df(
            cur: Any,
            df: pd.DataFrame,
            tid: Any,
            cols: list[str],
        ) -> int:
            nonlocal copy_saw_created_in_tx
            _ = (df, tid, cols)
            cur.execute(
                "SELECT to_regclass('tmp_airsql.p0a_rollback_test') IS NOT NULL"
            )
            copy_saw_created_in_tx = bool((cur.fetchone() or (False,))[0])
            raise RuntimeError('simulated COPY failure after CREATE')

        orig_write_df = PostgresBackend.write_dataframe
        orig_drop_table = PostgresBackend.drop_table

        def _wrapped_write_df(
            self: PostgresBackend,
            df: pd.DataFrame,
            tbl: Table,
            mode: modes.WriteMode,
            *,
            dry_run: bool = False,
            timestamp_column: str | None = None,
            on_table_created: Callable[[], None] | None = None,
        ) -> modes.OperationSummary:
            def _spy_on_created() -> None:
                on_created_callbacks.append(True)
                if on_table_created is not None:
                    on_table_created()

            try:
                return orig_write_df(
                    self,
                    df,
                    tbl,
                    mode,
                    dry_run=dry_run,
                    timestamp_column=timestamp_column,
                    on_table_created=(
                        _spy_on_created if on_table_created is not None else None
                    ),
                )
            except RuntimeError:
                TestTemporaryTablesAndSessions._create_concurrent_p0a_namesake(
                    pg_engine
                )
                raise

        def _spy_drop_table(self: PostgresBackend, tbl: Table) -> None:
            drop_calls.append(tbl)
            orig_drop_table(self, tbl)

        monkeypatch.setattr('airsql.backends.postgres._copy_df', _failing_copy_df)
        monkeypatch.setattr(PostgresBackend, 'write_dataframe', _wrapped_write_df)
        monkeypatch.setattr(PostgresBackend, 'drop_table', _spy_drop_table)

        try:
            op = DataFrameToTableOperator(
                task_id='p0a_rollback_namesake',
                dataframe=pd.DataFrame({'id': [1], 'label': ['failed']}),
                output_table=target,
            )
            with pytest.raises(
                RuntimeError, match='simulated COPY failure after CREATE'
            ):
                op.execute({})

            assert copy_saw_created_in_tx is True
            assert on_created_callbacks == []
            assert drop_calls == []

            with pg_engine.connect() as conn:
                rows = conn.execute(
                    text(
                        'SELECT id, label FROM tmp_airsql.p0a_rollback_test ORDER BY id'
                    )
                ).fetchall()
            assert rows == [(99, 'concurrent-keep')]
        finally:
            with pg_engine.begin() as conn:
                conn.execute(text('DROP SCHEMA IF EXISTS tmp_airsql CASCADE'))

    def test_session_savepoint_rolls_back_destructive_refusal_on_commit(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.p0b_sess_trigger_target (
                    id BIGINT PRIMARY KEY,
                    label TEXT
                );
                INSERT INTO public.p0b_sess_trigger_target (id, label)
                VALUES (1, 'keep');
                CREATE FUNCTION public.suppress_p0b_sess_insert()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    RETURN NULL;
                END;
                $$;
                CREATE TRIGGER trg_suppress_p0b_sess_insert
                BEFORE INSERT ON public.p0b_sess_trigger_target
                FOR EACH ROW
                EXECUTE FUNCTION public.suppress_p0b_sess_insert();
            """)
            )

        target = Table(
            conn_id='postgres_default',
            table_name='public.p0b_sess_trigger_target',
        )
        backend = PostgresBackend('postgres_default')
        df = pd.DataFrame({'id': [2], 'label': ['new']})

        for mode in (
            modes.Replace(truncate=True),
            modes.DeleteInsert('TRUE'),
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
        ):
            caught: ValueError | None = None
            with backend.session():
                try:
                    backend.write_dataframe(df, target, mode)
                except ValueError as exc:
                    caught = exc
                assert backend.read_scalar('SELECT 1') == 1

            assert caught is not None
            assert 'Refusing to commit' in str(caught)

            with pg_engine.connect() as conn:
                rows = conn.execute(
                    text(
                        'SELECT id, label FROM public.p0b_sess_trigger_target ORDER BY id'
                    )
                ).fetchall()
            assert rows == [(1, 'keep')]

    def test_session_defers_on_table_created_until_commit_and_discards_on_rollback(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        backend = PostgresBackend('postgres_default')

        committed_tbl = Table(
            conn_id='postgres_default',
            table_name='public.p0b_sess_created_commit',
        )
        committed_calls: list[str] = []

        with backend.session():
            backend.execute_sql_to_table(
                "SELECT 1 AS id, 'committed' AS label",
                committed_tbl,
                modes.Append(),
                on_table_created=lambda: committed_calls.append('created'),
            )
            assert committed_calls == []

        assert committed_calls == ['created']
        with pg_engine.connect() as conn:
            committed_exists = conn.execute(
                text("SELECT to_regclass('public.p0b_sess_created_commit') IS NOT NULL")
            ).scalar_one()
        assert committed_exists is True

        rollback_tbl = Table(
            conn_id='postgres_default',
            table_name='public.p0b_sess_created_rollback',
        )
        rollback_calls: list[str] = []

        def _create_then_abort() -> None:
            with backend.session():
                backend.execute_sql_to_table(
                    "SELECT 2 AS id, 'rolled_back' AS label",
                    rollback_tbl,
                    modes.Append(),
                    on_table_created=lambda: rollback_calls.append('created'),
                )
                assert rollback_calls == []
                raise RuntimeError('abort session after create')

        with pytest.raises(RuntimeError, match='abort session after create'):
            _create_then_abort()

        assert rollback_calls == []
        with pg_engine.connect() as conn:
            rollback_exists = conn.execute(
                text(
                    "SELECT to_regclass('public.p0b_sess_created_rollback') IS NOT NULL"
                )
            ).scalar_one()
        assert rollback_exists is False


class TestDeleteInsertConditionalMergeAndTimeouts:
    """#30: DeleteInsert, conditional merge update_where, and lock/statement timeouts."""

    def test_delete_insert_decorator_and_operator(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.di_events (
                    id INTEGER PRIMARY KEY,
                    region TEXT NOT NULL,
                    amount INTEGER NOT NULL
                );
                INSERT INTO public.di_events VALUES
                    (1, 'US', 10),
                    (2, 'US', 20),
                    (3, 'EU', 30);
            """)
            )

        tbl = Table(conn_id='postgres_default', table_name='public.di_events')

        @sql.delete_insert(
            output_table=tbl,
            delete_where="region = 'US'",
            source_conn='postgres_default',
        )
        def refresh_us() -> str:
            return "SELECT 4 AS id, 'US' AS region, 40 AS amount"

        _op(refresh_us()).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, region, amount FROM public.di_events ORDER BY id')
            ).fetchall()
            pk_count = conn.execute(
                text("""
                SELECT count(*) FROM pg_constraint
                WHERE conrelid = 'public.di_events'::regclass AND contype = 'p'
            """)
            ).scalar_one()
        assert rows == [(3, 'EU', 30), (4, 'US', 40)]
        assert pk_count == 1

        SQLDeleteInsertOperator(
            task_id='di_eu_op',
            sql="SELECT 5 AS id, 'EU' AS region, 50 AS amount",
            output_table=tbl,
            delete_where="region = 'EU'",
            source_conn='postgres_default',
        ).execute({})

        with pg_engine.connect() as conn:
            rows_after = conn.execute(
                text('SELECT id, region, amount FROM public.di_events ORDER BY id')
            ).fetchall()
        assert rows_after == [(4, 'US', 40), (5, 'EU', 50)]

    def test_merge_conditional_update_where(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.prio_items (
                    id INTEGER PRIMARY KEY,
                    source_priority INTEGER NOT NULL,
                    val TEXT NOT NULL
                );
                INSERT INTO public.prio_items VALUES
                    (1, 10, 'keep-high'),
                    (2, 1, 'old-low');
            """)
            )

        tbl = Table(conn_id='postgres_default', table_name='public.prio_items')

        @sql.merge(
            output_table=tbl,
            conflict_columns=['id'],
            source_conn='postgres_default',
            update_where='target.source_priority <= EXCLUDED.source_priority',
        )
        def merge_by_priority() -> str:
            return """
                SELECT 1 AS id, 5 AS source_priority, 'stale' AS val
                UNION ALL
                SELECT 2 AS id, 5 AS source_priority, 'updated' AS val
                UNION ALL
                SELECT 3 AS id, 2 AS source_priority, 'inserted' AS val
            """

        _op(merge_by_priority()).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, source_priority, val FROM public.prio_items ORDER BY id'
                )
            ).fetchall()
        assert rows == [
            (1, 10, 'keep-high'),
            (2, 5, 'updated'),
            (3, 2, 'inserted'),
        ]

    def test_statement_timeout_and_lock_timeout(
        self,
        pg_engine: Engine,
        pg_hook: RealPostgresHook,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(text('CREATE TABLE public.timeout_target (id INTEGER)'))

        tbl = Table(conn_id='postgres_default', table_name='public.timeout_target')

        sto_op = SQLAppendOperator(
            task_id='append_sto',
            sql='SELECT 1 AS id FROM pg_sleep(0.5)',
            output_table=tbl,
            source_conn='postgres_default',
            statement_timeout='50ms',
        )
        with pytest.raises(psycopg.errors.QueryCanceled):
            sto_op.execute({})

        backend_sto = PostgresBackend('postgres_default', statement_timeout='50ms')
        with pytest.raises(psycopg.errors.QueryCanceled):
            backend_sto.read_scalar('SELECT pg_sleep(0.5)')

        # Hold an ACCESS EXCLUSIVE lock on another connection to trigger lock_timeout
        with pg_hook.get_conn() as holder, holder.cursor() as cur:
            cur.execute('BEGIN')
            cur.execute('LOCK TABLE public.timeout_target IN ACCESS EXCLUSIVE MODE')
            try:
                lto_op = SQLAppendOperator(
                    task_id='append_lto',
                    sql='SELECT 99 AS id',
                    output_table=tbl,
                    source_conn='postgres_default',
                    lock_timeout='50ms',
                )
                with pytest.raises(psycopg.errors.LockNotAvailable):
                    lto_op.execute({})
            finally:
                holder.rollback()


class TestRecordsAndScalarDecorators:
    """#33: @sql.records and @sql.scalar returning Python objects without pandas."""

    def test_records_and_scalar_without_pandas(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.raw_items (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL
                );
                INSERT INTO public.raw_items VALUES (1, 'alice'), (2, 'bob');
            """)
            )

        @sql.records(source_conn='postgres_default', as_dict=True)
        def fetch_dicts() -> str:
            return 'SELECT id, name FROM public.raw_items ORDER BY id'

        @sql.records(source_conn='postgres_default', as_dict=False)
        def fetch_tuples() -> str:
            return 'SELECT id, name FROM public.raw_items ORDER BY id'

        @sql.scalar(source_conn='postgres_default')
        def count_items() -> str:
            return 'SELECT count(*) FROM public.raw_items'

        @sql.scalar(source_conn='postgres_default')
        def get_name() -> str:
            return 'SELECT name FROM public.raw_items WHERE id = 1'

        @sql.scalar(source_conn='postgres_default')
        def get_missing() -> str:
            return 'SELECT name FROM public.raw_items WHERE id = 999'

        dicts = _op(fetch_dicts()).execute({})
        tuples = _op(fetch_tuples()).execute({})
        assert dicts == [{'id': 1, 'name': 'alice'}, {'id': 2, 'name': 'bob'}]
        assert isinstance(dicts[0], dict)
        assert tuples == [(1, 'alice'), (2, 'bob')]
        assert isinstance(tuples[0], tuple)
        assert _op(count_items()).execute({}) == 2
        assert _op(get_name()).execute({}) == 'alice'
        assert _op(get_missing()).execute({}) is None
