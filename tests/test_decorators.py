"""Unit tests for @sql.* decorators with real Airflow 3 @task and BaseOperator."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk import Asset

from airsql import modes
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.decorators import sql
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameMergeOperator,
    SQLAppendOperator,
    SQLCheckOperator,
    SQLMergeOperator,
    SQLReplaceOperator,
    SQLToTableOperator,
    SQLTruncateOperator,
)
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakePGConn, FakePostgresHook

if TYPE_CHECKING:
    from pathlib import Path

    import pandas as pd


class TestSQLDecorators:
    """Verify @sql.* operator construction, execution, dry_run, and Airflow 3 @task outlets."""

    def test_ddl_decorator_executes_and_honors_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        pg_conn = FakePGConn()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        @sql.ddl(source_conn='postgres_conn')
        def create_idx() -> str:
            return 'CREATE INDEX idx_a ON public.t (id)'

        op = create_idx()
        assert isinstance(op, SQLToTableOperator)
        assert isinstance(op.mode, modes.ExecuteDDL)
        assert op.execute({}) == 'ddl'
        assert pg_conn.executed == [('CREATE INDEX idx_a ON public.t (id)', None)]

        bq_hook = FakeBigQueryHook()
        monkeypatch.setattr(
            BigQueryBackend,
            '_get_hook',
            lambda self: bq_hook,
        )

        @sql.ddl(source_conn='bigquery_conn', dry_run=True)
        def create_bq_tbl() -> str:
            return 'CREATE TABLE ds.t (id INT64)'

        dry_op = create_bq_tbl()
        assert dry_op.is_dry_run is True
        assert dry_op.execute({}) == 'ddl'
        assert len(bq_hook.client.queries) == 1
        assert bq_hook.client.queries[0][1].dry_run is True

    def test_replace_method_validation_and_variants(self) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        with pytest.raises(ValueError, match="Invalid replace method 'invalid'"):
            sql.replace(output_table=dst, source_conn='postgres_conn', method='invalid')

        @sql.replace(output_table=dst, source_conn='postgres_conn', method='replace')
        def rep() -> str:
            return 'SELECT 1'

        @sql.replace(output_table=dst, source_conn='postgres_conn', method='truncate')
        def trunc() -> str:
            return 'SELECT 1'

        assert isinstance(rep(), SQLReplaceOperator)
        assert isinstance(trunc(), SQLTruncateOperator)

    def test_extract_and_load_carries_outlets_and_honors_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        monkeypatch.setattr(
            'airsql.decorators.get_current_context',
            lambda: {'ds': '2026-01-15', 'params': {}},
        )
        pg_conn = FakePGConn()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        @sql.extract_and_load(
            output_table=dst, source_conn='postgres_conn', dry_run=True
        )
        def etl_load() -> str:
            return "SELECT '{{ ds }}' AS ds"

        etl_load_task = cast('Any', etl_load)
        outlets = etl_load_task.kwargs['outlets']
        assert outlets == [Asset(uri='airsql://postgres/public.dst')]

        res = etl_load_task.function()
        assert res == 'public.dst'
        assert pg_conn.commits == 0
        assert pg_conn.executed == [("EXPLAIN SELECT '2026-01-15' AS ds", None)]

    def test_extract_and_merge_carries_outlets_and_honors_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='bigquery_conn', table_name='ds.dst')
        monkeypatch.setattr(
            'airsql.decorators.get_current_context',
            lambda: {'ds': '2026-01-15', 'params': {}},
        )
        bq_hook = FakeBigQueryHook()
        monkeypatch.setattr(
            BigQueryBackend,
            '_get_hook',
            lambda self: bq_hook,
        )

        @sql.extract_and_merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='bigquery_conn',
            dry_run=True,
        )
        def etl_merge() -> str:
            return 'SELECT 1 AS id'

        etl_merge_task = cast('Any', etl_merge)
        assert etl_merge_task.kwargs['outlets'] == [
            Asset(uri='airsql://bigquery/ds.dst')
        ]
        res = etl_merge_task.function()
        assert res == 'ds.dst'
        assert len(bq_hook.client.queries) == 1
        assert bq_hook.client.queries[0][1].dry_run is True

    def test_dynamic_task_mapping_kwargs_and_dry_run_on_decorators(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        pg_conn = FakePGConn()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        @sql.append(
            output_table=dst,
            source_conn='postgres_conn',
            dry_run=True,
            entidade='clientes',
            map_index_template='{{ task.entidade }}',
        )
        def mapped_op() -> str:
            return 'SELECT 1'

        op = mapped_op()
        assert isinstance(op, SQLAppendOperator)
        assert op.entidade == 'clientes'
        assert op.dynamic_params == {'entidade': 'clientes'}
        assert op.map_index_template == '{{ task.entidade }}'
        assert op.is_dry_run is True
        op.execute({})
        assert pg_conn.commits == 0

    def test_load_and_merge_dataframe_decorators_and_dry_run(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        pg_conn = FakePGConn()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        @sql.load_dataframe(output_table=dst, dry_run=True)
        def load_fn() -> pd.DataFrame:
            return sample_df

        op_load = load_fn()
        assert isinstance(op_load, DataFrameLoadOperator)
        assert op_load.is_dry_run is True
        op_load.execute({})
        assert pg_conn.executed == []
        assert pg_conn.copy_statements == []

        @sql.merge_dataframe(
            output_table=dst,
            conflict_columns=['id'],
            dataframe=sample_df,
            dry_run=True,
        )
        def merge_fn() -> None:
            return None

        op_merge = merge_fn()
        assert isinstance(op_merge, DataFrameMergeOperator)
        assert op_merge.is_dry_run is True
        op_merge.execute({})
        assert pg_conn.executed == []

    def test_sql_file_and_check_and_merge_decorators(
        self, tmp_path: Path, conn_registry: dict[str, str]
    ) -> None:
        sql_file = tmp_path / 'sample.sql'
        sql_file.write_text('SELECT 1 AS id', encoding='utf-8')
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        @sql.merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            sql_file=str(sql_file),
        )
        def merge_from_file() -> None:
            return None

        op_m = merge_from_file()
        assert isinstance(op_m, SQLMergeOperator)
        assert op_m.sql == 'SELECT 1 AS id'

        @sql.check(conn_id='postgres_conn')
        def check_fn() -> str:
            return 'SELECT COUNT(*) FROM public.dst'

        op_c = check_fn()
        assert isinstance(op_c, SQLCheckOperator)
        assert op_c.conn_id == 'postgres_conn'

    def test_custom_task_id_kwarg_does_not_collide(
        self, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        @sql.append(output_table=dst, source_conn='postgres_conn', task_id='custom_id')
        def fn() -> str:
            return 'SELECT 1'

        op = fn()
        assert op.task_id == 'custom_id'
