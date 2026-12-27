"""Unit tests for @sql.* decorators with real Airflow 3 TaskFlow decorators."""

from __future__ import annotations

import inspect
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator as BaseSQLCheckOperator,
)
from airflow.sdk import DAG, Asset, task
from google.cloud import bigquery as bq

from airsql import modes
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.decorators import SQLDecorators, sql
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameMergeOperator,
    SQLAppendOperator,
    SQLCheckOperator,
    SQLDeleteInsertOperator,
    SQLMergeOperator,
    SQLReplaceOperator,
    SQLToTableOperator,
    SQLTruncateOperator,
)
from airsql.planner.capabilities import EngineKind
from airsql.planner.fingerprint import (
    PlanComponent,
    SensitiveParameterPolicy,
    _canonicalize_write_mode_component,
    fingerprint_from_definition,
)
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakePGConn, FakePostgresHook

if TYPE_CHECKING:
    import pandas as pd


def _op(arg: object) -> Any:
    """Return the operator wrapped by a decorator-built ``XComArg``."""
    return cast('Any', arg).operator


class TestSQLDecorators:
    """Verify @sql.* construction, runtime SQL rendering, dry_run, and outlets."""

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

        op = _op(create_idx())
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

        dry_op = _op(create_bq_tbl())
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

        assert isinstance(_op(rep()), SQLReplaceOperator)
        assert isinstance(_op(trunc()), SQLTruncateOperator)

    def test_extract_and_load_carries_outlets_and_honors_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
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
        assert outlets == [Asset(uri='airsql://database/postgres_conn/public.dst')]

        op = _op(etl_load())
        res = op.execute({'ds': '2026-01-15', 'params': {}})
        assert res == 'public.dst'
        assert pg_conn.commits == 0
        assert pg_conn.rollbacks == 1
        assert pg_conn.executed == [
            ('SET LOCAL TRANSACTION READ ONLY', None),
            ("EXPLAIN SELECT '2026-01-15' AS ds", None),
        ]

    def test_extract_and_merge_carries_outlets_and_honors_dry_run(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='bigquery_conn', table_name='ds.dst')
        src_tbl = Table(conn_id='bigquery_conn', table_name='ds.src')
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
            source_table=src_tbl,
            update_where='target.val <> source.val',
            dry_run=True,
        )
        def etl_merge() -> str:
            return 'SELECT 1 AS id'

        etl_merge_task = cast('Any', etl_merge)
        assert etl_merge_task.kwargs['outlets'] == [
            Asset(uri='airsql://database/bigquery_conn/ds.dst')
        ]
        assert etl_merge_task.kwargs['inlets'] == [
            Asset(uri='airsql://database/bigquery_conn/ds.src')
        ]
        op = _op(etl_merge())
        res = op.execute({'ds': '2026-01-15', 'params': {}})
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

        op = _op(mapped_op())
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
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        sql_file = tmp_path / 'sample.sql'
        sql_file.write_text('SELECT 1 AS id', encoding='utf-8')
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        monkeypatch.setattr(
            SQLToTableOperator, 'execute', lambda self, ctx: 'stub-merge'
        )

        @sql.merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            sql_file=str(sql_file),
        )
        def merge_from_file() -> None:
            return None

        op_m = _op(merge_from_file())
        assert isinstance(op_m, SQLMergeOperator)
        assert op_m.definition.inspect_static().sql_status == 'file'
        assert op_m.sql != 'SELECT 1 AS id'

        reads: list[str] = []
        read_text = Path.read_text

        def _track(p: Path, *args: Any, **kwargs: Any) -> str:
            reads.append(str(p))
            return read_text(p, *args, **kwargs)

        monkeypatch.setattr(Path, 'read_text', _track)
        op_m.render_template_fields({})
        assert reads == []
        assert op_m.execute({}) == 'stub-merge'
        assert reads == [str(sql_file)]
        assert op_m.sql == 'SELECT 1 AS id'

        @sql.check(conn_id='postgres_conn')
        def check_fn() -> str:
            return 'SELECT COUNT(*) FROM public.dst'

        op_c = _op(check_fn())
        assert isinstance(op_c, SQLCheckOperator)
        assert op_c.conn_id == 'postgres_conn'
        assert op_c.definition.inspect_static().sql_status == 'unresolved'

    def test_custom_task_id_kwarg_does_not_collide(
        self, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        @sql.append(output_table=dst, source_conn='postgres_conn', task_id='custom_id')
        def fn() -> str:
            return 'SELECT 1'

        op = _op(fn())
        assert op.task_id == 'custom_id'

    def test_delete_insert_update_where_inlets_records_and_scalar_decorators(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        src = Table(conn_id='postgres_conn', table_name='public.src')
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        @sql.delete_insert(
            output_table=dst,
            delete_where="dt = '2026-01-15'",
            source_conn='postgres_conn',
            source_table=src,
            query_params={'dt': '2026-01-15'},
            lock_timeout=1500,
        )
        def di_fn() -> str:
            return 'SELECT * FROM {{ source_table }} WHERE dt = %(dt)s'

        op_di = _op(di_fn())
        assert isinstance(op_di, SQLDeleteInsertOperator)
        assert op_di.mode == modes.DeleteInsert(where="dt = '2026-01-15'")
        assert op_di.inlets == [src.as_asset()]
        assert op_di.query_params == {'dt': '2026-01-15'}
        assert op_di.lock_timeout == 1500

        @sql.merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='postgres_conn',
            update_where='target.v <> EXCLUDED.v',
        )
        def m_fn() -> str:
            return 'SELECT 1 AS id, 2 AS v'

        op_m = _op(m_fn())
        assert isinstance(op_m, SQLMergeOperator)
        assert op_m.mode == modes.Merge(('id',), None, False, 'target.v <> EXCLUDED.v')

        @sql.merge_dataframe(
            output_table=dst,
            conflict_columns=['id'],
            dataframe=sample_df,
            update_where='target.name <> EXCLUDED.name',
        )
        def mdf_fn() -> None:
            return None

        op_mdf = mdf_fn()
        assert isinstance(op_mdf, DataFrameMergeOperator)
        assert op_mdf.pre_truncate is False
        assert op_mdf.mode == modes.Merge(
            ('id',), None, False, 'target.name <> EXCLUDED.name'
        )

        @sql.merge_dataframe(
            output_table=dst,
            conflict_columns=['id'],
            dataframe=sample_df,
            pre_truncate=True,
            update_where='target.name <> EXCLUDED.name',
        )
        def mdf_trunc_fn() -> None:
            return None

        op_mdf_trunc = mdf_trunc_fn()
        assert isinstance(op_mdf_trunc, DataFrameMergeOperator)
        assert op_mdf_trunc.pre_truncate is True
        assert op_mdf_trunc.mode == modes.Merge(
            ('id',), None, True, 'target.name <> EXCLUDED.name'
        )

        desc = [SimpleNamespace(name='id'), SimpleNamespace(name='name')]
        pg_conn = FakePGConn(
            query_handler=lambda s, p: {
                'description': desc,
                'rows': [(1, 'alice')],
            }
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        @sql.records(
            source_conn='postgres_conn',
            source_table=src,
            as_dict=False,
            query_params={'id': 1},
        )
        def rec_fn() -> str:
            return 'SELECT id, name FROM {{ source_table }} WHERE id = %(id)s'

        rec_task = cast('Any', rec_fn)
        assert rec_task.kwargs['inlets'] == [src.as_asset()]
        assert _op(rec_fn()).execute({'params': {}}) == [(1, 'alice')]
        assert pg_conn.executed[-1] == (
            'SELECT id, name FROM public.src WHERE id = %(id)s',
            {'id': 1},
        )

        @sql.scalar(source_conn='postgres_conn', source_table=src)
        def sc_fn() -> str:
            return 'SELECT id FROM {{ source_table }}'

        sc_task = cast('Any', sc_fn)
        assert sc_task.kwargs['inlets'] == [src.as_asset()]
        assert _op(sc_fn()).execute({'params': {}}) == 1

    def test_decorator_forwards_maximum_bytes_billed_and_check_query_params(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        dst = Table(conn_id='bigquery_conn', table_name='ds.dst')

        @sql.append(
            output_table=dst,
            source_conn='bigquery_conn',
            maximum_bytes_billed=9_000_000,
        )
        def bq_fn() -> str:
            return 'SELECT 1'

        op = _op(bq_fn())
        assert isinstance(op, SQLAppendOperator)
        assert op.maximum_bytes_billed == 9_000_000

        @sql.check(
            conn_id='postgres_conn',
            query_params={'ds': '{{ ds }}'},
        )
        def chk_fn() -> str:
            return 'SELECT COUNT(*) FROM public.t WHERE dt = %(ds)s'

        chk_op = _op(chk_fn())
        assert isinstance(chk_op, SQLCheckOperator)
        assert chk_op.query_params == {'ds': '{{ ds }}'}
        assert chk_op.parameters == {'ds': '{{ ds }}'}
        chk_op.render_template_fields({'ds': '2026-01-15'})
        assert chk_op.parameters == {'ds': '2026-01-15'}

        # extract_and_merge renders templated update_where
        bq_hook = FakeBigQueryHook()
        schema = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('dt', 'STRING'),
        ]
        bq_hook.client.tables['test-project.ds.dst'] = bq.Table(
            'test-project.ds.dst', schema=schema
        )
        bq_hook.client.default_schema = schema
        monkeypatch.setattr(BigQueryBackend, '_get_hook', lambda self: bq_hook)

        @sql.extract_and_merge(
            output_table=dst,
            conflict_columns=['id'],
            source_conn='bigquery_conn',
            update_where="target.dt = '{{ ds }}'",
        )
        def em_fn() -> str:
            return "SELECT 1 AS id, '2026-01-15' AS dt"

        _op(em_fn()).execute({'ds': '2026-01-15', 'params': {}})
        merge_sql = bq_hook.client.queries[-1][0]
        assert "target.dt = '2026-01-15'" in merge_sql

    def test_load_and_merge_dataframe_lazy_evaluation_and_plain_xcom_arg(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [('id', 'integer'), ('name', 'text'), ('value', 'integer')]}
                if 'information_schema.columns' in sql_text
                else {'rowcount': len(sample_df)}
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        executed_bodies: list[str] = []

        with DAG(
            'test_dec_lazy_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @task
            def upstream_df() -> pd.DataFrame:
                return sample_df

            xcom_arg = upstream_df()

            @sql.load_dataframe(output_table=dst)
            def lazy_load(df_in: Any) -> pd.DataFrame:
                executed_bodies.append('load')
                return df_in

            @sql.merge_dataframe(
                output_table=dst,
                conflict_columns=['id'],
                dataframe=xcom_arg,
            )
            def lazy_merge() -> None:
                executed_bodies.append('merge_body_unused')

            op_load = lazy_load(xcom_arg)
            op_merge = lazy_merge()

        # Decorating and invoking at DAG parse time MUST NOT execute the producer body
        assert executed_bodies == []
        assert isinstance(op_load, DataFrameLoadOperator)
        assert isinstance(op_merge, DataFrameMergeOperator)
        assert 'upstream_df' in op_load.upstream_task_ids
        assert 'upstream_df' in op_merge.upstream_task_ids

        ctx_load = cast(
            'Any',
            {
                'ti': SimpleNamespace(
                    task=op_load,
                    dag_id='test_dec_lazy_dag',
                    xcom_pull=lambda **kw: sample_df,
                ),
                'ds': '2026-01-15',
                'params': {},
            },
        )
        op_load.render_template_fields(ctx_load)
        assert executed_bodies == []
        op_load.execute(ctx_load)
        assert executed_bodies == ['load']
        assert len(pg_conn.copy_statements) == 1

        ctx_merge = cast(
            'Any',
            {
                'ti': SimpleNamespace(
                    task=op_merge,
                    dag_id='test_dec_lazy_dag',
                    xcom_pull=lambda **kw: sample_df,
                ),
                'ds': '2026-01-15',
                'params': {},
            },
        )
        op_merge.render_template_fields(ctx_merge)
        op_merge.execute(ctx_merge)
        assert len(pg_conn.copy_statements) == 2

        @sql.load_dataframe(output_table=dst)
        def bad_load() -> str:
            executed_bodies.append('bad')
            return 'not-a-df'

        op_bad = bad_load()
        assert executed_bodies == ['load']
        with pytest.raises(TypeError, match='pandas DataFrame'):
            op_bad.execute({})
        assert executed_bodies == ['load', 'bad']

    def test_ddl_preserves_output_table_location_and_query_decorators_location(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        bq_hook = FakeBigQueryHook(location='US')
        bq_hook.client.default_rows = [(1,)]
        bq_hook.client.default_df = cast(
            'Any', __import__('pandas').DataFrame({'v': [1]})
        )
        monkeypatch.setattr(BigQueryBackend, '_get_hook', lambda self: bq_hook)

        out_tbl = Table(conn_id='bigquery_conn', table_name='ds.ddl_out', location='EU')

        @sql.ddl(output_table=out_tbl, source_conn='bigquery_conn')
        def ddl_with_loc() -> str:
            return 'CREATE TABLE ds.ddl_out (id INT64)'

        ddl_op = _op(ddl_with_loc())
        assert isinstance(ddl_op, SQLToTableOperator)
        assert ddl_op.output_table is None
        assert ddl_op.location == 'EU'
        assert ddl_op.outlets == [out_tbl.as_asset()]
        assert ddl_op.execute({}) == 'ddl'
        assert bq_hook.client.queries[-1][2] == 'EU'

        @sql.ddl(
            output_table=out_tbl, source_conn='bigquery_conn', location='asia-east1'
        )
        def ddl_override_loc() -> str:
            return 'CREATE TABLE ds.ddl_out (id INT64)'

        ddl_override = _op(ddl_override_loc())
        assert ddl_override.location == 'asia-east1'
        ddl_override.execute({})
        assert bq_hook.client.queries[-1][2] == 'asia-east1'

        src_eu = Table(conn_id='bigquery_conn', table_name='ds.src', location='EU')

        @sql.records(source_conn='bigquery_conn', location='asia-northeast1')
        def rec_loc() -> str:
            return 'SELECT 1'

        @sql.scalar(source_conn='bigquery_conn', source_table=src_eu)
        def sc_loc() -> str:
            return 'SELECT 1'

        @sql.dataframe(source_conn='bigquery_conn', location='southamerica-east1')
        def df_loc() -> str:
            return 'SELECT 1'

        _op(rec_loc()).execute({})
        assert bq_hook.client.queries[-1][2] == 'asia-northeast1'

        _op(sc_loc()).execute({})
        assert bq_hook.client.queries[-1][2] == 'EU'

        _op(df_loc()).execute({})
        assert bq_hook.client.queries[-1][2] == 'southamerica-east1'

        @sql.check(
            conn_id='gcp_conn',
            query_params={'v': 1},
            location='EU',
            maximum_bytes_billed=4096,
        )
        def chk_bq() -> str:
            return 'SELECT @v'

        chk_op = _op(chk_bq())
        assert isinstance(chk_op, SQLCheckOperator)
        chk_op.execute({})
        _, cfg, loc = bq_hook.client.queries[-1]
        assert loc == 'EU'
        assert cfg.maximum_bytes_billed == 4096

    def test_location_template_variable_and_function_param_not_stripped(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        monkeypatch.setattr(BaseSQLCheckOperator, 'execute', lambda self, ctx: None)

        @sql.check(conn_id='postgres_conn')
        def check_fn_location(location: str) -> str:
            return "SELECT COUNT(*) > 0 FROM t WHERE loc = '{{ location }}'"

        fn_op = _op(check_fn_location(location='warehouse_7'))
        fn_op.execute({})
        assert fn_op.location is None
        assert fn_op.sql == "SELECT COUNT(*) > 0 FROM t WHERE loc = 'warehouse_7'"

        @sql.check(conn_id='postgres_conn', location='warehouse_8')
        def check_kw_location() -> str:
            return "SELECT COUNT(*) > 0 FROM t WHERE loc = '{{ location }}'"

        kw_op = _op(check_kw_location())
        kw_op.execute({})
        assert kw_op.location == 'warehouse_8'
        assert kw_op.sql == "SELECT COUNT(*) > 0 FROM t WHERE loc = 'warehouse_8'"

        pg_conn = FakePGConn(
            query_handler=lambda sql_q, p: {
                'description': [SimpleNamespace(name='id')],
                'rows': [(1,)],
            }
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        @sql.dataframe(source_conn='postgres_conn', location='warehouse_9')
        def df_kw_location() -> str:
            return "SELECT * FROM t WHERE loc = '{{ location }}'"

        _op(df_kw_location()).execute({})
        assert any(
            q == "SELECT * FROM t WHERE loc = 'warehouse_9'"
            for q, _ in pg_conn.executed
        )

    def test_check_signature_parity_and_namespace_operator_wiring(
        self, tmp_path: Path, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        class_sig = inspect.signature(SQLDecorators.check)
        expected_sig = class_sig.replace(
            parameters=list(class_sig.parameters.values())[1:]
        )
        assert inspect.signature(sql.check) == expected_sig

        orders = Table(conn_id='postgres_conn', table_name='public.orders')
        parquet_path = tmp_path / 'orders.parquet'
        with DAG(
            'check_parity_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check.not_null(table=orders, columns=['id'])
            def nn_check() -> None:
                return None

            @sql.check(
                file_sources={'orders': parquet_path},
                allowed_directories=[tmp_path],
            )
            def file_check() -> str:
                return 'SELECT TRUE'

            nn_op = _op(nn_check())
            file_op = _op(file_check())

        assert isinstance(nn_op, SQLCheckOperator)
        assert nn_op.conn_id == 'postgres_conn'
        assert isinstance(file_op, SQLCheckOperator)
        assert file_op.conn_id is None
        assert 'orders' in file_op.file_sources

    def test_dataframe_decorator_df_type_wiring_and_validation(
        self, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry

        @sql.dataframe(source_conn='postgres_conn')
        def default_df() -> str:
            return 'SELECT 1'

        @sql.dataframe(source_conn='postgres_conn', df_type='polars')
        def polars_df() -> str:
            return 'SELECT 1'

        assert _op(default_df()).df_type == 'pandas'
        assert _op(polars_df()).df_type == 'polars'

        with pytest.raises(ValueError, match='Unsupported df_type'):
            sql.dataframe(source_conn='postgres_conn', df_type='spark')  # ty: ignore[invalid-argument-type]

    def test_query_decorator_mode_validation_forwarding_and_fingerprint(
        self, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        target = Table(
            conn_id='postgres_conn',
            table_name='public.dim_customers',
            db_type='postgres',
        )
        src = Table(
            conn_id='postgres_conn',
            table_name='public.raw_customers',
            db_type='postgres',
        )

        @sql.query(output_table=target)
        def default_q() -> str:
            return 'SELECT 1'

        @sql.query(output_table=target, pre_truncate=True)
        def trunc_q() -> str:
            return 'SELECT 1'

        assert _op(default_q()).mode == modes.Append()
        assert _op(trunc_q()).mode == modes.Replace(truncate=True)

        scd2_mode = modes.SCD2(business_keys=('id',))
        di_mode = modes.DeleteInsert(where="dt = '2026-01-01'")
        rep_mode = modes.Replace(reader_safe=True)
        merge_mode = modes.Merge(conflict_columns=('id',), update_where='src.v > dst.v')

        @sql.query(
            output_table=target,
            source_conn='postgres_conn',
            dry_run=True,
            mode=scd2_mode,
            deferrable=True,
            durable=False,
            sources={'raw': src},
            execution_engine='postgres',
            authored_dialect='postgres',
            execution_dialect='postgres',
            asset_partition_key='2026-01-01',
        )
        def scd2_q() -> str:
            return 'SELECT id FROM raw'

        @sql.query(output_table=target, mode=di_mode)
        def di_q() -> str:
            return 'SELECT 1 AS id'

        @sql.query(output_table=target, mode=rep_mode)
        def rep_q() -> str:
            return 'SELECT 1 AS id'

        @sql.query(output_table=target, mode=merge_mode)
        def merge_q() -> str:
            return 'SELECT 1 AS id'

        scd2_op = _op(scd2_q())
        assert scd2_op.mode == scd2_mode
        assert scd2_op.is_dry_run is True
        assert scd2_op.asset_partition_key == '2026-01-01'
        assert scd2_op.deferrable is True
        assert scd2_op.durable is False
        assert dict(scd2_op.sources) == {'raw': src}
        assert scd2_op.execution_engine == 'postgres'
        assert scd2_op.authored_dialect == 'postgres'
        assert scd2_op.execution_dialect == 'postgres'
        assert scd2_op.definition.write_mode == scd2_mode
        assert _op(di_q()).mode == di_mode
        assert _op(rep_q()).mode == rep_mode
        assert _op(merge_q()).mode == merge_mode

        ref_op = SQLToTableOperator(
            task_id='ref_scd2',
            sql='SELECT id FROM raw',
            output_table=target,
            source_conn='postgres_conn',
            mode=scd2_mode,
        )
        assert fingerprint_from_definition(scd2_op.definition).component_digest(
            PlanComponent.WRITE_MODE
        ) == fingerprint_from_definition(ref_op.definition).component_digest(
            PlanComponent.WRITE_MODE
        )
        canonical = _canonicalize_write_mode_component(
            scd2_op.mode,
            engine=EngineKind.POSTGRES,
            sensitive_policy=SensitiveParameterPolicy.HASH,
        )
        assert canonical['kind'] == 'scd2'

        with pytest.raises(
            ValueError, match="Cannot combine 'mode' with 'pre_truncate=True'"
        ):
            sql.query(
                output_table=target,
                pre_truncate=True,
                mode=scd2_mode,
            )

        for bad_mode in ('scd2', 123, modes.LoadAppend(), modes.SCD2):
            with pytest.raises(TypeError, match='mode must be a WriteMode instance'):
                sql.query(output_table=target, mode=cast('Any', bad_mode))

    def test_query_decorator_executes_explicit_modes_against_postgres_backend(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        seen_modes: list[modes.WriteMode] = []

        def fake_execute(
            self: PostgresBackend,
            sql_text: str,
            output_table: Table,
            mode: modes.WriteMode,
            *,
            dry_run: bool = False,
            **kwargs: Any,
        ) -> modes.OperationSummary:
            _ = (self, sql_text, output_table, kwargs)
            seen_modes.append(mode)
            return modes.OperationSummary(
                operation_type='sql_to_table', dry_run=dry_run
            )

        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', fake_execute)

        target = Table(
            conn_id='postgres_conn',
            table_name='public.dst',
            db_type='postgres',
        )
        scd2_mode = modes.SCD2(business_keys=('id',))
        di_mode = modes.DeleteInsert(where="dt = '2026-01-01'")
        merge_mode = modes.Merge(conflict_columns=('id',), update_where='src.v > dst.v')

        @sql.query(output_table=target, source_conn='postgres_conn', mode=scd2_mode)
        def q_scd2() -> str:
            return 'SELECT 1 AS id'

        @sql.query(output_table=target, source_conn='postgres_conn', mode=di_mode)
        def q_di() -> str:
            return 'SELECT 1 AS id'

        @sql.query(output_table=target, source_conn='postgres_conn', mode=merge_mode)
        def q_merge() -> str:
            return 'SELECT 1 AS id'

        _op(q_scd2()).execute({})
        _op(q_di()).execute({})
        _op(q_merge()).execute({})
        assert seen_modes == [scd2_mode, di_mode, merge_mode]
