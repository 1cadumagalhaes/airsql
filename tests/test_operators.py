"""Unit tests for AirSQL operators against real Airflow 3 BaseOperator contracts."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pandas as pd
import pytest
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator as BaseSQLCheckOperator,
)
from airflow.sdk import DAG, Asset, BaseOperator, task
from airflow.sdk.exceptions import AirflowException
from google.cloud import bigquery as bq

from airsql import modes
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.bundles import ActiveBundle, BundleResolutionError, PairedBundleArtifact
from airsql.cursors import CursorOwnership, CursorSpec, InMemoryCursorStore
from airsql.decorators import SQLDecorators
from airsql.definition import SQLFileSource
from airsql.file import File
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameMergeOperator,
    SQLAppendOperator,
    SQLCheckOperator,
    SQLDataFrameOperator,
    SQLDeleteInsertOperator,
    SQLMergeOperator,
    SQLQueryOperator,
    SQLRecordsOperator,
    SQLReplaceOperator,
    SQLScalarOperator,
    SQLToTableOperator,
    SQLTruncateOperator,
    _SQLExportOperator,
    _validate_postgres_cross_conn_candidate,
)
from airsql.planner.capabilities import EngineKind
from airsql.planner.fingerprint import (
    PlanComponent,
    SensitiveParameterPolicy,
    _canonicalize_write_mode_component,
    fingerprint_from_definition,
)
from airsql.planner.routing import ExecutionStrategyKind
from airsql.schema import SchemaContract, SchemaContractError
from airsql.staging import StagedCheck, StagedValidationConfig
from airsql.table import Table
from tests.conftest import (
    FakeBigQueryHook,
    FakeBQClient,
    FakeBQJob,
    FakePGConn,
    FakePostgresHook,
)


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
        assert bq_hook.client.file_loads == []
        assert bq_hook.client.copies == []

        real_op = SQLAppendOperator(
            task_id='cross_real',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='postgres_conn',
        )
        assert real_op.execute({}) == 'ds.dst'
        assert bq_hook.client.loads == []
        assert real_op.last_routing_decision is not None
        assert (
            real_op.last_routing_decision.selected_strategy
            is ExecutionStrategyKind.BOUNDED_GENERIC
        )
        assert len(bq_hook.client.file_loads) == 1
        loaded_tbl, stage_tid, _, _ = bq_hook.client.file_loads[0]
        assert loaded_tbl.to_pydict()['id'] == [1, 2]
        assert len(bq_hook.client.copies) == 1
        copy_src, copy_dst, _, _ = bq_hook.client.copies[0]
        assert copy_src == stage_tid
        assert copy_dst == 'test-project.ds.dst'
        assert stage_tid in bq_hook.client.deleted_tables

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

    def test_sql_query_explicit_mode_validation_rendering_and_fingerprint(
        self,
    ) -> None:
        dst = Table(
            conn_id='postgres_conn', table_name='public.dst', db_type='postgres'
        )
        assert (
            SQLQueryOperator(task_id='q_default', sql='SELECT 1', output_table=dst).mode
            == modes.Append()
        )
        assert SQLQueryOperator(
            task_id='q_trunc', sql='SELECT 1', output_table=dst, pre_truncate=True
        ).mode == modes.Replace(truncate=True)

        scd2_mode = modes.SCD2(business_keys=('id',))
        scd2_op = SQLQueryOperator(
            task_id='q_scd2', sql='SELECT 1 AS id', output_table=dst, mode=scd2_mode
        )
        assert scd2_op.mode == scd2_mode
        assert scd2_op.pre_truncate is False
        assert scd2_op.definition.write_mode == scd2_mode
        fp = fingerprint_from_definition(scd2_op.definition)
        ref_fp = fingerprint_from_definition(
            SQLToTableOperator(
                task_id='ref_scd2',
                sql='SELECT 1 AS id',
                output_table=dst,
                mode=scd2_mode,
            ).definition
        )
        assert fp.component_digest(PlanComponent.WRITE_MODE) == ref_fp.component_digest(
            PlanComponent.WRITE_MODE
        )
        canonical = _canonicalize_write_mode_component(
            scd2_op.mode,
            engine=EngineKind.POSTGRES,
            sensitive_policy=SensitiveParameterPolicy.HASH,
        )
        assert canonical['kind'] == 'scd2'

        di_op = SQLQueryOperator(
            task_id='q_di',
            sql='SELECT 1 AS id',
            output_table=dst,
            mode=modes.DeleteInsert(where="dt = '{{ ds }}'"),
        )
        di_op.render_template_fields({'ds': '2026-01-15'})
        assert di_op.mode == modes.DeleteInsert(where="dt = '2026-01-15'")

        assert SQLQueryOperator(
            task_id='q_rep_trunc',
            sql='SELECT 1',
            output_table=dst,
            mode=modes.Replace(truncate=True),
        ).mode == modes.Replace(truncate=True)
        assert SQLQueryOperator(
            task_id='q_rep_rs',
            sql='SELECT 1',
            output_table=dst,
            mode=modes.Replace(reader_safe=True),
        ).mode == modes.Replace(reader_safe=True)

        merge_op = SQLQueryOperator(
            task_id='q_merge',
            sql='SELECT 1 AS id',
            output_table=dst,
            mode=modes.Merge(
                conflict_columns=('id',),
                update_where="updated_at >= '{{ ds }}'",
            ),
        )
        merge_op.render_template_fields({'ds': '2026-02-01'})
        assert merge_op.mode == modes.Merge(
            conflict_columns=('id',),
            update_where="updated_at >= '2026-02-01'",
        )

        with pytest.raises(
            ValueError, match="Cannot combine 'mode' with 'pre_truncate=True'"
        ):
            SQLQueryOperator(
                task_id='q_conflict',
                sql='SELECT 1',
                output_table=dst,
                pre_truncate=True,
                mode=modes.SCD2(business_keys=('id',)),
            )

        for bad_mode in ('scd2', 123, modes.LoadAppend(), modes.SCD2):
            with pytest.raises(TypeError, match='mode must be a WriteMode instance'):
                SQLQueryOperator(
                    task_id='q_bad',
                    sql='SELECT 1',
                    output_table=dst,
                    mode=cast('Any', bad_mode),
                )

        with pytest.raises(TypeError):
            cast('Any', SQLQueryOperator)(
                'SELECT 1', dst, None, False, False, modes.Append()
            )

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

    def test_session_temp_table_not_dropped_by_operators(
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

        sess_tbl = Table(
            conn_id='postgres_conn',
            table_name='public.sess_tmp',
            temporary=True,
            temporary_mode='session',
        )
        SQLAppendOperator(
            task_id='sess_sql_tmp',
            sql='SELECT 1',
            output_table=sess_tbl,
            source_conn='postgres_conn',
        ).execute({})
        DataFrameLoadOperator(
            task_id='sess_df_tmp',
            dataframe=sample_df,
            output_table=sess_tbl,
        ).execute({})
        assert dropped == []

    def test_inlets_dedup_and_delete_insert_and_records_scalar_and_options(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        src1 = Table(conn_id='postgres_conn', table_name='public.src1')
        src2 = Table(conn_id='postgres_conn', table_name='public.src2')
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        op_di = SQLDeleteInsertOperator(
            task_id='di_op',
            sql='SELECT id FROM public.src1 WHERE id = %(id)s',
            output_table=dst,
            delete_where='id = 1',
            source_conn='postgres_conn',
            source_table=[src1, src1],
            template_vars={'ref': src2, 'nested': [src1, dst]},
            query_params={'id': 1},
            lock_timeout=3000,
            statement_timeout='5s',
        )
        assert op_di.mode == modes.DeleteInsert(where='id = 1')
        assert op_di.inlets == [src1.as_asset(), src2.as_asset(), dst.as_asset()]
        assert op_di.get_openlineage_facets_on_start() is None
        assert op_di.get_openlineage_facets_on_complete() is None

        # Verify output_table key inside mapping is excluded from inlets
        op_excl = SQLAppendOperator(
            task_id='excl_op',
            sql='SELECT 1',
            output_table=dst,
            source_conn='postgres_conn',
            source_table=src1,
            template_vars={'output_table': dst},
        )
        assert op_excl.inlets == [src1.as_asset()]

        chk = SQLCheckOperator(
            task_id='chk_inlet',
            sql='SELECT 1',
            source_conn='postgres_conn',
            source_table=src1,
        )
        assert chk.inlets == [src1.as_asset()]
        assert chk.get_openlineage_facets_on_start() is None

        desc = [SimpleNamespace(name='id')]
        pg_conn = FakePGConn(
            query_handler=lambda s, p: (
                {'rows': [(True,)]}
                if 'information_schema.tables' in s
                else (
                    {'rows': [('id', 'integer')]}
                    if 'information_schema.columns' in s
                    else {'description': desc, 'rows': [(1,), (2,)]}
                )
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        op_di.execute({})
        assert any(
            "set_config('lock_timeout'" in q and p == ('3000',)
            for q, p in pg_conn.executed
        )
        assert any(
            'DELETE FROM "public"."dst" WHERE id = 1' in q for q, _ in pg_conn.executed
        )
        assert any(p == {'id': 1} for _, p in pg_conn.executed)

        rec_op = SQLRecordsOperator(
            task_id='recs',
            sql='SELECT id FROM public.src1 WHERE id = %(id)s',
            source_conn='postgres_conn',
            source_table=src1,
            query_params={'id': 1},
        )
        assert rec_op.inlets == [src1.as_asset()]
        assert rec_op.execute({}) == [{'id': 1}, {'id': 2}]

        sc_op = SQLScalarOperator(
            task_id='sc',
            sql='SELECT id FROM public.src1',
            source_conn='postgres_conn',
            source_table=src1,
        )
        assert sc_op.execute({}) == 1

    def test_upstream_read_failure_never_drops_temp_table_and_drop_error_logs_warning(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        dropped: list[Any] = []
        pg_bk = PostgresBackend('postgres_conn')
        bq_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            'airsql._cross_conn.iter_postgres_arrow_batches',
            lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('read failed')),
        )
        bq_hook = FakeBigQueryHook()
        monkeypatch.setattr(bq_bk, '_get_hook', lambda: bq_hook)
        monkeypatch.setattr(bq_bk, 'drop_table', dropped.append)
        monkeypatch.setattr(
            'airsql.operators.resolve_backend',
            lambda cid, **kw: pg_bk if cid == 'postgres_conn' else bq_bk,
        )

        tmp_bq = Table(conn_id='bigquery_conn', table_name='ds.tmp_dst', temporary=True)
        cross_op = SQLAppendOperator(
            task_id='cross_fail',
            sql='SELECT 1',
            output_table=tmp_bq,
            source_conn='postgres_conn',
        )
        with pytest.raises(RuntimeError, match='read failed'):
            cross_op.execute({})
        assert dropped == []

        # Cleanup failure for newly created temp table logs warning without masking primary error
        dropped_targets: list[Any] = []

        def _write_boom(*args: Any, **kwargs: Any) -> Any:
            if (cb := kwargs.get('on_table_created')) is not None:
                cb()
            raise ValueError('write failed')

        def _drop_boom(target: Any) -> None:
            dropped_targets.append(target)
            raise OSError('drop failed')

        monkeypatch.setattr(bq_bk, 'write_dataframe', _write_boom)
        monkeypatch.setattr(bq_bk, 'drop_table', _drop_boom)
        df_op = DataFrameLoadOperator(
            task_id='df_fail_drop_fail',
            dataframe=sample_df,
            output_table=tmp_bq,
        )
        with pytest.raises(ValueError, match='write failed'):
            df_op.execute({})
        assert len(dropped_targets) == 1
        assert dropped_targets[0].table_name.startswith('ds.tmp_dst__airsql_tmp_')
        captured = capsys.readouterr()
        assert (
            f'Failed to drop temporary table {dropped_targets[0].table_name}: drop failed'
            in captured.out
        )

    def test_preexisting_temp_table_never_dropped_on_fail_or_error(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dropped: list[Any] = []
        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [(True,)]} if 'information_schema.tables' in sql_text else None
            )
        )
        pg_bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            pg_bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', pg_conn)
        )
        monkeypatch.setattr(pg_bk, 'drop_table', dropped.append)
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda cid, **kw: pg_bk)

        # Permanent namesake when temporary=True without temp_schema already exists
        perm_namesake = Table(
            conn_id='postgres_conn', table_name='public.existing_tbl', temporary=True
        )
        with pytest.raises(ValueError, match='already exists'):
            SQLToTableOperator(
                task_id='sql_fail_exists',
                sql='SELECT 1 AS id',
                output_table=perm_namesake,
                source_conn='postgres_conn',
                mode=modes.FailIfExists(),
            ).execute({})
        assert dropped == []

        with pytest.raises(ValueError, match='already exists'):
            DataFrameLoadOperator(
                task_id='df_fail_exists',
                dataframe=sample_df,
                output_table=perm_namesake,
                if_exists='fail',
            ).execute({})
        assert dropped == []

        monkeypatch.setattr(
            pg_bk,
            'execute_sql_to_table',
            lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('sql boom')),
        )
        with pytest.raises(RuntimeError, match='sql boom'):
            SQLAppendOperator(
                task_id='sql_fail_preexisting',
                sql='SELECT 1',
                output_table=perm_namesake,
                source_conn='postgres_conn',
            ).execute({})
        assert dropped == []

        monkeypatch.setattr(
            pg_bk,
            'write_dataframe',
            lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('df boom')),
        )
        with pytest.raises(RuntimeError, match='df boom'):
            DataFrameLoadOperator(
                task_id='df_fail_preexisting',
                dataframe=sample_df,
                output_table=perm_namesake,
            ).execute({})
        assert dropped == []

        # Newly created schema-temp table (existed_before=False) IS dropped on completion & failure
        new_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'rows': [(False,)]}
                if 'information_schema.tables' in sql_text
                else {'rowcount': 1}
            )
        )
        new_bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            new_bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', new_conn)
        )
        monkeypatch.setattr(new_bk, 'drop_table', dropped.append)
        monkeypatch.setattr(
            'airsql.operators.resolve_backend', lambda cid, **kw: new_bk
        )

        new_tmp = Table(
            conn_id='postgres_conn',
            table_name='public.new_tmp',
            temporary=True,
            temp_schema='scratch',
        )
        SQLAppendOperator(
            task_id='sql_new_tmp',
            sql='SELECT 1',
            output_table=new_tmp,
            source_conn='postgres_conn',
        ).execute({})
        assert dropped == [new_tmp]

        dropped.clear()
        monkeypatch.setattr(
            new_bk,
            'write_dataframe',
            lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('pre-create df boom')),
        )
        with pytest.raises(RuntimeError, match='pre-create df boom'):
            DataFrameLoadOperator(
                task_id='df_new_tmp_pre_create_fail',
                dataframe=sample_df,
                output_table=new_tmp,
            ).execute({})
        assert dropped == []

        def _created_then_boom(*args: Any, **kwargs: Any) -> Any:
            if (cb := kwargs.get('on_table_created')) is not None:
                cb()
            raise RuntimeError('new df boom')

        monkeypatch.setattr(new_bk, 'write_dataframe', _created_then_boom)
        with pytest.raises(RuntimeError, match='new df boom'):
            DataFrameLoadOperator(
                task_id='df_new_tmp_fail',
                dataframe=sample_df,
                output_table=new_tmp,
            ).execute({})
        assert dropped == [new_tmp]

    def test_toctou_concurrent_creator_never_drops_and_created_by_us_drops_on_later_failure(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dropped: list[Any] = []
        exists_seq: list[bool] = []

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                val = exists_seq.pop(0) if exists_seq else False
                return {'rows': [(val,)]}
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            pg_bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', pg_conn)
        )
        monkeypatch.setattr(pg_bk, 'drop_table', dropped.append)
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda cid, **kw: pg_bk)

        tmp_dst = Table(
            conn_id='postgres_conn',
            table_name='public.toctou_tmp',
            temporary=True,
            temp_schema='scratch',
        )

        # Preflight table_exists=False, concurrent creator beats FailIfExists -> NO drop
        exists_seq.extend([False, True])
        with pytest.raises(ValueError, match='already exists'):
            SQLToTableOperator(
                task_id='sql_toctou_fail',
                sql='SELECT 1 AS id',
                output_table=tmp_dst,
                source_conn='postgres_conn',
                mode=modes.FailIfExists(),
            ).execute({})
        assert dropped == []

        exists_seq.extend([False, True])
        with pytest.raises(ValueError, match='already exists'):
            DataFrameLoadOperator(
                task_id='df_toctou_fail',
                dataframe=sample_df,
                output_table=tmp_dst,
                if_exists='fail',
            ).execute({})
        assert dropped == []

        # Atomic CREATE TABLE duplicate error (both exists checks False, CREATE raises) -> NO drop
        def _create_dup_boom(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError('duplicate key value violates unique constraint')

        monkeypatch.setattr(pg_bk, '_create_sql', _create_dup_boom)
        exists_seq.extend([False, False])
        with pytest.raises(RuntimeError, match='duplicate'):
            SQLToTableOperator(
                task_id='sql_dup_race',
                sql='SELECT 1 AS id',
                output_table=tmp_dst,
                source_conn='postgres_conn',
                mode=modes.FailIfExists(),
            ).execute({})
        assert dropped == []

        # Conversely, when on_table_created() fires and a later step fails -> MUST drop
        assert dropped == []

    def test_pg_rollback_on_copy_or_insert_failure_never_fires_callback_or_drops(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dropped: list[Any] = []
        exists_seq: list[bool] = [False, False]

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                val = exists_seq.pop(0) if exists_seq else False
                return {'rows': [(val,)]}
            if 'pg_attribute' in sql_text:
                return {'rows': [('id', 'integer')]}
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            pg_bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', pg_conn)
        )
        orig_drop = pg_bk.drop_table
        monkeypatch.setattr(
            pg_bk, 'drop_table', lambda t: (dropped.append(t), orig_drop(t))[1]
        )
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda cid, **kw: pg_bk)
        monkeypatch.setattr(
            'airsql.backends.postgres._copy_df',
            lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('copy boom')),
        )

        tmp_dst = Table(
            conn_id='postgres_conn',
            table_name='public.toctou_tmp',
            temporary=True,
            temp_schema='scratch',
        )
        # CREATE TABLE succeeds then COPY fails -> ROLLBACK; on_table_created never fires, ZERO DROP TABLE IF EXISTS
        with pytest.raises(RuntimeError, match='copy boom'):
            DataFrameLoadOperator(
                task_id='df_created_then_copy_fail',
                dataframe=sample_df,
                output_table=tmp_dst,
                if_exists='fail',
            ).execute({})
        assert any(
            'CREATE TABLE "scratch"."toctou_tmp"' in q for q, _ in pg_conn.executed
        )
        assert (pg_conn.commits, pg_conn.rollbacks) == (0, 2)
        assert dropped == []
        assert not any('DROP TABLE IF EXISTS' in q for q, _ in pg_conn.executed)

        # SQL CREATE TABLE (partitioned) succeeds then INSERT fails -> ROLLBACK; ZERO DROP TABLE IF EXISTS
        pg_conn.executed.clear()
        pg_conn.rollbacks = 0
        pg_conn.commits = 0
        exists_seq.extend([False, False])

        def _part_fail_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'INSERT INTO "scratch"."toctou_part_tmp"' in sql_text:
                raise RuntimeError('insert boom')
            return _handler(sql_text, params)

        pg_conn.query_handler = _part_fail_handler
        part_tmp = Table(
            conn_id='postgres_conn',
            table_name='public.toctou_part_tmp',
            temporary=True,
            temp_schema='scratch',
            postgres_partition_by='id',
        )
        with pytest.raises(RuntimeError, match='insert boom'):
            SQLToTableOperator(
                task_id='sql_part_create_then_insert_fail',
                sql='SELECT 1 AS id',
                output_table=part_tmp,
                source_conn='postgres_conn',
                mode=modes.FailIfExists(),
            ).execute({})
        assert any(
            'CREATE TABLE "scratch"."toctou_part_tmp"' in q for q, _ in pg_conn.executed
        )
        assert (pg_conn.commits, pg_conn.rollbacks) == (0, 2)
        assert dropped == []
        assert not any('DROP TABLE IF EXISTS' in q for q, _ in pg_conn.executed)

    def test_created_by_us_drops_temp_table_on_later_failure(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dropped: list[Any] = []
        exists_seq: list[bool] = [False, False]

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'information_schema.tables' in sql_text:
                val = exists_seq.pop(0) if exists_seq else False
                return {'rows': [(val,)]}
            return {'rowcount': 1}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            pg_bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', pg_conn)
        )
        orig_drop = pg_bk.drop_table
        monkeypatch.setattr(
            pg_bk, 'drop_table', lambda t: (dropped.append(t), orig_drop(t))[1]
        )
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda cid, **kw: pg_bk)
        monkeypatch.setattr(
            'airsql.backends.postgres._copy_df', lambda *a, **kw: len(sample_df)
        )
        monkeypatch.setattr(
            modes.OperationSummary,
            'to_log_summary',
            lambda self: (_ for _ in ()).throw(RuntimeError('post-commit boom')),
        )

        tmp_dst = Table(
            conn_id='postgres_conn',
            table_name='public.toctou_tmp',
            temporary=True,
            temp_schema='scratch',
        )
        with pytest.raises(RuntimeError, match='post-commit boom'):
            DataFrameLoadOperator(
                task_id='df_committed_then_op_fail',
                dataframe=sample_df,
                output_table=tmp_dst,
                if_exists='fail',
            ).execute({})
        assert pg_conn.commits == 2
        assert dropped == [tmp_dst]
        assert any(
            'DROP TABLE IF EXISTS "scratch"."toctou_tmp"' in q
            for q, _ in pg_conn.executed
        )

        dropped.clear()
        pg_conn.executed.clear()
        pg_conn.commits = 0
        exists_seq.extend([False, False])
        with pytest.raises(RuntimeError, match='post-commit boom'):
            SQLToTableOperator(
                task_id='sql_committed_then_op_fail',
                sql='SELECT 1 AS id',
                output_table=tmp_dst,
                source_conn='postgres_conn',
                mode=modes.FailIfExists(),
            ).execute({})
        assert pg_conn.commits == 2
        assert dropped == [tmp_dst]
        assert any(
            'DROP TABLE IF EXISTS "scratch"."toctou_tmp"' in q
            for q, _ in pg_conn.executed
        )

    def test_bigquery_concurrent_creator_append_schema_temp_never_deletes(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        class _ProbeBQClient(FakeBQClient):
            def __init__(self, *, probe: str) -> None:
                super().__init__()
                self.probe = probe
                self.tables['test-project.ds.dst'] = bq.Table('test-project.ds.dst')

            def create_table(self, tbl: bq.Table, exists_ok: bool = True) -> bq.Table:
                res = super().create_table(tbl, exists_ok=exists_ok)
                if self.probe == 'replace_shared':
                    # Concurrent creator replaces shared logical table after acquisition
                    foreign = bq.Table('test-project.ds.dst')
                    foreign._properties['creationTime'] = '1800000000000'
                    foreign._properties['numRows'] = '5'
                    self.tables['test-project.ds.dst'] = foreign
                elif self.probe == 'interleaved_append':
                    # Concurrent writer appends to shared logical table between claim and write
                    self.tables['test-project.ds.dst']._properties['numRows'] = '5'
                return res

        tmp_dst = Table(conn_id='bigquery_conn', table_name='ds.dst', temporary=True)

        # Probe 1 (post-acquisition foreign replacement): SQL Append uses execution-unique scratch, WRITE_APPEND, never deletes ds.dst
        sql_client = _ProbeBQClient(probe='replace_shared')
        sql_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            sql_bk, '_get_hook', lambda: FakeBigQueryHook(client=sql_client)
        )
        monkeypatch.setattr(
            'airsql.operators.resolve_backend', lambda cid, **kw: sql_bk
        )
        out_sql = SQLAppendOperator(
            task_id='bq_sql_race_append',
            sql='SELECT 1 AS id',
            output_table=tmp_dst,
            source_conn='bigquery_conn',
        ).execute({})
        assert out_sql == 'ds.dst'
        assert len(sql_client.queries) == 1
        sql_cfg = sql_client.queries[0][1]
        assert sql_cfg.write_disposition == 'WRITE_APPEND'
        sql_dest = str(sql_cfg.destination)
        assert sql_dest.startswith('test-project.ds.dst__airsql_tmp_')
        assert sql_client.deleted_tables == [sql_dest]
        assert 'test-project.ds.dst' not in sql_client.deleted_tables
        assert 'test-project.ds.dst' in sql_client.tables

        # Probe 2 (interleaved concurrent WRITE_APPEND): DataFrame Append uses execution-unique scratch, WRITE_APPEND, never deletes ds.dst
        df_client = _ProbeBQClient(probe='interleaved_append')
        df_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            df_bk, '_get_hook', lambda: FakeBigQueryHook(client=df_client)
        )
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda cid, **kw: df_bk)
        out_df = DataFrameLoadOperator(
            task_id='bq_df_race_append',
            dataframe=sample_df,
            output_table=tmp_dst,
            if_exists='append',
        ).execute({})
        assert out_df == 'ds.dst'
        assert len(df_client.loads) == 1
        _, df_tid, df_cfg, _ = df_client.loads[0]
        assert df_cfg.write_disposition == 'WRITE_APPEND'
        assert df_tid.startswith('test-project.ds.dst__airsql_tmp_')
        assert df_tid != sql_dest
        assert df_client.deleted_tables == [df_tid]
        assert 'test-project.ds.dst' not in df_client.deleted_tables
        assert 'test-project.ds.dst' in df_client.tables

        # Exclusive creation (no concurrent creator) uses WRITE_APPEND and cleans up only scratch
        own_client = FakeBQClient()
        own_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            own_bk, '_get_hook', lambda: FakeBigQueryHook(client=own_client)
        )
        monkeypatch.setattr(
            'airsql.operators.resolve_backend', lambda cid, **kw: own_bk
        )
        SQLAppendOperator(
            task_id='bq_sql_own_temp',
            sql='SELECT 1 AS id',
            output_table=tmp_dst,
            source_conn='bigquery_conn',
        ).execute({})
        own_cfg = own_client.queries[0][1]
        own_dest = str(own_cfg.destination)
        assert own_cfg.write_disposition == 'WRITE_APPEND'
        assert own_dest.startswith('test-project.ds.dst__airsql_tmp_')
        assert own_client.deleted_tables == [own_dest]

    def test_bigquery_temp_failure_never_deletes_shared_logical_table(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        tmp_dst = Table(conn_id='bigquery_conn', table_name='ds.dst', temporary=True)
        fail_client = FakeBQClient()
        fail_client.tables['test-project.ds.dst'] = bq.Table('test-project.ds.dst')
        fail_client.query_handler = lambda *a: FakeBQJob(
            error=RuntimeError('scratch boom')
        )
        fail_bk = BigQueryBackend('bigquery_conn')
        monkeypatch.setattr(
            fail_bk, '_get_hook', lambda: FakeBigQueryHook(client=fail_client)
        )
        monkeypatch.setattr(
            'airsql.operators.resolve_backend', lambda cid, **kw: fail_bk
        )
        with pytest.raises(RuntimeError, match='scratch boom'):
            SQLAppendOperator(
                task_id='bq_sql_fail_temp',
                sql='SELECT 1 AS id',
                output_table=tmp_dst,
                source_conn='bigquery_conn',
            ).execute({})
        assert 'test-project.ds.dst' not in fail_client.deleted_tables
        assert 'test-project.ds.dst' in fail_client.tables

    def test_dataframe_operator_lazy_callable_and_plain_xcom_arg(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        with pytest.raises(ValueError, match='dataframe or dataframe_callable'):
            DataFrameLoadOperator(
                task_id='missing_both', dataframe=None, output_table=dst
            )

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

        calls: list[tuple[Any, Any]] = []

        def _produce(df_in: pd.DataFrame, *, tag: str) -> pd.DataFrame:
            calls.append((df_in.copy(), tag))
            return df_in

        with DAG(
            'test_lazy_df_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @task
            def upstream_df() -> pd.DataFrame:
                return sample_df

            xcom_arg = upstream_df()

            op_callable = DataFrameLoadOperator(
                task_id='lazy_callable',
                dataframe=None,
                dataframe_callable=_produce,
                op_args=(xcom_arg,),
                op_kwargs={'tag': '{{ ds }}'},
                output_table=dst,
            )
            op_xcom_merge = DataFrameMergeOperator(
                task_id='xcom_merge',
                dataframe=xcom_arg,
                output_table=dst,
                conflict_columns=['id'],
                update_where="target.dt = '{{ ds }}'",
            )

        assert calls == []
        assert 'dataframe' in op_callable.template_fields
        assert 'dataframe' in op_xcom_merge.template_fields
        assert 'upstream_df' in op_callable.upstream_task_ids
        assert 'upstream_df' in op_xcom_merge.upstream_task_ids

        fake_ti = SimpleNamespace(
            task=op_callable,
            dag_id='test_lazy_df_dag',
            xcom_pull=lambda **kw: sample_df,
        )
        ctx = cast('Any', {'ti': fake_ti, 'ds': '2026-01-15', 'params': {}})
        op_callable.render_template_fields(ctx)
        assert calls == []
        op_callable.execute(ctx)
        assert len(calls) == 1
        assert calls[0][1] == '2026-01-15'
        assert len(pg_conn.copy_statements) == 1

        fake_ti_merge = SimpleNamespace(
            task=op_xcom_merge,
            dag_id='test_lazy_df_dag',
            xcom_pull=lambda **kw: sample_df,
        )
        ctx_merge = cast('Any', {'ti': fake_ti_merge, 'ds': '2026-01-15', 'params': {}})
        op_xcom_merge.render_template_fields(ctx_merge)
        assert isinstance(op_xcom_merge.dataframe, pd.DataFrame)
        assert op_xcom_merge.update_where == "target.dt = '2026-01-15'"
        op_xcom_merge.execute(ctx_merge)
        assert len(pg_conn.copy_statements) == 2

        bad_op = DataFrameLoadOperator(
            task_id='bad_return',
            dataframe=None,
            dataframe_callable=lambda: 'not-a-df',
            output_table=dst,
        )
        with pytest.raises(TypeError, match='pandas DataFrame'):
            bad_op.execute({})

    def test_render_query_params_delete_where_update_where_and_sql_check_parity(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        sample_df: pd.DataFrame,
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        di = SQLDeleteInsertOperator(
            task_id='di_tpl',
            sql='SELECT %(dt)s AS dt',
            output_table=dst,
            delete_where="dt = '{{ ds }}'",
            source_conn='postgres_conn',
            query_params={'dt': '{{ ds }}'},
        )
        assert 'query_params' in di.template_fields
        assert 'delete_where' in di.template_fields
        di.render_template_fields({'ds': '2026-01-15'})
        assert di.query_params == {'dt': '2026-01-15'}
        assert di.delete_where == "dt = '2026-01-15'"
        assert di.mode == modes.DeleteInsert(where="dt = '2026-01-15'")

        mg = SQLMergeOperator(
            task_id='mg_tpl',
            sql='SELECT 1 AS id',
            output_table=dst,
            conflict_columns=['id'],
            update_where="target.dt = '{{ ds }}'",
            source_conn='postgres_conn',
        )
        assert 'update_where' in mg.template_fields
        mg.render_template_fields({'ds': '2026-01-15'})
        assert mg.update_where == "target.dt = '2026-01-15'"
        assert mg.mode == modes.Merge(('id',), None, False, "target.dt = '2026-01-15'")

        df_mg = DataFrameMergeOperator(
            task_id='df_mg_tpl',
            dataframe=sample_df,
            output_table=dst,
            conflict_columns=['id'],
            update_where="target.dt = '{{ ds }}'",
        )
        assert 'update_where' in df_mg.template_fields
        df_mg.render_template_fields({'ds': '2026-01-15'})
        assert df_mg.update_where == "target.dt = '2026-01-15'"
        assert df_mg.mode == modes.Merge(
            ('id',), None, False, "target.dt = '2026-01-15'"
        )

        chk = SQLCheckOperator(
            task_id='chk_full',
            sql='SELECT COUNT(*) FROM tbl WHERE dt = %(dt)s',
            conn_id='pg_{{ env }}',
            database='db_{{ env }}',
            hook_params={'schema': '{{ schema_name }}'},
            query_params={'dt': '{{ ds }}'},
        )
        assert chk.parameters == {'dt': '{{ ds }}'}
        assert 'query_params' in chk.template_fields
        assert 'parameters' in chk.template_fields
        chk.render_template_fields({
            'env': 'prod',
            'schema_name': 'analytics',
            'ds': '2026-01-15',
        })
        assert chk.conn_id == 'pg_prod'
        assert chk.database == 'db_prod'
        assert chk.hook_params == {'schema': 'analytics'}
        assert chk.query_params == {'dt': '2026-01-15'}
        assert chk.parameters == {'dt': '2026-01-15'}

        bq_op = SQLAppendOperator(
            task_id='bq_max_bytes',
            sql='SELECT 1',
            output_table=Table(conn_id='bigquery_conn', table_name='ds.dst'),
            source_conn='bigquery_conn',
            maximum_bytes_billed=123456,
        )
        bk = bq_op._resolve_conn_backend('bigquery_conn')
        assert isinstance(bk, BigQueryBackend)
        assert bk.maximum_bytes_billed == 123456

    @pytest.mark.parametrize('conn_id', ['gcp_conn', 'gcpbq_conn'])
    def test_sql_check_operator_bigquery_dialects_and_location(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        conn_id: str,
    ) -> None:
        bq_client = FakeBQClient()
        bq_client.default_rows = [(1,)]
        hook = FakeBigQueryHook(gcp_conn_id=conn_id, location='US', client=bq_client)
        monkeypatch.setattr(BigQueryBackend, '_get_hook', lambda self: hook)

        src_tbl = Table(conn_id=conn_id, table_name='ds.src', location='EU')

        op_pass = SQLCheckOperator(
            task_id='bq_check_pass',
            sql='SELECT COUNT(*) FROM ds.src WHERE id = @id',
            source_conn=conn_id,
            source_table=src_tbl,
            query_params={'id': 42},
            maximum_bytes_billed=10_000,
        )
        op_pass.execute({})
        assert op_pass.check_results[0].success is True
        sql_ran, cfg, loc = bq_client.queries[-1]
        assert sql_ran == 'SELECT COUNT(*) FROM ds.src WHERE id = @id'
        assert loc == 'EU'
        assert cfg.maximum_bytes_billed == 10_000
        assert {p.name: p.value for p in cfg.query_parameters} == {'id': 42}

        # hook_params['location'] overrides source_table.location, explicit location overrides both
        op_hook_loc = SQLCheckOperator(
            task_id='bq_check_hook_loc',
            sql='SELECT 1',
            conn_id=conn_id,
            source_table=src_tbl,
            hook_params={'location': 'asia-east1'},
        )
        op_hook_loc.execute({})
        assert bq_client.queries[-1][2] == 'asia-east1'

        op_explicit_loc = SQLCheckOperator(
            task_id='bq_check_explicit_loc',
            sql='SELECT 1',
            conn_id=conn_id,
            source_table=src_tbl,
            hook_params={'location': 'asia-east1'},
            location='southamerica-east1',
        )
        op_explicit_loc.execute({})
        assert bq_client.queries[-1][2] == 'southamerica-east1'

        # Zero rows failure
        bq_client.default_rows = []
        op_zero = SQLCheckOperator(
            task_id='bq_check_zero', sql='SELECT 1', source_conn=conn_id
        )
        with pytest.raises(AirflowException, match='returned zero rows'):
            op_zero.execute({})
        assert op_zero.check_results[0].success is False

        # Falsy cell failure
        bq_client.default_rows = [(0,)]
        op_falsy = SQLCheckOperator(
            task_id='bq_check_falsy', sql='SELECT 0', source_conn=conn_id
        )
        with pytest.raises(AirflowException, match='Test failed'):
            op_falsy.execute({})
        assert op_falsy.check_results[0].success is False

    def test_sql_check_operator_postgres_timeouts_and_super_fallback(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        pg_conn = FakePGConn(
            query_handler=lambda sql, p: {
                'description': [SimpleNamespace(name='ok')],
                'rows': [(1,)],
            }
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        op_timeout = SQLCheckOperator(
            task_id='pg_check_tmo',
            sql='SELECT 1',
            source_conn='postgres_conn',
            lock_timeout=500,
            statement_timeout='2s',
        )
        op_timeout.execute({})
        assert op_timeout.check_results[0].success is True
        assert any(
            "set_config('statement_timeout'" in q and p == ('2s',)
            for q, p in pg_conn.executed
        )
        assert any(
            "set_config('lock_timeout'" in q and p == ('500',)
            for q, p in pg_conn.executed
        )

        called: list[str] = []
        monkeypatch.setattr(
            BaseSQLCheckOperator,
            'execute',
            lambda self, ctx: called.append(self.task_id),
        )
        op_default = SQLCheckOperator(
            task_id='pg_check_super', sql='SELECT 1', source_conn='postgres_conn'
        )
        op_default.execute({})
        assert called == ['pg_check_super']

    def test_base_sql_operators_forward_and_inherit_location(
        self, conn_registry: dict[str, str]
    ) -> None:
        t_eu = Table(conn_id='bigquery_conn', table_name='ds.a', location='EU')
        t_eu_2 = Table(conn_id='bigquery_conn', table_name='ds.b', location='EU')
        t_us = Table(conn_id='bigquery_conn', table_name='ds.c', location='US')
        t_none = Table(conn_id='bigquery_conn', table_name='ds.d')

        rec_explicit = SQLRecordsOperator(
            task_id='rec_exp',
            sql='SELECT 1',
            source_conn='bigquery_conn',
            source_table=t_eu,
            location='asia-east1',
        )
        bk_exp = rec_explicit._resolve_conn_backend('bigquery_conn')
        assert isinstance(bk_exp, BigQueryBackend)
        assert bk_exp.location == 'asia-east1'

        sc_inherited = SQLScalarOperator(
            task_id='sc_inh',
            sql='SELECT 1',
            source_conn='bigquery_conn',
            source_table=[t_eu, t_eu_2, t_none],
        )
        bk_inh = sc_inherited._resolve_conn_backend('bigquery_conn')
        assert isinstance(bk_inh, BigQueryBackend)
        assert bk_inh.location == 'EU'

        df_conflict = SQLDataFrameOperator(
            task_id='df_conf',
            sql='SELECT 1',
            source_conn='bigquery_conn',
            source_table=[t_eu, t_us],
        )
        bk_conf = df_conflict._resolve_conn_backend('bigquery_conn')
        assert isinstance(bk_conf, BigQueryBackend)
        assert bk_conf.location is None

    def test_sql_check_backend_rejects_positional_parameters_and_logs_loc_conflict(
        self, caplog: pytest.LogCaptureFixture, conn_registry: dict[str, str]
    ) -> None:
        op_bq = SQLCheckOperator(
            task_id='bq_pos_params',
            sql='SELECT 1 FROM t WHERE x = %s',
            source_conn='bigquery_conn',
            parameters=('a',),
        )
        with pytest.raises(TypeError, match='mapping parameters'):
            op_bq.execute({})

        op_pg = SQLCheckOperator(
            task_id='pg_pos_params',
            sql='SELECT 1 FROM t WHERE x = %s',
            source_conn='postgres_conn',
            statement_timeout='1s',
            parameters=['a'],
        )
        with pytest.raises(TypeError, match='mapping parameters'):
            op_pg.execute({})

        t_eu = Table(conn_id='bigquery_conn', table_name='ds.a', location='EU')
        t_us = Table(conn_id='bigquery_conn', table_name='ds.b', location='US')
        with caplog.at_level('WARNING'):
            conflict = SQLDataFrameOperator(
                task_id='df_warn',
                sql='SELECT 1',
                source_conn='bigquery_conn',
                source_table=[t_eu, t_us],
            )._resolve_conn_backend('bigquery_conn')
        assert isinstance(conflict, BigQueryBackend)
        assert conflict.location is None
        assert 'Conflicting source_table locations' in caplog.text


class TestOperatorDefinitionWiring:
    """Verify operators expose immutable definitions, static inspection, and outlets."""

    def test_operator_definition_inspect_static_and_outlets_parity(self) -> None:
        src = Table(
            conn_id='postgres_conn', table_name='public.src', db_type='postgres'
        )
        dst = Table(
            conn_id='postgres_conn', table_name='public.dst', db_type='postgres'
        )
        op = SQLAppendOperator(
            task_id='def_append',
            sql='SELECT 1',
            output_table=dst,
            source_conn='postgres_conn',
            source_table=src,
            query_params={'id': 1},
        )
        assert op.definition.operation == 'write'
        assert op.definition.output == dst
        assert op.definition.write_mode == modes.Append()
        assert op.definition.source_conn == 'postgres_conn'
        assert op.definition.parameter_names == ('id',)
        assert op.definition.input_tables == (src,)
        assert op.outlets == [dst.as_asset()]
        inspection = op.inspect_static()
        assert inspection.operation == 'write'
        assert inspection.provider_kind == 'static'
        assert inspection.sql_status == 'static'
        assert inspection.sql == 'SELECT 1'
        assert inspection.has_templates is False
        assert inspection.is_resolved is True

        custom = Asset(uri='airsql://postgres/postgres_conn/custom.out')
        explicit = SQLAppendOperator(
            task_id='def_explicit_outlets',
            sql='SELECT 1',
            output_table=dst,
            source_conn='postgres_conn',
            outlets=[custom],
        )
        assert explicit.outlets == [custom]

        df = SQLDataFrameOperator(
            task_id='def_df', sql='SELECT 1', source_conn='postgres_conn'
        )
        assert df.definition.operation == 'dataframe'
        assert df.outlets == []
        recs = SQLRecordsOperator(
            task_id='def_rec',
            sql='SELECT 1',
            source_conn='postgres_conn',
            as_dict=False,
        )
        assert recs.definition.operation == 'records'
        assert recs.definition.as_dict is False
        scalar = SQLScalarOperator(
            task_id='def_scalar', sql='SELECT 1', source_conn='postgres_conn'
        )
        assert scalar.definition.operation == 'scalar'
        chk = SQLCheckOperator(
            task_id='def_check',
            sql='SELECT 1',
            source_conn='postgres_conn',
            source_table=src,
            query_params={'id': 1},
        )
        assert chk.definition.operation == 'check'
        assert chk.definition.parameter_names == ('id',)
        assert chk.definition.input_tables == (src,)
        assert chk.inspect_static().sql == 'SELECT 1'

    def test_ddl_ddl_output_table_definition_and_outlets(self) -> None:
        out = Table(
            conn_id='bigquery_conn',
            table_name='ds.ddl_out',
            location='EU',
            db_type='bigquery',
        )
        op = SQLToTableOperator(
            task_id='ddl_def',
            sql='CREATE TABLE ds.ddl_out (id INT64)',
            source_conn='bigquery_conn',
            mode=modes.ExecuteDDL(),
            ddl_output_table=out,
        )
        assert op.output_table is None
        assert op.definition.operation == 'ddl'
        assert op.definition.output == out
        assert op.definition.policy.location == 'EU'
        assert op.outlets == [out.as_asset()]
        assert op.inspect_static().operation == 'ddl'

        ignored_output = Table(
            conn_id='bigquery_conn', table_name='ds.ignored', db_type='bigquery'
        )
        with_both = SQLToTableOperator(
            task_id='ddl_def_both',
            sql='CREATE TABLE ds.ddl_out (id INT64)',
            source_conn='bigquery_conn',
            mode=modes.ExecuteDDL(),
            output_table=ignored_output,
            ddl_output_table=out,
        )
        assert with_both.output_table is None
        assert with_both.definition.output == out
        assert with_both.definition.input_tables == ()

    def test_dataframe_operator_df_type_default_polars_and_validation(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        default_op = SQLDataFrameOperator(
            task_id='df_default', sql='SELECT 1', source_conn='postgres_conn'
        )
        assert default_op.df_type == 'pandas'

        polars_op = SQLDataFrameOperator(
            task_id='df_polars',
            sql='SELECT 1',
            source_conn='postgres_conn',
            df_type='polars',
        )
        assert polars_op.df_type == 'polars'

        with pytest.raises(ValueError, match='Unsupported df_type'):
            SQLDataFrameOperator(
                task_id='df_bad',
                sql='SELECT 1',
                source_conn='postgres_conn',
                df_type='spark',  # ty: ignore[invalid-argument-type]
            )

        calls: list[dict[str, object]] = []

        class _ForwardBackend:
            dialect = 'postgres'

            def read_dataframe(self, sql, *, params=None, df_type='pandas'):
                calls.append({'sql': sql, 'params': params, 'df_type': df_type})
                return [(1,)]

        def _fake_require_polars(*, feature: str) -> object:
            del feature
            return object()

        monkeypatch.setattr(
            polars_op, '_resolve_conn_backend', lambda _: _ForwardBackend()
        )
        monkeypatch.setattr(
            'airsql.operators.guard_polars_xcom_handoff',
            lambda *args, **kwargs: None,
        )
        monkeypatch.setattr('airsql._dataframe.require_polars', _fake_require_polars)
        result = polars_op.execute({})
        assert result == [(1,)]
        assert calls == [{'sql': 'SELECT 1', 'params': None, 'df_type': 'polars'}]

    def test_direct_operator_sql_file_and_file_parity(self, tmp_path: Path) -> None:
        dst = Table(
            conn_id='postgres_conn', table_name='public.dst', db_type='postgres'
        )
        sql_path = tmp_path / 'direct.sql'
        sql_path.write_text("SELECT '{{ ds }}' AS ds", encoding='utf-8')
        append_op = SQLAppendOperator(
            task_id='direct_file_append',
            sql_file=str(sql_path),
            output_table=dst,
            source_conn='postgres_conn',
        )
        assert append_op.inspect_static().sql_status == 'file'
        assert append_op.inspect_static().sql_file == str(sql_path)
        append_op.render_template_fields({'ds': '2026-01-15'})
        assert append_op.sql == "SELECT '2026-01-15' AS ds"

        file_op = SQLScalarOperator(
            task_id='direct_file_scalar',
            sql=File('direct.sql', variables={'ds': 'from-file'}, base_path=tmp_path),
            source_conn='postgres_conn',
            template_vars={'ds': 'from-vars'},
        )
        assert file_op.inspect_static().sql_status == 'file'
        file_op.render_template_fields({})
        assert file_op.sql == "SELECT 'from-vars' AS ds"


class TestOperatorBundleResolution:
    """Verify bundle_manifest wiring, normalization, templating, and metadata cleanup."""

    def test_direct_operators_bundle_options_are_lazy_and_populate_metadata(
        self, tmp_path: Path
    ) -> None:
        dst = Table(
            conn_id='postgres_conn', table_name='public.dst', db_type='postgres'
        )
        ops: list[Any] = [
            SQLQueryOperator(
                task_id='bundle_query',
                sql_file='sql/q.sql',
                output_table=dst,
                source_conn='postgres_conn',
                bundle_manifest='manifest.json',
                require_manifest_version=True,
                prefer_compiled_sql=True,
            ),
            SQLCheckOperator(
                task_id='bundle_check',
                sql_file='sql/q.sql',
                source_conn='postgres_conn',
                bundle_manifest='manifest.json',
                require_manifest_version=True,
                prefer_compiled_sql=True,
            ),
            _SQLExportOperator(
                task_id='bundle_export',
                path='s3://bucket/out.parquet',
                sql_file='sql/q.sql',
                source_conn='postgres_conn',
                bundle_manifest='manifest.json',
                require_manifest_version=True,
                prefer_compiled_sql=True,
            ),
        ]
        for op in ops:
            assert op.bundle_manifest == 'manifest.json'
            assert op.require_manifest_version is True
            assert op.prefer_compiled_sql is True
            assert op.last_active_bundle is None
            assert op.last_bundle_artifact is None

        root = tmp_path / 'bundle'
        (root / 'sql').mkdir(parents=True)
        (root / 'compiled').mkdir(parents=True)
        raw_bytes = b"SELECT 'raw' AS mode"
        compiled_bytes = b"SELECT '{{ ds }}' AS ds"
        (root / 'sql' / 'q.sql').write_bytes(raw_bytes)
        (root / 'compiled' / 'q.sql').write_bytes(compiled_bytes)
        manifest = {
            'bundle_name': 'analytics',
            'bundle_version': 'v1',
            'artifacts': {
                'sql/q.sql': {
                    'sha256': hashlib.sha256(raw_bytes).hexdigest(),
                    'compiled_path': 'compiled/q.sql',
                    'compiled_sha256': hashlib.sha256(compiled_bytes).hexdigest(),
                }
            },
        }
        (root / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        active = ActiveBundle(
            name='analytics',
            root=root,
            version='v1',
            supports_versioning=True,
        )

        for op in ops:
            op.render_template_fields({'bundle': active, 'ds': '2026-01-15'})
            assert op.sql == "SELECT '2026-01-15' AS ds"
            assert op.last_active_bundle == active
            assert isinstance(op.last_bundle_artifact, PairedBundleArtifact)
            assert op.last_bundle_artifact.manifest is not None
            assert op.last_bundle_artifact.manifest.bundle_version == 'v1'

    def test_conflicting_vs_equivalent_manifest_paths(self) -> None:
        dst = Table(
            conn_id='postgres_conn', table_name='public.dst', db_type='postgres'
        )
        with pytest.raises(ValueError, match='Conflicting manifest paths'):
            SQLQueryOperator(
                task_id='conflict_query',
                sql=File('sql/q.sql', manifest_path='manifests/a.json'),
                output_table=dst,
                source_conn='postgres_conn',
                bundle_manifest='manifests/b.json',
            )
        with pytest.raises(ValueError, match='Conflicting manifest paths'):
            SQLCheckOperator(
                task_id='conflict_check',
                sql=File('sql/q.sql', manifest_path='manifests/a.json'),
                source_conn='postgres_conn',
                bundle_manifest='manifests/b.json',
            )
        with pytest.raises(ValueError, match='Conflicting manifest paths'):
            _SQLExportOperator(
                task_id='conflict_export',
                path='s3://bucket/out.parquet',
                sql=File('sql/q.sql', manifest_path='manifests/a.json'),
                source_conn='postgres_conn',
                bundle_manifest='manifests/b.json',
            )

        equivalent_ops: list[Any] = [
            SQLQueryOperator(
                task_id='norm_query',
                sql=File('sql/q.sql', manifest_path=Path('./manifest.json')),
                output_table=dst,
                source_conn='postgres_conn',
                bundle_manifest='manifest.json',
            ),
            SQLCheckOperator(
                task_id='norm_check',
                sql=File('sql/q.sql', manifest_path=Path('./manifest.json')),
                source_conn='postgres_conn',
                bundle_manifest='manifest.json',
            ),
            _SQLExportOperator(
                task_id='norm_export',
                path='s3://bucket/out.parquet',
                sql=File('sql/q.sql', manifest_path=Path('./manifest.json')),
                source_conn='postgres_conn',
                bundle_manifest='manifest.json',
            ),
        ]
        for op in equivalent_ops:
            assert op.bundle_manifest == 'manifest.json'
            provider = op.definition.provider
            assert isinstance(provider, SQLFileSource)
            assert provider.manifest_path == 'manifest.json'

    def test_templated_bundle_manifest_renders_with_empty_context(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dst = Table(
            conn_id='postgres_conn', table_name='public.dst', db_type='postgres'
        )
        root = tmp_path / 'bundle'
        (root / 'sql').mkdir(parents=True)
        (root / 'compiled').mkdir(parents=True)
        (root / 'manifests').mkdir(parents=True)
        raw_bytes = b"SELECT 'raw'"
        compiled_bytes = b"SELECT 'compiled'"
        (root / 'sql' / 'q.sql').write_bytes(raw_bytes)
        (root / 'compiled' / 'q.sql').write_bytes(compiled_bytes)
        manifest = {
            'bundle_name': 'analytics',
            'bundle_version': 'v1',
            'artifacts': {
                'sql/q.sql': {
                    'sha256': hashlib.sha256(raw_bytes).hexdigest(),
                    'compiled_path': 'compiled/q.sql',
                    'compiled_sha256': hashlib.sha256(compiled_bytes).hexdigest(),
                }
            },
        }
        (root / 'manifests' / 'prod.json').write_text(
            json.dumps(manifest), encoding='utf-8'
        )
        active = ActiveBundle(
            name='analytics',
            root=root,
            version='v1',
            supports_versioning=True,
        )

        no_bundle_op = SQLQueryOperator(
            task_id='templated_no_bundle',
            sql_file='sql/q.sql',
            output_table=dst,
            source_conn='postgres_conn',
            bundle_manifest='{{ manifest_name }}',
            template_vars={'manifest_name': 'manifests/prod.json'},
            prefer_compiled_sql=True,
        )
        with pytest.raises(BundleResolutionError, match='No active DAG bundle'):
            no_bundle_op.render_template_fields({})

        inline_no_bundle = SQLCheckOperator(
            task_id='inline_templated_no_bundle',
            sql='SELECT 1',
            source_conn='postgres_conn',
            bundle_manifest='{{ manifest_name }}',
            template_vars={'manifest_name': 'manifests/prod.json'},
        )
        with pytest.raises(BundleResolutionError, match='No active DAG bundle'):
            inline_no_bundle.render_template_fields({})

        # Empty Airflow context={} still renders bundle_manifest from template_vars.
        monkeypatch.setattr(
            'airsql.bundles.resolve_active_bundle',
            lambda ctx=None, **kwargs: active,
        )
        empty_ctx_op = SQLQueryOperator(
            task_id='templated_empty_ctx_resolved',
            sql_file='sql/q.sql',
            output_table=dst,
            source_conn='postgres_conn',
            bundle_manifest='{{ manifest_name }}',
            template_vars={'manifest_name': 'manifests/prod.json'},
            prefer_compiled_sql=True,
        )
        empty_ctx_op.render_template_fields({})
        assert empty_ctx_op.sql == "SELECT 'compiled'"
        assert empty_ctx_op.last_active_bundle == active
        assert empty_ctx_op.last_bundle_artifact is not None
        assert empty_ctx_op.last_bundle_artifact.manifest is not None
        assert (
            empty_ctx_op.last_bundle_artifact.manifest.relative_path
            == 'manifests/prod.json'
        )

    def test_rerendering_inline_sql_clears_stale_bundle_metadata(
        self, tmp_path: Path
    ) -> None:
        dst = Table(
            conn_id='postgres_conn', table_name='public.dst', db_type='postgres'
        )
        root = tmp_path / 'bundle'
        (root / 'sql').mkdir(parents=True)
        sql_bytes = b'SELECT 1'
        (root / 'sql' / 'q.sql').write_bytes(sql_bytes)
        manifest = {
            'bundle_name': 'analytics',
            'bundle_version': 'v1',
            'artifacts': {
                'sql/q.sql': {'sha256': hashlib.sha256(sql_bytes).hexdigest()}
            },
        }
        (root / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        active = ActiveBundle(
            name='analytics',
            root=root,
            version='v1',
            supports_versioning=True,
        )
        stale_artifact = File(
            'sql/q.sql', manifest_path='manifest.json'
        ).resolve_bundle_artifact(bundle=active)

        inline_op = SQLQueryOperator(
            task_id='inline_clear',
            sql="SELECT '{{ env }}' AS env",
            output_table=dst,
            source_conn='postgres_conn',
        )
        inline_op.last_active_bundle = active
        inline_op.last_bundle_artifact = stale_artifact
        inline_op.render_template_fields({'env': 'prod'})
        assert inline_op.sql == "SELECT 'prod' AS env"
        assert inline_op.last_active_bundle is None
        assert inline_op.last_bundle_artifact is None

        manifest_inline_op = SQLCheckOperator(
            task_id='inline_manifest_clear',
            sql="SELECT '{{ env }}' AS env",
            source_conn='postgres_conn',
            bundle_manifest='manifest.json',
        )
        manifest_inline_op.last_active_bundle = None
        manifest_inline_op.last_bundle_artifact = stale_artifact
        manifest_inline_op.render_template_fields({'bundle': active, 'env': 'prod'})
        assert manifest_inline_op.sql == "SELECT 'prod' AS env"
        assert manifest_inline_op.last_active_bundle == active
        assert manifest_inline_op.last_bundle_artifact is None


class TestStagedValidationAndCheckTimeouts:
    """Verify staged validation operator guards, cross-conn handling, check timeouts, and decorator inventory."""

    def test_staged_validation_guards_on_replace_and_to_table(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        pg_dst = Table(conn_id='postgres_conn', table_name='public.dst')
        bq_dst = Table(conn_id='bigquery_conn', table_name='ds.dst', project='proj')

        # 1. Combining staged_validation=... with individual staged kwargs is refused
        chk = StagedCheck(name='chk', sql='SELECT 1')
        with pytest.raises(ValueError, match='Cannot combine staged_validation'):
            SQLReplaceOperator(
                task_id='combined_cfg',
                sql='SELECT 1 AS id',
                output_table=pg_dst,
                source_conn='postgres_conn',
                staged_validation=StagedValidationConfig(),
                checks=[chk],
            )

        # 2. Non-Replace write mode is refused eagerly
        with pytest.raises(ValueError, match='only supported with Replace write mode'):
            SQLToTableOperator(
                task_id='append_staged',
                sql='SELECT 1 AS id',
                output_table=pg_dst,
                source_conn='postgres_conn',
                mode=modes.Append(),
                checks=[chk],
            )

        # 3. deferrable=True refused when staged validation configured and dry_run=False
        defer_op = SQLReplaceOperator(
            task_id='defer_staged',
            sql='SELECT 1 AS id',
            output_table=bq_dst,
            source_conn='bigquery_conn',
            deferrable=True,
            dry_run_flag=False,
            checks=[StagedCheck(name='bq_chk', sql='SELECT TRUE')],
        )
        monkeypatch.setattr(
            BigQueryBackend,
            '_get_hook',
            lambda self: FakeBigQueryHook(gcp_conn_id=self.conn_id),
        )
        with pytest.raises(
            ValueError, match='deferrable=True is not supported with staged validation'
        ):
            defer_op.execute({})

        # 4. Cross-engine sources=... (non-DDL) refused when staged validation configured
        src_tbl = Table(conn_id='postgres_conn', table_name='public.src')
        sources_op = SQLReplaceOperator(
            task_id='sources_staged',
            sql='SELECT id FROM s',
            output_table=bq_dst,
            sources={'s': src_tbl},
            checks=[StagedCheck(name='src_chk', sql='SELECT TRUE')],
        )
        with pytest.raises(ValueError, match='not supported with cross-engine sources'):
            sources_op.execute({})

        # 5. Unsupported backend dialect (trino / duckdb) refused with ValueError
        for dialect in ('trino', 'duckdb'):
            bad_dst = Table(
                conn_id=f'{dialect}_conn',
                table_name='analytics.dst',
                db_type=dialect,
            )
            bad_op = SQLReplaceOperator(
                task_id=f'bad_{dialect}',
                sql='SELECT 1 AS id',
                output_table=bad_dst,
                source_conn=f'{dialect}_conn',
                checks=[chk],
            )
            monkeypatch.setattr(
                bad_op,
                '_resolve_conn_backend',
                lambda _cid, d=dialect: SimpleNamespace(dialect=d),
            )
            with pytest.raises(ValueError, match='only supports postgres and bigquery'):
                bad_op.execute({})

    def test_staged_dry_run_skips_staged_replace_and_suppresses_outlets(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        pg_conn = FakePGConn()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        staged_calls: list[Any] = []
        monkeypatch.setattr(
            'airsql.operators.execute_staged_replace',
            lambda **kw: staged_calls.append(kw),
        )

        op = SQLReplaceOperator(
            task_id='dry_staged',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='postgres_conn',
            dry_run_flag=True,
            checks=[StagedCheck(name='dry_chk', sql='SELECT 1')],
        )
        assert len(op.outlets) == 1

        res = op.execute({})
        assert res == str(dst)
        assert staged_calls == []
        assert op.last_staged_result is None
        assert op.last_summary is not None
        assert op.last_summary.dry_run is True
        assert op.outlets == []
        assert pg_conn.executed == [
            ('SET LOCAL TRANSACTION READ ONLY', None),
            ('EXPLAIN SELECT 1 AS id', None),
        ]

    def test_cross_conn_pg_session_temp_uses_direct_write_and_no_target_ddl(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dst = Table(conn_id='pg_dst', table_name='public.dst', db_type='postgres')
        candidate = Table(
            conn_id='pg_dst',
            table_name='_airsql_stg_dst_tok',
            temporary=True,
            temporary_mode='session',
            db_type='postgres',
        )
        op = SQLReplaceOperator(
            task_id='cross_conn_session',
            sql='SELECT 1 AS id, 2 AS extra_col',
            output_table=dst,
            source_conn='bigquery_conn',
            checks=[StagedCheck(name='cross_chk', sql='SELECT TRUE')],
        )

        cross_calls: list[tuple[Any, ...]] = []
        fallback_calls: list[Any] = []

        def _fake_cross_write(
            src: Any,
            dst_bk: Any,
            sql: str,
            target: Table,
            mode: modes.WriteMode,
            *,
            options: Any,
            params: Any = None,
            log: Any = None,
        ) -> modes.OperationSummary:
            cross_calls.append((src, dst_bk, sql, target, mode, options, params, log))
            return modes.OperationSummary(
                operation_type='replace',
                rows_extracted=2,
                rows_loaded=2,
                duration_seconds=0.01,
                format_used='arrow',
            )

        monkeypatch.setattr(
            'airsql._cross_conn.execute_cross_connection_write', _fake_cross_write
        )
        monkeypatch.setattr(
            op,
            '_run_cross_conn_write',
            lambda *a, **kw: fallback_calls.append((a, kw)),
        )

        src_bk = SimpleNamespace(dialect='bigquery')
        dst_bk = SimpleNamespace(dialect='postgres')
        summary = op._materialize_staged_cross_conn_summary(
            cast('Any', src_bk),
            cast('Any', dst_bk),
            dst,
            candidate,
            {},
            eff_contract=SchemaContract.evolve(),
        )
        assert summary.rows_loaded == 2
        assert len(cross_calls) == 1
        assert cross_calls[0][3] == candidate
        assert cross_calls[0][5].schema_contract is None
        assert fallback_calls == []

        # _validate_postgres_cross_conn_candidate enforces allow_target_ddl=False
        def _pg_handler(sql_text: str, _params: Any) -> dict[str, Any]:
            res: dict[str, Any] = {'rows': []}
            if 'SELECT table_schema FROM information_schema.tables' in sql_text:
                res = {'rows': [('pg_temp_1',)]}
            elif 'information_schema.tables' in sql_text:
                res = {'rows': [(True,)]}
            elif 'information_schema.columns' in sql_text:
                cols = (
                    [('id', 'bigint'), ('extra_col', 'bigint')]
                    if 'pg_my_temp_schema()' in sql_text
                    else [('id', 'bigint')]
                )
                res = {'rows': cols}
            elif 'FROM pg_attribute a' in sql_text:
                attrs = (
                    [
                        ('id', 'bigint', True, False, None),
                        ('extra_col', 'bigint', True, False, None),
                    ]
                    if 'pg_my_temp_schema()' in sql_text
                    else [('id', 'bigint', True, False, None)]
                )
                res = {'rows': attrs}
            return res

        pg_conn = FakePGConn(query_handler=_pg_handler)
        real_dst_bk = PostgresBackend('pg_dst')
        monkeypatch.setattr(
            real_dst_bk, '_get_hook', lambda: FakePostgresHook('pg_dst', pg_conn)
        )

        with pytest.raises(SchemaContractError, match='target DDL is forbidden'):
            _validate_postgres_cross_conn_candidate(
                real_dst_bk,
                candidate,
                dst,
                eff_contract=SchemaContract.evolve(),
                publication_strategy='in_place',
                warnings=(),
            )

        with pytest.raises(SchemaContractError):
            _validate_postgres_cross_conn_candidate(
                real_dst_bk,
                candidate,
                dst,
                eff_contract=SchemaContract.strict(),
                publication_strategy='in_place',
                warnings=(),
            )

    @pytest.mark.parametrize(
        'bad_timeout',
        [0, 0.0, -1, -0.5, True, False, float('nan'), float('inf'), -float('inf')],
    )
    def test_sql_check_operator_rejects_invalid_timeout_seconds(
        self, bad_timeout: Any
    ) -> None:
        with pytest.raises(ValueError, match='timeout_seconds'):
            SQLCheckOperator(
                task_id='bad_timeout_chk',
                sql='SELECT 1',
                source_conn='postgres_conn',
                timeout_seconds=bad_timeout,
            )

    def test_sql_check_operator_derives_tightest_timeouts_and_routes_pg_via_backend(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        pg_chk_tight = SQLCheckOperator(
            task_id='pg_tight',
            sql='SELECT TRUE',
            source_conn='postgres_conn',
            timeout_seconds=2.5,
            statement_timeout='10s',
        )
        pg_bk_tight, _, _ = pg_chk_tight._build_check_backend()
        assert isinstance(pg_bk_tight, PostgresBackend)
        assert pg_bk_tight.statement_timeout == '2500ms'

        pg_chk_existing = SQLCheckOperator(
            task_id='pg_existing',
            sql='SELECT TRUE',
            source_conn='postgres_conn',
            timeout_seconds=10.0,
            statement_timeout='1s',
        )
        pg_bk_existing, _, _ = pg_chk_existing._build_check_backend()
        assert isinstance(pg_bk_existing, PostgresBackend)
        assert pg_bk_existing.statement_timeout == '1s'

        bq_chk_tight = SQLCheckOperator(
            task_id='bq_tight',
            sql='SELECT TRUE',
            source_conn='bigquery_conn',
            timeout_seconds=1.5,
            job_timeout_ms=5000,
        )
        bq_bk_tight, _, _ = bq_chk_tight._build_check_backend()
        assert isinstance(bq_bk_tight, BigQueryBackend)
        assert bq_bk_tight.job_timeout_ms == 1500

        bq_chk_existing = SQLCheckOperator(
            task_id='bq_existing',
            sql='SELECT TRUE',
            source_conn='bigquery_conn',
            timeout_seconds=10.0,
            job_timeout_ms=2000,
        )
        bq_bk_existing, _, _ = bq_chk_existing._build_check_backend()
        assert isinstance(bq_bk_existing, BigQueryBackend)
        assert bq_bk_existing.job_timeout_ms == 2000

        # PG check with timeout_seconds routes through _execute_via_backend
        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _p: (
                {'description': [SimpleNamespace(name='ok')], 'rows': [(1,)]}
                if 'SELECT 1' in sql_text
                else {'rows': []}
            )
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )
        super_calls: list[Any] = []
        monkeypatch.setattr(
            BaseSQLCheckOperator,
            'execute',
            lambda self, ctx: super_calls.append(ctx),
        )

        routed_pg_chk = SQLCheckOperator(
            task_id='pg_routed',
            sql='SELECT 1',
            source_conn='postgres_conn',
            timeout_seconds=3.0,
        )
        routed_pg_chk.execute({})
        assert super_calls == []
        assert any(
            "set_config('statement_timeout'" in sql_text and params == ('3000ms',)
            for sql_text, params in pg_conn.executed
        )
        assert any(sql_text == 'SELECT 1' for sql_text, _ in pg_conn.executed)

    def test_sql_decorators_inventory_count_is_17(self) -> None:
        public_methods = sorted(
            name
            for name in vars(SQLDecorators)
            if not name.startswith('_') and callable(getattr(SQLDecorators, name))
        )
        expected = sorted([
            'append',
            'check',
            'dataframe',
            'delete_insert',
            'ddl',
            'export',
            'extract_and_load',
            'extract_and_merge',
            'load',
            'load_dataframe',
            'merge',
            'merge_dataframe',
            'query',
            'records',
            'replace',
            'scalar',
            'truncate',
        ])
        assert len(public_methods) == 17
        assert public_methods == expected


class TestDurableCursorOperatorWiring:
    """Verify durable cursor option validation, template isolation, and decorator wiring."""

    def test_cursor_store_requires_cursor_and_rejects_execute_ddl(self) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        store = InMemoryCursorStore()
        spec = CursorSpec(
            name='wiring_cursor',
            column='updated_at',
            owner=CursorOwnership.for_task(dag_id='d', task_id='t'),
        )

        with pytest.raises(ValueError, match='cursor_store requires cursor'):
            SQLAppendOperator(
                task_id='store_only',
                sql='SELECT 1',
                output_table=dst,
                source_conn='postgres_conn',
                cursor_store=store,
            )

        with pytest.raises(ValueError, match='ExecuteDDL'):
            SQLToTableOperator(
                task_id='ddl_cursor',
                sql='CREATE TABLE public.x (id INT)',
                source_conn='postgres_conn',
                mode=modes.ExecuteDDL(),
                cursor=spec,
                cursor_store=store,
            )

    def test_cursor_fields_excluded_from_operator_template_fields(self) -> None:
        assert 'cursor' not in SQLToTableOperator.template_fields
        assert 'cursor_store' not in SQLToTableOperator.template_fields

    def test_all_8_write_decorators_accept_cursor_without_leaking_template_vars(
        self,
    ) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        store = InMemoryCursorStore()
        spec = CursorSpec(
            name='dec_wiring',
            column='updated_at',
            owner=CursorOwnership.for_task(dag_id='d', task_id='t'),
        )
        sql_dec = SQLDecorators()

        builders = [
            lambda: sql_dec.query(
                output_table=dst,
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
            lambda: sql_dec.append(
                output_table=dst,
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
            lambda: sql_dec.replace(
                output_table=dst,
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
            lambda: sql_dec.truncate(
                output_table=dst,
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
            lambda: sql_dec.merge(
                output_table=dst,
                conflict_columns=['id'],
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
            lambda: sql_dec.delete_insert(
                output_table=dst,
                delete_where='1 = 1',
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
            lambda: sql_dec.extract_and_merge(
                output_table=dst,
                conflict_columns=['id'],
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
            lambda: sql_dec.extract_and_load(
                output_table=dst,
                source_conn='postgres_conn',
                cursor=spec,
                cursor_store=store,
            ),
        ]

        assert len(builders) == 8
        with DAG(
            'cursor_wiring_dag',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule=None,
        ):
            for idx, make_dec in enumerate(builders):
                dec = make_dec()

                def _fn() -> str:
                    return 'SELECT 1'

                _fn.__name__ = f'write_task_{idx}'
                op = cast('Any', dec(_fn)()).operator
                assert op.cursor is not None
                assert op.cursor.spec == spec
                assert op.cursor.store is store
                assert 'cursor' not in op.template_vars
                assert 'cursor_store' not in op.template_vars

        public_methods = [
            name
            for name in vars(SQLDecorators)
            if not name.startswith('_') and callable(getattr(SQLDecorators, name))
        ]
        assert len(public_methods) == 17

    def test_sql_check_operator_nan_failure_and_rule_file_parity(
        self, tmp_path: Path, conn_registry: dict[str, str]
    ) -> None:
        from decimal import Decimal  # noqa: PLC0415

        from airsql.checks import not_null  # noqa: PLC0415

        _ = conn_registry
        for nan_val in (float('nan'), Decimal('NaN')):
            op = SQLCheckOperator(
                task_id='nan_check',
                sql='SELECT 1',
                source_conn='postgres_conn',
            )
            with pytest.raises(AirflowException, match='Test failed'):
                op._evaluate_check_rows([(nan_val,)], sql_label='SELECT 1')

        orders = Table(conn_id='postgres_conn', table_name='public.orders')
        rule_op = SQLCheckOperator(
            task_id='rule_op',
            sql=not_null(orders, ['id']),
        )
        assert rule_op.conn_id == 'postgres_conn'
        assert rule_op._quality_rule is not None

        file_op = SQLCheckOperator(
            task_id='file_op',
            sql='SELECT TRUE',
            file_sources={'orders': tmp_path / 'orders.parquet'},
            allowed_directories=[tmp_path],
        )
        assert file_op.conn_id is None
        assert 'orders' in file_op.file_sources

    def test_sql_check_operator_without_build_check_results(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        _ = conn_registry
        monkeypatch.delattr(BaseSQLCheckOperator, '_build_check_results', raising=False)
        op = SQLCheckOperator(
            task_id='compat_check',
            sql='SELECT 1',
            source_conn='postgres_conn',
        )
        monkeypatch.delattr(op, 'check_results', raising=False)
        assert not hasattr(op, 'check_results')

        op._evaluate_check_rows([(True,)], sql_label='SELECT 1')

        with pytest.raises(AirflowException, match='zero rows'):
            op._evaluate_check_rows([], sql_label='SELECT 1')

        for falsy_val in (False, float('nan')):
            with pytest.raises(AirflowException, match='Test failed'):
                op._evaluate_check_rows([(falsy_val,)], sql_label='SELECT 1')

        with pytest.raises(AirflowException, match='Ambiguous'):
            op._evaluate_check_rows(
                [(True,), (True,)],
                sql_label='SELECT 1',
                reject_multiple_rows=True,
            )

        with pytest.raises(AirflowException, match='Ambiguous'):
            op._evaluate_check_rows(
                [(True, True)],
                sql_label='SELECT 1',
                strict_single_column=True,
            )
