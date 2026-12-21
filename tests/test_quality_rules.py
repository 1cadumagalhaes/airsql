"""Unit tests for reusable quality rules (#49, #71) across Postgres and BigQuery."""

from __future__ import annotations

import inspect
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest
from airflow.sdk import DAG, task
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.exceptions import AirflowException

from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.checks import freshness, not_null, unique
from airsql.decorators import SQLDecorators, sql
from airsql.operators import SQLCheckOperator
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakeBQJob, FakePGConn, FakePostgresHook


def _op(arg: object) -> Any:
    return cast('Any', arg).operator


def _patch_pg_result(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[tuple[Any, ...]],
) -> FakePGConn:
    pg_conn = FakePGConn(
        query_handler=lambda _sql, _params: {
            'description': [SimpleNamespace(name='passed')],
            'rows': rows,
        }
    )
    monkeypatch.setattr(
        PostgresBackend,
        '_get_hook',
        lambda self: FakePostgresHook(self.conn_id, pg_conn),
    )
    return pg_conn


def _patch_bq_result(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[tuple[Any, ...]],
) -> FakeBigQueryHook:
    bq_hook = FakeBigQueryHook()
    bq_hook.client.query_handler = lambda _sql, _cfg, _loc: FakeBQJob(rows=rows)
    monkeypatch.setattr(BigQueryBackend, '_get_hook', lambda self: bq_hook)
    return bq_hook


class TestSignatureAndParseTimeLaziness:
    """Verify decorator signature parity, method inventory, and zero parse I/O."""

    def test_check_signature_parity_and_17_public_methods(self) -> None:
        class_sig = inspect.signature(SQLDecorators.check)
        params_without_self = list(class_sig.parameters.values())[1:]
        expected = class_sig.replace(parameters=params_without_self)
        assert inspect.signature(sql.check) == expected

        public_methods = [
            name
            for name in vars(SQLDecorators)
            if not name.startswith('_') and callable(getattr(SQLDecorators, name))
        ]
        assert len(public_methods) == 17

    def test_zero_parse_time_connection_io_without_db_type(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _forbid(cls: Any, conn_id: str) -> Any:
            raise AssertionError(f'get_connection called at parse for {conn_id}')

        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_forbid))
        orders = Table(conn_id='pg_conn', table_name='public.orders')

        with DAG(
            'quality_parse_lazy',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check.not_null(table=orders, columns=['id'])
            def nn() -> None:
                return None

            @sql.check.unique(table=orders, columns=['id'])
            def uq() -> None:
                return None

            @sql.check.freshness(
                table=orders,
                timestamp_column='updated_at',
                max_age=timedelta(hours=1),
            )
            def fr() -> None:
                return None

            nn()
            uq()
            fr()


class TestNotNullRules:
    """Verify NOT NULL SQL generation and execution on Postgres and BigQuery."""

    def test_postgres_not_null_single_multi_empty_where_params(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        pg_orders = Table(conn_id='postgres_conn', table_name='public.orders')
        pg_conn = _patch_pg_result(monkeypatch, [(True,)])

        with DAG(
            'pg_nn_dag', schedule=None, start_date=datetime(2026, 1, 1, tzinfo=UTC)
        ):

            @sql.check.not_null(
                table=pg_orders,
                columns=['order_id', 'customer_id'],
                where='dt = %(dt)s',
                query_params={'dt': '2026-01-15'},
                timeout_seconds=10.0,
            )
            def check_nn() -> None:
                return None

            op = _op(check_nn())

        op.execute({'ds': '2026-01-15'})
        sql_text, params = pg_conn.executed[-1]
        assert '"order_id" IS NULL OR "customer_id" IS NULL' in sql_text
        assert 'COUNT(*) > 0' in sql_text
        assert 'WHERE dt = %(dt)s' in sql_text
        assert params == {'dt': '2026-01-15'}

        empty_ok = not_null(pg_orders, 'order_id', allow_empty=True)
        assert 'COUNT(*) > 0' not in empty_ok.to_sql('postgres')

        fail_conn = _patch_pg_result(monkeypatch, [(False,)])
        fail_op = SQLCheckOperator(
            task_id='pg_nn_fail',
            sql=not_null(pg_orders, 'order_id'),
            timeout_seconds=10.0,
        )
        with pytest.raises(AirflowException, match='Test failed'):
            fail_op.execute({})
        assert 'public.orders' in fail_conn.executed[-1][0]

    def test_bigquery_not_null_and_factory_helper(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        bq_orders = Table(
            conn_id='bigquery_conn',
            table_name='ds.orders',
            project='proj',
            db_type='bigquery',
        )
        bq_hook = _patch_bq_result(monkeypatch, [(True,)])

        with DAG(
            'bq_nn_dag', schedule=None, start_date=datetime(2026, 1, 1, tzinfo=UTC)
        ):

            @sql.check(
                conn_id='bigquery_conn',
                source_table=bq_orders,
                query_params={'dt': '2026-01-15'},
            )
            def check_factory():
                return not_null(
                    bq_orders,
                    ['order_id', 'email'],
                    where='dt = @dt',
                    allow_empty=True,
                )

            op = _op(check_factory())

        op.execute({})
        sql_text = bq_hook.client.queries[-1][0]
        assert '`proj.ds.orders`' in sql_text
        assert '`order_id` IS NULL OR `email` IS NULL' in sql_text
        assert 'COUNT(*) > 0' not in sql_text
        assert 'WHERE dt = @dt' in sql_text

        _patch_bq_result(monkeypatch, [(False,)])
        with pytest.raises(AirflowException, match='Test failed'):
            SQLCheckOperator(
                task_id='bq_nn_fail',
                sql=not_null(bq_orders, 'order_id'),
            ).execute({})

    @pytest.mark.parametrize(
        'bad_col',
        ['', ' id', 'id; DROP TABLE x', 'id--comment', 'a"b', "a'b", 'a`b'],
    )
    def test_rejects_unsafe_column_names(self, bad_col: str) -> None:
        with pytest.raises(ValueError):
            not_null('public.orders', bad_col)

    @pytest.mark.parametrize('bad_where', ['', '   ', '1=1; DROP TABLE x', 'a=1 -- x'])
    def test_rejects_unsafe_where_clauses(self, bad_where: str) -> None:
        with pytest.raises(ValueError):
            not_null('public.orders', 'id', where=bad_where)


class TestUniqueRules:
    """Verify UNIQUE SQL generation and execution on Postgres and BigQuery."""

    def test_postgres_unique_composite_nulls_empty_where_params(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        pg_orders = Table(conn_id='postgres_conn', table_name='public.orders')
        pg_conn = _patch_pg_result(monkeypatch, [(True,)])

        strict_sql = unique(
            pg_orders,
            ['order_id', 'line_id'],
            where='active = %(active)s',
        ).to_sql('postgres')
        assert '"order_id", "line_id"' in strict_sql
        assert '(SELECT COUNT(*) FROM _airsql_src) > 0 AND ' in strict_sql
        assert '"order_id" IS NULL OR "line_id" IS NULL' in strict_sql
        assert 'WHERE active = %(active)s' in strict_sql

        relaxed_sql = unique(
            pg_orders,
            ['order_id', 'line_id'],
            allow_empty=True,
            allow_nulls=True,
        ).to_sql('postgres')
        assert '(SELECT COUNT(*) FROM _airsql_src) > 0' not in relaxed_sql
        assert 'WHERE "order_id" IS NULL OR "line_id" IS NULL' not in relaxed_sql

        op = SQLCheckOperator(
            task_id='pg_uq_pass',
            sql=unique(pg_orders, ['order_id'], where='active = %(active)s'),
            query_params={'active': True},
            timeout_seconds=10.0,
        )
        op.execute({})
        assert pg_conn.executed[-1][1] == {'active': True}

        _patch_pg_result(monkeypatch, [(False,)])
        with pytest.raises(AirflowException, match='Test failed'):
            SQLCheckOperator(
                task_id='pg_uq_fail',
                sql=unique(pg_orders, 'order_id'),
                timeout_seconds=10.0,
            ).execute({})

    def test_bigquery_unique_composite_and_execution(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        bq_orders = Table(
            conn_id='bigquery_conn',
            table_name='ds.orders',
            project='proj',
            db_type='bigquery',
        )
        bq_hook = _patch_bq_result(monkeypatch, [(True,)])

        with DAG(
            'bq_uq_dag', schedule=None, start_date=datetime(2026, 1, 1, tzinfo=UTC)
        ):

            @sql.check.unique(
                table=bq_orders,
                columns=['tenant_id', 'order_id'],
                where='status = @status',
                query_params={'status': 'paid'},
                allow_nulls=True,
            )
            def check_uq() -> None:
                return None

            op = _op(check_uq())

        op.execute({})
        sql_text = bq_hook.client.queries[-1][0]
        assert '`proj.ds.orders`' in sql_text
        assert '`tenant_id`, `order_id`' in sql_text
        assert 'WHERE status = @status' in sql_text
        assert '(SELECT COUNT(*) FROM _airsql_src) > 0 AND ' in sql_text
        assert 'WHERE `tenant_id` IS NULL OR `order_id` IS NULL' not in sql_text

        _patch_bq_result(monkeypatch, [(False,)])
        with pytest.raises(AirflowException, match='Test failed'):
            SQLCheckOperator(
                task_id='bq_uq_fail',
                sql=unique(bq_orders, 'order_id'),
            ).execute({})


class TestFreshnessRules:
    """Verify freshness SQL, null/empty flags, and timezone semantics."""

    def test_freshness_validation_errors(self) -> None:
        orders = Table(conn_id='pg_conn', table_name='public.orders')
        with pytest.raises(ValueError, match='timezone-aware'):
            freshness(
                orders,
                'updated_at',
                timedelta(hours=1),
                reference_time=datetime(2026, 1, 15, 12, 0),  # noqa: DTZ001
            )
        with pytest.raises(ValueError, match='positive timedelta'):
            freshness(orders, 'updated_at', timedelta(0))
        with pytest.raises(ValueError, match='positive timedelta'):
            freshness(orders, 'updated_at', timedelta(seconds=-5))
        with pytest.raises(ValueError, match='Unknown timezone'):
            freshness(
                orders,
                'updated_at',
                timedelta(hours=1),
                column_timezone='Mars/Olympus_Mons',
            )

    def test_freshness_timezone_and_subsecond_sql(self) -> None:
        pg_orders = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        bq_orders = Table(
            conn_id='bigquery_conn',
            table_name='ds.orders',
            project='proj',
            db_type='bigquery',
        )
        br_tz = timezone(timedelta(hours=-3))
        ref_br = datetime(2026, 1, 15, 9, 0, tzinfo=br_tz)

        pg_default_sql = freshness(pg_orders, 'updated_at', timedelta(hours=2)).to_sql(
            'postgres'
        )
        bq_default_sql = freshness(bq_orders, 'updated_at', timedelta(hours=2)).to_sql(
            'bigquery'
        )
        assert 'CURRENT_TIMESTAMP' in pg_default_sql
        assert 'CURRENT_TIMESTAMP()' in bq_default_sql

        pg_aware = freshness(
            pg_orders,
            'updated_at',
            timedelta(seconds=1, microseconds=500_000),
            reference_time=ref_br,
            column_timezone='America/Sao_Paulo',
        ).to_sql('postgres')
        assert "CAST('2026-01-15T12:00:00+00:00' AS TIMESTAMPTZ)" in pg_aware
        assert "AT TIME ZONE 'America/Sao_Paulo'" in pg_aware
        assert "1500000 * INTERVAL '1 microsecond'" in pg_aware

        bq_aware = freshness(
            bq_orders,
            'updated_at',
            timedelta(seconds=1, microseconds=500_000),
            reference_time=ref_br,
            column_timezone='America/Sao_Paulo',
        ).to_sql('bigquery')
        assert "TIMESTAMP('2026-01-15T12:00:00+00:00')" in bq_aware
        assert "TIMESTAMP(`updated_at`, 'America/Sao_Paulo')" in bq_aware
        assert 'INTERVAL 1500000 MICROSECOND' in bq_aware

    def test_freshness_allow_empty_and_allow_nulls_semantics(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        pg_orders = Table(conn_id='postgres_conn', table_name='public.orders')
        bq_orders = Table(
            conn_id='bigquery_conn',
            table_name='ds.orders',
            project='proj',
            db_type='bigquery',
        )

        # allow_empty=False, allow_nulls=True: non-empty all-null rows MUST still fail
        # because COALESCE(MAX(_ts) >= cutoff, FALSE) yields FALSE when MAX(_ts) is NULL.
        non_empty_allow_nulls = freshness(
            pg_orders,
            'updated_at',
            timedelta(hours=1),
            allow_empty=False,
            allow_nulls=True,
        ).to_sql('postgres')
        assert 'COUNT(*) > 0 AND COALESCE(MAX(_ts) >=' in non_empty_allow_nulls
        assert 'SUM(CASE WHEN _ts IS NULL' not in non_empty_allow_nulls

        allow_empty_no_nulls = freshness(
            pg_orders,
            'updated_at',
            timedelta(hours=1),
            allow_empty=True,
            allow_nulls=False,
        ).to_sql('postgres')
        assert 'COUNT(*) = 0 OR (COALESCE(SUM(CASE WHEN _ts IS NULL' in (
            allow_empty_no_nulls
        )

        allow_both = freshness(
            bq_orders,
            'updated_at',
            timedelta(hours=1),
            allow_empty=True,
            allow_nulls=True,
        ).to_sql('bigquery')
        assert 'COUNT(*) = 0 OR COALESCE(MAX(_ts) >=' in allow_both

        _patch_pg_result(monkeypatch, [(True,)])
        SQLCheckOperator(
            task_id='pg_fr_pass',
            sql=freshness(pg_orders, 'updated_at', timedelta(hours=1)),
            timeout_seconds=10.0,
        ).execute({})

        _patch_pg_result(monkeypatch, [(False,)])
        with pytest.raises(AirflowException, match='Test failed'):
            SQLCheckOperator(
                task_id='pg_fr_fail',
                sql=freshness(pg_orders, 'updated_at', timedelta(hours=1)),
                timeout_seconds=10.0,
            ).execute({})

        _patch_bq_result(monkeypatch, [(False,)])
        with pytest.raises(AirflowException, match='Test failed'):
            SQLCheckOperator(
                task_id='bq_fr_fail',
                sql=freshness(bq_orders, 'updated_at', timedelta(hours=1)),
            ).execute({})


class _StagedPGHandler:
    """Minimal FakePGConn query handler tracking staged temp table creation."""

    def __init__(self) -> None:
        self.executed_sql: list[str] = []
        self._temp_tables: set[str] = set()

    def __call__(self, stmt: str, params: Any) -> dict[str, Any]:
        self.executed_sql.append(stmt)
        res = self._meta(stmt, params)
        if res is not None:
            return res
        if stmt.startswith('CREATE TEMP TABLE '):
            self._temp_tables.add(stmt.split('"')[1])
            return {'rows': [], 'rowcount': 1}
        if 'WHERE false' in stmt:
            return {
                'description': [
                    SimpleNamespace(name='id'),
                    SimpleNamespace(name='updated_at'),
                ],
                'rows': [],
            }
        if stmt.lstrip().upper().startswith(('SELECT', 'WITH')):
            return {
                'description': [SimpleNamespace(name='passed')],
                'rows': [(True,)],
            }
        return {'rows': [], 'rowcount': 1}

    def _meta(self, stmt: str, params: Any) -> dict[str, Any] | None:
        result: dict[str, Any] | None = None
        if 'SELECT EXISTS (SELECT 1 FROM information_schema.tables' in stmt:
            exists = not (params and '_airsql_stg_' in str(params[1]))
            result = {'rows': [(exists,)]}
        elif 'SELECT table_schema FROM information_schema.tables' in stmt:
            tbl = params[0] if params else ''
            rows = [('pg_temp_3',)] if tbl in self._temp_tables else []
            result = {'rows': rows}
        elif 'SELECT c.oid, c.relkind FROM pg_class c' in stmt:
            result = {'rows': [(42, 'r')]}
        elif 'SELECT column_name, data_type FROM information_schema.columns' in stmt:
            result = {'rows': [('id', 'integer'), ('updated_at', 'timestamptz')]}
        elif 'SELECT pg_try_advisory_xact_lock' in stmt:
            result = {'rows': [(True,)]}
        elif 'SELECT pg_advisory_xact_lock' in stmt:
            result = {'rows': [(None,)]}
        return result


class TestDynamicMappingDownstreamAndStagedReplace:
    """Verify .expand(), downstream blocking, and @sql.replace integration."""

    def test_dynamic_task_mapping_rule_decorator_and_factory(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        orders = Table(conn_id='postgres_conn', table_name='public.orders')
        pg_conn = _patch_pg_result(monkeypatch, [(True,)])

        with DAG(
            'mapped_quality_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check.not_null(table=orders, timeout_seconds=10.0)
            def check_col(columns: list[str]) -> None:
                return None

            @sql.check(
                conn_id='postgres_conn',
                source_table=orders,
                timeout_seconds=10.0,
            )
            def check_factory(column: str):
                return not_null(orders, columns=[column])

            mapped_rule = check_col.expand(columns=[['id'], ['email']])
            mapped_factory = check_factory.expand(column=['id', 'email'])

        from airflow.sdk.definitions.mappedoperator import MappedOperator  # noqa: PLC0415

        assert isinstance(_op(mapped_rule), MappedOperator)
        assert isinstance(_op(mapped_factory), MappedOperator)

        for col in ('id', 'email'):
            inst = _op(mapped_rule).unmap({'op_kwargs': {'columns': [col]}})
            inst.execute({})
            assert f'"{col}" IS NULL' in pg_conn.executed[-1][0]

            f_inst = _op(mapped_factory).unmap({'op_kwargs': {'column': col}})
            f_inst.execute({})
            assert f'"{col}" IS NULL' in pg_conn.executed[-1][0]

        _patch_pg_result(monkeypatch, [(False,)])
        failing_inst = _op(mapped_rule).unmap({'op_kwargs': {'columns': ['email']}})
        with pytest.raises(AirflowException, match='Test failed'):
            failing_inst.execute({})

    def test_downstream_task_edge_and_failure_blocks_execution(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        orders = Table(conn_id='postgres_conn', table_name='public.orders')
        _patch_pg_result(monkeypatch, [(False,)])

        with DAG(
            'downstream_block_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check.not_null(table=orders, columns=['id'], timeout_seconds=10.0)
            def nn_gate() -> None:
                return None

            @sql.check.freshness(
                table=orders,
                timestamp_column='updated_at',
                max_age=timedelta(hours=1),
                timeout_seconds=10.0,
            )
            def fr_gate() -> None:
                return None

            @task
            def publish() -> str:
                return 'published'

            t_nn = nn_gate()
            t_fr = fr_gate()
            t_pub = publish()
            t_nn >> t_pub
            t_fr >> t_pub

        assert _op(t_pub).task_id in _op(t_nn).downstream_task_ids
        assert _op(t_pub).task_id in _op(t_fr).downstream_task_ids

        with pytest.raises(AirflowException, match='Test failed'):
            _op(t_nn).execute({})
        with pytest.raises(AirflowException, match='Test failed'):
            _op(t_fr).execute({})

    def test_replace_pre_and_post_publish_quality_rules(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        dst = Table(conn_id='postgres_conn', table_name='public.orders')
        handler = _StagedPGHandler()
        pg_conn = FakePGConn(query_handler=handler)
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, pg_conn),
        )

        with DAG(
            'replace_rules_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check.not_null(table=dst, columns=['id'])
            def nn_rule() -> None:
                return None

            @sql.check.unique(table=dst, columns=['id'])
            def uq_rule() -> None:
                return None

            @sql.check.freshness(
                table=dst,
                timestamp_column='updated_at',
                max_age=timedelta(hours=2),
            )
            def fr_rule() -> None:
                return None

            @sql.replace(
                output_table=dst,
                source_conn='postgres_conn',
                checks=[nn_rule, uq_rule],
                post_publish_checks=[fr_rule],
            )
            def rebuild_orders() -> str:
                return 'SELECT 1 AS id, CURRENT_TIMESTAMP AS updated_at'

            op = _op(rebuild_orders())

        op.execute({
            'dag_id': 'replace_rules_dag',
            'run_id': 'manual__2026-01-15',
            'task_id': 'rebuild_orders',
            'map_index': -1,
            'try_number': 1,
        })

        check_queries = [
            s
            for s in handler.executed_sql
            if s.lstrip().upper().startswith(('SELECT', 'WITH'))
        ]
        nn_sql = next(q for q in check_queries if '"id" IS NULL' in q)
        uq_sql = next(q for q in check_queries if '_airsql_dups' in q)
        fr_sql = next(q for q in check_queries if '_airsql_fresh' in q)

        assert 'public.orders' not in nn_sql
        assert 'public.orders' not in uq_sql
        assert 'public.orders' in fr_sql


_UNSAFE_TABLE_REFS: list[Any] = [
    'orders UNION SELECT 1',
    'public.orders WHERE 1=1',
    'orders) CROSS JOIN secret',
    'orders; DROP TABLE users',
    'orders -- comment',
    'orders/*comment*/',
    'my--proj.analytics.orders',
    'a.b.c.d',
    '',
    '   ',
    ' orders',
    'orders ',
    '`orders` UNION SELECT 1',
    '`orders` `users`',
    '``',
    'proj.`ds`.orders',
    Table(conn_id='postgres_conn', table_name='orders UNION SELECT 1'),
    Table(
        conn_id='bigquery_conn',
        table_name='analytics.orders',
        project='proj; DROP TABLE x',
        db_type='bigquery',
    ),
    Table(
        conn_id='bigquery_conn',
        table_name='analytics.orders',
        project='proj -- comment',
        db_type='bigquery',
    ),
    Table(
        conn_id='postgres_conn',
        table_name='orders',
        temp_schema='bad;schema',
    ),
    Table(
        conn_id='bigquery_conn',
        table_name='`analytics.orders`',
        db_type='bigquery',
    ),
]


class TestTableReferenceValidation:
    """Regression tests for strict SQL table-reference validation (#49, #71)."""

    @pytest.mark.parametrize('bad_table', _UNSAFE_TABLE_REFS)
    def test_rules_reject_unsafe_table_refs_on_construction(
        self, bad_table: Table | str
    ) -> None:
        with pytest.raises(ValueError, match='Invalid SQL table reference'):
            not_null(bad_table, 'id')
        with pytest.raises(ValueError, match='Invalid SQL table reference'):
            unique(bad_table, 'id')
        with pytest.raises(ValueError, match='Invalid SQL table reference'):
            freshness(bad_table, 'updated_at', timedelta(hours=1))

    @pytest.mark.parametrize('bad_table', _UNSAFE_TABLE_REFS)
    def test_decorators_reject_unsafe_table_refs(self, bad_table: Table | str) -> None:
        with pytest.raises(ValueError, match='Invalid SQL table reference'):

            @sql.check.not_null(table=bad_table, columns=['id'])
            def _nn() -> None:
                return None

        with pytest.raises(ValueError, match='Invalid SQL table reference'):

            @sql.check.unique(table=bad_table, columns=['id'])
            def _uq() -> None:
                return None

        with pytest.raises(ValueError, match='Invalid SQL table reference'):

            @sql.check.freshness(
                table=bad_table,
                timestamp_column='updated_at',
                max_age=timedelta(hours=1),
            )
            def _fr() -> None:
                return None

    def test_rejects_non_table_non_str_table_arg(self) -> None:
        with pytest.raises(TypeError, match='Expected Table or str'):
            not_null(cast('Any', 123), 'id')
        with pytest.raises(TypeError, match='Expected Table or str'):
            unique(cast('Any', ['orders']), 'id')
        with pytest.raises(TypeError, match='Expected Table or str'):
            freshness(cast('Any', None), 'updated_at', timedelta(hours=1))

    @pytest.mark.parametrize(
        ('table', 'dialect', 'expected'),
        [
            ('orders', 'postgres', 'orders'),
            ('orders', 'bigquery', 'orders'),
            ('public.orders', 'postgres', 'public.orders'),
            ('public.orders', 'bigquery', 'public.orders'),
            (
                'my-gcp-proj.analytics.orders',
                'bigquery',
                '`my-gcp-proj.analytics.orders`',
            ),
            (
                '`my-gcp-proj.analytics.orders`',
                'bigquery',
                '`my-gcp-proj.analytics.orders`',
            ),
            (
                Table(conn_id='pg', table_name='public.orders'),
                'postgres',
                'public.orders',
            ),
            (
                Table(
                    conn_id='bq',
                    table_name='analytics.orders',
                    project='my-gcp-proj',
                    db_type='bigquery',
                ),
                'bigquery',
                '`my-gcp-proj.analytics.orders`',
            ),
        ],
    )
    def test_valid_qualified_table_refs_render_cleanly(
        self,
        table: Table | str,
        dialect: Any,
        expected: str,
    ) -> None:
        nn_sql = not_null(table, 'id', dialect=dialect).to_sql()
        uq_sql = unique(table, 'id', dialect=dialect).to_sql()
        fr_sql = freshness(
            table, 'updated_at', timedelta(hours=1), dialect=dialect
        ).to_sql()
        assert f'FROM {expected}' in nn_sql
        assert f'FROM {expected}' in uq_sql
        assert f'FROM {expected}' in fr_sql

    @pytest.mark.parametrize(
        'pg_bad_table',
        [
            '`public.orders`',
            'my-gcp-proj.analytics.orders',
            Table(
                conn_id='pg',
                table_name='analytics.orders',
                project='my-gcp-proj',
            ),
        ],
    )
    def test_postgres_rejects_backticks_and_hyphenated_project(
        self, pg_bad_table: Table | str
    ) -> None:
        rule = not_null(pg_bad_table, 'id', dialect='postgres')
        with pytest.raises(ValueError, match='Invalid SQL table reference'):
            rule.to_sql()

    @pytest.mark.parametrize(
        'bq_table',
        [
            'my-gcp-proj.analytics.orders',
            '`my-gcp-proj.analytics.orders`',
        ],
    )
    def test_partial_bigquery_decorator_allows_bq_table_refs_and_expands(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        bq_table: str,
    ) -> None:
        _ = conn_registry
        bq_hook = _patch_bq_result(monkeypatch, [(True,)])

        with DAG(
            'bq_partial_mapped_dag',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ):

            @sql.check.not_null(
                table=bq_table,
                dialect='bigquery',
                conn_id='bigquery_conn',
            )
            def check_col(columns: str) -> None:
                return None

            mapped = check_col.expand(columns=['id', 'email'])

        from airflow.sdk.definitions.mappedoperator import MappedOperator  # noqa: PLC0415

        assert isinstance(_op(mapped), MappedOperator)

        for col in ('id', 'email'):
            inst = _op(mapped).unmap({'op_kwargs': {'columns': col}})
            inst.execute({})
            sql_text = bq_hook.client.queries[-1][0]
            assert '`my-gcp-proj.analytics.orders`' in sql_text
            assert f'`{col}` IS NULL' in sql_text

        with pytest.raises(ValueError, match='Invalid SQL table reference'):

            @sql.check.not_null(table='orders UNION SELECT 1', dialect='bigquery')
            def _bad_bq_nn() -> None:
                return None
