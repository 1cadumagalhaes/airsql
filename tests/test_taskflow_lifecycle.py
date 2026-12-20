"""TaskFlow lifecycle tests: parse safety, retries, serialization, and mapping."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator as BaseSQLCheckOperator,
)
from airflow.sdk import DAG, XComArg, task
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.definitions._internal.types import SET_DURING_EXECUTION
from airflow.sdk.exceptions import AirflowException
from airflow.serialization.serialized_objects import DagSerialization

from airsql import modes
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.decorators import sql
from airsql.definition import SQLFileSource, get_sql_definition, inspect_static
from airsql.file import File
from airsql.operators import (
    SQLAppendOperator,
    SQLCheckOperator,
    SQLDataFrameOperator,
    SQLMergeOperator,
    SQLToTableOperator,
)
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakePGConn, FakePostgresHook

START = datetime(2026, 1, 1, tzinfo=UTC)
DST = Table(conn_id='postgres_conn', table_name='public.dst', db_type='postgres')
SRC = Table(conn_id='postgres_conn', table_name='public.src', db_type='postgres')
DDL_OUT = Table(
    conn_id='postgres_conn', table_name='public.ddl_out', db_type='postgres'
)
BQ_DST = Table(conn_id='bigquery_conn', table_name='ds.dst', db_type='bigquery')
FILE_BODY = "SELECT '{{ region }}' AS region, '{{ run_date }}' AS run_date"
XCOM_VALUE = "O'Brien {{ not_a_var }}"


def _op(arg: object) -> Any:
    """Return the operator wrapped by a decorator-built ``XComArg``."""
    return cast('Any', arg).operator


@pytest.fixture
def stub_execute(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace concrete execution with an echo of the rendered SQL."""
    monkeypatch.setattr(SQLToTableOperator, 'execute', lambda self, ctx: self.sql)
    monkeypatch.setattr(SQLDataFrameOperator, 'execute', lambda self, ctx: self.sql)
    monkeypatch.setattr(BaseSQLCheckOperator, 'execute', lambda self, ctx: self.sql)


def _track_reads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record every ``Path.read_text`` call made through the global reader."""
    reads: list[str] = []
    read_text = Path.read_text

    def _read(path: Path, *args: Any, **kwargs: Any) -> str:
        if str(path).endswith('.sql'):
            reads.append(str(path))
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, 'read_text', _read)
    return reads


def _runtime_context(op: Any, value: Any) -> Any:
    """Build the minimal Airflow runtime context needed to resolve XComArg inputs."""
    return {
        'ti': SimpleNamespace(
            task=op,
            dag_id='runtime',
            run_id='runtime__1',
            map_index=-1,
            xcom_pull=lambda **kwargs: value,
        ),
        'ds': '2026-01-15',
        'params': {},
    }


def _track_connections(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record and refuse every ``BaseHook.get_connection`` call."""
    requested: list[str] = []

    def _get_conn(cls: Any, conn_id: str) -> SimpleNamespace:
        _ = cls
        requested.append(conn_id)
        raise RuntimeError(f'connection {conn_id!r} requested during parse')

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_get_conn))
    return requested


def _mark(calls: dict[str, int], name: str) -> str:
    calls[name] = calls.get(name, 0) + 1
    return f'SELECT 1 AS {name}'


def _write_tasks(calls: dict[str, int]) -> dict[str, object]:
    """Declare the four plain write decorators."""

    @sql.query(output_table=DST, source_conn='postgres_conn')
    def q() -> str:
        return _mark(calls, 'query')

    @sql.append(output_table=DST, source_conn='postgres_conn')
    def ap() -> str:
        return _mark(calls, 'append')

    @sql.replace(output_table=DST, source_conn='postgres_conn')
    def rp() -> str:
        return _mark(calls, 'replace')

    @sql.truncate(output_table=DST, source_conn='postgres_conn')
    def tr() -> str:
        return _mark(calls, 'truncate')

    return {
        'query': q(),
        'append': ap(),
        'replace': rp(),
        'truncate': tr(),
    }


def _mode_tasks(calls: dict[str, int]) -> dict[str, object]:
    """Declare the mode-carrying write decorators."""

    @sql.merge(output_table=DST, conflict_columns=['id'], source_conn='postgres_conn')
    def mg() -> str:
        return _mark(calls, 'merge')

    @sql.delete_insert(
        output_table=DST, delete_where='id > 0', source_conn='postgres_conn'
    )
    def di() -> str:
        return _mark(calls, 'delete_insert')

    @sql.ddl(output_table=DDL_OUT, source_conn='postgres_conn')
    def dd() -> str:
        return _mark(calls, 'ddl')

    return {'merge': mg(), 'delete_insert': di(), 'ddl': dd()}


def _read_tasks(calls: dict[str, int], sql_file: Path) -> dict[str, object]:
    """Declare the read/check decorators, including a lazy SQL file."""

    @sql.check(conn_id='postgres_conn', sql_file=str(sql_file))
    def ck() -> None:
        _mark(calls, 'check')

    @sql.dataframe(source_conn='postgres_conn')
    def df() -> str:
        return _mark(calls, 'dataframe')

    @sql.records(source_conn='postgres_conn')
    def rs() -> str:
        return _mark(calls, 'records')

    @sql.scalar(source_conn='postgres_conn')
    def sc() -> str:
        return _mark(calls, 'scalar')

    return {
        'check': ck(),
        'dataframe': df(),
        'records': rs(),
        'scalar': sc(),
    }


def _extract_tasks(calls: dict[str, int]) -> dict[str, object]:
    """Declare the cross-database extract decorators."""

    @sql.extract_and_load(output_table=DST, source_conn='postgres_conn')
    def el() -> str:
        return _mark(calls, 'extract_and_load')

    @sql.extract_and_merge(
        output_table=DST, conflict_columns=['id'], source_conn='postgres_conn'
    )
    def em() -> str:
        return _mark(calls, 'extract_and_merge')

    return {'extract_and_load': el(), 'extract_and_merge': em()}


def _all_decorators(calls: dict[str, int], sql_file: Path) -> dict[str, object]:
    """Declare one task per ``@sql.*`` decorator inside the active DAG."""
    handles: dict[str, object] = {}
    handles.update(_write_tasks(calls))
    handles.update(_mode_tasks(calls))
    handles.update(_read_tasks(calls, sql_file))
    handles.update(_extract_tasks(calls))
    return handles


class TestParseTimeSafety:
    """Parsing and serializing must never run SQL callables, files, or connections."""

    def test_all_thirteen_decorators_parse_without_side_effects(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        reads = _track_reads(monkeypatch)
        connections = _track_connections(monkeypatch)
        calls: dict[str, int] = {}
        sql_file = tmp_path / 'check.sql'
        sql_file.write_text('SELECT 1', encoding='utf-8')

        with DAG('all_decorators', schedule=None, start_date=START) as dag:
            handles = _all_decorators(calls, sql_file)

        assert sorted(handles) == [
            'append',
            'check',
            'dataframe',
            'ddl',
            'delete_insert',
            'extract_and_load',
            'extract_and_merge',
            'merge',
            'query',
            'records',
            'replace',
            'scalar',
            'truncate',
        ]
        assert calls == {}
        assert reads == []
        assert connections == []
        assert len(dag.task_dict) == 13

        blob = DagSerialization.to_dict(dag)
        json.dumps(blob)
        assert calls == {}
        assert reads == []
        assert connections == []

    def test_render_template_fields_keeps_sql_lazy(
        self, monkeypatch: pytest.MonkeyPatch, stub_execute: None
    ) -> None:
        calls: list[str] = []

        @sql.append(output_table=DST, source_conn='postgres_conn')
        def lazy() -> str:
            calls.append('body')
            return "SELECT '{{ ds }}' AS ds"

        op = _op(lazy())
        op.render_template_fields({'ds': '2026-01-15', 'params': {}})
        assert calls == []
        assert op.sql is SET_DURING_EXECUTION
        assert op.execute({'ds': '2026-01-15', 'params': {}}) == (
            "SELECT '2026-01-15' AS ds"
        )
        assert calls == ['body']


class TestTemplateVarIsolation:
    """Only AirSQL template vars leak into ``template_vars``; context injection works."""

    def test_operator_kwargs_and_exec_opts_not_in_template_vars(
        self, stub_execute: None
    ) -> None:
        @sql.append(
            output_table=DST,
            source_conn='postgres_conn',
            map_index_template='{{ task.entidade }}',
            retries=2,
            params={'k': 'default'},
            query_params={'p': 'secret'},
            dry_run=True,
            entidade='clientes',
        )
        def ent_task() -> str:
            return "SELECT '{{ entidade }}' AS ent, '{{ params.k }}' AS k"

        op = _op(ent_task())
        assert op.template_vars == {'entidade': 'clientes'}
        assert op.retries == 2
        assert op.query_params == {'p': 'secret'}
        assert op.is_dry_run is True

        ctx: dict[str, Any] = {'ds': '2026-01-15', 'params': {'k': 'runtime'}}
        op.render_template_fields(ctx)
        assert op.execute(ctx) == "SELECT 'clientes' AS ent, 'runtime' AS k"

    def test_context_key_injected_into_callable_only_at_execute(
        self, stub_execute: None
    ) -> None:
        calls: list[str] = []

        @sql.append(output_table=DST, source_conn='postgres_conn')
        def with_ds(ds: str) -> str:
            calls.append('body')
            return f"SELECT '{ds}'"

        op = _op(cast('Any', with_ds)())
        assert calls == []

        op.render_template_fields({'ds': '2026-01-15', 'params': {}})
        assert calls == []

        assert op.execute({'ds': '2026-01-15', 'params': {}}) == "SELECT '2026-01-15'"
        assert calls == ['body']


class TestAttemptLifecycle:
    """Each attempt materializes SQL exactly once and re-renders on retry."""

    def test_execute_materializes_once_per_attempt(self, stub_execute: None) -> None:
        calls: list[str] = []

        @sql.append(output_table=DST, source_conn='postgres_conn', retries=2)
        def retried() -> str:
            calls.append('body')
            return "SELECT '{{ ds }}' AS ds"

        op = _op(retried())
        ctx: dict[str, Any] = {'ds': '2026-01-15', 'params': {}}

        op.render_template_fields(ctx)
        assert calls == []

        assert op.execute(ctx) == "SELECT '2026-01-15' AS ds"
        assert calls == ['body']

        # Simulated retry: a second attempt re-invokes the callable exactly once.
        assert op.execute(ctx) == "SELECT '2026-01-15' AS ds"
        assert calls == ['body', 'body']
        assert op.retries == 2


class TestSerializationRoundTrip:
    """Airflow 3 DAG serialization must round-trip decorated tasks losslessly."""

    def test_roundtrip_normal_and_mapped_decorators(self, tmp_path: Path) -> None:
        calls: list[str] = []

        def track(name: str) -> str:
            calls.append(name)
            return 'SELECT 1'

        with DAG('roundtrip', schedule=None, start_date=START) as dag:

            @sql.append(
                output_table=DST,
                source_conn='postgres_conn',
                source_table=SRC,
                retries=3,
            )
            def app(val: str = 'x') -> str:
                return track('append')

            @sql.merge(
                output_table=DST, conflict_columns=['id'], source_conn='postgres_conn'
            )
            def mrg(val: str = 'x') -> str:
                return track('merge')

            @sql.check(conn_id='postgres_conn', retries=2, source_table=SRC)
            def chk(val: str = 'x') -> str:
                return track('check')

            @sql.dataframe(source_conn='postgres_conn')
            def daf(val: str = 'x') -> str:
                return track('dataframe')

            @sql.extract_and_merge(
                output_table=DST,
                conflict_columns=['id'],
                source_conn='postgres_conn',
            )
            def exm(val: str = 'x') -> str:
                return track('extract_and_merge')

            app()
            mrg()
            chk()
            daf()
            exm()
            app.expand(val=['a', 'b'])
            mrg.expand(val=['a'])
            chk.expand(val=['a'])
            daf.expand(val=['a'])
            exm.expand(val=['a'])

        assert calls == []
        blob = DagSerialization.to_dict(dag)
        assert calls == []
        restored = DagSerialization.from_dict(blob)
        assert calls == []

        assert sorted(restored.task_dict) == [
            'app',
            'app__1',
            'chk',
            'chk__1',
            'daf',
            'daf__1',
            'exm',
            'exm__1',
            'mrg',
            'mrg__1',
        ]
        app_task = restored.task_dict['app']
        assert app_task.operator_name == '@sql.append'
        assert app_task.retries == 3
        assert [a.uri for a in app_task.inlets] == [SRC.as_asset().uri]
        assert [a.uri for a in app_task.outlets] == [DST.as_asset().uri]
        assert restored.task_dict['chk'].operator_name == '@sql.check'
        assert restored.task_dict['chk'].retries == 2
        mapped = restored.task_dict['app__1']
        assert mapped.is_mapped is True
        assert mapped.operator_name == '@sql.append'
        assert mapped.retries == 3
        assert restored.task_dict['exm__1'].operator_name == '@sql.extract_and_merge'

    def test_sql_file_task_serializes_without_disk_io(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        reads = _track_reads(monkeypatch)
        sql_file = tmp_path / 'ser.sql'
        sql_file.write_text(FILE_BODY, encoding='utf-8')
        calls: list[str] = []

        with DAG('ser_file', schedule=None, start_date=START) as dag:

            @sql.append(
                output_table=DST,
                source_conn='postgres_conn',
                sql_file=str(sql_file),
            )
            def from_file() -> None:
                calls.append('body')

            from_file()

        blob = DagSerialization.to_dict(dag)
        task_blob = cast('dict[str, Any]', blob['dag']['tasks'][0]['__var'])
        assert task_blob['sql'] == 'DYNAMIC (set during execution)'
        assert task_blob['_operator_name'] == '@sql.append'
        assert calls == []
        assert reads == []


class TestXComArgumentFlow:
    """XCom values resolve verbatim and are never Jinja-rendered a second time."""

    def test_positional_and_keyword_xcom_inputs_single_pass(
        self, stub_execute: None
    ) -> None:
        with DAG('xcom', schedule=None, start_date=START):

            @task
            def upstream() -> str:
                return XCOM_VALUE

            up = upstream()

            @sql.append(output_table=DST, source_conn='postgres_conn')
            def pos_fn(val: str) -> str:
                return "SELECT '{{ val }}' AS v"

            @sql.dataframe(source_conn='postgres_conn')
            def kw_fn(val: str) -> str:
                return "SELECT '{{ val }}' AS v"

            @sql.check(conn_id='postgres_conn')
            def chk_fn(val: str) -> str:
                return "SELECT '{{ val }}' AS v"

            xcom = cast('Any', up)
            args = (pos_fn(xcom), kw_fn(val=xcom), chk_fn(val=xcom))

        for arg in args:
            assert 'upstream' in _op(arg).upstream_task_ids

        for arg in args:
            op = _op(arg)
            op.execute(_runtime_context(op, XCOM_VALUE))
            assert op.sql == f"SELECT '{XCOM_VALUE}' AS v"


class TestMappedExecution:
    """Every mapped slice renders and executes independently."""

    def test_expand_and_partial_expand_execute_per_slice(
        self, stub_execute: None
    ) -> None:
        calls: list[str] = []

        with DAG('mapped', schedule=None, start_date=START):

            @sql.append(output_table=DST, source_conn='postgres_conn')
            def app(val: str, tag: str = 't') -> str:
                calls.append(val)
                return "SELECT '{{ val }}' AS v, '{{ tag }}' AS tag"

            @sql.merge(
                output_table=DST, conflict_columns=['id'], source_conn='postgres_conn'
            )
            def mrg(val: str) -> str:
                calls.append(f'merge-{val}')
                return "SELECT '{{ val }}' AS v"

            @sql.check(conn_id='postgres_conn')
            def chk(val: str) -> str:
                calls.append(f'check-{val}')
                return "SELECT '{{ val }}' AS v"

            @sql.dataframe(source_conn='postgres_conn')
            def daf(val: str) -> str:
                calls.append(f'dataframe-{val}')
                return "SELECT '{{ val }}' AS v"

            plain = app.expand(val=['a', 'b'])
            partial = app.partial(tag='p').expand(val=['c'])
            merges = mrg.expand(val=['a', 'b'])
            checks = chk.expand(val=['a'])
            frames = daf.expand(val=['a'])

        check_sql = "SELECT 'a' AS v"
        slices = [
            (plain, 'a', "SELECT 'a' AS v, 't' AS tag", "SELECT 'a' AS v, 't' AS tag"),
            (plain, 'b', "SELECT 'b' AS v, 't' AS tag", "SELECT 'b' AS v, 't' AS tag"),
            (
                partial,
                'c',
                "SELECT 'c' AS v, 'p' AS tag",
                "SELECT 'c' AS v, 'p' AS tag",
            ),
            (merges, 'b', "SELECT 'b' AS v", "SELECT 'b' AS v"),
            (frames, 'a', "SELECT 'a' AS v", "SELECT 'a' AS v"),
            (checks, 'a', check_sql, None),
        ]
        for arg, value, expected, returned in slices:
            op = _op(arg).unmap({'op_kwargs': {'val': value}})
            op.render_template_fields({})
            assert op.execute({}) == returned
            assert op.sql == expected

        assert calls == ['a', 'b', 'c', 'merge-b', 'dataframe-a', 'check-a']


class TestCheckFailures:
    """@sql.check failures surface on the Postgres and BigQuery backend paths."""

    @pytest.fixture(autouse=True)
    def _backends(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        self.pg_conn = FakePGConn()
        self.bq_hook = FakeBigQueryHook()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda op: FakePostgresHook(op.conn_id, self.pg_conn),
        )
        monkeypatch.setattr(BigQueryBackend, '_get_hook', lambda op: self.bq_hook)

    def test_postgres_zero_rows_and_falsy_cell(self) -> None:
        @sql.check(conn_id='postgres_conn', statement_timeout='1s')
        def pg_zero() -> str:
            return 'SELECT 1 WHERE false'

        @sql.check(conn_id='postgres_conn', statement_timeout='1s')
        def pg_falsy() -> str:
            return 'SELECT 1 WHERE 1 = 0'

        with pytest.raises(AirflowException, match='zero rows'):
            _op(pg_zero()).execute({})

        columns = [SimpleNamespace(name='ok')]
        self.pg_conn.query_handler = lambda sql, params: {
            'description': columns,
            'rows': [(False,)],
        }
        with pytest.raises(AirflowException, match='Test failed'):
            _op(pg_falsy()).execute({})

        op = _op(pg_falsy())
        self.pg_conn.query_handler = lambda sql, params: {
            'description': columns,
            'rows': [(True,)],
        }
        op.execute({})
        assert [result.success for result in op.check_results] == [True]

    def test_bigquery_zero_rows_and_falsy_cell(self) -> None:
        @sql.check(conn_id='bigquery_conn')
        def bq_check() -> str:
            return 'SELECT COUNT(*) > 0 FROM ds.dst'

        self.bq_hook.client.default_rows = []
        with pytest.raises(AirflowException, match='zero rows'):
            _op(bq_check()).execute({})

        self.bq_hook.client.default_rows = [(False,)]
        with pytest.raises(AirflowException, match='Test failed'):
            _op(bq_check()).execute({})

        self.bq_hook.client.default_rows = [(True,)]
        _op(bq_check()).execute({})

    def test_check_sql_file_query_params_task_id_retries_inlets(
        self, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / 'chk.sql'
        sql_file.write_text(
            'SELECT COUNT(*) > 0 FROM {{ source_table }}', encoding='utf-8'
        )

        @sql.check(
            conn_id='postgres_conn',
            sql_file=str(sql_file),
            source_table=SRC,
            query_params={'region': '{{ ds }}'},
            retries=4,
        )
        def file_check() -> None:
            raise AssertionError('must not be invoked')

        op = _op(file_check())
        assert isinstance(op, SQLCheckOperator)
        assert op.task_id == 'file_check'
        assert op.retries == 4
        assert op.inlets == [SRC.as_asset()]
        assert op.query_params == {'region': '{{ ds }}'}

        self.bq_hook.client.default_rows = [(True,)]
        op.render_template_fields({'ds': '2026-01-15', 'params': {}})
        assert op.parameters == {'region': '2026-01-15'}
        assert op.inspect_static().sql_status == 'file'


class TestDecoratorOperatorParity:
    """A decorated task must equal the equivalent hand-written operator."""

    def test_sql_files_query_params_dry_run_inlets_outlets_retries(
        self, tmp_path: Path, stub_execute: None
    ) -> None:
        sql_file = tmp_path / 'parity.sql'
        sql_file.write_text(FILE_BODY, encoding='utf-8')

        @sql.append(
            output_table=DST,
            source_conn='postgres_conn',
            source_table=SRC,
            sql_file=str(sql_file),
            query_params={'as_of': '{{ ds }}'},
            dry_run=True,
            retries=4,
        )
        def dec_file(region: str = 'latam', run_date: str = '2026-01-10') -> None:
            raise AssertionError('must not be invoked')

        dec_op = _op(dec_file())
        direct_op = SQLAppendOperator(
            task_id='direct_file',
            sql_file=str(sql_file),
            sql_search_dirs=[str(tmp_path)],
            output_table=DST,
            source_conn='postgres_conn',
            source_table=SRC,
            query_params={'as_of': '{{ ds }}'},
            dry_run_flag=True,
            retries=4,
            template_vars={'region': 'latam', 'run_date': '2026-01-10'},
        )

        dec_provider = cast('SQLFileSource', dec_op.definition.provider)
        dir_provider = cast('SQLFileSource', direct_op.definition.provider)
        assert dec_provider.file_path == dir_provider.file_path
        assert dec_provider.append_sql_suffix is dir_provider.append_sql_suffix is True
        assert inspect_static(dec_op) == direct_op.definition.inspect_static()
        assert dec_op.query_params == direct_op.query_params
        assert dec_op.is_dry_run is direct_op.is_dry_run is True
        assert dec_op.retries == direct_op.retries == 4
        assert dec_op.inlets == direct_op.inlets == [SRC.as_asset()]
        assert dec_op.outlets == direct_op.outlets == [DST.as_asset()]

        ctx: dict[str, Any] = {'ds': '2026-01-15', 'params': {}}
        direct_op.render_template_fields(ctx)
        dec_op.execute(ctx)
        assert dec_op.query_params == direct_op.query_params
        assert dec_op.sql == direct_op.sql
        assert dec_op.sql == "SELECT 'latam' AS region, '2026-01-10' AS run_date"

    def test_file_provider_and_bound_query_params_parity(
        self, tmp_path: Path, stub_execute: None
    ) -> None:
        sql_file = tmp_path / 'file_provider.sql'
        sql_file.write_text(FILE_BODY, encoding='utf-8')

        @sql.append(
            output_table=DST,
            source_conn='postgres_conn',
            query_params={'as_of': '{{ ds }}'},
        )
        def dec_file() -> File:
            return File(
                'file_provider.sql',
                variables={'region': 'latam', 'run_date': 'file'},
                base_path=tmp_path,
            )

        dec_op = _op(dec_file())
        direct_op = SQLAppendOperator(
            task_id='direct_provider',
            sql=File(
                'file_provider.sql',
                variables={'region': 'latam', 'run_date': 'file'},
                base_path=tmp_path,
            ),
            output_table=DST,
            source_conn='postgres_conn',
            query_params={'as_of': '{{ ds }}'},
            region='latam',
        )
        assert get_sql_definition(dec_op) is dec_op.definition
        assert isinstance(direct_op.definition.provider, SQLFileSource)

        ctx: dict[str, Any] = {'ds': '2026-01-15', 'params': {}}
        direct_op.render_template_fields(ctx)
        dec_op.execute(ctx)
        assert dec_op.sql == direct_op.sql
        assert dec_op.sql == "SELECT 'latam' AS region, 'file' AS run_date"

    def test_dependency_edges_retries_and_static_inspection(self) -> None:
        with DAG('parity_edges', schedule=None, start_date=START):

            @task
            def seed() -> str:
                return 'x'

            up = seed()

            @sql.append(
                output_table=DST,
                source_conn='postgres_conn',
                source_table=SRC,
                retries=2,
                query_params={'secret_col': 'hidden-value'},
            )
            def dep(val: str) -> str:
                return "SELECT '{{ val }}' AS v, '{{ secret_col }}' AS s"

            arg = dep(cast('Any', up))
            up >> arg

        op = _op(arg)
        direct_op = SQLAppendOperator(
            task_id='direct_edges',
            sql="SELECT '{{ val }}' AS v, '{{ secret_col }}' AS s",
            output_table=DST,
            source_conn='postgres_conn',
            source_table=SRC,
            retries=2,
            query_params={'secret_col': 'hidden-value'},
        )
        assert 'seed' in op.upstream_task_ids
        assert op.retries == direct_op.retries == 2
        assert op.inlets == direct_op.inlets == [SRC.as_asset()]
        assert op.outlets == direct_op.outlets == [DST.as_asset()]

        assert inspect_static(op).sql_status == 'unresolved'
        assert inspect_static(op).is_resolved is False
        assert direct_op.inspect_static().sql_status == 'static'
        assert direct_op.inspect_static().is_resolved is True

        payload = op.definition.to_dict()
        assert payload['parameter_names'] == ['secret_col']
        assert 'hidden-value' not in json.dumps(payload)
        assert 'task_id' not in payload
        assert 'retries' not in payload
        assert get_sql_definition(arg) is op.definition


class TestMultipleOutputsDefault:
    """Dict-returning decorators must not auto-unroll into many XComArgs."""

    def test_records_and_scalar_default_to_single_return_key(self) -> None:
        with DAG('multi_out', schedule=None, start_date=START):

            @sql.records(source_conn='postgres_conn')
            def rec() -> str:
                return 'SELECT 1 AS a'

            @sql.scalar(source_conn='postgres_conn')
            def sc() -> str:
                return 'SELECT 1'

            plain = rec()
            scalar_arg = sc()

        assert isinstance(plain, XComArg)
        assert isinstance(scalar_arg, XComArg)
        assert cast('Any', plain).key == 'return_value'
        assert cast('Any', scalar_arg).key == 'return_value'


class TestMappedParity:
    """Mapped decorators expose the same definition shape as mapped operators."""

    def test_expand_and_partial_expand_share_definition(self) -> None:
        with DAG('parity_mapped', schedule=None, start_date=START):

            @sql.merge(
                output_table=DST,
                conflict_columns=['id'],
                update_columns=['v'],
                source_conn='postgres_conn',
                query_params={'dt': '{{ ds }}'},
            )
            def mrg(val: str, tag: str = 't') -> str:
                return "SELECT '{{ val }}' AS v"

            plain = mrg.expand(val=['a', 'b'])
            partial = mrg.partial(tag='p').expand(val=['c'])

        for arg in (plain, partial):
            definition = get_sql_definition(arg)
            assert definition.operation == 'write'
            assert definition.output == DST
            assert definition.write_mode == modes.Merge(('id',), ('v',))
            assert definition.parameter_names == ('dt',)
            assert inspect_static(arg).sql_status == 'unresolved'

        first = _op(plain).unmap({'op_kwargs': {'val': 'a'}})
        third = _op(partial).unmap({'op_kwargs': {'val': 'c'}})
        assert first.op_kwargs == {'val': 'a'}
        assert third.op_kwargs == {'tag': 'p', 'val': 'c'}
        assert isinstance(first, SQLMergeOperator)
        assert first.definition.output == DST
