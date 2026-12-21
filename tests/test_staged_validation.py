"""Unit and Airflow 3 E2E tests for staged validation before publish (#88)."""

from __future__ import annotations

import builtins
import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal

import pytest
from airflow.sdk import Asset
from google.cloud import bigquery as bq

from airsql._assets import redact_secret_text
from airsql._extras import MissingExtraError
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.decorators import sql
from airsql.file import File
from airsql.modes import ConcurrentSnapshotReplaceError, Replace
from airsql.operators import SQLReplaceOperator
from airsql.planner.fingerprint import (
    ApprovalStatus,
    ExecutionPlanSpec,
    RunFreshnessIdentity,
    StaleApprovalError,
    create_approval_token,
    fingerprint_execution_plan,
)
from airsql.schema import SchemaContract, SchemaContractError
from airsql.staging import (
    AttemptStagingIdentity,
    StagedCheck,
    StagedCheckFailedError,
    StagedCheckTimeoutError,
    StagedValidationConfig,
    StagedValidationError,
    bind_check_sql_to_candidate,
    build_candidate_table,
    execute_staged_replace,
    post_publish_check,
    pre_publish_check,
    render_staged_check_sql,
)
from airsql.table import Table
from tests.conftest import FakeBQClient, FakeBQJob, FakePGConn, FakePostgresHook

if TYPE_CHECKING:
    from pathlib import Path


# ---------------------------------------------------------------------------
# Local fakes & helpers
# ---------------------------------------------------------------------------


class _FakeAccessor:
    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self.extra: dict[str, Any] = dict(initial or {})


class _OutletEvents:
    def __init__(self, assets: tuple[Asset, ...] = ()) -> None:
        self._accessors: dict[str, _FakeAccessor] = {
            asset.uri: _FakeAccessor() for asset in assets
        }

    def __getitem__(self, asset: object) -> _FakeAccessor:
        uri = asset.uri if isinstance(asset, Asset) else str(asset)
        return self._accessors[uri]

    def has_any_extra(self) -> bool:
        return any(acc.extra for acc in self._accessors.values())


class _FakeQueryCanceled(Exception):
    sqlstate = '57014'


class _CancelableBQJob(FakeBQJob):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.cancelled = False
        self.last_timeout: float | None = None

    def result(
        self, timeout: float | None = None, *, max_results: int | None = None
    ) -> Any:
        self.last_timeout = timeout
        return super().result(timeout=timeout, max_results=max_results)

    def cancel(self) -> None:
        self.cancelled = True


class _StagedBQClient(FakeBQClient):
    def __init__(self, project: str = 'test-project') -> None:
        super().__init__(project=project)
        self.copy_configs: list[Any] = []
        self.on_get_table: Any = None
        self.load_hook: Any = None

    def get_table(self, table_ref: Any) -> bq.Table:
        key = str(table_ref)
        if self.on_get_table is not None:
            self.on_get_table(key, self)
        return super().get_table(table_ref)

    def query(
        self,
        sql: str,
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
    ) -> FakeBQJob:
        _ = project
        self.queries.append((sql, job_config, location))
        if self.query_handler is not None:
            res = self.query_handler(sql, job_config, location, self)
            if isinstance(res, FakeBQJob):
                return res
        dest = getattr(job_config, 'destination', None)
        if dest is not None:
            dest_key = str(dest)
            tbl = bq.Table(dest_key, schema=self.default_schema or None)
            tbl._properties['numRows'] = str(len(self.default_rows))
            tbl._properties['etag'] = 'cand-etag-1'
            self.tables[dest_key] = tbl
            if self.load_hook is not None:
                self.load_hook(dest_key, self)
            return FakeBQJob(
                total_bytes_processed=1024,
                num_dml_affected_rows=len(self.default_rows),
            )
        return FakeBQJob(
            rows=self.default_rows,
            df=self.default_df,
            schema=self.default_schema,
        )

    def copy_table(
        self,
        sources: Any,
        destination: Any,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        self.copy_configs.append(job_config)
        return super().copy_table(
            sources, destination, job_config=job_config, location=location
        )


class _StagedBQHook:
    def __init__(self, client: _StagedBQClient) -> None:
        self.client = client
        self.project_id = client.project
        self.location = 'US'

    def get_client(
        self, project_id: str | None = None, location: str | None = None
    ) -> _StagedBQClient:
        _ = (project_id, location)
        return self.client


class _PGScenario:
    """Scriptable query handler for FakePGConn driving PostgresBackend."""

    def __init__(
        self,
        *,
        target_exists: bool = True,
        target_oid: int = 1001,
        oid_sequence: list[int] | None = None,
        lock_ok: bool = True,
        staged_rows: int = 3,
        columns: list[tuple[str, str]] | None = None,
        check_handler: Any = None,
    ) -> None:
        self.target_exists = target_exists
        self.target_oid = target_oid
        self.oid_sequence = list(oid_sequence or [])
        self.lock_ok = lock_ok
        self.staged_rows = staged_rows
        self.columns = columns or [('id', 'integer'), ('amount', 'numeric')]
        self.check_handler = check_handler
        self.temp_tables: set[str] = set()
        self.schema_tables: set[str] = set()
        self.oid_calls = 0

    def _next_oid(self) -> int:
        if self.oid_calls < len(self.oid_sequence):
            oid = self.oid_sequence[self.oid_calls]
        else:
            oid = self.target_oid
        self.oid_calls += 1
        return oid

    def _handle_meta(self, sql_text: str, params: Any) -> dict[str, Any] | None:
        result: dict[str, Any] | None = None
        if 'SELECT table_schema FROM information_schema.tables' in sql_text:
            tbl = params[0] if params else ''
            rows = [('pg_temp_3',)] if tbl in self.temp_tables else []
            result = {'rows': rows}
        elif 'SELECT EXISTS (SELECT 1 FROM information_schema.tables' in sql_text:
            exists = self.target_exists
            if params:
                schema_name, table_name = params
                if '_airsql_stg_' in table_name:
                    exists = f'{schema_name}.{table_name}' in self.schema_tables
            result = {'rows': [(exists,)]}
        elif 'SELECT c.oid, c.relkind FROM pg_class c' in sql_text:
            result = {'rows': [(self._next_oid(), 'r')]}
        elif (
            'SELECT column_name, data_type FROM information_schema.columns' in sql_text
        ):
            result = {'rows': list(self.columns)}
        elif 'SELECT pg_try_advisory_xact_lock' in sql_text:
            result = {'rows': [(self.lock_ok,)]}
        elif 'SELECT pg_advisory_xact_lock' in sql_text:
            result = {'rows': [(None,)]}
        return result

    def _handle_ddl_dml(self, sql_text: str) -> dict[str, Any] | None:
        if 'WHERE false' in sql_text:
            desc = [SimpleNamespace(name=name) for name, _ in self.columns]
            return {'description': desc, 'rows': []}
        if sql_text.startswith('CREATE TEMP TABLE '):
            name = sql_text.split('"')[1]
            self.temp_tables.add(name)
            return {'rowcount': self.staged_rows}
        if sql_text.startswith('CREATE TABLE '):
            parts = [p for p in sql_text.split('"') if p]
            if len(parts) >= 4:
                self.schema_tables.add(f'{parts[1]}.{parts[3]}')
            return {'rowcount': self.staged_rows}
        if sql_text.startswith(('INSERT INTO ', 'DELETE FROM ')):
            return {'rowcount': self.staged_rows}
        if sql_text.startswith((
            'TRUNCATE TABLE ',
            'ALTER TABLE ',
            'DROP TABLE ',
            'CREATE SCHEMA ',
            'SAVEPOINT ',
            'ROLLBACK TO SAVEPOINT ',
            'RELEASE SAVEPOINT ',
            'SELECT set_config(',
        )):
            return {'rowcount': 0}
        return None

    def __call__(self, sql_text: str, params: Any = None) -> dict[str, Any]:
        meta = self._handle_meta(sql_text, params)
        if meta is not None:
            return meta
        ddl = self._handle_ddl_dml(sql_text)
        if ddl is not None:
            return ddl
        if self.check_handler is not None:
            return self.check_handler(sql_text, params)
        return {'description': [SimpleNamespace(name='ok')], 'rows': [(True,)]}


def _make_pg_backend(
    monkeypatch: pytest.MonkeyPatch,
    scenario: _PGScenario,
    *,
    conn_id: str = 'postgres_conn',
) -> tuple[PostgresBackend, FakePGConn]:
    conn = FakePGConn(query_handler=scenario)
    bk = PostgresBackend(conn_id=conn_id)
    monkeypatch.setattr(bk, '_get_hook', lambda: FakePostgresHook(conn_id, conn))
    return bk, conn


def _make_bq_backend(
    monkeypatch: pytest.MonkeyPatch,
    client: _StagedBQClient,
    *,
    conn_id: str = 'bigquery_conn',
) -> BigQueryBackend:
    bk = BigQueryBackend(conn_id=conn_id, location='US')
    monkeypatch.setattr(bk, '_get_hook', lambda: _StagedBQHook(client))
    return bk


def _make_context(
    *,
    dag_id: str = 'dag_staged',
    run_id: str = 'run_1',
    task_id: str = 'load_orders',
    map_index: int = -1,
    try_number: int = 1,
    outlets: tuple[Asset, ...] = (),
    logical_date: str | None = None,
    data_interval_start: str | None = None,
    data_interval_end: str | None = None,
) -> tuple[Any, _OutletEvents]:
    oe = _OutletEvents(outlets)
    ti = SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
    )
    ctx: dict[str, Any] = {
        'dag_id': dag_id,
        'run_id': run_id,
        'task_id': task_id,
        'ti': ti,
        'task_instance': ti,
        'outlet_events': oe,
        'params': {},
    }
    if logical_date is not None:
        ctx['logical_date'] = logical_date
    if data_interval_start is not None:
        ctx['data_interval_start'] = data_interval_start
    if data_interval_end is not None:
        ctx['data_interval_end'] = data_interval_end
    return ctx, oe


def _block_sqlglot_rewriter(
    monkeypatch: pytest.MonkeyPatch,
    exc_factory: Any,
) -> None:
    real_import = builtins.__import__

    def _guarded_import(
        name: str,
        globals_: Any = None,
        locals_: Any = None,
        fromlist: tuple[str, ...] = (),
        level: int = 0,
    ) -> Any:
        if name == 'airsql.analysis._rewriter':
            raise exc_factory()
        return real_import(name, globals_, locals_, fromlist, level)

    monkeypatch.setattr(builtins, '__import__', _guarded_import)


def _sql_texts(conn: FakePGConn) -> list[str]:
    return [stmt for stmt, _ in conn.executed]


def _make_run_identity(
    *,
    dag_id: str = 'dag_staged',
    run_id: str = 'run_1',
    task_id: str = 'load_orders',
    map_index: int = -1,
    source_freshness: dict[str, str] | None = None,
) -> RunFreshnessIdentity:
    return RunFreshnessIdentity(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=map_index,
        source_freshness=source_freshness or {},
    )


def _plan_for(sql_text: str, target: Table, mode: Replace):
    return fingerprint_execution_plan(
        ExecutionPlanSpec(
            sql=sql_text,
            bindings={'target': str(target)},
            write_mode=mode,
        )
    )


# ---------------------------------------------------------------------------
# 1. Virtual-to-physical binding & pre-publication @sql.check
# ---------------------------------------------------------------------------


class TestVirtualToPhysicalBinding:
    @pytest.mark.parametrize(
        'mode_kind',
        ['sqlglot', 'import_error', 'missing_extra'],
    )
    @pytest.mark.parametrize(
        ('target_name', 'dialect', 'query', 'expected_cand_fragment'),
        [
            (
                'public.orders',
                'postgres',
                'SELECT COUNT(*) > 0 FROM public.orders',
                'pg_temp._airsql_stg_orders_',
            ),
            (
                'analytics.orders',
                'postgres',
                'SELECT COUNT(*) > 0 FROM analytics.orders',
                'pg_temp._airsql_stg_orders_',
            ),
            (
                'proj.ds.orders',
                'bigquery',
                'SELECT COUNT(*) > 0 FROM `proj.ds.orders`',
                'proj.ds._airsql_stg_orders_',
            ),
        ],
    )
    def test_rewrites_logical_target_across_sqlglot_and_fallback(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode_kind: str,
        target_name: str,
        dialect: Literal['postgres', 'bigquery'],
        query: str,
        expected_cand_fragment: str,
    ) -> None:
        if mode_kind == 'import_error':
            _block_sqlglot_rewriter(
                monkeypatch, lambda: ImportError('sqlglot unavailable')
            )
        elif mode_kind == 'missing_extra':
            _block_sqlglot_rewriter(
                monkeypatch,
                lambda: MissingExtraError(
                    package='sqlglot', extra='analysis', feature='rewrite'
                ),
            )

        conn_id = 'postgres_conn' if dialect == 'postgres' else 'bigquery_conn'
        target = Table(conn_id=conn_id, table_name=target_name, db_type=dialect)
        attempt = AttemptStagingIdentity(
            dag_id='d', run_id='r', task_id='t', nonce='abc'
        )
        candidate = build_candidate_table(
            target,
            attempt,
            dialect=dialect,
            strategy='in_place' if dialect == 'postgres' else 'bigquery_atomic',
        )
        rewritten, count = bind_check_sql_to_candidate(
            query, target=target, candidate=candidate, dialect=dialect
        )
        assert count == 1
        assert expected_cand_fragment in rewritten
        if dialect == 'postgres':
            assert 'public._airsql_stg_' not in rewritten

    @pytest.mark.parametrize('use_fallback', [False, True])
    def test_non_public_schema_and_unqualified_target_do_not_inject_public(
        self, monkeypatch: pytest.MonkeyPatch, use_fallback: bool
    ) -> None:
        if use_fallback:
            _block_sqlglot_rewriter(monkeypatch, lambda: ImportError('no sqlglot'))

        attempt = AttemptStagingIdentity(
            dag_id='d', run_id='r', task_id='t', nonce='n1'
        )
        analytics_target = Table(
            conn_id='postgres_conn', table_name='analytics.orders', db_type='postgres'
        )
        cand = build_candidate_table(
            analytics_target, attempt, dialect='postgres', strategy='in_place'
        )
        rewritten, count = bind_check_sql_to_candidate(
            'SELECT COUNT(*) > 0 FROM orders',
            target=analytics_target,
            candidate=cand,
            dialect='postgres',
        )
        assert count == 0
        assert '_airsql_stg_' not in rewritten
        assert 'public.' not in rewritten

        unqual_target = Table(
            conn_id='postgres_conn', table_name='orders', db_type='postgres'
        )
        cand_unqual = build_candidate_table(
            unqual_target, attempt, dialect='postgres', strategy='in_place'
        )
        rewritten_u, count_u = bind_check_sql_to_candidate(
            'SELECT COUNT(*) > 0 FROM orders',
            target=unqual_target,
            candidate=cand_unqual,
            dialect='postgres',
        )
        assert count_u == 1
        assert 'pg_temp._airsql_stg_orders_' in rewritten_u
        assert 'public.orders' not in rewritten_u

    @pytest.mark.parametrize('use_fallback', [False, True])
    def test_preserves_cte_shadowing_literals_dollar_quotes_comments_and_implicit_alias(
        self, monkeypatch: pytest.MonkeyPatch, use_fallback: bool
    ) -> None:
        if use_fallback:
            _block_sqlglot_rewriter(monkeypatch, lambda: ImportError('no sqlglot'))

        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        attempt = AttemptStagingIdentity(
            dag_id='d', run_id='r', task_id='t', nonce='n2'
        )
        cand = build_candidate_table(
            target, attempt, dialect='postgres', strategy='in_place'
        )
        query = 'WITH orders AS (SELECT 1 AS id) SELECT orders.id FROM orders'
        rewritten_cte, count_cte = bind_check_sql_to_candidate(
            query, target=target, candidate=cand, dialect='postgres'
        )
        assert count_cte == 0
        assert '_airsql_stg_' not in rewritten_cte

        pg_literals_sql = (
            "SELECT 'FROM public.orders' AS s, "
            '$$FROM public.orders$$ AS d, '
            'orders.id '
            '-- FROM public.orders\n'
            '/* FROM public.orders */\n'
            'FROM public.orders'
        )
        rewritten_pg, count_pg = bind_check_sql_to_candidate(
            pg_literals_sql, target=target, candidate=cand, dialect='postgres'
        )
        assert count_pg == 1
        assert "'FROM public.orders'" in rewritten_pg
        if use_fallback:
            assert '$$FROM public.orders$$' in rewritten_pg
        assert rewritten_pg.count('_airsql_stg_orders_') == 1
        assert 'pg_temp._airsql_stg_orders_' in rewritten_pg
        assert 'AS orders' in rewritten_pg or 'AS "orders"' in rewritten_pg

    def test_bigquery_hash_comment_not_rewritten_in_fallback(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _block_sqlglot_rewriter(monkeypatch, lambda: ImportError('no sqlglot'))
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        attempt = AttemptStagingIdentity(
            dag_id='d', run_id='r', task_id='t', nonce='bq1'
        )
        cand = build_candidate_table(
            target, attempt, dialect='bigquery', strategy='bigquery_atomic'
        )
        query = (
            '# FROM `proj.ds.orders`\n'
            'SELECT COUNT(*) > 0 FROM `proj.ds.orders` '
            'JOIN `proj.ds.customers` ON TRUE'
        )
        rewritten, count = bind_check_sql_to_candidate(
            query, target=target, candidate=cand, dialect='bigquery'
        )
        assert count == 1
        assert '# FROM `proj.ds.orders`' in rewritten
        assert '`proj.ds.customers`' in rewritten
        assert 'proj.ds._airsql_stg_orders_' in rewritten

    def test_render_check_variants_templates_callable_file_and_sql_file(
        self, tmp_path: Path
    ) -> None:
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        ref_tbl = Table(
            conn_id='postgres_conn', table_name='public.customers', db_type='postgres'
        )
        attempt = AttemptStagingIdentity(
            dag_id='d', run_id='r', task_id='t', nonce='n3'
        )
        cand = build_candidate_table(
            target, attempt, dialect='postgres', strategy='in_place'
        )
        cand_ref = f'pg_temp.{cand.table_name}'

        for tpl in (
            'SELECT COUNT(*) > 0 FROM {{ table }}',
            'SELECT COUNT(*) > 0 FROM {{ source_table }}',
            'SELECT COUNT(*) > 0 FROM {{ candidate }}',
        ):
            sql_out, _ = render_staged_check_sql(
                StagedCheck(name='tpl', sql=tpl),
                target=target,
                candidate=cand,
                dialect='postgres',
            )
            assert cand.table_name in sql_out

        # Callable taking (table)
        @sql.check(conn_id='postgres_conn')
        def chk_callable(table):
            return (
                f'SELECT COUNT(*) > 0 FROM {table} '  # noqa: S608
                f'JOIN {ref_tbl} ON TRUE'
            )

        out_call, _ = render_staged_check_sql(
            StagedCheck.from_check(chk_callable, phase='pre_publish'),
            target=target,
            candidate=cand,
            dialect='postgres',
        )
        assert cand.table_name in out_call
        assert 'public.customers' in out_call

        # Callable returning airsql.File
        chk_file_path = tmp_path / 'check_orders.sql'
        chk_file_path.write_text('SELECT COUNT(*) > 0 FROM {{ tbl }}', encoding='utf-8')

        @sql.check(conn_id='postgres_conn')
        def chk_returns_file(table):
            return File(
                str(chk_file_path),
                variables={'tbl': table},
                base_path=str(tmp_path),
            )

        out_ret_file, _ = render_staged_check_sql(
            StagedCheck.from_check(chk_returns_file, phase='pre_publish'),
            target=target,
            candidate=cand,
            dialect='postgres',
        )
        assert cand.table_name in out_ret_file

        # sql_file check
        direct_file = tmp_path / 'direct.sql'
        direct_file.write_text(
            'SELECT COUNT(*) > 0 FROM public.orders', encoding='utf-8'
        )
        out_sql_file, count_sf = render_staged_check_sql(
            StagedCheck(
                name='direct',
                sql_file=str(direct_file),
                sql_search_dirs=(str(tmp_path),),
            ),
            target=target,
            candidate=cand,
            dialect='postgres',
        )
        assert count_sf == 1
        assert cand_ref in out_sql_file

    def test_require_target_binding_and_mismatched_conn_id(self) -> None:
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        cand = build_candidate_table(
            target,
            AttemptStagingIdentity(dag_id='d', run_id='r', task_id='t', nonce='n4'),
            dialect='postgres',
            strategy='in_place',
        )
        bound, count = render_staged_check_sql(
            StagedCheck(
                name='bound',
                sql='SELECT COUNT(*) > 0 FROM public.orders',
                require_target_binding=True,
            ),
            target=target,
            candidate=cand,
            dialect='postgres',
        )
        assert count == 1
        assert cand.table_name in bound

        with pytest.raises(ValueError, match='did not reference target table'):
            render_staged_check_sql(
                StagedCheck(
                    name='unbound',
                    sql='SELECT COUNT(*) > 0 FROM public.other_table',
                    require_target_binding=True,
                ),
                target=target,
                candidate=cand,
                dialect='postgres',
            )

        with pytest.raises(ValueError, match='targets connection'):
            render_staged_check_sql(
                StagedCheck(
                    name='wrong_conn',
                    sql='SELECT true',
                    conn_id='other_conn',
                ),
                target=target,
                candidate=cand,
                dialect='postgres',
            )


# ---------------------------------------------------------------------------
# 2. Explicit post-publication checks
# ---------------------------------------------------------------------------


class TestPostPublishChecks:
    def test_mixing_phases_raises_value_error(self) -> None:
        chk = StagedCheck(name='c1', sql='SELECT true', phase='pre_publish')
        post = post_publish_check(sql='SELECT true', name='p1')
        pre = pre_publish_check(sql='SELECT true', name='pr1')

        with pytest.raises(ValueError, match='phase'):
            StagedValidationConfig(pre_publish_checks=(post,))
        with pytest.raises(ValueError, match='phase'):
            StagedValidationConfig(post_publish_checks=(pre,))
        with pytest.raises(ValueError, match='phase'):
            SQLReplaceOperator(
                task_id='t',
                sql='SELECT 1 AS id',
                output_table=Table(conn_id='postgres_conn', table_name='public.orders'),
                source_conn='postgres_conn',
                checks=[post],
            )
        with pytest.raises(ValueError, match='phase'):
            SQLReplaceOperator(
                task_id='t',
                sql='SELECT 1 AS id',
                output_table=Table(conn_id='postgres_conn', table_name='public.orders'),
                source_conn='postgres_conn',
                post_publish_checks=[chk],
            )

    def test_post_publish_runs_against_live_target_only_after_promotion(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        seen: list[tuple[str, str]] = []

        def _chk(sql_text: str, params: Any) -> dict[str, Any]:
            phase = 'pre' if '_airsql_stg_' in sql_text else 'post'
            seen.append((phase, sql_text))
            return {'description': [SimpleNamespace(name='ok')], 'rows': [(True,)]}

        bk, conn = _make_pg_backend(monkeypatch, _PGScenario(check_handler=_chk))
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql='SELECT id, amount FROM public.src',
            target=target,
            mode=Replace(reader_safe=True),
            config=StagedValidationConfig(
                pre_publish_checks=(
                    pre_publish_check(
                        name='pre_ok', sql='SELECT COUNT(*) > 0 FROM public.orders'
                    ),
                ),
                post_publish_checks=(
                    post_publish_check(
                        name='post_ok', sql='SELECT COUNT(*) > 0 FROM public.orders'
                    ),
                ),
            ),
        )
        assert res.promoted is True
        assert [p for p, _ in seen] == ['pre', 'post']
        assert '_airsql_stg_' not in seen[1][1]
        assert 'public.orders' in seen[1][1]
        # Verify INSERT into live target happened before post-publish check
        stmts = _sql_texts(conn)
        ins_idx = next(i for i, s in enumerate(stmts) if s.startswith('INSERT INTO '))
        post_idx = next(i for i, s in enumerate(stmts) if s == seen[1][1])
        assert ins_idx < post_idx

    @pytest.mark.parametrize(
        ('failure_kind', 'expected_exc'),
        [
            ('falsy', StagedCheckFailedError),
            ('timeout', StagedCheckTimeoutError),
            ('unexpected', StagedValidationError),
        ],
    )
    def test_post_publish_failure_sets_promoted_true_and_suppresses_outlets(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        failure_kind: str,
        expected_exc: type[StagedValidationError],
    ) -> None:
        def _chk(sql_text: str, params: Any) -> dict[str, Any]:
            if '_airsql_stg_' in sql_text:
                return {'description': [SimpleNamespace(name='ok')], 'rows': [(True,)]}
            if failure_kind == 'falsy':
                return {'description': [SimpleNamespace(name='ok')], 'rows': [(False,)]}
            if failure_kind == 'timeout':
                raise _FakeQueryCanceled('canceling statement due to statement timeout')
            raise RuntimeError('unexpected post error')

        bk, _ = _make_pg_backend(monkeypatch, _PGScenario(check_handler=_chk))
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        op = SQLReplaceOperator(
            task_id='load_orders',
            sql='SELECT id, amount FROM public.src',
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            post_publish_checks=[
                post_publish_check(
                    name='post_chk', sql='SELECT COUNT(*) > 0 FROM public.orders'
                )
            ],
        )
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        with pytest.raises(expected_exc) as exc_info:
            op.execute(ctx)

        err = exc_info.value
        assert err.phase == 'post_publish'
        assert err.promoted is True
        assert err.publish_result is not None
        assert err.publish_result.promoted is True
        assert op.last_staged_result is err.publish_result
        assert 'already promoted' in str(err)
        assert op.outlets == []
        assert not oe.has_any_extra()


# ---------------------------------------------------------------------------
# 3. Check failure & secret redaction
# ---------------------------------------------------------------------------


class TestCheckFailure:
    @pytest.mark.parametrize(
        'rows',
        [[], [(False,)], [(0,)], [(1, None)]],
    )
    def test_falsy_or_zero_rows_fail_before_touching_live_target(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        rows: list[tuple[Any, ...]],
    ) -> None:
        bk, conn = _make_pg_backend(
            monkeypatch,
            _PGScenario(
                check_handler=lambda s, p: {
                    'description': [SimpleNamespace(name='ok')],
                    'rows': rows,
                }
            ),
        )
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        op = SQLReplaceOperator(
            task_id='load_orders',
            sql='SELECT id, amount FROM public.src',
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            staging_schema='staging',
            checks=[
                pre_publish_check(
                    name='non_empty', sql='SELECT COUNT(*) > 0 FROM public.orders'
                )
            ],
        )
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        with pytest.raises(StagedCheckFailedError) as exc_info:
            op.execute(ctx)

        err = exc_info.value
        assert err.phase == 'pre_publish'
        assert err.promoted is False
        stmts = _sql_texts(conn)
        assert not any(
            s.startswith(('DELETE ', 'TRUNCATE ', 'INSERT ', 'ALTER TABLE '))
            for s in stmts
        )
        assert any('DROP TABLE IF EXISTS "staging"."_airsql_stg_' in s for s in stmts)
        assert op.outlets == []
        assert not oe.has_any_extra()

    def test_secret_redaction_in_error_message_and_to_dict(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        marker = 'super-sensitive-val-123'
        bk, _ = _make_pg_backend(
            monkeypatch,
            _PGScenario(
                check_handler=lambda s, p: {
                    'description': [SimpleNamespace(name='ok')],
                    'rows': [(False, f'password={marker}')],
                }
            ),
        )
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        with pytest.raises(StagedCheckFailedError) as exc_info:
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql='SELECT id, amount FROM public.src',
                target=target,
                mode=Replace(reader_safe=True),
                config=StagedValidationConfig(
                    pre_publish_checks=(
                        pre_publish_check(
                            name=f'chk token={marker}',
                            sql=f"SELECT false, 'api_key={marker}' FROM public.orders",  # noqa: S608
                        ),
                    ),
                ),
            )
        err = exc_info.value
        assert marker not in str(err)
        assert marker not in (err.sql_executed or '')
        for res in err.results:
            dumped = json.dumps(res.to_dict())
            assert marker not in dumped
        assert marker not in redact_secret_text(str(err))


# ---------------------------------------------------------------------------
# 4. Check timeout
# ---------------------------------------------------------------------------


class TestCheckTimeout:
    def test_pg_query_canceled_rolls_back_savepoint_and_suppresses_outlets(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        def _cancel(sql_text: str, params: Any) -> dict[str, Any]:
            raise _FakeQueryCanceled('canceling statement due to statement timeout')

        bk, conn = _make_pg_backend(monkeypatch, _PGScenario(check_handler=_cancel))
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )

        @sql.check(conn_id='postgres_conn', timeout_seconds=0.5)
        def slow_chk(table):
            return f'SELECT COUNT(*) > 0 FROM {table}'  # noqa: S608

        op = SQLReplaceOperator(
            task_id='load_orders',
            sql='SELECT id, amount FROM public.src',
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            replace_writer_lock='fail_fast',
            staging_schema='staging',
            checks=[slow_chk],
        )
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        with pytest.raises(StagedCheckTimeoutError) as exc_info:
            op.execute(ctx)

        err = exc_info.value
        assert err.phase == 'pre_publish'
        assert err.promoted is False
        stmts = _sql_texts(conn)
        assert any(s.startswith('SAVEPOINT _airsql_chk_') for s in stmts)
        assert any(s.startswith('ROLLBACK TO SAVEPOINT _airsql_chk_') for s in stmts)
        assert any(s.startswith('RELEASE SAVEPOINT _airsql_chk_') for s in stmts)
        assert any('DROP TABLE IF EXISTS "staging"."_airsql_stg_' in s for s in stmts)
        assert any("set_config('statement_timeout'" in s for s in stmts)
        assert not oe.has_any_extra()

    def test_bq_timeout_cancels_job_deletes_candidate_and_suppresses_outlets(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        client = _StagedBQClient(project='proj')
        target_tbl = bq.Table('proj.ds.orders')
        target_tbl._properties['etag'] = 'etag-v1'
        client.tables['proj.ds.orders'] = target_tbl
        timed_out_jobs: list[_CancelableBQJob] = []

        def _qh(sql_text: str, job_config: Any, location: str | None, cl: Any):
            if getattr(job_config, 'destination', None) is not None:
                return None
            job = _CancelableBQJob(error=TimeoutError('BigQuery check timed out'))
            timed_out_jobs.append(job)
            return job

        client.query_handler = _qh
        bk = _make_bq_backend(monkeypatch, client)
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        op = SQLReplaceOperator(
            task_id='load_bq',
            sql='SELECT 1 AS id',
            output_table=target,
            source_conn='bigquery_conn',
            validation_timeout=1.5,
            checks=[
                pre_publish_check(
                    name='slow_bq',
                    sql='SELECT COUNT(*) > 0 FROM `proj.ds.orders`',
                    timeout_seconds=0.8,
                )
            ],
        )
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        with pytest.raises(StagedCheckTimeoutError):
            op.execute(ctx)

        assert len(timed_out_jobs) == 1
        assert timed_out_jobs[0].cancelled is True
        assert timed_out_jobs[0].last_timeout == pytest.approx(0.8, rel=0.2)
        assert client.copies == []
        assert any('_airsql_stg_orders_' in d for d in client.deleted_tables)
        assert not oe.has_any_extra()

    def test_wall_clock_deadline_overrun_raises_timeout(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        def _slow_check(sql_text: str, params: Any) -> dict[str, Any]:
            time.sleep(0.06)
            return {'description': [SimpleNamespace(name='ok')], 'rows': [(True,)]}

        bk, conn = _make_pg_backend(monkeypatch, _PGScenario(check_handler=_slow_check))
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        with pytest.raises(StagedCheckTimeoutError) as exc_info:
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql='SELECT id, amount FROM public.src',
                target=target,
                mode=Replace(reader_safe=True),
                config=StagedValidationConfig(
                    validation_timeout=0.02,
                    staging_schema='staging',
                    pre_publish_checks=(
                        pre_publish_check(
                            name='overrun', sql='SELECT true FROM public.orders'
                        ),
                    ),
                ),
            )
        assert exc_info.value.promoted is False
        assert any(
            'DROP TABLE IF EXISTS "staging"."_airsql_stg_' in s
            for s in _sql_texts(conn)
        )


# ---------------------------------------------------------------------------
# 5. Attempt isolation & retry
# ---------------------------------------------------------------------------


class TestAttemptIsolationAndRetry:
    def test_distinct_identities_and_pg_identifier_length_limit(self) -> None:
        long_name = 'public.' + ('very_long_table_name_' * 8)
        target = Table(
            conn_id='postgres_conn', table_name=long_name, db_type='postgres'
        )
        names = set()
        for dag_id, run_id, task_id, map_index, try_number in (
            ('d', 'r1', 't1', -1, 1),
            ('d', 'r1', 't1', -1, 2),
            ('d', 'r2', 't1', -1, 1),
            ('d', 'r1', 't1', 0, 1),
            ('d', 'r1', 't2', -1, 1),
        ):
            ctx, _ = _make_context(
                dag_id=dag_id,
                run_id=run_id,
                task_id=task_id,
                map_index=map_index,
                try_number=try_number,
            )
            ident = AttemptStagingIdentity.from_context(ctx, nonce='fixed')
            cand = build_candidate_table(
                target, ident, dialect='postgres', strategy='in_place'
            )
            assert len(cand.table_name.encode('utf-8')) <= 63
            names.add(cand.table_name)
        assert len(names) == 5

    def test_retry_attempt_1_fails_attempt_2_promotes_and_publishes_target_asset(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        attempt_seen: list[str] = []

        def _chk(sql_text: str, params: Any) -> dict[str, Any]:
            attempt_seen.append(sql_text)
            ok = len(attempt_seen) >= 2
            return {'description': [SimpleNamespace(name='ok')], 'rows': [(ok,)]}

        bk, _ = _make_pg_backend(monkeypatch, _PGScenario(check_handler=_chk))
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        op1 = SQLReplaceOperator(
            task_id='load_orders',
            sql='SELECT id, amount FROM public.src',
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            staging_schema='staging',
            checks=[
                pre_publish_check(
                    name='quality', sql='SELECT COUNT(*) > 0 FROM public.orders'
                )
            ],
        )
        ctx1, oe1 = _make_context(try_number=1, outlets=(target.as_asset(),))
        with pytest.raises(StagedCheckFailedError):
            op1.execute(ctx1)
        assert not oe1.has_any_extra()

        op2 = SQLReplaceOperator(
            task_id='load_orders',
            sql='SELECT id, amount FROM public.src',
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            staging_schema='staging',
            checks=[
                pre_publish_check(
                    name='quality', sql='SELECT COUNT(*) > 0 FROM public.orders'
                )
            ],
        )
        ctx2, oe2 = _make_context(try_number=2, outlets=(target.as_asset(),))
        assert op2.execute(ctx2) == 'public.orders'
        assert op2.last_staged_result is not None
        assert op2.last_staged_result.promoted is True
        assert op2.last_staged_result.cleaned_up is True
        extra = oe2[target.as_asset()].extra
        assert extra['operation'] == 'staged_replace'
        assert extra['rows'] == 3
        assert attempt_seen[0] != attempt_seen[1]


# ---------------------------------------------------------------------------
# 6. Stale approval (#86)
# ---------------------------------------------------------------------------


class TestStaleApproval:
    @pytest.mark.parametrize('resolver_mode', ['token', 'hmac_1arg', 'hmac_2arg'])
    def test_valid_approval_tokens_promote(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        resolver_mode: str,
    ) -> None:
        bk, _ = _make_pg_backend(monkeypatch, _PGScenario())
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        mode = Replace(reader_safe=True)
        sql_text = 'SELECT id, amount FROM public.src'
        plan = _plan_for(sql_text, target, mode)
        ctx, _ = _make_context()
        run_id = _make_run_identity()
        secret_key = b'k-secret-approval' if resolver_mode != 'token' else None

        tok = create_approval_token(
            plan,
            approved_by='reviewer',
            run_identity=run_id,
            secret_key=secret_key,
        )
        if resolver_mode == 'token':
            token_input: Any = tok
        elif resolver_mode == 'hmac_1arg':
            token_input = lambda p: tok  # noqa: E731
        else:
            token_input = lambda p, c: tok  # noqa: E731

        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql=sql_text,
            target=target,
            mode=mode,
            context=ctx,
            config=StagedValidationConfig(
                approval_token=token_input,
                approval_secret_key=secret_key,
                plan_fingerprint=plan,
                require_approval_run_binding=True,
            ),
        )
        assert res.promoted is True
        assert res.approval_verification is not None
        assert res.approval_verification.valid is True

    @pytest.mark.parametrize(
        'case',
        [
            'stale_digest',
            'expired',
            'run_mismatch',
            'map_index_mismatch',
            'freshness_mismatch',
            'missing_run_binding',
            'invalid_hmac',
        ],
    )
    def test_invalid_approvals_raise_stale_approval_error_before_promotion(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        case: str,
    ) -> None:
        bk, conn = _make_pg_backend(monkeypatch, _PGScenario())
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        mode = Replace(reader_safe=True)
        sql_text = 'SELECT id, amount FROM public.src'
        plan = _plan_for(sql_text, target, mode)
        now = datetime(2026, 1, 10, 12, 0, tzinfo=UTC)
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        expected_key: bytes | None = None
        require_run = False

        if case == 'stale_digest':
            tok = create_approval_token(
                _plan_for('SELECT 999 AS id', target, mode),
                run_identity=_make_run_identity(),
            )
        elif case == 'expired':
            tok = create_approval_token(
                plan,
                issued_at=now - timedelta(hours=2),
                expires_at=now - timedelta(hours=1),
                run_identity=_make_run_identity(),
            )
        elif case == 'run_mismatch':
            tok = create_approval_token(
                plan, run_identity=_make_run_identity(run_id='old')
            )
        elif case == 'map_index_mismatch':
            tok = create_approval_token(
                plan, run_identity=_make_run_identity(map_index=3)
            )
        elif case == 'freshness_mismatch':
            tok = create_approval_token(
                plan,
                run_identity=_make_run_identity(
                    source_freshness={'public.src': '2026-01-01T00:00:00Z'}
                ),
            )
        elif case == 'missing_run_binding':
            empty_ctx: Any = {'params': {}}
            ctx = empty_ctx
            require_run = True
            tok = create_approval_token(plan)
        else:
            expected_key = b'expected-key'
            tok = create_approval_token(
                plan,
                run_identity=_make_run_identity(),
                secret_key=b'wrong-key',
            )

        op = SQLReplaceOperator(
            task_id='load_orders',
            sql=sql_text,
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            staged_validation=StagedValidationConfig(
                staging_schema='staging',
                approval_token=tok,
                approval_secret_key=expected_key,
                approval_now=now,
                plan_fingerprint=plan,
                require_approval_run_binding=require_run,
            ),
        )
        with pytest.raises(StaleApprovalError) as exc_info:
            op.execute(ctx)

        if case == 'missing_run_binding':
            assert exc_info.value.status == ApprovalStatus.RUN_MISMATCH
        stmts = _sql_texts(conn)
        assert not any(
            s.startswith(('DELETE ', 'TRUNCATE ', 'INSERT ', 'ALTER TABLE '))
            for s in stmts
        )
        assert any('DROP TABLE IF EXISTS "staging"."_airsql_stg_' in s for s in stmts)
        assert not oe.has_any_extra()


# ---------------------------------------------------------------------------
# 7. Concurrent publication
# ---------------------------------------------------------------------------


class TestConcurrentPublication:
    def test_pg_fail_fast_lock_busy_raises_concurrent_error(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        bk, conn = _make_pg_backend(monkeypatch, _PGScenario(lock_ok=False))
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        op = SQLReplaceOperator(
            task_id='load_orders',
            sql='SELECT id, amount FROM public.src',
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            replace_writer_lock='fail_fast',
            checks=[pre_publish_check(name='ok', sql='SELECT true FROM public.orders')],
        )
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        with pytest.raises(ConcurrentSnapshotReplaceError):
            op.execute(ctx)

        assert not any(
            s.startswith(('DELETE ', 'TRUNCATE ', 'INSERT ')) for s in _sql_texts(conn)
        )
        assert not oe.has_any_extra()

    def test_pg_oid_change_between_snapshot_and_promote_raises(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        scenario = _PGScenario(target_oid=2002, oid_sequence=[1001])
        bk, conn = _make_pg_backend(monkeypatch, scenario)
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        op = SQLReplaceOperator(
            task_id='load_orders',
            sql='SELECT id, amount FROM public.src',
            output_table=target,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            staging_schema='staging',
            checks=[pre_publish_check(name='ok', sql='SELECT true FROM public.orders')],
        )
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        with pytest.raises(ConcurrentSnapshotReplaceError, match='OID changed'):
            op.execute(ctx)

        stmts = _sql_texts(conn)
        assert not any(s.startswith(('DELETE ', 'INSERT ')) for s in stmts)
        assert any('DROP TABLE IF EXISTS "staging"."_airsql_stg_' in s for s in stmts)
        assert not oe.has_any_extra()

    @pytest.mark.parametrize(
        'mutation',
        ['etag', 'modified', 'created', 'dropped'],
    )
    def test_bq_concurrent_target_mutation_raises_and_cleans_candidate(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        mutation: str,
    ) -> None:
        client = _StagedBQClient(project='proj')
        client.default_rows = [(True,)]
        tbl = bq.Table('proj.ds.orders')
        tbl._properties['etag'] = 'etag-1'
        tbl._properties['lastModifiedTime'] = '1700000000000'
        tbl._properties['creationTime'] = '1690000000000'
        client.tables['proj.ds.orders'] = tbl

        def _mutate(_cand_key: str, cl: _StagedBQClient) -> None:
            if mutation == 'dropped':
                cl.tables.pop('proj.ds.orders', None)
            elif mutation == 'etag':
                cl.tables['proj.ds.orders']._properties['etag'] = 'etag-2'
            elif mutation == 'modified':
                cl.tables['proj.ds.orders']._properties['lastModifiedTime'] = (
                    '1700000099999'
                )
            else:
                cl.tables['proj.ds.orders']._properties['creationTime'] = (
                    '1690000099999'
                )

        client.load_hook = _mutate
        bk = _make_bq_backend(monkeypatch, client)
        monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: bk)
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        op = SQLReplaceOperator(
            task_id='load_bq',
            sql='SELECT 1 AS id',
            output_table=target,
            source_conn='bigquery_conn',
            checks=[
                pre_publish_check(name='ok', sql='SELECT true FROM `proj.ds.orders`')
            ],
        )
        ctx, oe = _make_context(outlets=(target.as_asset(),))
        with pytest.raises(ConcurrentSnapshotReplaceError):
            op.execute(ctx)

        assert client.copies == []
        assert any('_airsql_stg_orders_' in d for d in client.deleted_tables)
        assert not oe.has_any_extra()


# ---------------------------------------------------------------------------
# 8. PostgreSQL stable relation identity & strategies
# ---------------------------------------------------------------------------


class TestPostgresStableRelationIdentity:
    @pytest.mark.parametrize('strategy', ['auto', 'in_place'])
    def test_in_place_reader_safe_never_renames_or_drops_target(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        strategy: Literal['auto', 'in_place'],
    ) -> None:
        bk, conn = _make_pg_backend(monkeypatch, _PGScenario())
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql='SELECT id, amount FROM public.src',
            target=target,
            mode=Replace(reader_safe=True),
            config=StagedValidationConfig(publication_strategy=strategy),
        )
        assert res.strategy == 'in_place'
        assert res.promoted is True
        stmts = _sql_texts(conn)
        assert not any('RENAME' in s for s in stmts)
        assert not any('DROP TABLE' in s and 'public"."orders' in s for s in stmts)
        assert any(s.startswith('DELETE FROM "public"."orders"') for s in stmts)
        assert any(s.startswith('INSERT INTO "public"."orders"') for s in stmts)
        assert any('pg_advisory_xact_lock' in s for s in stmts)

    def test_in_place_truncate_uses_truncate_and_insert_under_advisory_lock(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        bk, conn = _make_pg_backend(monkeypatch, _PGScenario())
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql='SELECT id, amount FROM public.src',
            target=target,
            mode=Replace(truncate=True),
            config=StagedValidationConfig(publication_strategy='auto'),
        )
        assert res.strategy == 'in_place'
        stmts = _sql_texts(conn)
        assert any('pg_advisory_xact_lock' in s for s in stmts)
        assert any('TRUNCATE TABLE "public"."orders"' in s for s in stmts)
        assert any(s.startswith('INSERT INTO "public"."orders"') for s in stmts)
        assert not any('RENAME' in s for s in stmts)

    @pytest.mark.parametrize(
        'mode',
        [Replace(reader_safe=True), Replace(truncate=True)],
    )
    def test_swap_rejects_reader_safe_or_truncate(
        self, monkeypatch: pytest.MonkeyPatch, mode: Replace
    ) -> None:
        bk, _ = _make_pg_backend(monkeypatch, _PGScenario())
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        with pytest.raises(ValueError, match="publication_strategy='swap'"):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql='SELECT id, amount FROM public.src',
                target=target,
                mode=mode,
                config=StagedValidationConfig(publication_strategy='swap'),
            )

    def test_explicit_swap_renames_drops_backup_without_cascade_and_no_project(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        bk, conn = _make_pg_backend(monkeypatch, _PGScenario())
        project_flags: list[bool] = []
        orig_materialize = bk.materialize_staged_candidate

        def _spy_materialize(*args: Any, **kwargs: Any):
            project_flags.append(bool(kwargs.get('project_to_target', True)))
            return orig_materialize(*args, **kwargs)

        monkeypatch.setattr(bk, 'materialize_staged_candidate', _spy_materialize)
        target = Table(
            conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
        )
        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql='SELECT id, amount FROM public.src',
            target=target,
            mode=Replace(),
            config=StagedValidationConfig(publication_strategy='swap'),
        )
        assert res.strategy == 'swap'
        assert res.promoted is True
        assert res.cleaned_up is True
        assert project_flags == [False]
        stmts = _sql_texts(conn)
        assert sum('ALTER TABLE ' in s and 'RENAME TO' in s for s in stmts) == 2
        bak_drops = [
            s for s in stmts if s.startswith('DROP TABLE ') and '_airsql_bak_' in s
        ]
        assert len(bak_drops) == 1
        assert 'CASCADE' not in bak_drops[0]
        assert not any(
            'DROP TABLE IF EXISTS' in s and '_airsql_stg_' in s for s in stmts
        )


# ---------------------------------------------------------------------------
# 9. BigQuery candidate-to-target promotion & schema contracts
# ---------------------------------------------------------------------------


class TestBigQueryStagedPromotion:
    def test_preserves_table_options_validates_approves_copies_and_cleans_candidate(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        client = _StagedBQClient(project='proj')
        client.default_rows = [(True,)]
        tgt_tbl = bq.Table(
            'proj.ds.orders',
            schema=[bq.SchemaField('id', 'INT64')],
        )
        tgt_tbl._properties['etag'] = 'etag-ok'
        client.tables['proj.ds.orders'] = tgt_tbl
        bk = _make_bq_backend(monkeypatch, client)
        captured_candidates: list[Table] = []
        orig_materialize = bk.materialize_staged_candidate

        def _spy_materialize(
            sql_text: str, candidate: Table, *args: Any, **kwargs: Any
        ) -> tuple[int, int | None, tuple[str, ...]]:
            captured_candidates.append(candidate)
            return orig_materialize(sql_text, candidate, *args, **kwargs)

        monkeypatch.setattr(bk, 'materialize_staged_candidate', _spy_materialize)

        target = Table(
            conn_id='bigquery_conn',
            table_name='proj.ds.orders',
            location='EU',
            partition_by='event_date',
            partition_type='DAY',
            cluster_by=['user_id'],
            schema_fields=[
                {'name': 'id', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'event_date', 'type': 'DATE', 'mode': 'REQUIRED'},
            ],
            db_type='bigquery',
        )
        mode = Replace()
        sql_text = 'SELECT id, event_date FROM `proj.ds.src`'
        plan = _plan_for(sql_text, target, mode)
        tok = create_approval_token(plan, approved_by='alice')

        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql=sql_text,
            target=target,
            mode=mode,
            config=StagedValidationConfig(
                staging_dataset='staging_ds',
                approval_token=tok,
                plan_fingerprint=plan,
                pre_publish_checks=(
                    pre_publish_check(
                        name='non_empty',
                        sql='SELECT COUNT(*) > 0 FROM `proj.ds.orders`',
                    ),
                ),
            ),
        )
        assert res.promoted is True
        assert res.cleaned_up is True
        assert res.strategy == 'bigquery_atomic'

        # Materialize job preserved partitioning, clustering, and location
        mat_sql, mat_cfg, mat_loc = client.queries[0]
        assert 'proj.ds.src' in mat_sql
        assert 'proj.staging_ds._airsql_stg_orders_' in str(mat_cfg.destination)
        assert mat_cfg.time_partitioning.field == 'event_date'
        assert mat_cfg.time_partitioning.type_ == 'DAY'
        assert mat_cfg.clustering_fields == ['user_id']
        assert mat_loc == 'EU'
        # QueryJobConfig takes partition/cluster/loc; candidate keeps schema_fields.
        assert len(captured_candidates) == 1
        assert captured_candidates[0].schema_fields == target.schema_fields

        # Check ran against candidate, not target
        chk_sql = client.queries[1][0]
        assert 'proj.staging_ds._airsql_stg_orders_' in chk_sql

        # Atomic copy used WRITE_TRUNCATE and candidate was deleted
        assert len(client.copies) == 1
        src_c, dst_c, _, _ = client.copies[0]
        assert 'proj.staging_ds._airsql_stg_orders_' in src_c
        assert dst_c == 'proj.ds.orders'
        assert client.copy_configs[0].write_disposition == 'WRITE_TRUNCATE'
        assert any(
            'proj.staging_ds._airsql_stg_orders_' in d for d in client.deleted_tables
        )

    def test_allow_empty_snapshot_false_rejects_empty_candidate(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        client = _StagedBQClient(project='proj')
        client.default_rows = []
        client.tables['proj.ds.orders'] = bq.Table('proj.ds.orders')
        bk = _make_bq_backend(monkeypatch, client)
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql='SELECT 1 AS id WHERE FALSE',
                target=target,
                mode=Replace(allow_empty_snapshot=False),
                config=StagedValidationConfig(allow_empty_snapshot=False),
            )
        assert client.copies == []
        assert any('_airsql_stg_orders_' in d for d in client.deleted_tables)

    @pytest.mark.parametrize(
        ('contract', 'src_schema'),
        [
            (
                SchemaContract.evolve(),
                [
                    bq.SchemaField('id', 'INT64'),
                    bq.SchemaField('extra_col', 'STRING'),
                ],
            ),
            (
                SchemaContract.strict(),
                [
                    bq.SchemaField('id', 'STRING'),
                ],
            ),
        ],
    )
    def test_schema_contract_forbids_target_ddl_and_incompatible_diffs(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        contract: SchemaContract,
        src_schema: list[bq.SchemaField],
    ) -> None:
        client = _StagedBQClient(project='proj')
        client.tables['proj.ds.orders'] = bq.Table(
            'proj.ds.orders',
            schema=[bq.SchemaField('id', 'INT64')],
        )
        client.default_schema = src_schema
        bk = _make_bq_backend(monkeypatch, client)
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        with pytest.raises(SchemaContractError):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql='SELECT id FROM `proj.ds.src`',
                target=target,
                mode=Replace(),
                config=StagedValidationConfig(),
                schema_contract=contract,
            )
        assert client.copies == []
        assert not any(
            getattr(cfg, 'destination', None) is not None
            for _, cfg, _ in client.queries
        )


# ---------------------------------------------------------------------------
# 10. Real Airflow 3 producer/consumer DAG E2E subprocess test
# ---------------------------------------------------------------------------

_E2E_DAG_TEMPLATE = """
import json
from pathlib import Path
from airflow.sdk import DAG
from airsql.decorators import sql
from airsql.modes import Replace
from airsql.planner.fingerprint import (
    ExecutionPlanSpec,
    create_approval_token,
    fingerprint_execution_plan,
)
from airsql.staging import StagedValidationConfig, pre_publish_check
from airsql.table import Table
import airsql.operators as ops_mod

MARKER_DIR = Path(__MARKER_DIR__)

class _StubStagedE2EBackend:
    dialect = 'postgres'

    def capture_target_snapshot(self, target):
        return {'exists': True, 'oid': 42, 'relkind': 'r'}

    def materialize_staged_candidate(self, sql_text, candidate, **kw):
        return 9, ['id'], ()

    def run_staged_check(self, check_sql, **kw):
        params = kw.get('params') or {}
        scenario = params['scenario']
        if scenario == 'reject':
            return [(False,)]
        if scenario == 'retry':
            marker = MARKER_DIR / 'retry_attempt1_failed'
            if not marker.exists():
                marker.write_text('1')
                return [(False,)]
            return [(True,)]
        if scenario == 'pass':
            return [(True,)]
        raise AssertionError(f'Unexpected E2E check scenario: {scenario!r}')

    def promote_staged_candidate(self, candidate, target, **kw):
        promo_file = MARKER_DIR / 'promotions.json'
        counts = (
            json.loads(promo_file.read_text(encoding='utf-8'))
            if promo_file.exists()
            else {}
        )
        key = target.table_name
        counts[key] = counts.get(key, 0) + 1
        promo_file.write_text(json.dumps(counts), encoding='utf-8')
        return kw.get('staged_rows', 9)

    def drop_table(self, target):
        return None

    def session(self):
        import contextlib
        return contextlib.nullcontext()

ops_mod.resolve_backend = lambda *a, **kw: _StubStagedE2EBackend()

# 1. Rejected pre-publish check
dst_rejected = Table(conn_id='pg_e2e', table_name='public.dst_rejected')
with DAG(dag_id='prod_rejected', schedule=None, is_paused_upon_creation=False):
    @sql.replace(
        output_table=dst_rejected,
        source_conn='pg_e2e',
        checks=[
            pre_publish_check(
                name='reject',
                sql='SELECT false FROM public.dst_rejected',
                query_params={'scenario': 'reject'},
            )
        ],
    )
    def t_rejected():
        return 'SELECT 1 AS id'
    t_rejected()

with DAG(dag_id='cons_rejected', schedule=[dst_rejected.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_rej'), source_conn='pg_e2e')
    def t_cons_rejected():
        return 'SELECT 1'
    t_cons_rejected()

# 2. Stale approval
dst_stale = Table(conn_id='pg_e2e', table_name='public.dst_stale')
stale_plan = fingerprint_execution_plan(
    ExecutionPlanSpec(sql='SELECT 999 AS id', bindings={'target': 'public.dst_stale'}, write_mode=Replace())
)
stale_token = create_approval_token(stale_plan, approved_by='alice')
with DAG(dag_id='prod_stale', schedule=None, is_paused_upon_creation=False):
    @sql.replace(
        output_table=dst_stale,
        source_conn='pg_e2e',
        staged_validation=StagedValidationConfig(
            approval_token=stale_token,
            plan_fingerprint=fingerprint_execution_plan(
                ExecutionPlanSpec(sql='SELECT 1 AS id', bindings={'target': 'public.dst_stale'}, write_mode=Replace())
            ),
        ),
    )
    def t_stale():
        return 'SELECT 1 AS id'
    t_stale()

with DAG(dag_id='cons_stale', schedule=[dst_stale.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_stale'), source_conn='pg_e2e')
    def t_cons_stale():
        return 'SELECT 1'
    t_cons_stale()

# 3. Retry: attempt 1 fails check, attempt 2 passes
dst_retry = Table(conn_id='pg_e2e', table_name='public.dst_retry')
with DAG(dag_id='prod_retry', schedule=None, is_paused_upon_creation=False):
    @sql.replace(
        output_table=dst_retry,
        source_conn='pg_e2e',
        checks=[
            pre_publish_check(
                name='retry_chk',
                sql='SELECT true FROM public.dst_retry',
                query_params={'scenario': 'retry'},
            )
        ],
    )
    def t_retry():
        return 'SELECT 1 AS id'
    t_retry()

with DAG(dag_id='cons_retry', schedule=[dst_retry.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_retry'), source_conn='pg_e2e')
    def t_cons_retry():
        return 'SELECT 1'
    t_cons_retry()

# 4. Successful staged validation + promotion
dst_ok = Table(conn_id='pg_e2e', table_name='public.dst_ok')
with DAG(dag_id='prod_ok', schedule=None, is_paused_upon_creation=False):
    @sql.replace(
        output_table=dst_ok,
        source_conn='pg_e2e',
        checks=[
            pre_publish_check(
                name='ok_chk',
                sql='SELECT true FROM public.dst_ok',
                query_params={'scenario': 'pass'},
            )
        ],
    )
    def t_ok():
        return 'SELECT 1 AS id'
    t_ok()

with DAG(dag_id='cons_ok', schedule=[dst_ok.as_asset()], is_paused_upon_creation=False):
    @sql.append(output_table=Table(conn_id='pg_e2e', table_name='public.sink_ok'), source_conn='pg_e2e')
    def t_cons_ok():
        return 'SELECT 1'
    t_cons_ok()
"""

_E2E_RUNNER_SCRIPT = """
import json
import sys
from pathlib import Path

dags_dir = Path(sys.argv[1])
marker_dir = Path(sys.argv[2])

from airflow.utils.db import initdb
initdb()
from airflow.dag_processing.bundles.manager import DagBundlesManager
DagBundlesManager().sync_bundles_to_db()
from airflow.dag_processing.dagbag import DagBag, sync_bag_to_db
from airflow.models.asset import AssetDagRunQueue, AssetEvent, AssetModel
from airflow.utils.session import create_session

bag = DagBag(dag_folder=str(dags_dir))
assert not bag.import_errors, bag.import_errors
with create_session() as sess:
    sync_bag_to_db(bag, bundle_name='dags-folder', bundle_version=None, session=sess)
    sess.commit()

def _snapshot():
    promo_file = marker_dir / 'promotions.json'
    promotions = (
        json.loads(promo_file.read_text(encoding='utf-8'))
        if promo_file.exists()
        else {}
    )
    with create_session() as sess:
        ev_rows = (
            sess.query(AssetEvent, AssetModel.uri)
            .join(AssetModel, AssetEvent.asset_id == AssetModel.id)
            .all()
        )
        q_rows = sess.query(AssetDagRunQueue).all()
        return {
            'events': [
                {
                    'uri': uri,
                    'extra': e.extra,
                    'source_dag_id': e.source_dag_id,
                    'source_task_id': e.source_task_id,
                }
                for e, uri in ev_rows
            ],
            'queues': [q.target_dag_id for q in q_rows],
            'promotions': promotions,
        }

dr_retry_1 = bag.dags['prod_retry'].test()
snap_after_retry_1 = _snapshot()

states = {
    'prod_rejected': str(bag.dags['prod_rejected'].test().state),
    'prod_stale': str(bag.dags['prod_stale'].test().state),
    'prod_retry_1': str(dr_retry_1.state),
    'prod_retry_2': str(bag.dags['prod_retry'].test().state),
    'prod_ok': str(bag.dags['prod_ok'].test().state),
}
final_snap = _snapshot()
print('__E2E_JSON__:' + json.dumps({
    'states': states,
    'after_retry_1': snap_after_retry_1,
    'final': final_snap,
}))
"""


class TestAirflow3StagedValidationE2E:
    """Real Airflow 3 producer/consumer DAG tests for staged validation."""

    def test_staged_validation_asset_events_and_consumer_queues(
        self, tmp_path: Path
    ) -> None:
        dags_dir = tmp_path / 'dags'
        dags_dir.mkdir()
        marker_dir = tmp_path / 'markers'
        marker_dir.mkdir()
        (dags_dir / 'staged_e2e_dags.py').write_text(
            _E2E_DAG_TEMPLATE.replace('__MARKER_DIR__', repr(str(marker_dir))),
            encoding='utf-8',
        )
        runner_file = tmp_path / 'run_staged_e2e.py'
        runner_file.write_text(_E2E_RUNNER_SCRIPT, encoding='utf-8')

        env = os.environ.copy()
        env.update({
            'AIRFLOW_HOME': str(tmp_path),
            'AIRFLOW__CORE__DAGS_FOLDER': str(dags_dir),
            'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': f'sqlite:///{tmp_path}/airflow.db',
            'AIRFLOW__CORE__LOAD_EXAMPLES': 'False',
            'AIRFLOW__CORE__UNIT_TEST_MODE': 'True',
        })
        proc = subprocess.run(  # noqa: S603
            [sys.executable, str(runner_file), str(dags_dir), str(marker_dir)],
            env=env,
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert proc.returncode == 0, f'Subprocess failed:\n{proc.stderr}\n{proc.stdout}'

        payload_line = next(
            (
                line.removeprefix('__E2E_JSON__:')
                for line in proc.stdout.splitlines()
                if line.startswith('__E2E_JSON__:')
            ),
            None,
        )
        assert payload_line is not None, f'Missing JSON output:\n{proc.stdout}'
        data = json.loads(payload_line)

        assert data['states'] == {
            'prod_rejected': 'failed',
            'prod_stale': 'failed',
            'prod_retry_1': 'failed',
            'prod_retry_2': 'success',
            'prod_ok': 'success',
        }
        assert data['after_retry_1']['events'] == []
        assert 'cons_retry' not in data['after_retry_1']['queues']
        assert data['after_retry_1']['promotions'].get('public.dst_retry', 0) == 0

        final_promotions = data['final']['promotions']
        assert final_promotions.get('public.dst_rejected', 0) == 0
        assert final_promotions.get('public.dst_stale', 0) == 0
        assert final_promotions.get('public.dst_retry', 0) == 1
        assert final_promotions.get('public.dst_ok', 0) == 1

        events_by_uri: dict[str, list[dict[str, Any]]] = {}
        for ev in data['final']['events']:
            assert '_airsql_stg_' not in ev['uri']
            events_by_uri.setdefault(ev['uri'], []).append(ev)
        queues = set(data['final']['queues'])

        assert 'airsql://database/pg_e2e/public.dst_rejected' not in events_by_uri
        assert 'cons_rejected' not in queues
        assert 'airsql://database/pg_e2e/public.dst_stale' not in events_by_uri
        assert 'cons_stale' not in queues

        for uri, consumer in (
            ('airsql://database/pg_e2e/public.dst_retry', 'cons_retry'),
            ('airsql://database/pg_e2e/public.dst_ok', 'cons_ok'),
        ):
            evs = events_by_uri[uri]
            assert len(evs) == 1
            extra = evs[0]['extra']
            assert extra['operation'] == 'staged_replace'
            assert extra['rows'] == 9
            assert isinstance(extra['duration'], (int, float))
            assert consumer in queues
