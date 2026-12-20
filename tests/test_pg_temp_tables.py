"""Unit tests for PostgreSQL temp-table audit fixes and schema-contract wiring."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest
from psycopg.sql import SQL
from pydantic import ValidationError

from airsql import modes
from airsql.backends.postgres import PostgresBackend
from airsql.schema import (
    CanonicalType,
    SchemaContract,
    SchemaContractError,
    SchemaSpec,
)
from airsql.table import Table
from tests.conftest import FakePGConn, FakePostgresHook


def _backend(
    monkeypatch: pytest.MonkeyPatch, query_handler: Any = None
) -> tuple[PostgresBackend, FakePGConn]:
    conn = FakePGConn(query_handler=query_handler)
    backend = PostgresBackend('postgres_default')
    monkeypatch.setattr(
        backend,
        '_get_hook',
        lambda: FakePostgresHook('postgres_default', conn),
    )
    return backend, conn


def _spec_rows(*cols: tuple[str, str, bool, bool]) -> list[tuple[Any, ...]]:
    return [
        (name, raw, nullable, default, None) for name, raw, nullable, default in cols
    ]


def _handler(
    *,
    exists: bool = True,
    session_schema: str | None = 'pg_temp_3',
    spec_rows: list[tuple[Any, ...]] | None = None,
    probe_cols: list[tuple[str, str]] | None = None,
    rowcount: int = 1,
    copy_rowcount: int = 1,
) -> Any:
    rows = (
        spec_rows
        if spec_rows is not None
        else _spec_rows(('id', 'integer', False, True))
    )
    probe = probe_cols if probe_cols is not None else [('id', 'integer')]

    def handler(sql: str, params: Any) -> dict[str, Any]:
        _ = params
        if 'information_schema.tables' in sql and 'pg_my_temp_schema()' in sql:
            result: dict[str, Any] = {
                'rows': [(session_schema,)] if exists and session_schema else []
            }
        elif 'information_schema.tables' in sql:
            result = {'rows': [(exists,)]}
        elif 'pg_attribute' in sql and 'format_type' in sql:
            result = {'rows': rows}
        elif 'AS _src WHERE false' in sql:
            result = {
                'description': [
                    SimpleNamespace(name=name, type_display=raw) for name, raw in probe
                ],
                'rows': [],
            }
        elif 'information_schema.columns' in sql:
            result = {'rows': [(row[0], row[1]) for row in rows]}
        elif 'COPY ' in sql:
            result = {'rowcount': copy_rowcount}
        else:
            result = {'rowcount': rowcount}
        return result

    return handler


class TestTempTableReferences:
    """Table SQL rendering and temp_schema validation."""

    def test_str_session_schema_regular_and_bigquery(self) -> None:
        session = Table(
            conn_id='pg',
            table_name='public.events',
            temporary=True,
            temporary_mode='session',
        )
        schema = Table(
            conn_id='pg',
            table_name='public.events',
            temporary=True,
            temporary_mode='schema',
            temp_schema='stage_tmp',
        )
        regular = Table(conn_id='pg', table_name='analytics.events')
        bq = Table(conn_id='bq', table_name='ds.events', project='proj')
        assert str(session) == 'events'
        assert str(schema) == 'stage_tmp.events'
        assert str(regular) == 'analytics.events'
        assert str(bq) == '`proj.ds.events`'
        assert session.effective_postgres_name() == (None, 'events')
        assert schema.effective_postgres_name() == ('stage_tmp', 'events')

    @pytest.mark.parametrize('bad', ['', '   ', ' padded', 'padded ', 'a.b'])
    def test_temp_schema_validation(self, bad: str) -> None:
        with pytest.raises(ValidationError):
            Table(
                conn_id='pg',
                table_name='events',
                temporary=True,
                temporary_mode='schema',
                temp_schema=bad,
            )


class TestSessionTracking:
    """backend.in_session lifecycle."""

    def test_in_session_transitions_and_rollback(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, conn = _backend(monkeypatch)
        assert backend.in_session is False
        with backend.session():
            assert backend.in_session is True
            with backend.session():
                assert backend.in_session is True
            assert backend.in_session is True
        assert backend.in_session is False
        assert conn.commits == 1

        with pytest.raises(RuntimeError, match='boom'), backend.session():
            raise RuntimeError('boom')
        assert backend.in_session is False
        assert conn.rollbacks == 1


class TestTruncateTable:
    """truncate_table across regular, schema-temp, and session-temp tables."""

    def test_regular_truncate_restart_identity(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, conn = _backend(monkeypatch)
        target = Table(conn_id='postgres_default', table_name='public.regular_tbl')
        backend.truncate_table(target)
        sql = conn.executed[-1][0]
        assert sql == 'TRUNCATE TABLE "public"."regular_tbl" RESTART IDENTITY'

        backend.truncate_table(target, restart_identity=False)
        assert conn.executed[-1][0] == 'TRUNCATE TABLE "public"."regular_tbl"'

    def test_schema_temp_truncate_uses_temp_schema(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, conn = _backend(monkeypatch)
        target = Table(
            conn_id='postgres_default',
            table_name='public.events',
            temporary=True,
            temporary_mode='schema',
            temp_schema='stage_tmp',
        )
        backend.truncate_table(target)
        assert (
            conn.executed[-1][0]
            == 'TRUNCATE TABLE "stage_tmp"."events" RESTART IDENTITY'
        )

    def test_session_temp_truncate_present_and_absent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(
            conn_id='postgres_default',
            table_name='public.events',
            temporary=True,
            temporary_mode='session',
        )
        backend, conn = _backend(
            monkeypatch, _handler(exists=True, session_schema='pg_temp_12')
        )
        backend.truncate_table(target)
        assert (
            conn.executed[-1][0]
            == 'TRUNCATE TABLE "pg_temp_12"."events" RESTART IDENTITY'
        )
        backend.truncate_table(target, restart_identity=False)
        assert conn.executed[-1][0] == 'TRUNCATE TABLE "pg_temp_12"."events"'

        absent_backend, absent_conn = _backend(
            monkeypatch, _handler(exists=False, session_schema=None)
        )
        with pytest.raises(
            ValueError, match='Session temporary table events does not exist'
        ):
            absent_backend.truncate_table(target)
        assert not any('TRUNCATE' in sql for sql, _ in absent_conn.executed)


class TestSessionTempWarning:
    """Warnings when writing session temp tables outside backend.session()."""

    def test_execute_sql_warns_outside_session_only_when_mutating(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        backend, _ = _backend(monkeypatch, _handler(exists=False, session_schema=None))
        target = Table(
            conn_id='postgres_default',
            table_name='events',
            temporary=True,
            temporary_mode='session',
        )
        with caplog.at_level(logging.WARNING):
            summary = backend.execute_sql_to_table(
                'SELECT 1 AS id', target, modes.Replace(), dry_run=True
            )
            assert summary.dry_run is True
            assert 'backend.session()' not in caplog.text

            backend.execute_sql_to_table('SELECT 1 AS id', target, modes.Replace())
            assert 'session-scoped TEMP' in caplog.text
            assert 'backend.session()' in caplog.text

        caplog.clear()
        with caplog.at_level(logging.WARNING), backend.session():
            backend.execute_sql_to_table('SELECT 1 AS id', target, modes.Replace())
        assert 'backend.session()' not in caplog.text

    def test_write_dataframe_warns_outside_session_only_when_mutating(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        backend, _ = _backend(
            monkeypatch, _handler(exists=False, session_schema='pg_temp_5')
        )
        target = Table(
            conn_id='postgres_default',
            table_name='df_events',
            temporary=True,
            temporary_mode='session',
        )
        df = pd.DataFrame({'id': [1]})
        with caplog.at_level(logging.WARNING):
            summary = backend.write_dataframe(df, target, modes.Replace(), dry_run=True)
            assert summary.dry_run is True
            assert 'backend.session()' not in caplog.text
            backend.write_dataframe(df, target, modes.Replace())
            assert 'backend.session()' in caplog.text

        caplog.clear()
        with caplog.at_level(logging.WARNING), backend.session():
            backend.write_dataframe(df, target, modes.Replace())
        assert 'backend.session()' not in caplog.text


class TestTempTableOperations:
    """SQL/identifier behavior of writes, drops, exists, and schema in both modes."""

    @pytest.mark.parametrize(
        ('mode', 'expected'),
        [
            (
                modes.Append(),
                'INSERT INTO "pg_temp_3"."events"',
            ),
            (
                modes.Replace(truncate=True),
                'TRUNCATE TABLE "pg_temp_3"."events" RESTART IDENTITY',
            ),
            (
                modes.DeleteInsert(where='id > 0'),
                'DELETE FROM "pg_temp_3"."events" WHERE id > 0',
            ),
        ],
    )
    def test_session_temp_existing_modes(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: modes.WriteMode,
        expected: str,
    ) -> None:
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                session_schema='pg_temp_3',
                spec_rows=_spec_rows(('id', 'integer', False, False)),
                probe_cols=[('id', 'integer')],
            ),
        )
        target = Table(
            conn_id='postgres_default',
            table_name='public.events',
            temporary=True,
            temporary_mode='session',
        )
        summary = backend.execute_sql_to_table(
            'SELECT 1 AS id',
            target,
            mode,
        )
        assert summary.rows_loaded == 1
        sqls = [sql for sql, _ in conn.executed]
        assert any(expected in sql for sql in sqls)
        assert any(sql.startswith('INSERT INTO "pg_temp_3"."events"') for sql in sqls)
        assert not any(sql.startswith('DROP TABLE') for sql in sqls)

    def test_session_temp_replace_drop_never_touches_public_namesake(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(
            conn_id='postgres_default',
            table_name='public.events',
            temporary=True,
            temporary_mode='session',
        )
        backend, conn = _backend(
            monkeypatch, _handler(exists=False, session_schema=None)
        )
        backend.execute_sql_to_table(
            'SELECT 1 AS id', target, modes.Replace(truncate=False)
        )
        assert not any('DROP TABLE' in sql for sql, _ in conn.executed)
        assert any('CREATE TEMP TABLE "events" AS' in sql for sql, _ in conn.executed)

    def test_session_temp_drop_exists_schema_and_spec(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(
            conn_id='postgres_default',
            table_name='public.events',
            temporary=True,
            temporary_mode='session',
        )
        rows = _spec_rows(
            ('id', 'integer', False, True),
            ('name', 'text', True, False),
        )
        backend, conn = _backend(
            monkeypatch,
            _handler(exists=True, session_schema='pg_temp_3', spec_rows=rows),
        )
        with backend.session():
            assert backend.table_exists(target) is True
            assert backend.get_table_schema(target) == {
                'id': 'integer',
                'name': 'text',
            }
            spec = backend.get_table_schema_spec(target)
            assert [c.name for c in spec.columns] == ['id', 'name']
            assert spec.columns[0].has_default is True
            backend.drop_table(target)
        assert any(
            sql == 'DROP TABLE IF EXISTS "pg_temp_3"."events"'
            for sql, _ in conn.executed
        )

    def test_schema_temp_write_modes_use_temp_schema(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(
            conn_id='postgres_default',
            table_name='public.events',
            temporary=True,
            temporary_mode='schema',
            temp_schema='stage_tmp',
        )
        spec = _spec_rows(
            ('id', 'integer', False, False),
            ('name', 'text', True, False),
        )
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=False,
                spec_rows=spec,
                probe_cols=[('id', 'integer'), ('name', 'text')],
            ),
        )
        backend.execute_sql_to_table(
            "SELECT 1 AS id, 'a' AS name", target, modes.Replace()
        )
        sqls = [sql for sql, _ in conn.executed]
        assert any('CREATE SCHEMA IF NOT EXISTS "stage_tmp"' in sql for sql in sqls)
        assert any('CREATE TABLE "stage_tmp"."events" AS' in sql for sql in sqls)

        existing_backend, existing_conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=spec,
                probe_cols=[('id', 'integer'), ('name', 'text')],
            ),
        )
        existing_backend.execute_sql_to_table(
            "SELECT 1 AS id, 'a' AS name", target, modes.Append()
        )
        existing_backend.execute_sql_to_table(
            "SELECT 1 AS id, 'a' AS name", target, modes.Replace(truncate=True)
        )
        existing_backend.truncate_table(target)
        existing_backend.execute_sql_to_table(
            "SELECT 1 AS id, 'a' AS name",
            target,
            modes.DeleteInsert(where='id > 0'),
        )
        existing_backend.drop_table(target)
        existing_backend.table_exists(target)
        existing_backend.get_table_schema(target)
        existing_backend.get_table_schema_spec(target)
        assert existing_backend.in_session is False
        sqls = [sql for sql, _ in existing_conn.executed]
        assert any(sql.startswith('INSERT INTO "stage_tmp"."events"') for sql in sqls)
        assert any(
            'TRUNCATE TABLE "stage_tmp"."events" RESTART IDENTITY' in sql
            for sql in sqls
        )
        assert any(
            'DELETE FROM "stage_tmp"."events" WHERE id > 0' in sql for sql in sqls
        )
        assert any(sql == 'DROP TABLE IF EXISTS "stage_tmp"."events"' for sql in sqls)
        assert any(
            params == ('events', 'stage_tmp')
            for sql, params in existing_conn.executed
            if 'pg_attribute' in sql and 'format_type' in sql
        )


class TestSchemaSpecExtraction:
    """get_table_schema_spec query behavior and legacy row compatibility."""

    def test_schema_spec_session_lookup_and_identity_defaults(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = _spec_rows(
            ('id', 'integer', False, True),
            ('name', 'character varying(20)', True, False),
        )
        backend, conn = _backend(monkeypatch, _handler(spec_rows=rows))
        target = Table(
            conn_id='postgres_default',
            table_name='events',
            temporary=True,
            temporary_mode='session',
        )
        spec = backend.get_table_schema_spec(target)
        assert isinstance(spec, SchemaSpec)
        assert spec.dialect == 'postgres'
        assert spec.columns[0].raw_type == 'integer'
        assert spec.columns[0].canonical_type is CanonicalType.INT32
        assert spec.columns[0].nullable is False
        assert spec.columns[0].has_default is True
        assert spec.columns[1].max_length == 20
        query, params = next(
            (sql, params)
            for sql, params in conn.executed
            if 'pg_attribute' in sql and 'format_type' in sql
        )
        assert 'pg_my_temp_schema()' in query
        assert params == ('events',)

    def test_schema_spec_schema_lookup_params_and_legacy_two_tuples(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        legacy = [('id', 'integer'), ('label', 'character varying(10)')]
        backend, conn = _backend(monkeypatch, _handler(spec_rows=legacy))
        target = Table(
            conn_id='postgres_default',
            table_name='public.events',
            temporary=True,
            temporary_mode='schema',
            temp_schema='stage_tmp',
        )
        spec = backend.get_table_schema_spec(target)
        assert [c.name for c in spec.columns] == ['id', 'label']
        assert spec.columns[0].nullable is True
        assert spec.columns[0].has_default is False
        assert spec.columns[1].max_length == 10
        query, params = next(
            (sql, params)
            for sql, params in conn.executed
            if 'pg_attribute' in sql and 'format_type' in sql
        )
        assert 'n.nspname = %s' in query
        assert params == ('events', 'stage_tmp')

    def test_schema_spec_empty_returns_empty_spec(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, _ = _backend(monkeypatch, _handler(spec_rows=[]))
        target = Table(conn_id='postgres_default', table_name='public.missing')
        spec = backend.get_table_schema_spec(target)
        assert spec.columns == ()
        assert spec.dialect == 'postgres'

    def test_probe_sql_schema_uses_pgresult_types_and_nullability(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _PGResult:
            def ftype(self, i: int) -> int:
                return 23 if i == 0 else 25

            def fmod(self, i: int) -> int:
                return -1

            def ftable(self, i: int) -> int:
                return 101 if i == 0 else 0

            def ftablecol(self, i: int) -> int:
                return 1 if i == 0 else 0

        class _Cursor:
            def __init__(self) -> None:
                self.pgresult: Any = _PGResult()
                self.description: Any = [
                    SimpleNamespace(name='id'),
                    SimpleNamespace(name='label'),
                ]
                self.executed: list[tuple[str, Any]] = []
                self._rows: list[tuple[Any, ...]] = []

            def execute(self, stmt: Any, params: Any = None) -> None:
                sql = stmt.as_string(None) if hasattr(stmt, 'as_string') else str(stmt)
                self.executed.append((sql, params))
                if 'format_type(t.oid' in sql:
                    self._rows = [('integer',), ('text',)]
                elif 'FROM unnest' in sql and 'attnotnull' in sql:
                    self._rows = [(101, 1, False)]
                else:
                    self._rows = []

            def fetchall(self) -> list[tuple[Any, ...]]:
                return list(self._rows)

        backend, _ = _backend(monkeypatch)
        cur = _Cursor()
        cur_any: Any = cur
        spec = backend._probe_sql_schema(
            cur_any, SQL("SELECT 1 AS id, 'x'::text AS label"), None
        )
        assert [c.name for c in spec.columns] == ['id', 'label']
        assert [c.raw_type for c in spec.columns] == ['integer', 'text']
        assert spec.columns[0].canonical_type is CanonicalType.INT32
        assert spec.columns[0].nullable is False
        assert spec.columns[1].nullable is None
        assert all(c.has_default is False for c in spec.columns)


class TestSqlSchemaContract:
    """Schema-contract enforcement in execute_sql_to_table."""

    def test_dry_run_reports_errors_without_mutation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=_spec_rows(('id', 'integer', False, False)),
                probe_cols=[('id', 'text')],
            ),
        )
        target = Table(conn_id='postgres_default', table_name='public.events')
        summary = backend.execute_sql_to_table(
            "SELECT 'abc' AS id",
            target,
            modes.Append(),
            dry_run=True,
            schema_contract=SchemaContract.strict(),
        )
        assert summary.dry_run is True
        assert summary.validation_errors
        sqls = [sql for sql, _ in conn.executed]
        assert any('EXPLAIN' in sql for sql in sqls)
        assert any('AS _src WHERE false' in sql for sql in sqls)
        assert not any(
            keyword in sql
            for sql in sqls
            for keyword in (
                'INSERT INTO',
                'ALTER TABLE',
                'DROP TABLE',
                'TRUNCATE TABLE',
                'DELETE FROM',
            )
        )
        assert conn.commits == 0

    def test_dry_run_session_temp_uses_savepoint_not_session_readonly(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(
            conn_id='postgres_default',
            table_name='events',
            temporary=True,
            temporary_mode='session',
        )
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                session_schema='pg_temp_3',
                spec_rows=_spec_rows(('id', 'integer', True, False)),
                probe_cols=[('id', 'integer')],
            ),
        )
        with backend.session():
            summary = backend.execute_sql_to_table(
                'SELECT 1 AS id',
                target,
                modes.Append(),
                dry_run=True,
                schema_contract=SchemaContract.strict(),
            )
            assert summary.validation_errors == ()
        sqls = [sql for sql, _ in conn.executed]
        assert any(sql.startswith('SAVEPOINT ') for sql in sqls)
        assert any('ROLLBACK TO SAVEPOINT' in sql for sql in sqls)
        assert any('RELEASE SAVEPOINT' in sql for sql in sqls)
        assert not any('SET LOCAL TRANSACTION READ ONLY' in sql for sql in sqls)

    def test_incompatible_change_leaves_destination_intact(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=_spec_rows(('id', 'boolean', False, False)),
                probe_cols=[('id', 'integer')],
            ),
        )
        with pytest.raises(SchemaContractError, match='Schema contract violated'):
            backend.execute_sql_to_table(
                'SELECT 1 AS id',
                target,
                modes.Replace(truncate=False),
                schema_contract=SchemaContract.strict(),
            )
        sqls = [sql for sql, _ in conn.executed]
        assert not any(
            keyword in sql
            for sql in sqls
            for keyword in (
                'DROP TABLE',
                'TRUNCATE TABLE',
                'ALTER TABLE',
                'DELETE FROM',
                'INSERT INTO',
            )
        )

    def test_evolve_adds_columns_projects_and_attaches_warnings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        rows = _spec_rows(('id', 'integer', False, False))
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=rows,
                probe_cols=[('id', 'integer'), ('extra', 'text')],
            ),
        )
        summary = backend.execute_sql_to_table(
            "SELECT 1 AS id, 'x' AS extra",
            target,
            modes.Append(),
            schema_contract=SchemaContract.evolve(),
        )
        assert summary.rows_loaded == 1
        assert summary.validation_warnings
        sqls = [sql for sql, _ in conn.executed]
        assert any(
            sql.startswith('ALTER TABLE "public"."events"')
            and 'ADD COLUMN IF NOT EXISTS "extra"' in sql
            for sql in sqls
        )
        insert = next(sql for sql in sqls if sql.startswith('INSERT INTO'))
        assert '"id", "extra"' in insert
        assert 'FROM (SELECT 1 AS id' in insert

    def test_ignored_extra_columns_dropped_and_cast_projection(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=_spec_rows(('id', 'bigint', False, False)),
                probe_cols=[('id', 'integer'), ('ignored', 'text')],
            ),
        )
        summary = backend.execute_sql_to_table(
            "SELECT 1 AS id, 'x' AS ignored",
            target,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.validation_warnings
        insert = next(sql for sql, _ in conn.executed if sql.startswith('INSERT INTO'))
        assert insert.startswith('INSERT INTO "public"."events" ("id") SELECT')
        assert 'CAST("id" AS bigint) AS "id"' in insert
        assert '"ignored"' not in insert

    def test_merge_uses_projected_cast_source_and_skips_dml_on_incompatible(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        rows = _spec_rows(
            ('id', 'bigint', False, False),
            ('name', 'text', False, False),
        )
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=rows,
                probe_cols=[
                    ('name', 'text'),
                    ('id', 'integer'),
                    ('extra', 'text'),
                ],
            ),
        )
        summary = backend.execute_sql_to_table(
            "SELECT 'a' AS name, 1 AS id, 'x' AS extra",
            target,
            modes.Merge(conflict_columns=('id',)),
            schema_contract=SchemaContract.evolve(),
        )
        assert summary.rows_loaded == 1
        assert summary.validation_warnings
        sqls = [sql for sql, _ in conn.executed]
        assert any('ADD COLUMN IF NOT EXISTS "extra"' in sql for sql in sqls)
        upsert = next(sql for sql in sqls if sql.startswith('WITH _src AS ('))
        assert upsert.startswith('WITH _src AS (')
        assert 'SELECT "name", CAST("id" AS bigint) AS "id", "extra" FROM (' in upsert
        assert 'ON CONFLICT ("id") DO UPDATE' in upsert

    def test_type_overrides_applied_when_creating_sql_table(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.fresh_events')
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=False,
                probe_cols=[('note', 'text')],
            ),
        )
        backend.execute_sql_to_table(
            "SELECT 'abc' AS note",
            target,
            modes.Replace(),
            schema_contract=SchemaContract(type_overrides={'note': 'varchar(20)'}),
        )
        create = next(sql for sql, _ in conn.executed if sql.startswith('CREATE TABLE'))
        assert 'CAST("note" AS varchar(20)) AS "note"' in create

    def test_fail_if_exists_still_raises_value_error_before_contract(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=_spec_rows(('id', 'boolean', False, False)),
                probe_cols=[('id', 'integer')],
            ),
        )
        with pytest.raises(ValueError, match='already exists'):
            backend.execute_sql_to_table(
                'SELECT 1 AS id',
                target,
                modes.FailIfExists(),
                schema_contract=SchemaContract.strict(),
            )
        assert not any(
            'INSERT INTO' in sql or 'ALTER TABLE' in sql for sql, _ in conn.executed
        )


class TestDataFrameSchemaContract:
    """Schema-contract enforcement in write_dataframe."""

    def test_dry_run_reports_errors_without_writes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=_spec_rows(('id', 'integer', False, False)),
            ),
        )
        df = pd.DataFrame({'id': ['not-an-int']})
        summary = backend.write_dataframe(
            df,
            target,
            modes.Append(),
            dry_run=True,
            schema_contract=SchemaContract.strict(),
        )
        assert summary.dry_run is True
        assert summary.validation_errors
        assert conn.commits == 0
        assert not conn.copy_statements
        sqls = [sql for sql, _ in conn.executed]
        assert not any(
            keyword in sql
            for sql in sqls
            for keyword in ('ALTER TABLE', 'DROP TABLE', 'TRUNCATE TABLE')
        )

    def test_incompatible_leaves_destination_intact(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        backend, conn = _backend(
            monkeypatch,
            _handler(
                exists=True,
                spec_rows=_spec_rows(('id', 'boolean', False, False)),
            ),
        )
        with pytest.raises(SchemaContractError):
            backend.write_dataframe(
                pd.DataFrame({'id': [1]}),
                target,
                modes.Replace(truncate=False),
                schema_contract=SchemaContract.strict(),
            )
        assert not conn.copy_statements
        sqls = [sql for sql, _ in conn.executed]
        assert not any(
            keyword in sql
            for sql in sqls
            for keyword in (
                'DROP TABLE',
                'TRUNCATE TABLE',
                'ALTER TABLE',
                'DELETE FROM',
            )
        )

    def test_evolve_ignored_reordered_and_omitted_defaulted_copy_columns(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        df = pd.DataFrame({'name': ['a', 'b'], 'id': [1, 2], 'extra': ['x', 'y']})
        rows = _spec_rows(
            ('id', 'bigint', False, True),
            ('name', 'text', False, False),
        )
        backend, conn = _backend(monkeypatch, _handler(exists=True, spec_rows=rows))
        summary = backend.write_dataframe(
            df,
            target,
            modes.Append(),
            schema_contract=SchemaContract.evolve(),
        )
        assert summary.rows_loaded == 2
        assert summary.validation_warnings
        sqls = [sql for sql, _ in conn.executed]
        assert any('ADD COLUMN IF NOT EXISTS "extra"' in sql for sql in sqls)
        copy_sql = conn.copy_statements[-1]
        assert copy_sql == (
            'COPY "public"."events" ("name", "id", "extra") '
            'FROM STDIN (FORMAT CSV, HEADER false)'
        )
        assert conn.copy_in_data

    def test_ignored_extra_columns_omitted_from_copy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        df = pd.DataFrame({'id': [1], 'name': ['a'], 'extra': ['x']})
        rows = _spec_rows(
            ('id', 'bigint', False, False),
            ('name', 'text', True, False),
        )
        backend, conn = _backend(monkeypatch, _handler(exists=True, spec_rows=rows))
        summary = backend.write_dataframe(
            df,
            target,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.validation_warnings
        assert conn.copy_statements[-1] == (
            'COPY "public"."events" ("id", "name") '
            'FROM STDIN (FORMAT CSV, HEADER false)'
        )

    def test_automatic_timestamp_applied_before_contract_eval(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        rows = _spec_rows(
            ('id', 'bigint', False, False),
            ('updated_at', 'timestamp without time zone', False, False),
        )
        backend, conn = _backend(monkeypatch, _handler(exists=True, spec_rows=rows))
        summary = backend.write_dataframe(
            pd.DataFrame({'id': [1]}),
            target,
            modes.Append(),
            timestamp_column='updated_at',
            schema_contract=SchemaContract.strict(),
        )
        assert summary.validation_errors == ()
        assert summary.rows_loaded == 1
        assert '"updated_at"' in conn.copy_statements[-1]

    def test_timestamp_only_unmatched_dataframe_still_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        rows = _spec_rows(('id', 'bigint', False, False))
        backend, _ = _backend(monkeypatch, _handler(exists=True, spec_rows=rows))
        with pytest.raises(ValueError, match='No incoming columns match'):
            backend.write_dataframe(
                pd.DataFrame({'updated_at': [pd.Timestamp('2026-01-01')]}),
                target,
                modes.Append(),
                timestamp_column='updated_at',
                schema_contract=SchemaContract.evolve(),
            )

    def test_fail_if_exists_raises_value_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.events')
        rows = _spec_rows(('id', 'bigint', False, False))
        backend, conn = _backend(monkeypatch, _handler(exists=True, spec_rows=rows))
        with pytest.raises(ValueError, match='already exists'):
            backend.write_dataframe(
                pd.DataFrame({'id': [1]}),
                target,
                modes.FailIfExists(),
                schema_contract=SchemaContract.strict(),
            )
        assert not conn.copy_statements

    def test_type_overrides_applied_when_creating_dataframe_table(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = Table(conn_id='postgres_default', table_name='public.fresh_df')
        backend, conn = _backend(
            monkeypatch,
            _handler(exists=False, session_schema='pg_temp_2'),
        )
        backend.write_dataframe(
            pd.DataFrame({'value': [10]}),
            target,
            modes.Replace(),
            schema_contract=SchemaContract(type_overrides={'value': 'NUMERIC(12,2)'}),
        )
        create = next(sql for sql, _ in conn.executed if sql.startswith('CREATE TABLE'))
        assert '"value" NUMERIC(12,2)' in create
