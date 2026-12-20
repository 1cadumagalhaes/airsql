# ruff: noqa: S608
"""PostgreSQL 16 integration tests for temp-table lifecycles and schema contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd
import pytest
from sqlalchemy import text

from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend
from airsql.schema import SchemaContract, SchemaContractError

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration


def _rows(
    pg_engine: Engine, sql: str, params: dict[str, Any] | None = None
) -> list[tuple[Any, ...]]:
    with pg_engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(sql), params or {}).fetchall()]


def _scalar(pg_engine: Engine, sql: str, params: dict[str, Any] | None = None) -> Any:
    with pg_engine.connect() as conn:
        return conn.execute(text(sql), params or {}).scalar_one()


def _seed_permanent_sess_events(pg_engine: Engine) -> None:
    with pg_engine.begin() as conn:
        conn.execute(
            text('CREATE TABLE public.sess_events (id INTEGER PRIMARY KEY, name TEXT)')
        )
        conn.execute(text("INSERT INTO public.sess_events VALUES (999, 'permanent')"))


def _assert_no_temp_sess_events(pg_engine: Engine) -> None:
    assert _rows(
        pg_engine,
        'SELECT id, name FROM public.sess_events ORDER BY id',
    ) == [(999, 'permanent')]
    assert (
        _scalar(
            pg_engine,
            'SELECT count(*) FROM pg_class c '
            'JOIN pg_namespace n ON n.oid = c.relnamespace '
            "WHERE c.relname = 'sess_events' AND n.nspname LIKE 'pg_temp%'",
        )
        == 0
    )


class TestSessionTempLifecycle:
    """Session-scoped TEMP table lifecycle inside backend.session()."""

    def test_full_lifecycle_isolated_from_permanent_namesake(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        backend = PostgresBackend('postgres_default')
        temp_tbl = Table(
            conn_id='postgres_default',
            table_name='sess_events',
            temporary=True,
            temporary_mode='session',
        )
        _seed_permanent_sess_events(pg_engine)

        assert str(temp_tbl) == 'sess_events'
        assert backend.in_session is False
        assert backend.table_exists(temp_tbl) is False

        with backend.session():
            assert backend.in_session is True
            summary = backend.execute_sql_to_table(
                "SELECT 1 AS id, 'a' AS name",
                temp_tbl,
                modes.Append(),
            )
            assert summary.rows_loaded == 1
            assert backend.table_exists(temp_tbl) is True
            assert backend.get_table_schema(temp_tbl) == {
                'id': 'integer',
                'name': 'text',
            }
            spec = backend.get_table_schema_spec(temp_tbl)
            assert [c.name for c in spec.columns] == ['id', 'name']
            assert spec.columns[0].raw_type == 'integer'
            assert spec.columns[1].raw_type == 'text'

            temp_schema = backend.read_scalar(
                'SELECT n.nspname FROM pg_class c '
                'JOIN pg_namespace n ON n.oid = c.relnamespace '
                "WHERE c.relname = 'sess_events' AND n.nspname LIKE 'pg_temp%'"
            )
            assert str(temp_schema).startswith('pg_temp_')
            assert backend.read_records(
                f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                as_dict=False,
            ) == [(1, 'a')]
            assert backend.read_records(
                'SELECT id, name FROM public.sess_events ORDER BY id',
                as_dict=False,
            ) == [(999, 'permanent')]

            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'b' AS name",
                temp_tbl,
                modes.Append(),
            )
            assert backend.read_records(
                f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                as_dict=False,
            ) == [(1, 'a'), (2, 'b')]

            backend.execute_sql_to_table(
                "SELECT 10 AS id, 'x' AS name",
                temp_tbl,
                modes.Replace(truncate=True),
            )
            assert backend.read_records(
                f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                as_dict=False,
            ) == [(10, 'x')]

            backend.truncate_table(temp_tbl)
            assert (
                backend.read_records(
                    f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                    as_dict=False,
                )
                == []
            )
            backend.execute_sql_to_table(
                "SELECT 20 AS id, 'y' AS name",
                temp_tbl,
                modes.Append(),
            )
            backend.truncate_table(temp_tbl, restart_identity=False)
            assert (
                backend.read_records(
                    f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                    as_dict=False,
                )
                == []
            )
            assert backend.read_records(
                'SELECT id, name FROM public.sess_events ORDER BY id',
                as_dict=False,
            ) == [(999, 'permanent')]

            backend.execute_sql_to_table(
                "SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2 AS id, 'b' AS name",
                temp_tbl,
                modes.Append(),
            )
            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'bb' AS name UNION ALL SELECT 3 AS id, 'c' AS name",
                temp_tbl,
                modes.DeleteInsert(where='id >= 2'),
            )
            assert backend.read_records(
                f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                as_dict=False,
            ) == [(1, 'a'), (2, 'bb'), (3, 'c')]

            backend.execute_ddl(
                f'CREATE UNIQUE INDEX sess_events_id_key ON {temp_tbl} (id)'
            )
            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'bbb' AS name UNION ALL SELECT 4 AS id, 'd' AS name",
                temp_tbl,
                modes.Merge(conflict_columns=('id',)),
            )
            assert backend.read_records(
                f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                as_dict=False,
            ) == [(1, 'a'), (2, 'bbb'), (3, 'c'), (4, 'd')]

            backend.execute_sql_to_table(
                "SELECT 5 AS id, 'e' AS name",
                temp_tbl,
                modes.Replace(truncate=False),
            )
            assert backend.read_records(
                f'SELECT id, name FROM {temp_tbl} ORDER BY id',
                as_dict=False,
            ) == [(5, 'e')]
            assert [
                c.name for c in backend.get_table_schema_spec(temp_tbl).columns
            ] == ['id', 'name']

            backend.drop_table(temp_tbl)
            assert backend.table_exists(temp_tbl) is False

        assert backend.in_session is False
        assert backend.table_exists(temp_tbl) is False
        _assert_no_temp_sess_events(pg_engine)


class TestSchemaTempLifecycle:
    """Schema-scoped temp table lifecycle visible across connections."""

    def test_full_lifecycle_cross_connection_visibility(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        schema_name = 'airsql_tmp_events'
        with pg_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS {schema_name} CASCADE'))
        backend = PostgresBackend('postgres_default')
        tbl = Table(
            conn_id='postgres_default',
            table_name='public.schema_events',
            temporary=True,
            temp_schema=schema_name,
            temporary_mode='schema',
        )
        try:
            assert str(tbl) == f'{schema_name}.schema_events'
            assert backend.table_exists(tbl) is False
            summary = backend.execute_sql_to_table(
                "SELECT 1 AS id, 'a' AS name",
                tbl,
                modes.Append(),
            )
            assert summary.rows_loaded == 1
            assert _rows(pg_engine, f'SELECT id, name FROM {tbl} ORDER BY id') == [
                (1, 'a')
            ]
            assert (
                _scalar(
                    pg_engine,
                    'SELECT EXISTS (SELECT 1 FROM information_schema.schemata '
                    'WHERE schema_name = :schema_name)',
                    {'schema_name': schema_name},
                )
                is True
            )
            assert backend.table_exists(tbl) is True
            assert backend.get_table_schema(tbl) == {
                'id': 'integer',
                'name': 'text',
            }
            assert [c.name for c in backend.get_table_schema_spec(tbl).columns] == [
                'id',
                'name',
            ]

            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'b' AS name", tbl, modes.Append()
            )
            assert _rows(pg_engine, f'SELECT id, name FROM {tbl} ORDER BY id') == [
                (1, 'a'),
                (2, 'b'),
            ]

            backend.execute_sql_to_table(
                "SELECT 10 AS id, 'x' AS name",
                tbl,
                modes.Replace(truncate=True),
            )
            assert _rows(pg_engine, f'SELECT id, name FROM {tbl} ORDER BY id') == [
                (10, 'x')
            ]

            backend.truncate_table(tbl)
            assert _rows(pg_engine, f'SELECT id, name FROM {tbl}') == []

            backend.execute_sql_to_table(
                "SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2 AS id, 'b' AS name",
                tbl,
                modes.Append(),
            )
            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'bb' AS name UNION ALL SELECT 3 AS id, 'c' AS name",
                tbl,
                modes.DeleteInsert(where='id >= 2'),
            )
            assert _rows(pg_engine, f'SELECT id, name FROM {tbl} ORDER BY id') == [
                (1, 'a'),
                (2, 'bb'),
                (3, 'c'),
            ]

            backend.execute_ddl(
                f'CREATE UNIQUE INDEX schema_events_id_key ON {tbl} (id)'
            )
            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'bbb' AS name UNION ALL SELECT 4 AS id, 'd' AS name",
                tbl,
                modes.Merge(conflict_columns=('id',)),
            )
            assert _rows(pg_engine, f'SELECT id, name FROM {tbl} ORDER BY id') == [
                (1, 'a'),
                (2, 'bbb'),
                (3, 'c'),
                (4, 'd'),
            ]

            backend.execute_sql_to_table(
                "SELECT 5 AS id, 'e' AS name",
                tbl,
                modes.Replace(truncate=False),
            )
            assert _rows(pg_engine, f'SELECT id, name FROM {tbl} ORDER BY id') == [
                (5, 'e')
            ]
            assert [c.name for c in backend.get_table_schema_spec(tbl).columns] == [
                'id',
                'name',
            ]

            backend.drop_table(tbl)
            assert backend.table_exists(tbl) is False
        finally:
            with pg_engine.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS {schema_name} CASCADE'))


class TestPostgresSchemaContractIntegration:
    """Real PG16 validation of schema-contract SQL and DataFrame wiring."""

    def test_sql_contracts_evolve_ignore_cast_merge_and_gate(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        backend = PostgresBackend('postgres_default')
        tbl = Table(conn_id='postgres_default', table_name='public.contract_sql')
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.contract_sql ('
                    'id INTEGER PRIMARY KEY, '
                    'name TEXT NOT NULL, '
                    "note TEXT NOT NULL DEFAULT 'n', "
                    'amount BIGINT NOT NULL DEFAULT 0)'
                )
            )
            conn.execute(
                text("INSERT INTO public.contract_sql VALUES (1, 'seed', 'keep', 5)")
            )

        cell = 'public.contract_sql'
        summary = backend.execute_sql_to_table(
            "SELECT 2 AS id, 'ok' AS name, 20 AS amount",
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.validation_errors == ()
        assert summary.validation_warnings
        assert summary.rows_loaded == 1
        assert _rows(
            pg_engine,
            f'SELECT id, name, note, amount FROM {cell} ORDER BY id',
        ) == [(1, 'seed', 'keep', 5), (2, 'ok', 'n', 20)]

        dry = backend.execute_sql_to_table(
            'SELECT 3 AS id, 42 AS name',
            tbl,
            modes.Append(),
            dry_run=True,
            schema_contract=SchemaContract.strict(),
        )
        assert dry.dry_run is True
        assert dry.validation_errors
        assert _rows(pg_engine, f'SELECT id FROM {cell} ORDER BY id') == [
            (1,),
            (2,),
        ]

        with pytest.raises(SchemaContractError):
            backend.execute_sql_to_table(
                'SELECT 3 AS id, 42 AS name',
                tbl,
                modes.Append(),
                schema_contract=SchemaContract.strict(),
            )
        assert _rows(pg_engine, f'SELECT id FROM {cell} ORDER BY id') == [
            (1,),
            (2,),
        ]

        backend.execute_sql_to_table(
            "SELECT 3 AS id, 'ok2' AS name, 'tag' AS tag",
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.evolve(),
        )
        cols = [
            row[0]
            for row in _rows(
                pg_engine,
                'SELECT column_name FROM information_schema.columns '
                "WHERE table_schema = 'public' AND table_name = 'contract_sql' "
                'ORDER BY ordinal_position',
            )
        ]
        assert cols == ['id', 'name', 'note', 'amount', 'tag']
        assert _rows(pg_engine, f'SELECT id, tag FROM {cell} ORDER BY id') == [
            (1, None),
            (2, None),
            (3, 'tag'),
        ]

        backend.execute_sql_to_table(
            "SELECT 'ignored' AS extra, 'merged' AS name, 2 AS id",
            tbl,
            modes.Merge(conflict_columns=('id',)),
            schema_contract=SchemaContract.compatible(missing_columns='ignore'),
        )
        assert _rows(
            pg_engine,
            f'SELECT id, name, note, amount FROM {cell} WHERE id = 2',
        ) == [(2, 'merged', 'n', 20)]
        assert 'extra' not in cols

    def test_dataframe_contracts_and_type_overrides(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        backend = PostgresBackend('postgres_default')
        tbl = Table(conn_id='postgres_default', table_name='public.contract_df')
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.contract_df ('
                    'id BIGINT PRIMARY KEY, '
                    'name TEXT NOT NULL, '
                    "note TEXT NOT NULL DEFAULT 'dflt', "
                    'score BIGINT)'
                )
            )

        df = pd.DataFrame({
            'name': ['a'],
            'id': [1],
            'score': [5],
            'ignored': ['drop-me'],
        })
        summary = backend.write_dataframe(
            df,
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.validation_errors == ()
        assert summary.validation_warnings
        assert summary.rows_loaded == 1
        assert _rows(
            pg_engine,
            'SELECT id, name, note, score FROM public.contract_df ORDER BY id',
        ) == [(1, 'a', 'dflt', 5)]

        backend.write_dataframe(
            pd.DataFrame({
                'id': [2],
                'name': ['b'],
                'score': [7],
                'extra': ['v'],
            }),
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.evolve(),
        )
        assert _rows(
            pg_engine,
            'SELECT id, name, note, extra FROM public.contract_df WHERE id = 2',
        ) == [(2, 'b', 'dflt', 'v')]

        dry = backend.write_dataframe(
            pd.DataFrame({'id': [9], 'name': [123]}),
            tbl,
            modes.Append(),
            dry_run=True,
            schema_contract=SchemaContract.strict(),
        )
        assert dry.dry_run is True
        assert dry.validation_errors
        with pytest.raises(SchemaContractError):
            backend.write_dataframe(
                pd.DataFrame({'id': [9], 'name': [123]}),
                tbl,
                modes.Append(),
                schema_contract=SchemaContract.strict(),
            )
        assert _rows(pg_engine, 'SELECT id FROM public.contract_df ORDER BY id') == [
            (1,),
            (2,),
        ]

        override_tbl = Table(
            conn_id='postgres_default',
            table_name='public.contract_df_override',
        )
        backend.write_dataframe(
            pd.DataFrame({'value': [10]}),
            override_tbl,
            modes.Replace(),
            schema_contract=SchemaContract(type_overrides={'value': 'NUMERIC(12,2)'}),
        )
        assert _rows(
            pg_engine,
            'SELECT data_type, numeric_precision, numeric_scale '
            'FROM information_schema.columns '
            "WHERE table_schema = 'public' "
            "AND table_name = 'contract_df_override' "
            "AND column_name = 'value'",
        ) == [('numeric', 12, 2)]
