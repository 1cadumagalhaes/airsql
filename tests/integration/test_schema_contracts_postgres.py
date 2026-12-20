"""PostgreSQL 16 integration tests for schema contracts (#60)."""

from __future__ import annotations

import io
from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import text

from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend
from airsql.schema import SchemaContract, SchemaContractError
from airsql.transfers._pg_copy import load_gcs_to_postgres

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

    from tests.integration.conftest import FakeGCSHook, FakeGCSStore

pytestmark = pytest.mark.integration


def _exec(pg_engine: Engine, *statements: str) -> None:
    with pg_engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


def _rows(pg_engine: Engine, sql: str) -> list[tuple[Any, ...]]:
    with pg_engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(sql)).fetchall()]


def _columns(pg_engine: Engine, table: str) -> list[str]:
    with pg_engine.connect() as conn:
        rows = conn.execute(
            text(
                'SELECT column_name FROM information_schema.columns '
                "WHERE table_schema = 'public' AND table_name = :t "
                'ORDER BY ordinal_position'
            ),
            {'t': table},
        ).fetchall()
    return [str(r[0]) for r in rows]


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _tbl(name: str) -> Table:
    return Table(conn_id='postgres_default', table_name=f'public.{name}')


def _load(
    pg_hook: Any,
    gcs_hook: FakeGCSHook,
    target: str,
    object_name: str,
    strategy: modes.LoadStrategy,
    creation: modes.TableCreation,
    **kwargs: Any,
) -> modes.OperationSummary:
    return load_gcs_to_postgres(
        pg_hook,
        cast('Any', gcs_hook),
        target,
        'bkt',
        object_name,
        strategy,
        creation,
        **kwargs,
    )


def _backend() -> PostgresBackend:
    return PostgresBackend('postgres_default')


class TestReorderedColumns:
    def test_backend_sql_dataframe_append_and_merge(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.reorder_sql ('
            'id BIGINT PRIMARY KEY, label TEXT NOT NULL, score BIGINT)',
            "INSERT INTO public.reorder_sql VALUES (1, 'seed', 1)",
        )
        backend, tbl = _backend(), _tbl('reorder_sql')
        summary = backend.execute_sql_to_table(
            "SELECT 'two' AS label, 2 AS id, 20 AS score",
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.rows_loaded == 1
        summary = backend.execute_sql_to_table(
            "SELECT 3 AS id, 'three' AS label, 30 AS score",
            tbl,
            modes.Merge(conflict_columns=('id',)),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.rows_loaded == 1
        df = pd.DataFrame({'label': ['four'], 'score': [40], 'id': [4]})
        summary = backend.write_dataframe(
            df, tbl, modes.Append(), schema_contract=SchemaContract.compatible()
        )
        assert summary.rows_loaded == 1
        assert _rows(
            pg_engine,
            'SELECT id, label, score FROM public.reorder_sql ORDER BY id',
        ) == [(1, 'seed', 1), (2, 'two', 20), (3, 'three', 30), (4, 'four', 40)]

    def test_load_parquet_csv_jsonl_reordered(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.reorder_parquet (id INTEGER, label TEXT)',
            'CREATE TABLE public.reorder_csv (id INTEGER, label TEXT)',
            'CREATE TABLE public.reorder_jsonl (id BIGINT, label TEXT)',
            "INSERT INTO public.reorder_csv VALUES (1, 'old')",
            "INSERT INTO public.reorder_jsonl VALUES (1, 'old')",
        )
        pq_tbl = pa.table({
            'label': ['pq-new', 'pq-two'],
            'id': pa.array([2, 3], type=pa.int32()),
        })
        gcs_store.put('bkt', 'reorder.parquet', _parquet_bytes(pq_tbl))
        gcs_store.put('bkt', 'reorder.csv', b'label,id\ncsv-new,2\n')
        gcs_store.put(
            'bkt',
            'reorder.jsonl',
            b'{"label": "jsonl-new", "id": 2}\n',
        )
        contract = SchemaContract.compatible()
        s1 = _load(
            pg_hook,
            fake_gcs_hook,
            'public.reorder_parquet',
            'reorder.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
            schema_contract=contract,
        )
        s2 = _load(
            pg_hook,
            fake_gcs_hook,
            'public.reorder_csv',
            'reorder.csv',
            modes.LoadReplace(),
            modes.RequireExisting(),
            schema_contract=contract,
        )
        s3 = _load(
            pg_hook,
            fake_gcs_hook,
            'public.reorder_jsonl',
            'reorder.jsonl',
            modes.LoadReaderSafeReplace(),
            modes.RequireExisting(),
            schema_contract=contract,
        )
        assert (s1.rows_loaded, s2.rows_loaded, s3.rows_loaded) == (2, 1, 1)
        assert _rows(
            pg_engine,
            'SELECT id, label FROM public.reorder_parquet ORDER BY id',
        ) == [(2, 'pq-new'), (3, 'pq-two')]
        assert _rows(pg_engine, 'SELECT id, label FROM public.reorder_csv') == [
            (2, 'csv-new')
        ]
        assert _rows(pg_engine, 'SELECT id, label FROM public.reorder_jsonl') == [
            (2, 'jsonl-new')
        ]


class TestDefaultsAndRequiredColumns:
    def test_backend_omitted_defaulted_and_missing_required(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.defaults_sql ('
            'id BIGINT NOT NULL, label TEXT NOT NULL, '
            "note TEXT NOT NULL DEFAULT 'dflt', "
            'seq BIGSERIAL, ident INTEGER GENERATED ALWAYS AS IDENTITY)',
            'CREATE TABLE public.missing_req ('
            'id INTEGER NOT NULL, label TEXT NOT NULL)',
            "INSERT INTO public.missing_req VALUES (1, 'keep')",
        )
        backend, tbl = _backend(), _tbl('defaults_sql')
        summary = backend.execute_sql_to_table(
            "SELECT 1 AS id, 'sql' AS label",
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.rows_loaded == 1
        assert summary.validation_warnings
        summary = backend.write_dataframe(
            pd.DataFrame({'label': ['df'], 'id': [2]}),
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.rows_loaded == 1
        rows = _rows(
            pg_engine,
            'SELECT id, label, note, seq IS NOT NULL, ident IS NOT NULL '
            'FROM public.defaults_sql ORDER BY id',
        )
        assert rows == [
            (1, 'sql', 'dflt', True, True),
            (2, 'df', 'dflt', True, True),
        ]
        with pytest.raises(SchemaContractError, match='label'):
            backend.execute_sql_to_table(
                'SELECT 2 AS id',
                _tbl('missing_req'),
                modes.Append(),
                schema_contract=SchemaContract.compatible(),
            )
        assert _rows(pg_engine, 'SELECT id, label FROM public.missing_req') == [
            (1, 'keep')
        ]

    def test_load_parquet_omitted_defaulted_and_missing_required(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.defaults_load ('
            'id INTEGER NOT NULL, label TEXT NOT NULL, '
            "note TEXT NOT NULL DEFAULT 'dflt', "
            'seq BIGSERIAL, ident INTEGER GENERATED ALWAYS AS IDENTITY)',
            'CREATE TABLE public.load_missing_req ('
            'id INTEGER NOT NULL, label TEXT NOT NULL)',
            "INSERT INTO public.load_missing_req VALUES (1, 'keep')",
        )
        schema = pa.schema([
            pa.field('label', pa.string(), nullable=False),
            pa.field('id', pa.int32(), nullable=False),
        ])
        table = pa.Table.from_arrays(
            [pa.array(['loaded']), pa.array([1], type=pa.int32())], schema=schema
        )
        gcs_store.put('bkt', 'defaults.parquet', _parquet_bytes(table))
        missing = pa.Table.from_arrays(
            [pa.array([2], type=pa.int32())],
            schema=pa.schema([pa.field('id', pa.int32(), nullable=False)]),
        )
        gcs_store.put('bkt', 'missing_req.parquet', _parquet_bytes(missing))
        contract = SchemaContract.compatible()
        summary = _load(
            pg_hook,
            fake_gcs_hook,
            'public.defaults_load',
            'defaults.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
            schema_contract=contract,
        )
        assert summary.rows_loaded == 1
        assert summary.validation_warnings
        assert _rows(
            pg_engine,
            'SELECT id, label, note, seq IS NOT NULL, ident IS NOT NULL '
            'FROM public.defaults_load ORDER BY id',
        ) == [(1, 'loaded', 'dflt', True, True)]
        with pytest.raises(SchemaContractError, match='label'):
            _load(
                pg_hook,
                fake_gcs_hook,
                'public.load_missing_req',
                'missing_req.parquet',
                modes.LoadAppend(),
                modes.RequireExisting(),
                schema_contract=contract,
            )
        assert _rows(pg_engine, 'SELECT id, label FROM public.load_missing_req') == [
            (1, 'keep')
        ]


class TestNumericPrecision:
    def test_backend_widening_succeeds_narrowing_fails_intact(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.num_wide (id INTEGER, amount NUMERIC(18,4))',
            'CREATE TABLE public.num_narrow (id INTEGER, amount NUMERIC(10,2))',
            'CREATE TABLE public.num_scale (id INTEGER, amount NUMERIC(10,4))',
            'INSERT INTO public.num_narrow VALUES (1, 5.00)',
            'INSERT INTO public.num_scale VALUES (1, 5.0000)',
        )
        backend = _backend()
        summary = backend.execute_sql_to_table(
            'SELECT 2 AS id, 12.34::NUMERIC(10,2) AS amount',
            _tbl('num_wide'),
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.rows_loaded == 1
        rows = _rows(pg_engine, 'SELECT id, amount FROM public.num_wide ORDER BY id')
        assert [(r[0], Decimal(r[1])) for r in rows] == [(2, Decimal('12.34'))]
        with pytest.raises(SchemaContractError, match='amount'):
            backend.execute_sql_to_table(
                'SELECT 2 AS id, 12.3456::NUMERIC(18,4) AS amount',
                _tbl('num_narrow'),
                modes.Append(),
                schema_contract=SchemaContract.compatible(),
            )
        with pytest.raises(SchemaContractError, match='amount'):
            backend.execute_sql_to_table(
                'SELECT 2 AS id, 12.34::NUMERIC(10,2) AS amount',
                _tbl('num_scale'),
                modes.Append(),
                schema_contract=SchemaContract.compatible(),
            )
        assert _rows(pg_engine, 'SELECT id, amount FROM public.num_narrow') == [
            (1, Decimal('5.00'))
        ]
        assert _rows(pg_engine, 'SELECT id, amount FROM public.num_scale') == [
            (1, Decimal('5.0000'))
        ]

    def test_load_parquet_widening_succeeds_narrowing_fails_intact(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.lnum_wide (id INTEGER, amount NUMERIC(18,4))',
            'CREATE TABLE public.lnum_narrow (id INTEGER, amount NUMERIC(10,2))',
            'CREATE TABLE public.lnum_scale (id INTEGER, amount NUMERIC(10,4))',
            'INSERT INTO public.lnum_narrow VALUES (1, 5.00)',
            'INSERT INTO public.lnum_scale VALUES (1, 5.0000)',
        )
        wide_tbl = pa.table({
            'id': pa.array([2], type=pa.int32()),
            'amount': pa.array([Decimal('12.34')], type=pa.decimal128(10, 2)),
        })
        gcs_store.put('bkt', 'num_wide.parquet', _parquet_bytes(wide_tbl))
        narrow_tbl = pa.table({
            'id': pa.array([2], type=pa.int32()),
            'amount': pa.array([Decimal('12.3456')], type=pa.decimal128(18, 4)),
        })
        gcs_store.put('bkt', 'num_narrow.parquet', _parquet_bytes(narrow_tbl))
        scale_tbl = pa.table({
            'id': pa.array([2], type=pa.int32()),
            'amount': pa.array([Decimal('12.34')], type=pa.decimal128(10, 2)),
        })
        gcs_store.put('bkt', 'num_scale.parquet', _parquet_bytes(scale_tbl))
        contract = SchemaContract.compatible()
        summary = _load(
            pg_hook,
            fake_gcs_hook,
            'public.lnum_wide',
            'num_wide.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
            schema_contract=contract,
        )
        assert summary.rows_loaded == 1
        rows = _rows(pg_engine, 'SELECT id, amount FROM public.lnum_wide')
        assert [(r[0], Decimal(r[1])) for r in rows] == [(2, Decimal('12.34'))]
        with pytest.raises(SchemaContractError, match='amount'):
            _load(
                pg_hook,
                fake_gcs_hook,
                'public.lnum_narrow',
                'num_narrow.parquet',
                modes.LoadAppend(),
                modes.RequireExisting(),
                schema_contract=contract,
            )
        with pytest.raises(SchemaContractError, match='amount'):
            _load(
                pg_hook,
                fake_gcs_hook,
                'public.lnum_scale',
                'num_scale.parquet',
                modes.LoadAppend(),
                modes.RequireExisting(),
                schema_contract=contract,
            )
        assert _rows(pg_engine, 'SELECT id, amount FROM public.lnum_narrow') == [
            (1, Decimal('5.00'))
        ]
        assert _rows(pg_engine, 'SELECT id, amount FROM public.lnum_scale') == [
            (1, Decimal('5.0000'))
        ]


class TestTimestampContract:
    def test_timestamp_vs_timestamptz_fails_then_safe_cast_succeeds(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.ts_target (id INTEGER, ts TIMESTAMP)',
            "INSERT INTO public.ts_target VALUES (1, TIMESTAMP '2026-01-01 00:00:00')",
        )
        backend, tbl = _backend(), _tbl('ts_target')
        src = "SELECT 2 AS id, TIMESTAMPTZ '2026-01-01 12:00:00+00' AS ts"
        with pytest.raises(SchemaContractError, match='ts'):
            backend.execute_sql_to_table(
                src,
                tbl,
                modes.Append(),
                schema_contract=SchemaContract.compatible(),
            )
        assert _rows(pg_engine, 'SELECT id FROM public.ts_target') == [(1,)]
        summary = backend.execute_sql_to_table(
            src,
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.compatible(
                safe_casts=(('timestamptz', 'timestamp'),)
            ),
        )
        assert summary.rows_loaded == 1
        assert _rows(pg_engine, 'SELECT id FROM public.ts_target ORDER BY id') == [
            (1,),
            (2,),
        ]


class TestNullability:
    def test_nullable_sql_source_and_dataframe_rejected_intact(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.nullable_src (id INTEGER NOT NULL, label TEXT)',
            'CREATE TABLE public.nn_target (id INTEGER NOT NULL, label TEXT NOT NULL)',
            'INSERT INTO public.nullable_src VALUES (1, NULL)',
            "INSERT INTO public.nn_target VALUES (9, 'keep')",
        )
        backend, tbl = _backend(), _tbl('nn_target')
        with pytest.raises(SchemaContractError, match='label'):
            backend.execute_sql_to_table(
                'SELECT id, label FROM public.nullable_src',
                tbl,
                modes.Append(),
                schema_contract=SchemaContract.compatible(),
            )
        assert _rows(pg_engine, 'SELECT id, label FROM public.nn_target') == [
            (9, 'keep')
        ]
        df = pd.DataFrame({'id': [1], 'label': [None]})
        with pytest.raises(SchemaContractError, match='label'):
            backend.write_dataframe(
                df,
                tbl,
                modes.Append(),
                schema_contract=SchemaContract.compatible(),
            )
        assert _rows(pg_engine, 'SELECT id, label FROM public.nn_target') == [
            (9, 'keep')
        ]


class TestNewColumnPolicies:
    def test_backend_fail_ignore_evolve(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.newcols_sql (id INTEGER, label TEXT)',
            "INSERT INTO public.newcols_sql VALUES (1, 'keep')",
        )
        backend, tbl = _backend(), _tbl('newcols_sql')
        with pytest.raises(SchemaContractError, match='extra'):
            backend.execute_sql_to_table(
                "SELECT 2 AS id, 'x' AS label, 'extra' AS extra",
                tbl,
                modes.Append(),
                schema_contract=SchemaContract.compatible(new_columns='fail'),
            )
        assert _columns(pg_engine, 'newcols_sql') == ['id', 'label']
        assert _rows(pg_engine, 'SELECT id, label FROM public.newcols_sql') == [
            (1, 'keep')
        ]
        backend.execute_sql_to_table(
            "SELECT 2 AS id, 'x' AS label, 'drop' AS extra",
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.compatible(),
        )
        assert _columns(pg_engine, 'newcols_sql') == ['id', 'label']
        backend.execute_sql_to_table(
            "SELECT 3 AS id, 'y' AS label, 'val' AS extra",
            tbl,
            modes.Append(),
            schema_contract=SchemaContract.evolve(),
        )
        assert _columns(pg_engine, 'newcols_sql') == ['id', 'label', 'extra']
        assert _rows(
            pg_engine,
            'SELECT id, label, extra FROM public.newcols_sql ORDER BY id',
        ) == [(1, 'keep', None), (2, 'x', None), (3, 'y', 'val')]

    def test_load_fail_ignore_evolve_and_reader_safe_rejection(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.newcols_load (id INTEGER, label TEXT)',
            'CREATE TABLE public.newcols_rs (id INTEGER, label TEXT)',
            "INSERT INTO public.newcols_load VALUES (1, 'keep')",
            "INSERT INTO public.newcols_rs VALUES (1, 'keep')",
        )
        extra = pa.table({
            'id': pa.array([2], type=pa.int32()),
            'label': ['x'],
            'extra': ['drop'],
        })
        extra3 = pa.table({
            'id': pa.array([3], type=pa.int32()),
            'label': ['x'],
            'extra': ['drop'],
        })
        gcs_store.put('bkt', 'extra.parquet', _parquet_bytes(extra))
        gcs_store.put('bkt', 'extra3.parquet', _parquet_bytes(extra3))
        gcs_store.put('bkt', 'extra.csv', b'id,label,extra\n2,x,drop\n')
        with pytest.raises(SchemaContractError, match='extra'):
            _load(
                pg_hook,
                fake_gcs_hook,
                'public.newcols_load',
                'extra.parquet',
                modes.LoadAppend(),
                modes.RequireExisting(),
                schema_contract=SchemaContract.compatible(new_columns='fail'),
            )
        assert _columns(pg_engine, 'newcols_load') == ['id', 'label']
        assert _rows(pg_engine, 'SELECT id, label FROM public.newcols_load') == [
            (1, 'keep')
        ]
        summary = _load(
            pg_hook,
            fake_gcs_hook,
            'public.newcols_load',
            'extra.csv',
            modes.LoadAppend(),
            modes.RequireExisting(),
            schema_contract=SchemaContract.compatible(),
        )
        assert summary.rows_loaded == 1
        assert _columns(pg_engine, 'newcols_load') == ['id', 'label']
        assert _rows(
            pg_engine,
            'SELECT id, label FROM public.newcols_load ORDER BY id',
        ) == [(1, 'keep'), (2, 'x')]
        summary = _load(
            pg_hook,
            fake_gcs_hook,
            'public.newcols_load',
            'extra3.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
            schema_contract=SchemaContract.evolve(),
        )
        assert summary.rows_loaded == 1
        assert _columns(pg_engine, 'newcols_load') == ['id', 'label', 'extra']
        assert _rows(
            pg_engine,
            'SELECT id, label, extra FROM public.newcols_load ORDER BY id',
        ) == [(1, 'keep', None), (2, 'x', None), (3, 'x', 'drop')]
        with pytest.raises(SchemaContractError, match='extra'):
            _load(
                pg_hook,
                fake_gcs_hook,
                'public.newcols_rs',
                'extra.parquet',
                modes.LoadReaderSafeReplace(),
                modes.RequireExisting(),
                schema_contract=SchemaContract.evolve(),
            )
        assert _columns(pg_engine, 'newcols_rs') == ['id', 'label']
        assert _rows(pg_engine, 'SELECT id, label FROM public.newcols_rs') == [
            (1, 'keep')
        ]


class TestDryRunContracts:
    def test_backend_sql_and_dataframe_dry_run_reports_diffs(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.dry_target ('
            'id INTEGER NOT NULL, amount NUMERIC(10,2), '
            "note TEXT NOT NULL DEFAULT 'd')",
            "INSERT INTO public.dry_target VALUES (1, 5.00, 'seed')",
        )
        backend, tbl = _backend(), _tbl('dry_target')
        contract = SchemaContract.strict()
        dry_sql = backend.execute_sql_to_table(
            "SELECT 2 AS id, 99.123456::NUMERIC(18,4) AS amount, 'x' AS extra",
            tbl,
            modes.Append(),
            dry_run=True,
            schema_contract=contract,
        )
        assert dry_sql.dry_run is True
        assert dry_sql.rows_loaded == 0
        assert dry_sql.validation_errors
        assert dry_sql.validation_warnings
        df = pd.DataFrame({
            'id': [2],
            'amount': [99.123456],
            'extra': ['x'],
        })
        dry_df = backend.write_dataframe(
            df,
            tbl,
            modes.Append(),
            dry_run=True,
            schema_contract=contract,
        )
        assert dry_df.dry_run is True
        assert dry_df.validation_errors
        assert dry_df.validation_warnings
        assert _rows(
            pg_engine,
            'SELECT id, amount, note FROM public.dry_target ORDER BY id',
        ) == [(1, Decimal('5.00'), 'seed')]
        assert _columns(pg_engine, 'dry_target') == ['id', 'amount', 'note']

    def test_load_dry_run_reports_diffs_and_leaves_target_unchanged(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.dry_load ('
            'id INTEGER, amount NUMERIC(10,2), '
            "note TEXT NOT NULL DEFAULT 'd')",
            'CREATE TABLE public.dry_load_evolve (id INTEGER, label TEXT)',
            "INSERT INTO public.dry_load VALUES (1, 5.00, 'seed')",
            "INSERT INTO public.dry_load_evolve VALUES (1, 'keep')",
        )
        bad = pa.table({
            'id': pa.array([2], type=pa.int32()),
            'amount': pa.array([Decimal('99.1234')], type=pa.decimal128(18, 4)),
            'extra': ['x'],
        })
        gcs_store.put('bkt', 'dry_bad.parquet', _parquet_bytes(bad))
        extra = pa.table({
            'id': pa.array([2], type=pa.int32()),
            'label': ['x'],
            'extra': ['drop'],
        })
        gcs_store.put('bkt', 'dry_extra.parquet', _parquet_bytes(extra))
        dry = _load(
            pg_hook,
            fake_gcs_hook,
            'public.dry_load',
            'dry_bad.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
            dry_run=True,
            schema_contract=SchemaContract.strict(),
        )
        assert dry.dry_run is True
        assert dry.validation_errors
        assert dry.validation_warnings
        assert _rows(
            pg_engine,
            'SELECT id, amount, note FROM public.dry_load ORDER BY id',
        ) == [(1, Decimal('5.00'), 'seed')]
        assert _columns(pg_engine, 'dry_load') == ['id', 'amount', 'note']
        dry_evolve = _load(
            pg_hook,
            fake_gcs_hook,
            'public.dry_load_evolve',
            'dry_extra.parquet',
            modes.LoadAppend(),
            modes.RequireExisting(),
            dry_run=True,
            schema_contract=SchemaContract.evolve(),
        )
        assert dry_evolve.dry_run is True
        assert dry_evolve.validation_errors == ()
        assert dry_evolve.validation_warnings
        assert _columns(pg_engine, 'dry_load_evolve') == ['id', 'label']
        assert _rows(pg_engine, 'SELECT id, label FROM public.dry_load_evolve') == [
            (1, 'keep')
        ]


class TestDestructiveModesKeepDestinationIntact:
    def test_backend_replace_delete_insert_merge_rejections(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.destructive_sql (id INTEGER, label TEXT)',
            "INSERT INTO public.destructive_sql VALUES (1, 'a'), (2, 'b')",
        )
        backend, tbl = _backend(), _tbl('destructive_sql')
        src = "SELECT 1 AS id, 'new' AS label, 'extra' AS extra"
        contract = SchemaContract.strict()
        modes_to_check: list[modes.WriteMode] = [
            modes.Replace(truncate=False),
            modes.Replace(truncate=True),
            modes.DeleteInsert(where='id = 1'),
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
        ]
        for mode in modes_to_check:
            with pytest.raises(SchemaContractError):
                backend.execute_sql_to_table(src, tbl, mode, schema_contract=contract)
            assert _rows(
                pg_engine,
                'SELECT id, label FROM public.destructive_sql ORDER BY id',
            ) == [(1, 'a'), (2, 'b')]
            assert _columns(pg_engine, 'destructive_sql') == ['id', 'label']

    def test_load_replace_reader_safe_upsert_delete_insert_rejections(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.destructive_load (id INTEGER, label TEXT)',
            "INSERT INTO public.destructive_load VALUES (1, 'a'), (2, 'b')",
        )
        extra = pa.table({
            'id': pa.array([1], type=pa.int32()),
            'label': ['new'],
            'extra': ['drop'],
        })
        gcs_store.put('bkt', 'destructive.parquet', _parquet_bytes(extra))
        strategies: list[modes.LoadStrategy] = [
            modes.LoadReplace(),
            modes.LoadReaderSafeReplace(),
            modes.LoadUpsert(conflict_columns=('id',)),
            modes.LoadDeleteInsert(where='id = 1'),
        ]
        contract = SchemaContract.strict()
        for strategy in strategies:
            with pytest.raises(SchemaContractError):
                _load(
                    pg_hook,
                    fake_gcs_hook,
                    'public.destructive_load',
                    'destructive.parquet',
                    strategy,
                    modes.RequireExisting(),
                    schema_contract=contract,
                )
            assert _rows(
                pg_engine,
                'SELECT id, label FROM public.destructive_load ORDER BY id',
            ) == [(1, 'a'), (2, 'b')]
            assert _columns(pg_engine, 'destructive_load') == ['id', 'label']


class TestUpsertAndEmptySnapshot:
    def test_load_upsert_with_reordered_jsonl(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.upsert_contract ('
            'id BIGINT PRIMARY KEY, label TEXT, '
            "note TEXT NOT NULL DEFAULT 'd')",
            "INSERT INTO public.upsert_contract VALUES (1, 'old', 'keep')",
        )
        gcs_store.put(
            'bkt',
            'upsert.jsonl',
            b'{"label": "new1", "id": 1}\n{"label": "new2", "id": 2}\n',
        )
        summary = _load(
            pg_hook,
            fake_gcs_hook,
            'public.upsert_contract',
            'upsert.jsonl',
            modes.LoadUpsert(conflict_columns=('id',)),
            modes.RequireExisting(),
            schema_contract=SchemaContract.compatible(nullability='ignore'),
        )
        assert summary.rows_loaded == 2
        assert summary.validation_warnings
        assert _rows(
            pg_engine,
            'SELECT id, label, note FROM public.upsert_contract ORDER BY id',
        ) == [(1, 'new1', 'keep'), (2, 'new2', 'd')]

    def test_empty_jsonl_reader_safe_rejected_missing_required_intact(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: Any,
        fake_gcs_hook: FakeGCSHook,
        gcs_store: FakeGCSStore,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.empty_rs (id INTEGER, label TEXT NOT NULL)',
            "INSERT INTO public.empty_rs VALUES (1, 'keep')",
        )
        gcs_store.put('bkt', 'empty.jsonl', b'')
        with pytest.raises(SchemaContractError, match='label'):
            _load(
                pg_hook,
                fake_gcs_hook,
                'public.empty_rs',
                'empty.jsonl',
                modes.LoadReaderSafeReplace(allow_empty_snapshot=True),
                modes.RequireExisting(),
                source_schema={'id': 'INT64'},
                schema_contract=SchemaContract.compatible(),
            )
        assert _rows(pg_engine, 'SELECT id, label FROM public.empty_rs') == [
            (1, 'keep')
        ]
        assert _columns(pg_engine, 'empty_rs') == ['id', 'label']
