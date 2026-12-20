"""PostgreSQL 16 integration tests for @sql.export and @sql.load (Issue #44)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import text

import airsql._file_io as file_io
from airsql import Table, sql

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from pathlib import Path

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration

_SAO_PAULO = timezone(timedelta(hours=-3), name='America/Sao_Paulo')


def _op(arg: object) -> Any:
    return cast('Any', arg).operator


def _fetch_all(pg_engine: Engine, query: str) -> list[tuple[Any, ...]]:
    with pg_engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(query)).all()]


def _table_exists(pg_engine: Engine, name: str) -> bool:
    with pg_engine.connect() as conn:
        return bool(
            conn.execute(
                text('SELECT to_regclass(:name) IS NOT NULL'),
                {'name': name},
            ).scalar_one()
        )


def _table_columns(pg_engine: Engine, table_name: str) -> list[str]:
    with pg_engine.connect() as conn:
        return list(
            conn
            .execute(
                text("""
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = :tbl
                    ORDER BY ordinal_position
                """),
                {'tbl': table_name},
            )
            .scalars()
            .all()
        )


def _seed_rich_source(pg_engine: Engine) -> None:
    with pg_engine.begin() as conn:
        conn.execute(
            text("""
                CREATE TABLE public.rich_src (
                    row_id BIGINT NOT NULL,
                    txt TEXT,
                    flag BOOLEAN,
                    amt NUMERIC(18, 4),
                    ts_tz TIMESTAMPTZ,
                    ts_naive TIMESTAMP,
                    dt DATE,
                    raw BYTEA,
                    payload JSONB
                )
            """)
        )
        conn.execute(
            text("""
                INSERT INTO public.rich_src
                    (row_id, txt, flag, amt, ts_tz, ts_naive, dt, raw, payload)
                VALUES
                    (1, 'alpha', TRUE, 12345678901234.5678,
                     '2026-01-15T10:00:00+00:00', '2026-01-15 08:30:00',
                     '2026-01-15', E'\\\\x000102ff', '{"k": 1, "ok": true}'::jsonb),
                    (2, 'bravo', FALSE, -99999999999999.9999,
                     '2026-06-20T20:45:12-03:00', '2026-06-20 21:00:00',
                     '2026-06-20', E'\\\\xdeadbeef', '[1, "two", null]'::jsonb),
                    (3, 'scalar-str', TRUE, 0.0000,
                     '2026-03-10T05:15:30+00:00', '2026-03-10 05:15:30',
                     '2026-03-10', E'\\\\x0a0b', '"abc"'::jsonb),
                    (4, 'scalar-bool', FALSE, 42.1250,
                     '2026-04-01T09:00:00-03:00', '2026-04-01 12:00:00',
                     '2026-04-01', E'\\\\xff', 'true'::jsonb),
                    (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
            """)
        )


def _assert_rich_roundtrip_rows(
    rows: list[tuple[Any, ...]], *, expect_jsonb_native: bool
) -> None:
    assert len(rows) == 5
    by_id = {row[0]: row for row in rows}

    r1 = by_id[1]
    assert r1[1:4] == ('alpha', True, Decimal('12345678901234.5678'))
    assert r1[4] == Decimal('12345678901234.5678')
    assert r1[5].astimezone(UTC) == datetime(2026, 1, 15, 10, 0, 0, tzinfo=UTC)
    assert r1[6] == datetime(2026, 1, 15, 8, 30, 0)  # noqa: DTZ001
    assert r1[6].tzinfo is None
    assert r1[7] == date(2026, 1, 15)
    assert bytes(r1[8]) == b'\x00\x01\x02\xff'

    r2 = by_id[2]
    assert r2[1:4] == ('bravo', False, Decimal('-99999999999999.9999'))
    assert r2[5].astimezone(UTC) == datetime(
        2026, 6, 20, 20, 45, 12, tzinfo=_SAO_PAULO
    ).astimezone(UTC)
    assert r2[8] == b'\xde\xad\xbe\xef'

    assert by_id[3][3] == Decimal('0.0000')
    assert by_id[4][3] == Decimal('42.1250')

    if expect_jsonb_native:
        assert r1[9] == {'k': 1, 'ok': True}
        assert r2[9] == [1, 'two', None]
        assert by_id[3][9] == 'abc'
        assert by_id[4][9] is True
    else:
        assert r1[9] == '{"k": 1, "ok": true}'
        assert r2[9] == '[1, "two", null]'
        assert by_id[3][9] == '"abc"'
        assert by_id[4][9] == 'true'

    r5 = by_id[5]
    assert r5[1:] == (None, None, None, None, None, None, None, None, None)


class TestPostgresExportLoadRoundTrip:
    """End-to-end @sql.export -> @sql.load round trips across PG16 types."""

    @pytest.mark.parametrize(
        ('label', 'batch_size', 'max_rows_per_file', 'expected_sharded'),
        [
            ('single', 100, None, False),
            ('sharded', 2, 3, True),
        ],
    )
    def test_rich_types_single_and_sharded_round_trip(
        self,
        tmp_path: Path,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        label: str,
        batch_size: int,
        max_rows_per_file: int | None,
        expected_sharded: bool,
    ) -> None:
        pg_reset()
        _seed_rich_source(pg_engine)
        dst = Table(conn_id='postgres_default', table_name=f'public.rich_dst_{label}')
        dest_file = tmp_path / f'rich_{label}.parquet'

        @sql.export(
            path=f'file://{dest_file}',
            source_conn='postgres_default',
            batch_size=batch_size,
            max_rows_per_file=max_rows_per_file,
        )
        def export_rich() -> str:
            return """
                SELECT
                    row_id,
                    txt,
                    flag,
                    amt,
                    SUM(amt) OVER (PARTITION BY row_id) AS unconstrained_amt,
                    ts_tz,
                    ts_naive,
                    dt,
                    raw,
                    payload
                FROM public.rich_src
                ORDER BY row_id
            """

        @sql.load(output_table=dst, if_exists='replace')
        def load_rich(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        ref = _op(export_rich()).execute({})
        assert ref['sharded'] is expected_sharded
        assert ref['row_count'] == 5
        assert ref['empty'] is False
        assert ref['shard_count'] == (2 if expected_sharded else 1)

        loaded_name = _op(load_rich(ref))._execute_resolved_load(ref)
        assert loaded_name == str(dst)

        select_by_label = {
            'single': (
                'SELECT row_id, txt, flag, amt, unconstrained_amt, '
                'ts_tz, ts_naive, dt, raw, payload '
                'FROM public.rich_dst_single ORDER BY row_id'
            ),
            'sharded': (
                'SELECT row_id, txt, flag, amt, unconstrained_amt, '
                'ts_tz, ts_naive, dt, raw, payload '
                'FROM public.rich_dst_sharded ORDER BY row_id'
            ),
        }
        rows = _fetch_all(pg_engine, select_by_label[label])
        _assert_rich_roundtrip_rows(rows, expect_jsonb_native=False)

        # Loading the same Parquet export into a pre-created table with JSONB preserves native JSONB values
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                    CREATE TABLE public.rich_dst_jsonb (
                        row_id BIGINT NOT NULL,
                        txt TEXT,
                        flag BOOLEAN,
                        amt NUMERIC(18, 4),
                        unconstrained_amt NUMERIC,
                        ts_tz TIMESTAMPTZ,
                        ts_naive TIMESTAMP,
                        dt DATE,
                        raw BYTEA,
                        payload JSONB
                    )
                """)
            )
        jsonb_dst = Table(
            conn_id='postgres_default', table_name='public.rich_dst_jsonb'
        )

        @sql.load(output_table=jsonb_dst, if_exists='truncate')
        def load_jsonb(r: dict[str, Any]) -> dict[str, Any]:
            return r

        _op(load_jsonb(ref))._execute_resolved_load(ref)
        jsonb_rows = _fetch_all(
            pg_engine,
            'SELECT row_id, txt, flag, amt, unconstrained_amt, '
            'ts_tz, ts_naive, dt, raw, payload '
            'FROM public.rich_dst_jsonb ORDER BY row_id',
        )
        _assert_rich_roundtrip_rows(jsonb_rows, expect_jsonb_native=True)


class TestPostgresLoadModesAndSchema:
    """Verify append, replace, truncate, fail, evolve_schema, create_if_missing, timestamp."""

    def test_load_modes_schema_evolution_and_timestamp_column(
        self,
        tmp_path: Path,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                    CREATE TABLE public.mode_src (
                        id BIGINT NOT NULL,
                        name TEXT
                    );
                    INSERT INTO public.mode_src (id, name) VALUES (1, 'a'), (2, 'b');
                """)
            )
        dst = Table(conn_id='postgres_default', table_name='public.mode_dst')

        @sql.export(
            path=f'file://{tmp_path / "base.parquet"}',
            source_conn='postgres_default',
        )
        def export_base() -> str:
            return 'SELECT id, name FROM public.mode_src ORDER BY id'

        base_ref = _op(export_base()).execute({})

        # create_if_missing=False raises when target does not exist
        @sql.load(output_table=dst, if_exists='append', create_if_missing=False)
        def load_missing(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        with pytest.raises(ValueError, match='does not exist'):
            _op(load_missing(base_ref))._execute_resolved_load(base_ref)

        # replace creates table and loads rows
        @sql.load(output_table=dst, if_exists='replace')
        def load_replace(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        _op(load_replace(base_ref))._execute_resolved_load(base_ref)
        assert _fetch_all(
            pg_engine, 'SELECT id, name FROM public.mode_dst ORDER BY id'
        ) == [
            (1, 'a'),
            (2, 'b'),
        ]

        # fail raises when table exists
        @sql.load(output_table=dst, if_exists='fail')
        def load_fail(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        with pytest.raises(ValueError, match='already exists'):
            _op(load_fail(base_ref))._execute_resolved_load(base_ref)

        # append adds rows
        @sql.load(output_table=dst, if_exists='append')
        def load_append(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        _op(load_append(base_ref))._execute_resolved_load(base_ref)
        assert len(_fetch_all(pg_engine, 'SELECT id FROM public.mode_dst')) == 4

        # truncate preserves constraints/indexes while replacing rows
        with pg_engine.begin() as conn:
            conn.execute(
                text('CREATE INDEX idx_mode_dst_name ON public.mode_dst (name)')
            )
            conn.execute(
                text(
                    'ALTER TABLE public.mode_dst ADD CONSTRAINT chk_id_pos CHECK (id > 0)'
                )
            )

        @sql.load(output_table=dst, if_exists='truncate')
        def load_truncate(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        _op(load_truncate(base_ref))._execute_resolved_load(base_ref)
        assert _fetch_all(
            pg_engine, 'SELECT id, name FROM public.mode_dst ORDER BY id'
        ) == [
            (1, 'a'),
            (2, 'b'),
        ]
        idx = _fetch_all(
            pg_engine,
            "SELECT indexname FROM pg_indexes WHERE tablename = 'mode_dst' AND indexname = 'idx_mode_dst_name'",
        )
        assert idx == [('idx_mode_dst_name',)]
        con = _fetch_all(
            pg_engine,
            "SELECT conname FROM pg_constraint WHERE conname = 'chk_id_pos'",
        )
        assert con == [('chk_id_pos',)]

        # evolve_schema=True adds new columns and timestamp_column populates UTC TIMESTAMPTZ
        evo_path = tmp_path / 'evo.parquet'
        pq.write_table(pa.table({'id': [3], 'name': ['c'], 'region': ['br']}), evo_path)

        @sql.load(
            output_table=dst,
            if_exists='append',
            evolve_schema=True,
            timestamp_column='loaded_at',
        )
        def load_evo(p: str) -> str:
            return p

        _op(load_evo(f'file://{evo_path}'))._execute_resolved_load(f'file://{evo_path}')
        assert _table_columns(pg_engine, 'mode_dst') == [
            'id',
            'name',
            'region',
            'loaded_at',
        ]
        evo_row = _fetch_all(
            pg_engine,
            'SELECT id, region, loaded_at FROM public.mode_dst WHERE id = 3',
        )
        assert len(evo_row) == 1
        assert evo_row[0][1] == 'br'
        assert isinstance(evo_row[0][2], datetime)
        assert evo_row[0][2].tzinfo is not None


class TestPostgresEmptyAndAtomicity:
    """Empty 0-row ServerCursor exports and transactional rollback on load failure."""

    def test_empty_export_and_load_matrix(
        self,
        tmp_path: Path,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                    CREATE TABLE public.empty_src (id BIGINT, label TEXT);
                    CREATE TABLE public.pop_dst (id BIGINT, label TEXT);
                    INSERT INTO public.pop_dst (id, label) VALUES (10, 'keep');
                """)
            )

        @sql.export(
            path=f'file://{tmp_path / "empty.parquet"}',
            source_conn='postgres_default',
        )
        def export_empty() -> str:
            return 'SELECT id, label FROM public.empty_src WHERE 1 = 0'

        empty_ref = _op(export_empty()).execute({})
        assert empty_ref['empty'] is True
        assert empty_ref['shard_count'] == 1
        assert empty_ref['row_count'] == 0
        pf = pq.ParquetFile(empty_ref['path'].removeprefix('file://'))
        assert pf.schema_arrow.names == ['id', 'label']

        # replace clears populated table with exact exported schema
        pop_dst = Table(conn_id='postgres_default', table_name='public.pop_dst')

        @sql.load(output_table=pop_dst, if_exists='replace')
        def load_rep(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        _op(load_rep(empty_ref))._execute_resolved_load(empty_ref)
        assert _fetch_all(pg_engine, 'SELECT id, label FROM public.pop_dst') == []
        assert _table_columns(pg_engine, 'pop_dst') == ['id', 'label']

        # truncate clears populated table
        with pg_engine.begin() as conn:
            conn.execute(text("INSERT INTO public.pop_dst VALUES (20, 'wipe')"))

        @sql.load(output_table=pop_dst, if_exists='truncate')
        def load_tr(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        _op(load_tr(empty_ref))._execute_resolved_load(empty_ref)
        assert _fetch_all(pg_engine, 'SELECT id, label FROM public.pop_dst') == []

        # append create_if_empty=True creates empty table
        new_yes = Table(conn_id='postgres_default', table_name='public.new_empty_yes')

        @sql.load(output_table=new_yes, if_exists='append', create_if_empty=True)
        def load_yes(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        _op(load_yes(empty_ref))._execute_resolved_load(empty_ref)
        assert _table_exists(pg_engine, 'public.new_empty_yes') is True
        assert _table_columns(pg_engine, 'new_empty_yes') == ['id', 'label']
        assert _fetch_all(pg_engine, 'SELECT * FROM public.new_empty_yes') == []

        # append create_if_empty=False skips table creation
        new_no = Table(conn_id='postgres_default', table_name='public.new_empty_no')

        @sql.load(output_table=new_no, if_exists='append', create_if_empty=False)
        def load_no(ref: dict[str, Any]) -> dict[str, Any]:
            return ref

        _op(load_no(empty_ref))._execute_resolved_load(empty_ref)
        assert _table_exists(pg_engine, 'public.new_empty_no') is False

    @pytest.mark.parametrize('if_exists', ['replace', 'truncate'])
    def test_multi_shard_failure_rolls_back_atomically_then_retry_succeeds(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        if_exists: str,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                    CREATE TABLE public.atomic_dst (id BIGINT NOT NULL, label TEXT);
                    INSERT INTO public.atomic_dst VALUES (100, 'baseline-1'), (200, 'baseline-2');
                """)
            )

        s1 = tmp_path / 'shard-00000.parquet'
        s2 = tmp_path / 'shard-00001.parquet'
        pq.write_table(pa.table({'id': [1, 2], 'label': ['new-1', 'new-2']}), s1)
        pq.write_table(pa.table({'id': [3, 4], 'label': ['new-3', 'new-4']}), s2)
        src_paths = [f'file://{s1}', f'file://{s2}']
        dst = Table(conn_id='postgres_default', table_name='public.atomic_dst')

        orig_open = file_io._open_seekable_stream
        calls = 0

        @contextmanager
        def _fail_on_second_shard(
            path: Any, *, conn_id: str | None
        ) -> Generator[tuple[Any, int | None]]:
            nonlocal calls
            calls += 1
            # Calls 1-2 happen in _inspect_parquet_sources; calls 3-4 happen inside COPY.
            if calls == 4:
                raise RuntimeError('simulated shard-2 read failure')
            with orig_open(path, conn_id=conn_id) as result:
                yield result

        @sql.load(output_table=dst, if_exists=if_exists)
        def load_atomic(paths: list[str]) -> list[str]:
            return paths

        monkeypatch.setattr(file_io, '_open_seekable_stream', _fail_on_second_shard)
        with pytest.raises(RuntimeError, match='simulated shard-2 read failure'):
            _op(load_atomic(src_paths))._execute_resolved_load(src_paths)
        assert calls == 4

        assert _fetch_all(
            pg_engine, 'SELECT id, label FROM public.atomic_dst ORDER BY id'
        ) == [(100, 'baseline-1'), (200, 'baseline-2')]

        # Retry without failure succeeds cleanly
        monkeypatch.setattr(file_io, '_open_seekable_stream', orig_open)
        _op(load_atomic(src_paths))._execute_resolved_load(src_paths)
        assert _fetch_all(
            pg_engine, 'SELECT id, label FROM public.atomic_dst ORDER BY id'
        ) == [(1, 'new-1'), (2, 'new-2'), (3, 'new-3'), (4, 'new-4')]
