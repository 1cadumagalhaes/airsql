"""PostgreSQL 16 integration tests and smoke benchmarks for Arrow COPY (#81, #94)."""

from __future__ import annotations

import datetime
import io
import json
import logging
import math
import threading
import time
import tracemalloc
from decimal import Decimal
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

import psycopg
import psycopg.errors
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import text

from airsql import modes
from airsql.schema import SchemaContract, SchemaContractError
from airsql.transfers._arrow import (
    ArrowSchemaDriftError,
    ArrowTransportConfig,
    stream_arrow_batches,
)
from airsql.transfers._pg_copy import (
    ArrowCopyFormat,
    PostgresArrowCopyWriter,
    _can_use_fast_binary,
    _encode_jsonb,
    is_adbc_postgresql_available,
    load_arrow_to_postgres,
    load_gcs_to_postgres,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from sqlalchemy import Engine

    from tests.integration.conftest import FakeGCSStore

pytestmark = pytest.mark.integration

_logger = logging.getLogger(__name__)
_SAO_PAULO = ZoneInfo('America/Sao_Paulo')
_BIGNUM_POS = (
    '12345678901234567890123456789012345678.12345678901234567890123456789012345678'
)
_BIGNUM_NEG = (
    '-98765432109876543210987654321098765432.00000000000000000000000000000000000001'
)
_NUM_MAX = Decimal('99999999999999999999999999999.999999999')
_NUM_MIN = Decimal('-99999999999999999999999999999.999999999')
_WKT_SP = 'POINT(-46.6333 -23.5505)'
_TRICKY_STR = 'a,"b"\nc\\d\té — São Paulo 🚀'


class _FakeArrowReader:
    """Minimal ArrowBatchReader implementation for stream_arrow_batches tests."""

    def __init__(
        self,
        batches: list[pa.RecordBatch],
        schema: pa.Schema | None = None,
    ) -> None:
        self._batches = batches
        self._schema = schema
        self.cancelled = False
        self.closed = False

    @property
    def schema(self) -> pa.Schema | None:
        return self._schema

    def iter_batches(self) -> Iterator[pa.RecordBatch]:
        for batch in self._batches:
            if self.cancelled:
                return
            yield batch

    def cancel(self) -> None:
        self.cancelled = True

    def close(self) -> None:
        self.closed = True


def _leftover_staging_tables(pg_engine: Engine) -> list[str]:
    with pg_engine.connect() as conn:
        rows = (
            conn
            .execute(
                text(
                    'SELECT tablename FROM pg_tables '
                    "WHERE schemaname = 'public' AND tablename LIKE '_air_arrow_stg_%' "
                    'ORDER BY tablename'
                )
            )
            .scalars()
            .all()
        )
    return list(rows)


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _primitive_batches(
    total_rows: int,
    batch_size: int,
    *,
    tag: str = 'v1',
) -> Iterator[pa.RecordBatch]:
    for start in range(0, total_rows, batch_size):
        stop = min(start + batch_size, total_rows)
        ids = list(range(start, stop))
        yield pa.record_batch({
            'id': pa.array(ids, type=pa.int64()),
            'val': pa.array([f'{tag}_{i}' for i in ids], type=pa.string()),
            'score': pa.array([float(i) * 0.5 for i in ids], type=pa.float64()),
            'active': pa.array([i % 2 == 0 for i in ids], type=pa.bool_()),
        })


def _create_bq_types_table(pg_engine: Engine) -> None:
    with pg_engine.begin() as conn:
        conn.execute(
            text("""
                CREATE TABLE public.bq_types (
                    id BIGINT PRIMARY KEY,
                    flt DOUBLE PRECISION,
                    flag BOOLEAN,
                    txt TEXT,
                    num NUMERIC(38, 9),
                    bignum NUMERIC,
                    json_col JSONB,
                    int_arr BIGINT[],
                    txt_arr TEXT[],
                    nested_txt_arr TEXT[][],
                    json_arr JSONB,
                    struct_col JSONB,
                    ts_utc TIMESTAMPTZ,
                    ts_sp TIMESTAMPTZ,
                    dt_naive TIMESTAMP,
                    d DATE,
                    tm TIME,
                    raw_bin BYTEA,
                    raw_large BYTEA,
                    raw_fixed BYTEA,
                    geog TEXT
                )
            """)
        )


def _bq_types_schema() -> pa.Schema:
    struct_type = pa.struct([
        pa.field('amount', pa.decimal128(12, 2)),
        pa.field('day', pa.date32()),
        pa.field('at', pa.time64('us')),
        pa.field('raw', pa.binary()),
    ])
    return pa.schema([
        pa.field('id', pa.int64()),
        pa.field('flt', pa.float64()),
        pa.field('flag', pa.bool_()),
        pa.field('txt', pa.string()),
        pa.field('num', pa.decimal128(38, 9)),
        pa.field('bignum', pa.decimal256(76, 38)),
        pa.field(
            'json_col',
            pa.string(),
            metadata={b'ARROW:extension:name': b'google:sqlType:json'},
        ),
        pa.field('int_arr', pa.list_(pa.int64())),
        pa.field('txt_arr', pa.list_(pa.string())),
        pa.field('nested_txt_arr', pa.list_(pa.list_(pa.string()))),
        pa.field('json_arr', pa.list_(pa.string())),
        pa.field('struct_col', struct_type),
        pa.field('ts_utc', pa.timestamp('us', tz='UTC')),
        pa.field('ts_sp', pa.timestamp('us', tz='America/Sao_Paulo')),
        pa.field('dt_naive', pa.timestamp('us')),
        pa.field('d', pa.date32()),
        pa.field('tm', pa.time64('us')),
        pa.field('raw_bin', pa.binary()),
        pa.field('raw_large', pa.large_binary()),
        pa.field('raw_fixed', pa.binary(4)),
        pa.field('geog', pa.string()),
    ])


def _bq_types_batch() -> pa.RecordBatch:
    struct_vals = [
        {
            'amount': Decimal('42.50'),
            'day': datetime.date(1999, 12, 31),
            'at': datetime.time(12, 34, 56, 789012),
            'raw': b'\x00\xff',
        },
        {
            'amount': Decimal('-1.25'),
            'day': datetime.date(1970, 1, 1),
            'at': datetime.time(0, 0, 1, 5),
            'raw': b'\x01\x02',
        },
        None,
    ]
    data = [
        [1, 2, 3],
        [float('nan'), float('inf'), None],
        [True, False, None],
        [_TRICKY_STR, 'plain', None],
        [_NUM_MAX, _NUM_MIN, None],
        [Decimal(_BIGNUM_POS), Decimal(_BIGNUM_NEG), None],
        ['{"a": 1, "b": "x"}', '[1, true, null]', None],
        [[1, 2, None], [], None],
        [['a,b', 'c"d', None], ['ok'], None],
        [[['x,1', 'y"2'], ['z', None]], None, None],
        [['j1', 'j2'], ['j3'], None],
        struct_vals,
        [
            datetime.datetime(2026, 6, 15, 10, 20, 30, 123456, tzinfo=datetime.UTC),
            datetime.datetime(1999, 12, 31, 23, 59, 59, 654321, tzinfo=datetime.UTC),
            None,
        ],
        [
            datetime.datetime(2026, 6, 15, 10, 20, 30, tzinfo=_SAO_PAULO),
            datetime.datetime(1970, 1, 1, 0, 0, 0, tzinfo=_SAO_PAULO),
            None,
        ],
        [
            datetime.datetime(2026, 6, 15, 10, 20, 30, 123456),  # noqa: DTZ001
            datetime.datetime(1999, 12, 31, 23, 59, 59, 1),  # noqa: DTZ001
            None,
        ],
        [datetime.date(1970, 1, 1), datetime.date(1999, 12, 31), None],
        [datetime.time(23, 59, 59, 123456), datetime.time(0, 0, 0, 1), None],
        [b'\x00\xffab', b'', None],
        [b'\x00\x01\xff\xfe', b'xyz', None],
        [b'\x00\xff\x01\x02', b'abcd', None],
        [_WKT_SP, 'POINT(0 0)', None],
    ]
    return pa.RecordBatch.from_arrays(data, schema=_bq_types_schema())


def _assert_bq_row_one(row: Any) -> None:
    assert row.id == 1
    assert math.isnan(row.flt)
    assert row.flag is True
    assert row.txt == _TRICKY_STR
    assert row.num == _NUM_MAX
    assert row.bignum_txt == _BIGNUM_POS
    assert row.json_col == {'a': 1, 'b': 'x'}
    assert row.int_arr == [1, 2, None]
    assert row.txt_arr == ['a,b', 'c"d', None]
    assert row.nested_txt_arr == [['x,1', 'y"2'], ['z', None]]
    assert row.json_arr == ['j1', 'j2']
    assert row.struct_col == {
        'amount': 42.5,
        'day': '1999-12-31',
        'at': '12:34:56.789012',
        'raw': '\\x00ff',
    }


def _assert_bq_row_one_temporal_and_binary(row: Any) -> None:
    expected_utc = datetime.datetime(
        2026, 6, 15, 10, 20, 30, 123456, tzinfo=datetime.UTC
    )
    expected_sp = datetime.datetime(2026, 6, 15, 10, 20, 30, tzinfo=_SAO_PAULO)
    assert row.ts_utc == expected_utc
    assert row.ts_sp == expected_sp
    assert row.dt_naive == datetime.datetime(2026, 6, 15, 10, 20, 30, 123456)  # noqa: DTZ001
    assert row.d == datetime.date(1970, 1, 1)
    assert row.tm == datetime.time(23, 59, 59, 123456)
    assert bytes(row.raw_bin) == b'\x00\xffab'
    assert bytes(row.raw_large) == b'\x00\x01\xff\xfe'
    assert bytes(row.raw_fixed) == b'\x00\xff\x01\x02'
    assert row.geog == _WKT_SP


def _assert_bq_row_two(row: Any) -> None:
    assert row.id == 2
    assert math.isinf(row.flt)
    assert row.flt > 0
    assert row.flag is False
    assert row.num == _NUM_MIN
    assert row.bignum_txt == _BIGNUM_NEG
    assert row.json_col == [1, True, None]
    assert row.d == datetime.date(1999, 12, 31)
    assert row.tm == datetime.time(0, 0, 0, 1)
    assert bytes(row.raw_bin) == b''
    assert bytes(row.raw_fixed) == b'abcd'


def _assert_bq_row_three_all_nulls(row: Any) -> None:
    assert row.id == 3
    for col in (
        'flt',
        'flag',
        'txt',
        'num',
        'bignum_txt',
        'json_col',
        'int_arr',
        'txt_arr',
        'nested_txt_arr',
        'json_arr',
        'struct_col',
        'ts_utc',
        'ts_sp',
        'dt_naive',
        'd',
        'tm',
        'raw_bin',
        'raw_large',
        'raw_fixed',
        'geog',
    ):
        assert getattr(row, col) is None, f'Expected {col} to be NULL on row 3'


class TestBigQueryArrowTypeCoverage:
    """Full BigQuery Arrow type round-trip across CSV and binary COPY formats."""

    @pytest.mark.parametrize('copy_format', ['csv', 'binary'])
    def test_full_bq_arrow_types_round_trip(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        copy_format: ArrowCopyFormat,
    ) -> None:
        pg_reset()
        _create_bq_types_table(pg_engine)
        batch = _bq_types_batch()

        summary = load_arrow_to_postgres(
            pg_hook,
            'public.bq_types',
            [batch],
            copy_format=copy_format,
        )
        assert summary.rows_loaded == 3
        assert summary.format_used == copy_format

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, flt, flag, txt, num, bignum::text AS bignum_txt, '
                    'json_col, int_arr, txt_arr, nested_txt_arr, json_arr, '
                    'struct_col, ts_utc, ts_sp, dt_naive, d, tm, '
                    'raw_bin, raw_large, raw_fixed, geog '
                    'FROM public.bq_types ORDER BY id'
                )
            ).fetchall()

        assert len(rows) == 3
        _assert_bq_row_one(rows[0])
        _assert_bq_row_one_temporal_and_binary(rows[0])
        _assert_bq_row_two(rows[1])
        _assert_bq_row_three_all_nulls(rows[2])

    @pytest.mark.parametrize('copy_format', ['csv', 'binary'])
    def test_null_first_batch_followed_by_typed_batch(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        copy_format: ArrowCopyFormat,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.null_first (id BIGINT PRIMARY KEY, val BIGINT, txt TEXT)'
                )
            )
        batch_null = pa.record_batch(
            [
                pa.array([1], type=pa.int64()),
                pa.array([None], type=pa.null()),
                pa.array([None], type=pa.null()),
            ],
            names=['id', 'val', 'txt'],
        )
        batch_typed = pa.record_batch(
            [
                pa.array([2], type=pa.int64()),
                pa.array([99], type=pa.int64()),
                pa.array(['typed'], type=pa.string()),
            ],
            names=['id', 'val', 'txt'],
        )

        summary = load_arrow_to_postgres(
            pg_hook,
            'public.null_first',
            [batch_null, batch_typed],
            copy_format=copy_format,
        )
        assert summary.rows_loaded == 2

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, val, txt FROM public.null_first ORDER BY id')
            ).fetchall()
        assert rows == [(1, None, None), (2, 99, 'typed')]

    @pytest.mark.parametrize('copy_format', ['csv', 'binary'])
    def test_empty_stream_create_if_empty_and_zero_row_schema(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        copy_format: ArrowCopyFormat,
    ) -> None:
        pg_reset()
        empty_schema = pa.schema([
            pa.field('id', pa.int64()),
            pa.field('label', pa.string()),
            pa.field('amount', pa.float64()),
        ])
        zero_batch = pa.RecordBatch.from_arrays(
            [
                pa.array([], type=pa.int64()),
                pa.array([], type=pa.string()),
                pa.array([], type=pa.float64()),
            ],
            schema=empty_schema,
        )

        summary = load_arrow_to_postgres(
            pg_hook,
            'public.empty_created',
            [zero_batch],
            table_creation=modes.CreateTable(create_if_empty=True),
            copy_format=copy_format,
        )
        assert summary.rows_loaded == 0

        with pg_engine.connect() as conn:
            cols = conn.execute(
                text(
                    'SELECT column_name, data_type FROM information_schema.columns '
                    "WHERE table_schema = 'public' AND table_name = 'empty_created' "
                    'ORDER BY ordinal_position'
                )
            ).fetchall()
            count = conn.execute(
                text('SELECT count(*) FROM public.empty_created')
            ).scalar_one()

        assert cols == [
            ('id', 'bigint'),
            ('label', 'text'),
            ('amount', 'double precision'),
        ]
        assert count == 0


class TestBinaryCopyPaths:
    """Fast binary encoder path and mixed general binary fallback path."""

    def test_fast_binary_all_supported_types_and_jsonb_framing(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                    CREATE TABLE public.fast_bin (
                        b BOOL,
                        i2 INT2,
                        i4 INT4,
                        i8 INT8,
                        f4 FLOAT4,
                        f8 FLOAT8,
                        txt TEXT,
                        raw BYTEA,
                        d DATE,
                        t TIME,
                        ts TIMESTAMP,
                        tstz TIMESTAMPTZ,
                        j JSON,
                        jb JSONB
                    )
                """)
            )
        pg_cols = {
            'b': 'bool',
            'i2': 'int2',
            'i4': 'int4',
            'i8': 'int8',
            'f4': 'float4',
            'f8': 'float8',
            'txt': 'text',
            'raw': 'bytea',
            'd': 'date',
            't': 'time',
            'ts': 'timestamp',
            'tstz': 'timestamptz',
            'j': 'json',
            'jb': 'jsonb',
        }
        assert _can_use_fast_binary(list(pg_cols), pg_cols) is True
        assert _encode_jsonb({'k': 'v'}).startswith(b'\x01')

        batch = pa.record_batch({
            'b': pa.array([True, False], type=pa.bool_()),
            'i2': pa.array([12, -3], type=pa.int16()),
            'i4': pa.array([1000, -2000], type=pa.int32()),
            'i8': pa.array([5_000_000_000, -5_000_000_000], type=pa.int64()),
            'f4': pa.array([1.5, -2.5], type=pa.float32()),
            'f8': pa.array([3.125, -4.25], type=pa.float64()),
            'txt': pa.array(['hello', 'world'], type=pa.string()),
            'raw': pa.array([b'\x00\xff', b'ok'], type=pa.binary()),
            'd': pa.array(
                [datetime.date(1975, 5, 20), datetime.date(2026, 1, 2)],
                type=pa.date32(),
            ),
            't': pa.array(
                [datetime.time(8, 30, 15, 500), datetime.time(23, 59, 0, 1)],
                type=pa.time64('us'),
            ),
            'ts': pa.array(
                [
                    datetime.datetime(1999, 12, 31, 23, 59, 59, 100),  # noqa: DTZ001
                    datetime.datetime(2026, 6, 1, 12, 0, 0, 200),  # noqa: DTZ001
                ],
                type=pa.timestamp('us'),
            ),
            'tstz': pa.array(
                [
                    datetime.datetime(1999, 12, 31, 23, 59, 59, tzinfo=datetime.UTC),
                    datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=_SAO_PAULO),
                ],
                type=pa.timestamp('us', tz='UTC'),
            ),
            'j': pa.array(['{"a": 1}', '[1, 2]'], type=pa.string()),
            'jb': pa.array(['{"k": "v"}', '{"n": 2}'], type=pa.string()),
        })

        summary = load_arrow_to_postgres(
            pg_hook,
            'public.fast_bin',
            [batch],
            copy_format='binary',
        )
        assert summary.rows_loaded == 2
        assert summary.format_used == 'binary'

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT b, i2, i4, i8, f4, f8, txt, raw, d, t, ts, tstz, j, jb '
                    'FROM public.fast_bin ORDER BY i2 DESC'
                )
            ).fetchall()

        assert rows[0][0:8] == (
            True,
            12,
            1000,
            5_000_000_000,
            1.5,
            3.125,
            'hello',
            b'\x00\xff',
        )
        assert rows[0][8] == datetime.date(1975, 5, 20)
        assert rows[0][9] == datetime.time(8, 30, 15, 500)
        assert rows[0][10] == datetime.datetime(1999, 12, 31, 23, 59, 59, 100)  # noqa: DTZ001
        assert rows[0][11] == datetime.datetime(
            1999, 12, 31, 23, 59, 59, tzinfo=datetime.UTC
        )
        assert rows[0][12] == {'a': 1}
        assert rows[0][13] == {'k': 'v'}
        assert rows[1][13] == {'n': 2}

    def test_mixed_general_binary_path(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                    CREATE TABLE public.mixed_bin (
                        id INT4 PRIMARY KEY,
                        amount NUMERIC(12, 2),
                        code CHAR(5),
                        ip INET,
                        net CIDR,
                        tz_time TIMETZ,
                        matrix TEXT[][]
                    )
                """)
            )
        pg_cols = {
            'id': 'int4',
            'amount': 'numeric',
            'code': 'bpchar',
            'ip': 'inet',
            'net': 'cidr',
            'tz_time': 'timetz',
            'matrix': '_text',
        }
        assert _can_use_fast_binary(list(pg_cols), pg_cols) is False

        batch = pa.record_batch({
            'id': pa.array([1, 2], type=pa.int32()),
            'amount': pa.array(
                [Decimal('1234.56'), Decimal('-99.01')],
                type=pa.decimal128(12, 2),
            ),
            'code': pa.array(['AB', 'XYZ12'], type=pa.string()),
            'ip': pa.array(['10.0.0.1/32', '192.168.1.5'], type=pa.string()),
            'net': pa.array(['10.0.0.0/8', '192.168.0.0/16'], type=pa.string()),
            'tz_time': pa.array(
                ['10:15:30+00:00', '22:00:00-03:00'],
                type=pa.string(),
            ),
            'matrix': pa.array(
                [[['a', 'b'], ['c', 'd']], [['e,f', 'g"h']]],
                type=pa.list_(pa.list_(pa.string())),
            ),
        })

        summary = load_arrow_to_postgres(
            pg_hook,
            'public.mixed_bin',
            [batch],
            copy_format='binary',
        )
        assert summary.rows_loaded == 2
        assert summary.format_used == 'binary'

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, amount, code, ip::text, net::text, tz_time::text, matrix '
                    'FROM public.mixed_bin ORDER BY id'
                )
            ).fetchall()

        assert rows[0] == (
            1,
            Decimal('1234.56'),
            'AB   ',
            '10.0.0.1/32',
            '10.0.0.0/8',
            '10:15:30+00',
            [['a', 'b'], ['c', 'd']],
        )
        assert rows[1] == (
            2,
            Decimal('-99.01'),
            'XYZ12',
            '192.168.1.5/32',
            '192.168.0.0/16',
            '22:00:00-03',
            [['e,f', 'g"h']],
        )


def _observe_snap_rows(
    pg_conn_url: str,
    stop: threading.Event,
    observed: list[tuple[int, str | None, str | None]],
    errors: list[BaseException],
) -> None:
    try:
        with psycopg.connect(pg_conn_url) as conn, conn.cursor() as cur:
            while not stop.is_set():
                cur.execute('SELECT count(*), min(tag), max(tag) FROM public.snap_tbl')
                row = cur.fetchone()
                assert row is not None
                observed.append((int(row[0]), row[1], row[2]))
    except BaseException as exc:  # noqa: BLE001
        errors.append(exc)


def _slow_snap_batches() -> Iterator[pa.RecordBatch]:
    for idx in range(6):
        start = idx * 50
        yield pa.record_batch({
            'id': pa.array(list(range(start, start + 50)), type=pa.int64()),
            'tag': pa.array(['new'] * 50, type=pa.string()),
        })
        time.sleep(0.01)


class TestArrowLoadStrategies:
    """All 6 load strategies via load_arrow_to_postgres."""

    def test_append_replace_and_delete_insert(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.orders (id BIGINT PRIMARY KEY, region TEXT, amt DOUBLE PRECISION)'
                )
            )
        b1 = pa.record_batch({
            'id': pa.array([1, 2], type=pa.int64()),
            'region': pa.array(['US', 'EU'], type=pa.string()),
            'amt': pa.array([10.0, 20.0], type=pa.float64()),
        })
        load_arrow_to_postgres(
            pg_hook, 'public.orders', [b1], strategy=modes.LoadAppend()
        )

        b2 = pa.record_batch({
            'id': pa.array([3], type=pa.int64()),
            'region': pa.array(['US'], type=pa.string()),
            'amt': pa.array([30.0], type=pa.float64()),
        })
        load_arrow_to_postgres(
            pg_hook, 'public.orders', [b2], strategy=modes.LoadAppend()
        )

        b3 = pa.record_batch({
            'id': pa.array([4], type=pa.int64()),
            'region': pa.array(['US'], type=pa.string()),
            'amt': pa.array([99.0], type=pa.float64()),
        })
        load_arrow_to_postgres(
            pg_hook,
            'public.orders',
            [b3],
            strategy=modes.LoadDeleteInsert(where="region = 'US'"),
        )
        with pg_engine.connect() as conn:
            rows_di = conn.execute(
                text('SELECT id, region FROM public.orders ORDER BY id')
            ).fetchall()
        assert rows_di == [(2, 'EU'), (4, 'US')]

        b4 = pa.record_batch({
            'id': pa.array([10], type=pa.int64()),
            'region': pa.array(['APAC'], type=pa.string()),
            'amt': pa.array([5.0], type=pa.float64()),
        })
        load_arrow_to_postgres(
            pg_hook, 'public.orders', [b4], strategy=modes.LoadReplace()
        )
        with pg_engine.connect() as conn:
            rows_rep = conn.execute(
                text('SELECT id, region FROM public.orders ORDER BY id')
            ).fetchall()
        assert rows_rep == [(10, 'APAC')]

    def test_reader_safe_replace_atomic_swap_and_guards(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text('CREATE TABLE public.snap_tbl (id BIGINT PRIMARY KEY, tag TEXT)')
            )
        old_batch = pa.record_batch({
            'id': pa.array(list(range(200)), type=pa.int64()),
            'tag': pa.array(['old'] * 200, type=pa.string()),
        })
        load_arrow_to_postgres(pg_hook, 'public.snap_tbl', [old_batch])

        with pytest.raises(ValueError, match='LoadReaderSafeReplace'):
            load_arrow_to_postgres(
                pg_hook,
                'public.snap_tbl',
                [old_batch],
                strategy=modes.LoadReaderSafeReplace(),
                table_creation=modes.CreateTable(),
            )

        observed: list[tuple[int, str | None, str | None]] = []
        reader_errors: list[BaseException] = []
        stop = threading.Event()
        thread = threading.Thread(
            target=_observe_snap_rows,
            args=(pg_conn_url, stop, observed, reader_errors),
            daemon=True,
        )
        thread.start()
        try:
            time.sleep(0.02)
            summary = load_arrow_to_postgres(
                pg_hook,
                'public.snap_tbl',
                _slow_snap_batches(),
                strategy=modes.LoadReaderSafeReplace(),
            )
            assert summary.rows_loaded == 300
            time.sleep(0.02)
        finally:
            stop.set()
            thread.join(timeout=5.0)

        assert not thread.is_alive()
        assert not reader_errors
        assert observed
        assert all(
            obs in {(200, 'old', 'old'), (300, 'new', 'new')} for obs in observed
        )

        empty_schema = pa.schema([
            pa.field('id', pa.int64()),
            pa.field('tag', pa.string()),
        ])
        with pytest.raises(ValueError, match='empty'):
            load_arrow_to_postgres(
                pg_hook,
                'public.snap_tbl',
                [],
                schema=empty_schema,
                strategy=modes.LoadReaderSafeReplace(allow_empty_snapshot=False),
            )
        with pg_engine.connect() as conn:
            assert (
                conn.execute(text('SELECT count(*) FROM public.snap_tbl')).scalar_one()
                == 300
            )

        load_arrow_to_postgres(
            pg_hook,
            'public.snap_tbl',
            [],
            schema=empty_schema,
            strategy=modes.LoadReaderSafeReplace(allow_empty_snapshot=True),
        )
        with pg_engine.connect() as conn:
            assert (
                conn.execute(text('SELECT count(*) FROM public.snap_tbl')).scalar_one()
                == 0
            )

    def test_upsert_dedupe_and_update_where(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                    CREATE TABLE public.ver_items (
                        id BIGINT PRIMARY KEY,
                        version INT4 NOT NULL,
                        val TEXT NOT NULL
                    );
                    INSERT INTO public.ver_items (id, version, val)
                    VALUES (1, 5, 'v5'), (2, 2, 'v2');
                """)
            )
        b1 = pa.record_batch({
            'id': pa.array([1, 2], type=pa.int64()),
            'version': pa.array([3, 1], type=pa.int32()),
            'val': pa.array(['stale', 'old-dup'], type=pa.string()),
        })
        b2 = pa.record_batch({
            'id': pa.array([2, 3], type=pa.int64()),
            'version': pa.array([4, 1], type=pa.int32()),
            'val': pa.array(['newer-wins', 'fresh'], type=pa.string()),
        })
        load_arrow_to_postgres(
            pg_hook,
            'public.ver_items',
            [b1, b2],
            strategy=modes.LoadUpsert(
                conflict_columns=('id',),
                update_where='EXCLUDED.version > target.version',
            ),
        )
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, version, val FROM public.ver_items ORDER BY id')
            ).fetchall()
        assert rows == [(1, 5, 'v5'), (2, 4, 'newer-wins'), (3, 1, 'fresh')]

    def test_partition_swap_date_range(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        init = pa.record_batch({
            'id': pa.array([1, 2], type=pa.int64()),
            'dt': pa.array(
                [datetime.date(2026, 5, 1), datetime.date(2026, 5, 2)],
                type=pa.date32(),
            ),
            'val': pa.array(['a', 'b'], type=pa.string()),
        })
        load_arrow_to_postgres(
            pg_hook,
            'public.daily_parts',
            [init],
            strategy=modes.LoadPartitionSwap(column='dt'),
            table_creation=modes.CreateTable(
                source_schema={'id': 'INT64', 'dt': 'DATE', 'val': 'STRING'}
            ),
        )
        swap = pa.record_batch({
            'id': pa.array([10], type=pa.int64()),
            'dt': pa.array([datetime.date(2026, 5, 1)], type=pa.date32()),
            'val': pa.array(['replaced'], type=pa.string()),
        })
        load_arrow_to_postgres(
            pg_hook,
            'public.daily_parts',
            [swap],
            strategy=modes.LoadPartitionSwap(column='dt'),
            source_schema={'id': 'INT64', 'dt': 'DATE', 'val': 'STRING'},
        )
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, dt, val FROM public.daily_parts ORDER BY id')
            ).fetchall()
        assert rows == [
            (2, datetime.date(2026, 5, 2), 'b'),
            (10, datetime.date(2026, 5, 1), 'replaced'),
        ]


class TestArrowSchemaContractAndDryRun:
    """SchemaContract strict, compatible, evolve, and dry_run on PostgreSQL 16."""

    def test_strict_compatible_evolve_and_dry_run(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.contract_tbl (id BIGINT PRIMARY KEY, name TEXT)'
                )
            )

        extra_schema = pa.schema([
            pa.field('extra', pa.string()),
            pa.field('name', pa.string()),
            pa.field('id', pa.int64(), nullable=False),
        ])
        extra_batch = pa.RecordBatch.from_arrays(
            [
                pa.array(['x'], type=pa.string()),
                pa.array(['alice'], type=pa.string()),
                pa.array([1], type=pa.int64()),
            ],
            schema=extra_schema,
        )
        with pytest.raises(SchemaContractError):
            load_arrow_to_postgres(
                pg_hook,
                'public.contract_tbl',
                [extra_batch],
                schema_contract=SchemaContract.strict(),
            )

        changed_batch = pa.record_batch({
            'id': pa.array(['not-an-int'], type=pa.string()),
            'name': pa.array(['bob'], type=pa.string()),
        })
        with pytest.raises(SchemaContractError):
            load_arrow_to_postgres(
                pg_hook,
                'public.contract_tbl',
                [changed_batch],
                schema_contract=SchemaContract.strict(),
            )

        compat_summary = load_arrow_to_postgres(
            pg_hook,
            'public.contract_tbl',
            [extra_batch],
            schema_contract=SchemaContract.compatible(),
        )
        assert compat_summary.rows_loaded == 1

        evolve_schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            pa.field('name', pa.string()),
            pa.field('score', pa.float64()),
        ])
        evolve_batch = pa.RecordBatch.from_arrays(
            [
                pa.array([2], type=pa.int64()),
                pa.array(['carol'], type=pa.string()),
                pa.array([9.5], type=pa.float64()),
            ],
            schema=evolve_schema,
        )
        dry_summary = load_arrow_to_postgres(
            pg_hook,
            'public.contract_tbl',
            [],
            schema=evolve_batch.schema,
            schema_contract=SchemaContract.evolve(),
            dry_run=True,
        )
        assert dry_summary.dry_run is True
        assert dry_summary.rows_loaded == 0
        with pg_engine.connect() as conn:
            cols_before = (
                conn
                .execute(
                    text(
                        'SELECT column_name FROM information_schema.columns '
                        "WHERE table_schema = 'public' AND table_name = 'contract_tbl' "
                        'ORDER BY ordinal_position'
                    )
                )
                .scalars()
                .all()
            )
            count_before = conn.execute(
                text('SELECT count(*) FROM public.contract_tbl')
            ).scalar_one()
        assert cols_before == ['id', 'name']
        assert count_before == 1

        evolve_summary = load_arrow_to_postgres(
            pg_hook,
            'public.contract_tbl',
            [evolve_batch],
            schema_contract=SchemaContract.evolve(),
        )
        assert evolve_summary.rows_loaded == 1
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, name, score FROM public.contract_tbl ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'alice', None), (2, 'carol', 9.5)]


class TestArrowCopyWriterAndStreamer:
    """PostgresArrowCopyWriter combined with stream_arrow_batches."""

    @pytest.mark.parametrize('copy_format', ['csv', 'binary'])
    def test_writer_with_stream_arrow_batches_null_first(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        copy_format: ArrowCopyFormat,
    ) -> None:
        pg_reset()
        init_schema = pa.schema([
            pa.field('id', pa.int64()),
            pa.field('metric', pa.int64()),
        ])
        b_null = pa.record_batch(
            [
                pa.array([1], type=pa.int64()),
                pa.array([None], type=pa.null()),
            ],
            names=['id', 'metric'],
        )
        b_typed = pa.record_batch(
            [
                pa.array([2], type=pa.int64()),
                pa.array([42], type=pa.int64()),
            ],
            names=['id', 'metric'],
        )
        reader = _FakeArrowReader([b_null, b_typed], schema=init_schema)
        writer = PostgresArrowCopyWriter(
            pg_hook,
            'public.streamed_tbl',
            schema=init_schema,
            table_creation=modes.CreateTable(),
            copy_format=copy_format,
        )

        stats = stream_arrow_batches(reader, writer)
        assert stats.rows_transferred == 2
        assert stats.batches_transferred == 2
        assert reader.closed is True

        with pg_engine.connect() as conn:
            dtype = conn.execute(
                text(
                    'SELECT data_type FROM information_schema.columns '
                    "WHERE table_schema = 'public' AND table_name = 'streamed_tbl' "
                    "AND column_name = 'metric'"
                )
            ).scalar_one()
            rows = conn.execute(
                text('SELECT id, metric FROM public.streamed_tbl ORDER BY id')
            ).fetchall()
        assert dtype == 'bigint'
        assert rows == [(1, None), (2, 42)]

    @pytest.mark.parametrize('copy_format', ['csv', 'binary'])
    def test_writer_post_finalize_raises_and_mid_stream_abort_rolls_back(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        copy_format: ArrowCopyFormat,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.writer_guard (id BIGINT PRIMARY KEY, val TEXT)'
                )
            )
        batch1 = pa.record_batch({
            'id': pa.array([1], type=pa.int64()),
            'val': pa.array(['ok'], type=pa.string()),
        })
        writer = PostgresArrowCopyWriter(
            pg_hook,
            'public.writer_guard',
            copy_format=copy_format,
        )
        try:
            writer.write_batch(batch1)
            writer.finalize()
            with pytest.raises(RuntimeError, match='finalized'):
                writer.write_batch(batch1)
        finally:
            writer.close()

        writer_abort = PostgresArrowCopyWriter(
            pg_hook,
            'public.writer_guard',
            copy_format=copy_format,
        )
        try:
            batch2 = pa.record_batch({
                'id': pa.array([2], type=pa.int64()),
                'val': pa.array(['rolled-back'], type=pa.string()),
            })
            writer_abort.write_batch(batch2)
            writer_abort.abort(RuntimeError('mid-stream failure'))
        finally:
            writer_abort.close()

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, val FROM public.writer_guard ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'ok')]


class TestParallelArrowCopy:
    """Multi-connection parallel COPY across strategies and error cleanup."""

    @pytest.mark.parametrize(
        ('copy_format', 'workers'),
        [('csv', 2), ('csv', 4), ('binary', 2), ('binary', 4)],
    )
    def test_parallel_copy_strategies_and_no_leftover_staging(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        copy_format: ArrowCopyFormat,
        workers: int,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.par_tbl (id BIGINT PRIMARY KEY, val TEXT, score DOUBLE PRECISION, active BOOL)'
                )
            )
        total = 400
        load_arrow_to_postgres(
            pg_hook,
            'public.par_tbl',
            _primitive_batches(total, 50, tag='app'),
            strategy=modes.LoadAppend(),
            copy_format=copy_format,
            parallel_copy_workers=workers,
        )
        with pg_engine.connect() as conn:
            assert (
                conn.execute(text('SELECT count(*) FROM public.par_tbl')).scalar_one()
                == total
            )
        assert _leftover_staging_tables(pg_engine) == []

        load_arrow_to_postgres(
            pg_hook,
            'public.par_tbl',
            _primitive_batches(200, 40, tag='rep'),
            strategy=modes.LoadReplace(),
            copy_format=copy_format,
            parallel_copy_workers=workers,
        )
        load_arrow_to_postgres(
            pg_hook,
            'public.par_tbl',
            _primitive_batches(150, 30, tag='snap'),
            strategy=modes.LoadReaderSafeReplace(),
            copy_format=copy_format,
            parallel_copy_workers=workers,
        )
        di_batch = pa.record_batch({
            'id': pa.array([1000, 1001], type=pa.int64()),
            'val': pa.array(['di_1000', 'di_1001'], type=pa.string()),
            'score': pa.array([1.0, 2.0], type=pa.float64()),
            'active': pa.array([True, False], type=pa.bool_()),
        })
        load_arrow_to_postgres(
            pg_hook,
            'public.par_tbl',
            [di_batch],
            strategy=modes.LoadDeleteInsert(where='id < 10'),
            copy_format=copy_format,
            parallel_copy_workers=workers,
        )
        with pg_engine.connect() as conn:
            assert (
                conn.execute(text('SELECT count(*) FROM public.par_tbl')).scalar_one()
                == 142
            )
            di_vals = conn.execute(
                text('SELECT id, val FROM public.par_tbl WHERE id >= 1000 ORDER BY id')
            ).fetchall()
        assert di_vals == [(1000, 'di_1000'), (1001, 'di_1001')]
        assert _leftover_staging_tables(pg_engine) == []

    @pytest.mark.parametrize(
        ('copy_format', 'workers'),
        [
            ('csv', 1),
            ('binary', 1),
            ('csv', 2),
            ('csv', 4),
            ('binary', 2),
            ('binary', 4),
        ],
    )
    def test_parallel_copy_upsert_last_row_wins_with_source_seq(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        copy_format: ArrowCopyFormat,
        workers: int,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text('CREATE TABLE public.par_upsert (id BIGINT PRIMARY KEY, val TEXT)')
            )
        batches = [
            pa.record_batch({
                'id': pa.array([1, 2, 1], type=pa.int64()),
                'val': pa.array(['a', 'b', 'c'], type=pa.string()),
                '_airsql_seq': pa.array([999, 998, 997], type=pa.int64()),
            }),
            pa.record_batch({
                'id': pa.array([2, 3], type=pa.int64()),
                'val': pa.array(['b-mid', 'x'], type=pa.string()),
                '_airsql_seq': pa.array([500, 499], type=pa.int64()),
            }),
            pa.record_batch({
                'id': pa.array([1, 2], type=pa.int64()),
                'val': pa.array(['final-1', 'final-2'], type=pa.string()),
                '_airsql_seq': pa.array([1, 2], type=pa.int64()),
            }),
        ]
        load_arrow_to_postgres(
            pg_hook,
            'public.par_upsert',
            batches,
            strategy=modes.LoadUpsert(conflict_columns=('id',)),
            copy_format=copy_format,
            parallel_copy_workers=workers,
        )
        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, val FROM public.par_upsert ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'final-1'), (2, 'final-2'), (3, 'x')]
        assert _leftover_staging_tables(pg_engine) == []

    def test_parallel_copy_rollback_and_cleanup_on_errors(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.par_err (id BIGINT PRIMARY KEY, val TEXT NOT NULL);'
                    "INSERT INTO public.par_err (id, val) VALUES (0, 'seed');"
                )
            )

        bad_null_batches = [
            pa.record_batch({
                'id': pa.array([1], type=pa.int64()),
                'val': pa.array(['ok'], type=pa.string()),
            }),
            pa.record_batch({
                'id': pa.array([2], type=pa.int64()),
                'val': pa.array([None], type=pa.string()),
            }),
        ]
        with pytest.raises(psycopg.errors.NotNullViolation):
            load_arrow_to_postgres(
                pg_hook,
                'public.par_err',
                bad_null_batches,
                strategy=modes.LoadAppend(),
                parallel_copy_workers=2,
            )
        assert _leftover_staging_tables(pg_engine) == []

        def _failing_producer() -> Iterator[pa.RecordBatch]:
            yield pa.record_batch({
                'id': pa.array([10], type=pa.int64()),
                'val': pa.array(['ok'], type=pa.string()),
            })
            raise RuntimeError('producer boom')

        with pytest.raises(RuntimeError, match='producer boom'):
            load_arrow_to_postgres(
                pg_hook,
                'public.par_err',
                _failing_producer(),
                strategy=modes.LoadAppend(),
                parallel_copy_workers=2,
            )
        assert _leftover_staging_tables(pg_engine) == []

        drift_batches = [
            pa.record_batch({
                'id': pa.array([20], type=pa.int64()),
                'val': pa.array(['ok'], type=pa.string()),
            }),
            pa.record_batch({
                'id': pa.array(['wrong-type'], type=pa.string()),
                'val': pa.array(['bad'], type=pa.string()),
            }),
        ]
        with pytest.raises(ArrowSchemaDriftError):
            load_arrow_to_postgres(
                pg_hook,
                'public.par_err',
                drift_batches,
                strategy=modes.LoadAppend(),
                parallel_copy_workers=2,
                stream_config=ArrowTransportConfig(validate_batch_schema=True),
            )
        assert _leftover_staging_tables(pg_engine) == []

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, val FROM public.par_err ORDER BY id')
            ).fetchall()
        assert rows == [(0, 'seed')]


class TestAdbcAndAutoCopyFormat:
    """Optional ADBC PostgreSQL driver and auto copy format fallback."""

    def test_adbc_append_and_replace(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        if not is_adbc_postgresql_available():
            pytest.skip('adbc-driver-postgresql not installed')
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.adbc_tbl (id BIGINT, val TEXT, score DOUBLE PRECISION, active BOOL)'
                )
            )
        batch1 = next(_primitive_batches(100, 100, tag='adbc1'))
        s_app = load_arrow_to_postgres(
            pg_hook,
            'public.adbc_tbl',
            [batch1],
            strategy=modes.LoadAppend(),
            copy_format='adbc',
        )
        assert s_app.rows_loaded == 100
        assert s_app.format_used == 'adbc'

        batch2 = next(_primitive_batches(25, 25, tag='adbc2'))
        s_rep = load_arrow_to_postgres(
            pg_hook,
            'public.adbc_tbl',
            [batch2],
            strategy=modes.LoadReplace(),
            copy_format='adbc',
        )
        assert s_rep.rows_loaded == 25
        with pg_engine.connect() as conn:
            assert (
                conn.execute(text('SELECT count(*) FROM public.adbc_tbl')).scalar_one()
                == 25
            )

    def test_auto_format_succeeds_via_fallback(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.auto_tbl (id BIGINT PRIMARY KEY, val TEXT, score DOUBLE PRECISION, active BOOL)'
                )
            )
        summary = load_arrow_to_postgres(
            pg_hook,
            'public.auto_tbl',
            _primitive_batches(50, 25, tag='auto'),
            copy_format='auto',
        )
        assert summary.rows_loaded == 50
        expected_fmt = 'adbc' if is_adbc_postgresql_available() else 'csv'
        assert summary.format_used == expected_fmt
        with pg_engine.connect() as conn:
            assert (
                conn.execute(text('SELECT count(*) FROM public.auto_tbl')).scalar_one()
                == 50
            )


class TestArrowPgCopyBenchmarks:
    """Real PostgreSQL 16 throughput and peak memory smoke benchmarks."""

    def test_arrow_pg_copy_benchmark_smoke(
        self,
        pg_engine: Engine,
        pg_hook: Any,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: Any,
    ) -> None:
        pg_reset()
        with pg_engine.begin() as conn:
            conn.execute(
                text(
                    'CREATE TABLE public.bench_tbl (id BIGINT, val TEXT, score DOUBLE PRECISION, active BOOL)'
                )
            )

        rows_n = 30_000
        batch_n = 5_000
        timings: dict[str, float] = {}

        configs: list[tuple[str, ArrowCopyFormat, int]] = [
            ('csv_1w', 'csv', 1),
            ('csv_4w', 'csv', 4),
            ('binary_1w', 'binary', 1),
            ('binary_4w', 'binary', 4),
        ]
        if is_adbc_postgresql_available():
            configs.append(('adbc_1w', 'adbc', 1))

        for label, fmt, workers in configs:
            t0 = time.monotonic()
            summary = load_arrow_to_postgres(
                pg_hook,
                'public.bench_tbl',
                _primitive_batches(rows_n, batch_n, tag=label),
                strategy=modes.LoadReplace(),
                copy_format=fmt,
                parallel_copy_workers=workers,
            )
            timings[label] = round(time.monotonic() - t0, 4)
            assert summary.rows_loaded == rows_n

        full_table = pa.Table.from_batches(
            list(_primitive_batches(rows_n, batch_n, tag='gcs'))
        )
        gcs_store.put('bench-bkt', 'bench.parquet', _parquet_bytes(full_table))
        t_gcs = time.monotonic()
        gcs_summary = load_gcs_to_postgres(
            pg_hook,
            fake_gcs_hook,
            'public.bench_tbl',
            'bench-bkt',
            'bench.parquet',
            strategy=modes.LoadReplace(),
            table_creation=modes.RequireExisting(),
            batch_size=batch_n,
        )
        timings['gcs_parquet_1w'] = round(time.monotonic() - t_gcs, 4)
        assert gcs_summary.rows_loaded == rows_n

        peak_bytes: dict[str, int] = {}
        for mem_rows in (10_000, 40_000):
            tracemalloc.start()
            try:
                mem_summary = load_arrow_to_postgres(
                    pg_hook,
                    'public.bench_tbl',
                    _primitive_batches(mem_rows, 2_000, tag='mem'),
                    strategy=modes.LoadReplace(),
                    copy_format='binary',
                )
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            assert mem_summary.rows_loaded == mem_rows
            peak_bytes[str(mem_rows)] = peak

        report = {
            'rows': rows_n,
            'batch_size': batch_n,
            'timings_s': timings,
            'tracemalloc_peak_bytes': peak_bytes,
            'adbc_available': is_adbc_postgresql_available(),
        }
        _logger.info('arrow_pg_copy_benchmark=%s', json.dumps(report, sort_keys=True))
        assert _leftover_staging_tables(pg_engine) == []
