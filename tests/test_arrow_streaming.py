"""Unit tests for Arrow batch streaming primitives (#81)."""

from __future__ import annotations

import datetime
import decimal
import gc
import sys
import threading
import tracemalloc
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pytest

from airsql.schema import (
    ColumnSpec,
    SchemaContract,
    SchemaContractError,
    SchemaSpec,
    parse_postgres_type,
)
from airsql.transfers._arrow import (
    ArrowSchemaDriftError,
    ArrowTransportConfig,
    BoundedArrowBatchQueue,
    iter_bounded_arrow_batches,
    reconcile_arrow_batch,
    reconcile_arrow_schema,
    stream_arrow_batches,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator

_SCALING_BATCH_ROWS = 2_000
_SCALING_MAX_QUEUE_BATCHES = 4
_SCALING_MAX_QUEUE_BYTES = 256 * 1024
_SCALING_SCHEMA = pa.schema([
    pa.field('id', pa.int64()),
    pa.field('value', pa.float64()),
    pa.field('label', pa.string()),
])
_SCALING_CONFIG = ArrowTransportConfig(
    max_queue_batches=_SCALING_MAX_QUEUE_BATCHES,
    max_queue_bytes=_SCALING_MAX_QUEUE_BYTES,
)
_DEC128 = decimal.Decimal('12345678901234567890123456789.123456789')
_DEC256 = decimal.Decimal(
    '12345678901234567890123456789012345678.12345678901234567890123456789012345678'
)


def _batch(rows: int, start: int = 0, name: str = 'id') -> pa.RecordBatch:
    return pa.RecordBatch.from_arrays(
        [pa.array(range(start, start + rows), type=pa.int64())], names=[name]
    )


def _pg_spec(*columns: tuple[str, str]) -> SchemaSpec:
    specs = []
    for ordinal, (name, raw_type) in enumerate(columns):
        canonical, precision, scale, max_length, element_type = parse_postgres_type(
            raw_type
        )
        specs.append(
            ColumnSpec(
                name=name,
                raw_type=raw_type,
                canonical_type=canonical,
                nullable=True,
                precision=precision,
                scale=scale,
                max_length=max_length,
                element_type=element_type,
                ordinal=ordinal,
            )
        )
    return SchemaSpec(columns=tuple(specs), dialect='postgres')


def _buffer_addresses(array: pa.Array[Any]) -> tuple[int, ...]:
    return tuple(0 if buf is None else int(buf.address) for buf in array.buffers())


def _start_put(
    queue: BoundedArrowBatchQueue, batch: pa.RecordBatch
) -> tuple[threading.Thread, list[bool]]:
    result: list[bool] = []

    def _put() -> None:
        result.append(queue.put(batch))

    thread = threading.Thread(target=_put, daemon=True)
    thread.start()
    return thread, result


def _reader_threads() -> list[threading.Thread]:
    return [
        thread
        for thread in threading.enumerate()
        if thread.name == 'airsql-arrow-reader'
    ]


def _stream_threads() -> list[threading.Thread]:
    return [
        thread
        for thread in threading.enumerate()
        if thread.name.startswith('airsql-arrow-stream-')
    ]


class _RecordingReader:
    def __init__(
        self,
        batches: list[pa.RecordBatch] | None = None,
        *,
        schema: pa.Schema | None = None,
        infinite: bool = False,
        open_hook: Callable[[_RecordingReader], None] | None = None,
        iter_error: BaseException | None = None,
        cancel_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ) -> None:
        self._initial_schema = schema
        self._batches = list(batches or [])
        self._infinite = infinite
        self._open_hook = open_hook
        self._iter_error = iter_error
        self._cancel_error = cancel_error
        self._close_error = close_error
        self.open_calls = 0
        self.iter_started = False
        self.cancel_calls = 0
        self.close_calls = 0
        self.cancelled = False

    @property
    def schema(self) -> pa.Schema | None:
        return self._initial_schema

    def open(self) -> None:
        self.open_calls += 1
        if self._open_hook is not None:
            self._open_hook(self)

    def iter_batches(self) -> Iterator[pa.RecordBatch]:
        self.iter_started = True
        if self._iter_error is not None:
            raise self._iter_error
        if self._infinite:
            index = 0
            while not self.cancelled:
                yield _batch(2, index * 10)
                index += 1
            return
        yield from self._batches

    def cancel(self) -> None:
        self.cancel_calls += 1
        self.cancelled = True
        if self._cancel_error is not None:
            raise self._cancel_error

    def close(self) -> None:
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


class _RecordingWriter:
    def __init__(
        self,
        *,
        write_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ) -> None:
        self._write_error = write_error
        self._close_error = close_error
        self.batches: list[pa.RecordBatch] = []
        self.write_calls = 0
        self.rows = 0
        self.abort_calls: list[BaseException | None] = []
        self.finalized = False
        self.close_calls = 0

    def write_batch(self, batch: pa.RecordBatch) -> int:
        self.write_calls += 1
        if self._write_error is not None:
            raise self._write_error
        self.batches.append(batch)
        self.rows += batch.num_rows
        return batch.num_rows

    def finalize(self) -> None:
        self.finalized = True

    def abort(self, error: BaseException | None = None) -> None:
        self.abort_calls.append(error)

    def close(self) -> None:
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


class _ForbiddenPandas:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f'pandas attribute access: {name}')


def _forbid_pandas(*args: object, **kwargs: object) -> Any:
    raise AssertionError('pandas materialization is forbidden')


class _RowGeneratingReader:
    def __init__(self, total_rows: int) -> None:
        self._total = total_rows
        self.cancelled = False
        self.closed = False

    @property
    def schema(self) -> pa.Schema:
        return _SCALING_SCHEMA

    def open(self) -> None:
        return None

    def iter_batches(self) -> Iterator[pa.RecordBatch]:
        base = 0
        while base < self._total:
            count = min(_SCALING_BATCH_ROWS, self._total - base)
            ids = pa.array(range(base, base + count), type=pa.int64())
            values = pa.array(
                [index * 0.5 for index in range(base, base + count)],
                type=pa.float64(),
            )
            labels = pa.array(
                [f'row-{index:010d}' for index in range(base, base + count)],
                type=pa.string(),
            )
            yield pa.RecordBatch.from_arrays(
                [ids, values, labels], schema=_SCALING_SCHEMA
            )
            base += count

    def cancel(self) -> None:
        self.cancelled = True

    def close(self) -> None:
        self.closed = True


class _DiscardWriter:
    def __init__(self) -> None:
        self.rows = 0
        self.batches = 0
        self.finalized = False
        self.aborted = False
        self.closed = False

    def write_batch(self, batch: pa.RecordBatch) -> int:
        self.rows += batch.num_rows
        self.batches += 1
        return batch.num_rows

    def finalize(self) -> None:
        self.finalized = True

    def abort(self, error: BaseException | None = None) -> None:
        self.aborted = True

    def close(self) -> None:
        self.closed = True


def _make_stream(tag: int, count: int) -> Callable[[], Iterator[pa.RecordBatch]]:
    def _generate() -> Iterator[pa.RecordBatch]:
        for index in range(count):
            yield _batch(1, tag * 100 + index)

    return _generate


def _fidelity_batch() -> pa.RecordBatch:
    schema = pa.schema([
        pa.field('flag', pa.bool_()),
        pa.field('i64', pa.int64()),
        pa.field('f64', pa.float64()),
        pa.field('dec128', pa.decimal128(38, 9)),
        pa.field('dec256', pa.decimal256(76, 38)),
        pa.field('text', pa.string()),
        pa.field('raw', pa.binary()),
        pa.field('day', pa.date32()),
        pa.field('clock', pa.time64('us')),
        pa.field('ts_utc', pa.timestamp('us', tz='UTC')),
        pa.field('ts_sp', pa.timestamp('us', tz='America/Sao_Paulo')),
        pa.field('ts_naive', pa.timestamp('us')),
        pa.field('all_null', pa.int64()),
        pa.field('null_col', pa.null()),
    ])
    arrays = [
        pa.array([True, None], type=pa.bool_()),
        pa.array([10, None], type=pa.int64()),
        pa.array([1.5, None], type=pa.float64()),
        pa.array([_DEC128, None], type=pa.decimal128(38, 9)),
        pa.array([_DEC256, None], type=pa.decimal256(76, 38)),
        pa.array(['alpha', None], type=pa.string()),
        pa.array([b'\x00\xff', None], type=pa.binary()),
        pa.array([1, None], type=pa.date32()),
        pa.array([1_000_000, None], type=pa.time64('us')),
        pa.array([1_700_000_000_000_000, None], type=pa.timestamp('us', tz='UTC')),
        pa.array(
            [1_700_000_000_000_000, None],
            type=pa.timestamp('us', tz='America/Sao_Paulo'),
        ),
        pa.array([1_700_000_000_000_000, None], type=pa.timestamp('us')),
        pa.array([None, None], type=pa.int64()),
        pa.array([None, None], type=pa.null()),
    ]
    return pa.RecordBatch.from_arrays(arrays, schema=schema)


def _measure_stream_peak(total_rows: int) -> tuple[int, int, int]:
    gc.collect()
    tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        reader = _RowGeneratingReader(total_rows)
        writer = _DiscardWriter()
        stats = stream_arrow_batches(reader, writer, config=_SCALING_CONFIG)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert stats.rows_transferred == total_rows
    assert writer.finalized is True
    assert writer.rows == total_rows
    return (stats.peak_queued_bytes, stats.max_queue_depth, peak)


# --- ArrowTransportConfig validation ---------------------------------------


def test_arrow_transport_config_defaults() -> None:
    config = ArrowTransportConfig()
    assert config.max_queue_batches == 8
    assert config.max_queue_bytes == 64 * 1024 * 1024
    assert config.put_timeout_seconds == pytest.approx(0.2)
    assert config.validate_batch_schema is True
    assert config.allow_extra_columns is False
    assert config.allow_missing_nullable is False
    assert config.allow_column_reordering is True


def test_arrow_transport_config_accepts_int_timeout() -> None:
    config = ArrowTransportConfig(put_timeout_seconds=2)
    assert config.put_timeout_seconds == 2.0
    assert isinstance(config.put_timeout_seconds, float)


@pytest.mark.parametrize('field', ['max_queue_batches', 'max_queue_bytes'])
@pytest.mark.parametrize('value', [0, -1, True, False, 1.5, '8'])
def test_arrow_transport_config_rejects_bad_ints(field: str, value: Any) -> None:
    with pytest.raises(ValueError, match=f'{field} must be a positive integer'):
        ArrowTransportConfig(**{field: value})


@pytest.mark.parametrize(
    'value', [0, -0.1, True, False, float('nan'), float('inf'), float('-inf')]
)
def test_arrow_transport_config_rejects_bad_timeout(value: Any) -> None:
    with pytest.raises(
        ValueError, match='put_timeout_seconds must be a finite positive number'
    ):
        ArrowTransportConfig(put_timeout_seconds=value)


# --- BoundedArrowBatchQueue -----------------------------------------------


def test_bounded_queue_blocks_on_max_batches_until_get() -> None:
    queue = BoundedArrowBatchQueue(
        max_batches=1, max_bytes=10_000_000, put_timeout_seconds=0.01
    )
    first = _batch(5, 0)
    second = _batch(5, 100)
    assert queue.put(first) is True
    thread, result = _start_put(queue, second)
    thread.join(timeout=0.1)
    assert thread.is_alive()
    got = queue.get()
    assert got is not None
    assert got.equals(first)
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert result == [True]
    assert queue.max_depth == 1
    second_got = queue.get()
    assert second_got is not None
    assert second_got.equals(second)
    queue.close()


def test_bounded_queue_blocks_on_max_bytes_until_get() -> None:
    first = _batch(100, 0)
    second = _batch(50, 1_000)
    max_bytes = int(first.nbytes) + int(second.nbytes) - 1
    queue = BoundedArrowBatchQueue(
        max_batches=10, max_bytes=max_bytes, put_timeout_seconds=0.01
    )
    assert queue.put(first) is True
    assert queue.queued_bytes == int(first.nbytes)
    thread, result = _start_put(queue, second)
    thread.join(timeout=0.1)
    assert thread.is_alive()
    got = queue.get()
    assert got is not None
    assert got.equals(first)
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert result == [True]
    assert queue.queued_bytes == int(second.nbytes)
    queue.close()


def test_bounded_queue_accepts_single_oversize_batch_when_empty() -> None:
    batch = _batch(200, 0)
    queue = BoundedArrowBatchQueue(
        max_batches=1, max_bytes=int(batch.nbytes) - 1, put_timeout_seconds=0.01
    )
    thread, result = _start_put(queue, batch)
    thread.join(timeout=1.0)
    assert not thread.is_alive()
    assert result == [True]
    assert queue.queued_bytes == int(batch.nbytes)
    assert queue.peak_bytes == int(batch.nbytes)
    got = queue.get()
    assert got is not None
    assert got.equals(batch)
    queue.close()


def test_bounded_queue_cancel_clears_buffer_and_wakes() -> None:
    queue = BoundedArrowBatchQueue(max_batches=5, max_bytes=10_000_000)
    for index in range(3):
        assert queue.put(_batch(3, index * 10)) is True
    assert queue.queued_bytes > 0
    queue.cancel()
    assert queue.is_cancelled is True
    assert queue.queued_bytes == 0
    assert queue.get() is None
    assert queue.put(_batch(1)) is False
    other = BoundedArrowBatchQueue()
    reason = ValueError('cancelled by reason')
    other.cancel(reason)
    with pytest.raises(ValueError, match='cancelled by reason'):
        other.get()


def test_bounded_queue_iter_batches_close_cancels_queue() -> None:
    queue = BoundedArrowBatchQueue(max_batches=5, max_bytes=10_000_000)
    for index in range(3):
        assert queue.put(_batch(3, index * 10)) is True
    iterator = queue.iter_batches()
    first = next(iterator)
    assert first.num_rows == 3
    cast('Generator[pa.RecordBatch, None, None]', iterator).close()
    assert queue.is_cancelled is True
    assert queue.queued_bytes == 0
    broken = BoundedArrowBatchQueue(max_batches=5, max_bytes=10_000_000)
    for index in range(3):
        assert broken.put(_batch(3, index * 10)) is True
    broken_iterator = broken.iter_batches()
    for _ in broken_iterator:
        break
    del broken_iterator
    assert broken.is_cancelled is True
    assert broken.queued_bytes == 0


def test_bounded_queue_multi_producer_fanin_and_error_propagation() -> None:
    queue = BoundedArrowBatchQueue(producer_count=3)
    for index in range(3):
        assert queue.put(_batch(1, index)) is True
    queue.finish_producer()
    queue.finish_producer(ValueError('first boom'))
    queue.finish_producer(RuntimeError('second boom'))
    assert queue.is_cancelled is True
    assert queue.queued_bytes == 0
    with pytest.raises(ValueError, match='first boom'):
        queue.get()


def test_bounded_queue_multi_producer_normal_completion() -> None:
    queue = BoundedArrowBatchQueue(producer_count=3)
    for index in range(3):
        assert queue.put(_batch(1, index)) is True
    for _ in range(3):
        queue.finish_producer()
    got = [queue.get() for _ in range(3)]
    assert [batch.num_rows for batch in got if batch is not None] == [1, 1, 1]
    assert queue.get() is None


# --- iter_bounded_arrow_batches -------------------------------------------


def test_iter_bounded_arrow_batches_fan_in_three_streams() -> None:
    streams = [_make_stream(tag, 5) for tag in (1, 2, 3)]
    batches = list(
        iter_bounded_arrow_batches(
            streams, config=ArrowTransportConfig(max_queue_batches=2)
        )
    )
    values = sorted(value for batch in batches for value in batch.column(0).to_pylist())
    expected = sorted(tag * 100 + index for tag in (1, 2, 3) for index in range(5))
    assert values == expected
    assert _stream_threads() == []


def test_iter_bounded_arrow_batches_propagates_first_error_and_cancels_peers() -> None:
    cancel_event = threading.Event()
    cancelled: list[str] = []

    def _failing() -> Iterator[pa.RecordBatch]:
        yield _batch(1, 0)
        raise ValueError('stream boom')

    def _bounded_peer() -> Iterator[pa.RecordBatch]:
        for index in range(500):
            yield _batch(1, index)

    streams = [_bounded_peer, _failing, _bounded_peer]
    with pytest.raises(ValueError, match='stream boom'):
        list(
            iter_bounded_arrow_batches(
                streams,
                config=ArrowTransportConfig(max_queue_batches=1),
                cancel_event=cancel_event,
                on_cancel=lambda: cancelled.append('called'),
            )
        )
    assert cancel_event.is_set()
    assert cancelled == ['called']
    assert _stream_threads() == []


def test_iter_bounded_arrow_batches_partial_consumption_cleans_up() -> None:
    cancel_event = threading.Event()
    cancelled: list[str] = []
    streams = [_make_stream(tag, 50) for tag in (1, 2, 3)]
    iterator = iter_bounded_arrow_batches(
        streams,
        config=ArrowTransportConfig(max_queue_batches=2),
        cancel_event=cancel_event,
        on_cancel=lambda: cancelled.append('called'),
    )
    first = next(iterator)
    assert first.num_rows == 1
    cast('Generator[pa.RecordBatch, None, None]', iterator).close()
    assert cancel_event.is_set()
    assert cancelled == ['called']
    assert _stream_threads() == []


def test_iter_bounded_arrow_batches_empty_streams() -> None:
    assert list(iter_bounded_arrow_batches([])) == []
    assert _stream_threads() == []


# --- reconcile_arrow_schema with SchemaContract ---------------------------


def test_reconcile_arrow_schema_strict_accepts_exact_and_rejects_cast() -> None:
    source = pa.schema([pa.field('id', pa.int64()), pa.field('name', pa.string())])
    target = _pg_spec(('id', 'int8'), ('name', 'text'))
    diff, columns = reconcile_arrow_schema(source, target, SchemaContract.strict())
    assert columns == ('id', 'name')
    assert diff.errors == ()
    cast_source = pa.schema([pa.field('id', pa.int32()), pa.field('name', pa.string())])
    with pytest.raises(SchemaContractError):
        reconcile_arrow_schema(cast_source, target, SchemaContract.strict())


def test_reconcile_arrow_schema_compatible_allows_safe_casts() -> None:
    source = pa.schema([
        pa.field('small', pa.int16()),
        pa.field('real', pa.float32()),
        pa.field('amount', pa.decimal128(10, 2)),
        pa.field('name', pa.string()),
    ])
    target = _pg_spec(
        ('small', 'int8'),
        ('real', 'float8'),
        ('amount', 'numeric(20, 4)'),
        ('name', 'text'),
    )
    diff, columns = reconcile_arrow_schema(source, target, SchemaContract.compatible())
    assert diff.errors == ()
    assert columns == ('small', 'real', 'amount', 'name')
    assert set(diff.cast_columns) == {'small', 'real'}
    assert diff.is_compatible is True


def test_reconcile_arrow_schema_evolve_adds_new_columns() -> None:
    source = pa.schema([
        pa.field('id', pa.int64()),
        pa.field('extra', pa.int64()),
        pa.field('note', pa.string()),
    ])
    target = _pg_spec(('id', 'int8'))
    diff, columns = reconcile_arrow_schema(
        source, target, SchemaContract.evolve(), allow_target_ddl=True
    )
    assert columns == ('id', 'extra', 'note')
    assert [column.name for column in diff.columns_to_add] == ['extra', 'note']
    assert diff.errors == ()
    with pytest.raises(SchemaContractError):
        reconcile_arrow_schema(source, target, SchemaContract.evolve())


def test_reconcile_arrow_schema_reordering_allowed_and_forbidden() -> None:
    source = pa.schema([pa.field('name', pa.string()), pa.field('id', pa.int64())])
    target = _pg_spec(('id', 'int8'), ('name', 'text'))
    diff, columns = reconcile_arrow_schema(
        source, target, SchemaContract.compatible(allow_column_reordering=True)
    )
    assert diff.reordered is True
    assert columns == ('name', 'id')
    with pytest.raises(SchemaContractError, match='order'):
        reconcile_arrow_schema(
            source, target, SchemaContract.compatible(allow_column_reordering=False)
        )


def test_reconcile_arrow_schema_incompatible_type_raises() -> None:
    source = pa.schema([pa.field('id', pa.string())])
    target = _pg_spec(('id', 'int8'))
    with pytest.raises(SchemaContractError, match='id'):
        reconcile_arrow_schema(source, target, SchemaContract.compatible())


# --- reconcile_arrow_batch ------------------------------------------------


def test_reconcile_arrow_batch_matching_schema_is_zero_copy() -> None:
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1, 2, 3], type=pa.int64()), pa.array(['a', 'b', 'c'])],
        names=['id', 'name'],
    )
    reconciled = reconcile_arrow_batch(batch, batch.schema)
    assert reconciled.schema == batch.schema
    for index in range(batch.num_columns):
        assert reconciled.column(index).equals(batch.column(index))
        assert _buffer_addresses(reconciled.column(index)) == _buffer_addresses(
            batch.column(index)
        )
    assert reconciled.num_rows == 3


def test_reconcile_arrow_batch_materializes_null_column() -> None:
    batch = pa.RecordBatch.from_arrays(
        [pa.array([None, None], type=pa.null())], names=['x']
    )
    expected = pa.schema([pa.field('x', pa.int64())])
    reconciled = reconcile_arrow_batch(batch, expected)
    assert reconciled.schema.field('x').type == pa.int64()
    assert reconciled.column(0).to_pylist() == [None, None]
    assert reconciled.num_rows == 2


@pytest.mark.parametrize(
    ('source_type', 'target_type', 'values'),
    [
        (pa.int8(), pa.int64(), [1, -2]),
        (pa.int16(), pa.int32(), [1, 2]),
        (pa.int16(), pa.int64(), [1, 2]),
        (pa.int32(), pa.int64(), [1, 2]),
        (pa.float32(), pa.float64(), [1.25, -2.5]),
        (pa.int16(), pa.float32(), [1, 2]),
        (pa.int32(), pa.float64(), [1, 2]),
        (pa.int64(), pa.decimal128(22, 2), [5, 6]),
        (pa.int16(), pa.decimal128(10, 2), [5, 6]),
        (pa.decimal128(10, 2), pa.decimal128(20, 4), [decimal.Decimal('1.23')]),
        (pa.decimal128(10, 2), pa.decimal256(30, 4), [decimal.Decimal('1.23')]),
        (pa.string(), pa.large_string(), ['a', 'b']),
        (pa.binary(), pa.large_binary(), [b'a', b'b']),
    ],
)
def test_reconcile_arrow_batch_lossless_widening(
    source_type: pa.DataType,
    target_type: pa.DataType,
    values: list[Any],
) -> None:
    source = pa.schema([pa.field('c', source_type)])
    batch = pa.RecordBatch.from_arrays(
        [pa.array(values, type=source_type)], schema=source
    )
    expected = pa.schema([pa.field('c', target_type)])
    reconciled = reconcile_arrow_batch(batch, expected)
    assert reconciled.schema.field('c').type == target_type
    assert len(reconciled.column(0).to_pylist()) == len(values)


def test_reconcile_arrow_batch_date32_to_date64_and_timestamp() -> None:
    source = pa.schema([pa.field('c', pa.date32())])
    batch = pa.RecordBatch.from_arrays([pa.array([1], type=pa.date32())], schema=source)
    to_date64 = reconcile_arrow_batch(batch, pa.schema([pa.field('c', pa.date64())]))
    assert to_date64.schema.field('c').type == pa.date64()
    assert to_date64.column(0).to_pylist()[0] == datetime.date(1970, 1, 2)
    to_ts = reconcile_arrow_batch(batch, pa.schema([pa.field('c', pa.timestamp('us'))]))
    assert to_ts.schema.field('c').type == pa.timestamp('us')
    assert to_ts.column(0).to_pylist()[0].date() == datetime.date(1970, 1, 2)


@pytest.mark.parametrize('tz', [None, 'UTC', 'America/Sao_Paulo'])
@pytest.mark.parametrize(
    ('source_unit', 'target_unit', 'factor'),
    [('s', 'us', 1_000_000), ('ms', 'us', 1_000)],
)
def test_reconcile_arrow_batch_timestamp_unit_widening(
    tz: str | None, source_unit: str, target_unit: str, factor: int
) -> None:
    source_type = pa.timestamp(source_unit, tz=tz)
    target_type = pa.timestamp(target_unit, tz=tz)
    source = pa.schema([pa.field('c', source_type)])
    batch = pa.RecordBatch.from_arrays([pa.array([1], type=source_type)], schema=source)
    reconciled = reconcile_arrow_batch(batch, pa.schema([pa.field('c', target_type)]))
    assert reconciled.schema.field('c').type == target_type
    values = reconciled.column(0).cast(pa.int64()).to_pylist()
    assert values == [factor]


def test_reconcile_arrow_batch_extra_columns() -> None:
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1, 2]), pa.array([3, 4])], names=['id', 'extra']
    )
    expected = pa.schema([pa.field('id', pa.int64())])
    with pytest.raises(ArrowSchemaDriftError, match='extra'):
        reconcile_arrow_batch(batch, expected)
    reconciled = reconcile_arrow_batch(batch, expected, allow_extra_columns=True)
    assert reconciled.schema.names == ['id']
    assert reconciled.column(0).to_pylist() == [1, 2]


def test_reconcile_arrow_batch_missing_column_rules() -> None:
    batch = pa.RecordBatch.from_arrays([pa.array([10, 20])], names=['value'])
    expected_required = pa.schema([
        pa.field('id', pa.int64(), nullable=False),
        pa.field('value', pa.int64()),
    ])
    with pytest.raises(ArrowSchemaDriftError, match="missing expected column 'id'"):
        reconcile_arrow_batch(batch, expected_required, allow_missing_nullable=True)
    expected_nullable = pa.schema([
        pa.field('id', pa.int64(), nullable=True),
        pa.field('value', pa.int64()),
    ])
    with pytest.raises(ArrowSchemaDriftError, match="missing expected column 'id'"):
        reconcile_arrow_batch(batch, expected_nullable)
    reconciled = reconcile_arrow_batch(
        batch, expected_nullable, allow_missing_nullable=True
    )
    assert reconciled.column(0).to_pylist() == [None, None]
    assert reconciled.column(1).to_pylist() == [10, 20]


def test_reconcile_arrow_batch_column_order_and_output_columns() -> None:
    batch = pa.RecordBatch.from_arrays(
        [pa.array(['a', 'b']), pa.array([1, 2])], names=['name', 'id']
    )
    expected = pa.schema([pa.field('id', pa.int64()), pa.field('name', pa.string())])
    with pytest.raises(ArrowSchemaDriftError, match='order'):
        reconcile_arrow_batch(batch, expected, allow_column_reordering=False)
    reconciled = reconcile_arrow_batch(batch, expected, allow_column_reordering=True)
    assert reconciled.schema.names == ['id', 'name']
    assert reconciled.column(0).to_pylist() == [1, 2]
    assert reconciled.column(1).to_pylist() == ['a', 'b']
    subset = reconcile_arrow_batch(batch, expected, output_columns=('name',))
    assert subset.schema.names == ['name']
    assert subset.column(0).to_pylist() == ['a', 'b']
    with pytest.raises(ArrowSchemaDriftError, match='unknown column'):
        reconcile_arrow_batch(batch, expected, output_columns=('missing',))


@pytest.mark.parametrize(
    ('source_type', 'target_type', 'values'),
    [
        (pa.int64(), pa.int32(), [1, 2]),
        (pa.float64(), pa.float32(), [1.5]),
        (pa.decimal128(10, 4), pa.decimal128(10, 2), [decimal.Decimal('1.2345')]),
        (pa.decimal128(10, 2), pa.decimal128(9, 2), [decimal.Decimal('1.23')]),
        (pa.int64(), pa.decimal128(18, 0), [1]),
        (pa.string(), pa.int64(), ['a']),
    ],
)
def test_reconcile_arrow_batch_rejects_unsafe_narrowing(
    source_type: pa.DataType,
    target_type: pa.DataType,
    values: list[Any],
) -> None:
    source = pa.schema([pa.field('c', source_type)])
    batch = pa.RecordBatch.from_arrays(
        [pa.array(values, type=source_type)], schema=source
    )
    with pytest.raises(ArrowSchemaDriftError):
        reconcile_arrow_batch(batch, pa.schema([pa.field('c', target_type)]))


@pytest.mark.parametrize(
    ('source_type', 'target_type'),
    [
        (pa.timestamp('us', tz='UTC'), pa.timestamp('us')),
        (pa.timestamp('us'), pa.timestamp('us', tz='UTC')),
        (pa.timestamp('us', tz='UTC'), pa.timestamp('us', tz='America/Sao_Paulo')),
        (pa.timestamp('us', tz='UTC'), pa.timestamp('s', tz='UTC')),
    ],
)
def test_reconcile_arrow_batch_rejects_timestamp_mismatch(
    source_type: pa.DataType, target_type: pa.DataType
) -> None:
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1], type=source_type)],
        schema=pa.schema([pa.field('c', source_type)]),
    )
    with pytest.raises(ArrowSchemaDriftError):
        reconcile_arrow_batch(batch, pa.schema([pa.field('c', target_type)]))


def test_reconcile_arrow_batch_rejects_null_in_non_nullable_column() -> None:
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1, None], type=pa.int64())],
        schema=pa.schema([pa.field('id', pa.int64(), nullable=True)]),
    )
    expected = pa.schema([pa.field('id', pa.int64(), nullable=False)])
    with pytest.raises(ArrowSchemaDriftError, match='Non-nullable column'):
        reconcile_arrow_batch(batch, expected)


# --- stream_arrow_batches lifecycle ---------------------------------------


def test_stream_arrow_batches_opens_reader_before_producer_thread() -> None:
    batch = _batch(2, 0)

    def _open_hook(reader: _RecordingReader) -> None:
        assert reader.iter_started is False
        assert _reader_threads() == []

    reader = _RecordingReader([batch], schema=batch.schema, open_hook=_open_hook)
    writer = _RecordingWriter()
    stats = stream_arrow_batches(reader, writer)
    assert reader.open_calls == 1
    assert reader.iter_started is True
    assert stats.batches_transferred == 1
    assert stats.rows_transferred == 2
    assert writer.finalized is True
    assert reader.close_calls == 1
    assert writer.close_calls == 1
    assert reader.cancel_calls == 0
    assert _reader_threads() == []


def test_stream_arrow_batches_empty_table_evaluates_contract() -> None:
    reader = _RecordingReader([], schema=pa.schema([pa.field('id', pa.string())]))
    writer = _RecordingWriter()
    target = _pg_spec(('id', 'int8'))
    with pytest.raises(SchemaContractError):
        stream_arrow_batches(
            reader,
            writer,
            target_spec=target,
            contract=SchemaContract.compatible(),
        )
    assert reader.cancel_calls == 1
    assert len(writer.abort_calls) == 1
    assert isinstance(writer.abort_calls[0], SchemaContractError)
    assert writer.finalized is False
    assert reader.close_calls == 1
    assert writer.close_calls == 1
    assert _reader_threads() == []


def test_stream_arrow_batches_empty_input_succeeds_with_contract() -> None:
    reader = _RecordingReader([], schema=pa.schema([pa.field('id', pa.int64())]))
    writer = _RecordingWriter()
    stats = stream_arrow_batches(
        reader,
        writer,
        target_spec=_pg_spec(('id', 'int8')),
        contract=SchemaContract.compatible(),
    )
    assert stats.batches_transferred == 0
    assert stats.rows_transferred == 0
    assert stats.reconciled_columns == ('id',)
    assert writer.finalized is True
    assert writer.batches == []


def test_stream_arrow_batches_rejects_invalid_contract_configuration() -> None:
    reader = _RecordingReader([], schema=pa.schema([pa.field('id', pa.int64())]))
    writer = _RecordingWriter()
    with pytest.raises(ValueError, match='target_spec is required'):
        stream_arrow_batches(reader, writer, contract=SchemaContract.compatible())
    with pytest.raises(
        ValueError, match='validate_batch_schema=False cannot be combined'
    ):
        stream_arrow_batches(
            reader,
            writer,
            target_spec=_pg_spec(('id', 'int8')),
            contract=SchemaContract.compatible(),
            config=ArrowTransportConfig(validate_batch_schema=False),
        )
    assert reader.open_calls == 0
    assert writer.finalized is False


def test_stream_arrow_batches_writer_error_cancels_reader_and_aborts() -> None:
    batch = _batch(2, 0)
    reader = _RecordingReader([batch], schema=batch.schema, infinite=True)
    error = ValueError('write boom')
    writer = _RecordingWriter(write_error=error, close_error=RuntimeError('close boom'))
    with pytest.raises(ValueError, match='write boom') as excinfo:
        stream_arrow_batches(reader, writer)
    assert excinfo.value is error
    assert reader.cancel_calls == 1
    assert writer.abort_calls == [error]
    assert writer.finalized is False
    assert reader.close_calls == 1
    assert writer.close_calls == 1
    assert _reader_threads() == []


def test_stream_arrow_batches_propagates_reader_error() -> None:
    error = RuntimeError('source boom')
    reader = _RecordingReader(
        schema=pa.schema([pa.field('id', pa.int64())]), iter_error=error
    )
    writer = _RecordingWriter()
    with pytest.raises(RuntimeError, match='source boom') as excinfo:
        stream_arrow_batches(reader, writer)
    assert excinfo.value is error
    assert reader.cancel_calls == 1
    assert writer.abort_calls == [error]
    assert writer.finalized is False
    assert _reader_threads() == []


def test_stream_arrow_batches_close_error_does_not_skip_writer_close() -> None:
    batch = _batch(2, 0)
    reader = _RecordingReader(
        [batch],
        schema=batch.schema,
        close_error=RuntimeError('reader close boom'),
    )
    writer = _RecordingWriter()
    with pytest.raises(RuntimeError, match='reader close boom'):
        stream_arrow_batches(reader, writer)
    assert writer.finalized is True
    assert reader.close_calls == 1
    assert writer.close_calls == 1


def test_stream_arrow_batches_does_not_touch_pandas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    batch = _fidelity_batch()
    real_pandas = sys.modules.get('pandas')
    if real_pandas is not None:
        monkeypatch.setattr(real_pandas, 'DataFrame', _forbid_pandas)
        monkeypatch.setattr(real_pandas, 'Series', _forbid_pandas)
    monkeypatch.setitem(sys.modules, 'pandas', _ForbiddenPandas())
    reader = _RecordingReader([batch], schema=batch.schema)
    writer = _RecordingWriter()
    stats = stream_arrow_batches(reader, writer)
    assert stats.rows_transferred == batch.num_rows
    assert len(writer.batches) == 1
    assert writer.batches[0].equals(batch)


def test_stream_arrow_batches_zero_copy_without_schema_validation() -> None:
    batch = _batch(3, 0)
    reader = _RecordingReader([batch], schema=batch.schema)
    writer = _RecordingWriter()
    config = ArrowTransportConfig(validate_batch_schema=False)
    stats = stream_arrow_batches(reader, writer, config=config)
    assert stats.rows_transferred == 3
    assert writer.batches[0].equals(batch)


# --- Data fidelity --------------------------------------------------------


def test_stream_arrow_batches_preserves_all_fidelity_types() -> None:
    batch = _fidelity_batch()
    reader = _RecordingReader([batch], schema=batch.schema)
    writer = _RecordingWriter()
    stats = stream_arrow_batches(reader, writer)
    assert stats.rows_transferred == 2
    assert stats.batches_transferred == 1
    assert writer.finalized is True
    out = writer.batches[0]
    assert out.schema == batch.schema
    assert out.equals(batch)
    assert out.column('dec128').to_pylist()[0] == _DEC128
    assert out.column('dec256').to_pylist()[0] == _DEC256
    assert out.column('all_null').to_pylist() == [None, None]
    assert out.column('null_col').to_pylist() == [None, None]
    assert out.column('ts_utc').to_pylist()[0].tzinfo is not None
    assert out.column('ts_sp').to_pylist()[0].tzinfo is not None
    assert out.column('ts_naive').to_pylist()[0].tzinfo is None
    assert out.column('flag').to_pylist() == [True, None]
    assert out.column('text').to_pylist() == ['alpha', None]
    assert out.column('raw').to_pylist() == [b'\x00\xff', None]


def test_stream_arrow_batches_zero_row_batch_with_schema() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    zero = pa.RecordBatch.from_arrays([pa.array([], type=pa.int64())], schema=schema)
    reader = _RecordingReader([zero], schema=schema)
    writer = _RecordingWriter()
    stats = stream_arrow_batches(reader, writer)
    assert stats.batches_transferred == 1
    assert stats.rows_transferred == 0
    assert writer.write_calls == 1
    assert writer.batches[0].num_rows == 0
    assert writer.finalized is True


def test_stream_arrow_batches_null_type_adoption_passes() -> None:
    schema = pa.schema([pa.field('x', pa.null())])
    batches = [
        pa.RecordBatch.from_arrays(
            [pa.array([index, index + 1], type=pa.int64())],
            schema=pa.schema([pa.field('x', pa.int64())]),
        )
        for index in (1, 3, 5)
    ]
    reader = _RecordingReader(batches, schema=schema)
    writer = _RecordingWriter()
    stats = stream_arrow_batches(reader, writer)
    assert stats.batches_transferred == 3
    assert stats.rows_transferred == 6
    assert [batch.schema.field('x').type for batch in writer.batches] == [
        pa.int64(),
        pa.int64(),
        pa.int64(),
    ]
    assert writer.finalized is True


def test_stream_arrow_batches_null_type_adoption_conflict_raises() -> None:
    schema = pa.schema([pa.field('x', pa.null())])
    first = pa.RecordBatch.from_arrays(
        [pa.array([1, 2], type=pa.int64())],
        schema=pa.schema([pa.field('x', pa.int64())]),
    )
    second = pa.RecordBatch.from_arrays(
        [pa.array(['a', 'b'])],
        schema=pa.schema([pa.field('x', pa.string())]),
    )
    reader = _RecordingReader([first, second], schema=schema)
    writer = _RecordingWriter()
    with pytest.raises(ArrowSchemaDriftError):
        stream_arrow_batches(reader, writer)
    assert writer.finalized is False
    assert len(writer.abort_calls) == 1
    assert isinstance(writer.abort_calls[0], ArrowSchemaDriftError)


# --- Bounded peak memory scaling ------------------------------------------


def test_stream_arrow_batches_peak_memory_stays_bounded() -> None:
    _measure_stream_peak(_SCALING_BATCH_ROWS * 2)
    peaks: dict[int, int] = {}
    for total_rows in (20_000, 80_000, 200_000):
        queued_bytes, depth, peak = _measure_stream_peak(total_rows)
        assert queued_bytes <= _SCALING_MAX_QUEUE_BYTES
        assert depth <= _SCALING_MAX_QUEUE_BATCHES
        peaks[total_rows] = peak
        sys.stdout.write(
            f'[memory-scaling] rows={total_rows} '
            f'peak_queued_bytes={queued_bytes} max_depth={depth} '
            f'peak_traced_bytes={peak}\n'
        )
    sys.stdout.write(
        f'[memory-scaling] ratio_200k_to_20k={peaks[200_000] / peaks[20_000]:.3f}\n'
    )
    assert peaks[200_000] < peaks[20_000] * 2.5
