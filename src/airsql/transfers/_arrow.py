"""Typed Arrow batch transport primitives for streaming engine transfers."""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, cast

from airsql._extras import require_module
from airsql.schema import (
    CanonicalType,
    SchemaContractError,
    evaluate_schema_contract,
    schema_from_arrow,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
    from types import ModuleType

    import pyarrow as pa

    from airsql.schema import ColumnSpec, SchemaContract, SchemaDiff, SchemaSpec

__all__ = [
    'ArrowBatchReader',
    'ArrowBatchWriter',
    'ArrowSchemaDriftError',
    'ArrowStreamStats',
    'ArrowTransportConfig',
    'BoundedArrowBatchQueue',
    'iter_bounded_arrow_batches',
    'reconcile_arrow_batch',
    'reconcile_arrow_schema',
    'stream_arrow_batches',
]

_logger = logging.getLogger(__name__)
_THREAD_JOIN_TIMEOUT_SECONDS = 5.0
_DEFAULT_DECIMAL128_PRECISION = 38
_DEFAULT_DECIMAL256_PRECISION = 76
_INT_MIN_DECIMAL_DIGITS: dict[int, int] = {8: 3, 16: 5, 32: 10, 64: 19}
_TIMESTAMP_UNIT_ORDER: dict[str, int] = {'s': 0, 'ms': 1, 'us': 2, 'ns': 3}
_ARROW_FEATURE = 'Arrow batch streaming'


class ArrowSchemaDriftError(ValueError):
    """Raised when an Arrow batch drifts from its expected schema mid-stream."""


def _require_positive_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f'{name} must be a positive integer')
    return value


def _require_positive_seconds(value: object, name: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f'{name} must be a finite positive number')
    return float(value)


@dataclass(frozen=True, slots=True, kw_only=True)
class ArrowTransportConfig:
    """Bounded streaming configuration for Arrow batch transport."""

    max_queue_batches: int = 8
    max_queue_bytes: int = 64 * 1024 * 1024
    put_timeout_seconds: float = 0.2
    validate_batch_schema: bool = True
    allow_extra_columns: bool = False
    allow_missing_nullable: bool = False
    allow_column_reordering: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'max_queue_batches',
            _require_positive_int(self.max_queue_batches, 'max_queue_batches'),
        )
        object.__setattr__(
            self,
            'max_queue_bytes',
            _require_positive_int(self.max_queue_bytes, 'max_queue_bytes'),
        )
        object.__setattr__(
            self,
            'put_timeout_seconds',
            _require_positive_seconds(self.put_timeout_seconds, 'put_timeout_seconds'),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ArrowStreamStats:
    """Counters describing one streamed Arrow transfer."""

    batches_transferred: int
    rows_transferred: int
    bytes_transferred: int
    max_queue_depth: int
    peak_queued_bytes: int
    duration_seconds: float
    reconciled_columns: tuple[str, ...] = ()
    ignored_columns: tuple[str, ...] = ()
    cast_columns: tuple[str, ...] = ()
    cancelled: bool = False


class ArrowBatchReader(Protocol):
    """Source of typed Arrow record batches."""

    @property
    def schema(self) -> pa.Schema | None:
        """Return the reader schema when declared up front."""
        ...

    def iter_batches(self) -> Iterator[pa.RecordBatch]:
        """Yield Arrow record batches."""
        ...

    def cancel(self) -> None:
        """Request cancellation of the underlying reader."""
        ...

    def close(self) -> None:
        """Release reader resources."""
        ...


class ArrowBatchWriter(Protocol):
    """Sink for typed Arrow record batches."""

    def write_batch(self, batch: pa.RecordBatch) -> int:
        """Write one batch and return the number of rows accepted."""
        ...

    def finalize(self) -> None:
        """Finalize a successful load."""
        ...

    def abort(self, error: BaseException | None = None) -> None:
        """Abort a failed load."""
        ...

    def close(self) -> None:
        """Release writer resources."""
        ...


class BoundedArrowBatchQueue:
    """Thread-safe bounded queue for Arrow record batches.

    Bounds are enforced on both batch count and total Arrow buffer bytes. A
    single batch larger than ``max_bytes`` is accepted when the queue is empty
    so producers never deadlock on an unsplittable batch.
    """

    def __init__(
        self,
        *,
        max_batches: int = 8,
        max_bytes: int = 64 * 1024 * 1024,
        put_timeout_seconds: float = 0.2,
        producer_count: int = 1,
    ) -> None:
        self._max_batches = _require_positive_int(max_batches, 'max_batches')
        self._max_bytes = _require_positive_int(max_bytes, 'max_bytes')
        self._put_timeout_seconds = _require_positive_seconds(
            put_timeout_seconds, 'put_timeout_seconds'
        )
        if (
            isinstance(producer_count, bool)
            or not isinstance(producer_count, int)
            or producer_count < 0
        ):
            raise ValueError('producer_count must be a non-negative integer')
        self._producer_count = producer_count
        self._condition = threading.Condition()
        self._batches: deque[pa.RecordBatch] = deque()
        self._queued_bytes = 0
        self._max_depth = 0
        self._peak_bytes = 0
        self._cancelled = False
        self._closed = False
        self._producer_error: BaseException | None = None

    @property
    def max_depth(self) -> int:
        """Return the maximum observed queue depth."""
        with self._condition:
            return self._max_depth

    @property
    def peak_bytes(self) -> int:
        """Return the maximum observed queued Arrow payload bytes."""
        with self._condition:
            return self._peak_bytes

    @property
    def queued_bytes(self) -> int:
        """Return the currently queued Arrow payload bytes."""
        with self._condition:
            return self._queued_bytes

    @property
    def is_cancelled(self) -> bool:
        """Return True when the queue has been cancelled."""
        with self._condition:
            return self._cancelled

    def _would_overflow_locked(self, nbytes: int) -> bool:
        if not self._batches:
            return False
        return (
            len(self._batches) >= self._max_batches
            or self._queued_bytes + nbytes > self._max_bytes
        )

    def _clear_locked(self) -> None:
        self._batches.clear()
        self._queued_bytes = 0

    def put(self, batch: pa.RecordBatch) -> bool:
        """Enqueue a batch, blocking while the queue is full."""
        nbytes = int(batch.nbytes)
        with self._condition:
            while True:
                if self._cancelled or self._closed:
                    return False
                if not self._would_overflow_locked(nbytes):
                    break
                self._condition.wait(self._put_timeout_seconds)
            self._batches.append(batch)
            self._queued_bytes += nbytes
            self._max_depth = max(self._max_depth, len(self._batches))
            self._peak_bytes = max(self._peak_bytes, self._queued_bytes)
            self._condition.notify_all()
            return True

    def get(self) -> pa.RecordBatch | None:
        """Dequeue the next batch, or None once all producers finished."""
        with self._condition:
            while True:
                if self._cancelled:
                    if self._producer_error is not None:
                        raise self._producer_error
                    return None
                if self._batches:
                    batch = self._batches.popleft()
                    self._queued_bytes = max(0, self._queued_bytes - int(batch.nbytes))
                    self._condition.notify_all()
                    return batch
                if self._closed or self._producer_count == 0:
                    return None
                self._condition.wait(self._put_timeout_seconds)

    def finish_producer(self, error: BaseException | None = None) -> None:
        """Record a producer completion and its first error, if any."""
        with self._condition:
            if error is not None:
                if self._producer_error is None:
                    self._producer_error = error
                self._cancelled = True
                self._clear_locked()
            if self._producer_count > 0:
                self._producer_count -= 1
            self._condition.notify_all()

    def cancel(self, reason: BaseException | None = None) -> None:
        """Cancel the queue, free buffered Arrow buffers, and wake waiters."""
        with self._condition:
            self._cancelled = True
            if reason is not None and self._producer_error is None:
                self._producer_error = reason
            self._clear_locked()
            self._condition.notify_all()

    def close(self) -> None:
        """Close the queue and free buffered Arrow buffers."""
        with self._condition:
            self._closed = True
            self._clear_locked()
            self._condition.notify_all()

    def iter_batches(self) -> Generator[pa.RecordBatch, None, None]:
        """Yield queued batches, cancelling producers on early exit."""
        try:
            while True:
                batch = self.get()
                if batch is None:
                    return
                yield batch
        finally:
            self.cancel()


def _load_pyarrow() -> ModuleType:
    return require_module(
        'pyarrow',
        extra='dataframe',
        package='pyarrow',
        feature=_ARROW_FEATURE,
    )


def _load_compute() -> ModuleType:
    return require_module(
        'pyarrow.compute',
        extra='dataframe',
        package='pyarrow',
        feature=_ARROW_FEATURE,
    )


def reconcile_arrow_schema(
    source_schema: pa.Schema,
    target_spec: SchemaSpec,
    contract: SchemaContract,
    *,
    source_schema_hints: Mapping[str, str] | None = None,
    type_overrides: Mapping[str, str] | None = None,
    target_name: str = 'target',
    allow_target_ddl: bool = False,
) -> tuple[SchemaDiff, tuple[str, ...]]:
    """Evaluate a schema contract for an Arrow source schema."""
    _load_pyarrow()
    source_spec = schema_from_arrow(
        source_schema,
        source_schema=source_schema_hints,
        type_overrides=type_overrides,
    )
    diff = evaluate_schema_contract(
        source_spec,
        target_spec,
        contract,
        allow_target_ddl=allow_target_ddl,
    )
    if not diff.is_compatible:
        raise SchemaContractError(diff, target_name)
    output_columns = (
        *diff.matched_columns,
        *(column.name for column in diff.columns_to_add),
    )
    return diff, output_columns


def _batch_index(batch_schema: pa.Schema) -> dict[str, int]:
    return {field.name: index for index, field in enumerate(batch_schema)}


def _expected_names(expected_schema: pa.Schema) -> list[str]:
    return [field.name for field in expected_schema]


def _check_extra_columns(
    batch_names: Sequence[str],
    expected_names: Sequence[str],
    *,
    allow_extra_columns: bool,
) -> None:
    if allow_extra_columns:
        return
    expected = set(expected_names)
    extras = [name for name in batch_names if name not in expected]
    if extras:
        raise ArrowSchemaDriftError(
            f'Unexpected extra column(s) in Arrow batch: {", ".join(extras)}'
        )


def _check_column_order(
    batch_names: Sequence[str],
    expected_names: Sequence[str],
    *,
    allow_column_reordering: bool,
) -> None:
    if allow_column_reordering:
        return
    batch_known = set(batch_names)
    expected_known = set(expected_names)
    batch_common = [name for name in batch_names if name in expected_known]
    expected_common = [name for name in expected_names if name in batch_known]
    if batch_common != expected_common:
        raise ArrowSchemaDriftError(
            'Arrow batch column order differs from expected schema: '
            f'{batch_common} vs {expected_common}'
        )


def _resolve_output_names(
    output_columns: Sequence[str] | None,
    expected_schema: pa.Schema,
) -> tuple[str, ...]:
    expected_names = _expected_names(expected_schema)
    if output_columns is None:
        return tuple(expected_names)
    names = tuple(str(name) for name in output_columns)
    expected = set(expected_names)
    unknown = [name for name in names if name not in expected]
    if unknown:
        raise ArrowSchemaDriftError(
            f'output_columns contains unknown column(s): {", ".join(unknown)}'
        )
    return names


def _decimal_bounds(
    arrow_type: pa.DataType,
    pa_mod: ModuleType,
) -> tuple[int | None, int | None]:
    if pa_mod.types.is_decimal(arrow_type):
        return (int(arrow_type.precision), int(arrow_type.scale))
    return (None, None)


def _decimal_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    del expected_type
    source_precision, source_scale = _decimal_bounds(source_type, pa_mod)
    is_big = spec.canonical_type is CanonicalType.BIGDECIMAL
    default_precision = (
        _DEFAULT_DECIMAL256_PRECISION if is_big else _DEFAULT_DECIMAL128_PRECISION
    )
    precision = spec.precision or source_precision or default_precision
    scale = spec.scale if spec.scale is not None else (source_scale or 0)
    if is_big:
        return pa_mod.decimal256(precision, scale)
    return pa_mod.decimal128(precision, scale)


def _string_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    del spec, source_type
    string_predicates = ('is_string', 'is_large_string', 'is_string_view')
    if any(getattr(pa_mod.types, name)(expected_type) for name in string_predicates):
        return expected_type
    return pa_mod.string()


def _binary_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    del spec, source_type
    binary_predicates = ('is_binary', 'is_large_binary', 'is_binary_view')
    if any(getattr(pa_mod.types, name)(expected_type) for name in binary_predicates):
        return expected_type
    return pa_mod.binary()


def _date_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    del spec, source_type
    if pa_mod.types.is_date32(expected_type) or pa_mod.types.is_date64(expected_type):
        return expected_type
    return pa_mod.date32()


def _timestamp_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    del source_type
    is_aware = spec.canonical_type is CanonicalType.TIMESTAMPTZ
    if pa_mod.types.is_timestamp(expected_type):
        matches = (
            (expected_type.tz is not None) if is_aware else (expected_type.tz is None)
        )
        if matches:
            return expected_type
    return pa_mod.timestamp('us', tz='UTC') if is_aware else pa_mod.timestamp('us')


def _time_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    del spec, source_type
    if pa_mod.types.is_time(expected_type):
        return expected_type
    return pa_mod.time64('us')


def _is_arrow_json(arrow_type: pa.DataType, pa_mod: ModuleType) -> bool:
    predicate = getattr(pa_mod.types, 'is_json', None)
    if predicate is not None and predicate(arrow_type):
        return True
    json_cls = getattr(pa_mod, 'JsonType', None)
    if json_cls is not None and isinstance(arrow_type, json_cls):
        return True
    return type(arrow_type).__name__.lower().startswith('json')


def _json_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    del spec, source_type
    if _is_arrow_json(expected_type, pa_mod):
        return expected_type
    json_factory = getattr(pa_mod, 'json_', None)
    if json_factory is not None:
        return json_factory()
    return pa_mod.string()


_ARROW_SCALAR_FACTORIES: dict[CanonicalType, str] = {
    CanonicalType.BOOLEAN: 'bool_',
    CanonicalType.INT16: 'int16',
    CanonicalType.INT32: 'int32',
    CanonicalType.INT64: 'int64',
    CanonicalType.FLOAT32: 'float32',
    CanonicalType.FLOAT64: 'float64',
}
_SPECIAL_ARROW_TARGETS: dict[CanonicalType, Callable[..., pa.DataType]] = {
    CanonicalType.DECIMAL: _decimal_target_type,
    CanonicalType.BIGDECIMAL: _decimal_target_type,
    CanonicalType.STRING: _string_target_type,
    CanonicalType.BYTES: _binary_target_type,
    CanonicalType.DATE: _date_target_type,
    CanonicalType.TIMESTAMP: _timestamp_target_type,
    CanonicalType.TIMESTAMPTZ: _timestamp_target_type,
    CanonicalType.TIME: _time_target_type,
    CanonicalType.JSON: _json_target_type,
}


def _cast_target_type(
    spec: ColumnSpec,
    expected_type: pa.DataType,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    factory_name = _ARROW_SCALAR_FACTORIES.get(spec.canonical_type)
    if factory_name is not None:
        return cast('pa.DataType', getattr(pa_mod, factory_name)())
    special = _SPECIAL_ARROW_TARGETS.get(spec.canonical_type)
    if special is not None:
        return cast('pa.DataType', special(spec, expected_type, source_type, pa_mod))
    return expected_type


def _target_type_for(
    expected_type: pa.DataType,
    cast_spec: ColumnSpec | None,
    source_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.DataType:
    if cast_spec is None:
        return expected_type
    return _cast_target_type(cast_spec, expected_type, source_type, pa_mod)


def _is_integer_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    return bool(
        pa_mod.types.is_signed_integer(src_type)
        and pa_mod.types.is_signed_integer(dst_type)
        and src_type.bit_width < dst_type.bit_width
    )


def _is_float_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    is_narrow_float = pa_mod.types.is_float16(src_type) or pa_mod.types.is_float32(
        src_type
    )
    return bool(is_narrow_float and pa_mod.types.is_float64(dst_type))


def _decimal_bit_width(arrow_type: pa.DataType, pa_mod: ModuleType) -> int:
    if pa_mod.types.is_decimal256(arrow_type):
        return 256
    if pa_mod.types.is_decimal128(arrow_type):
        return 128
    return 0


def _is_decimal_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    if not (pa_mod.types.is_decimal(src_type) and pa_mod.types.is_decimal(dst_type)):
        return False
    src_bits = _decimal_bit_width(src_type, pa_mod)
    dst_bits = _decimal_bit_width(dst_type, pa_mod)
    if src_bits <= 0 or dst_bits < src_bits:
        return False
    if dst_type.scale < src_type.scale:
        return False
    return (dst_type.precision - dst_type.scale) >= (
        src_type.precision - src_type.scale
    )


def _is_text_or_binary_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    if pa_mod.types.is_string(src_type) and pa_mod.types.is_large_string(dst_type):
        return True
    if pa_mod.types.is_binary(src_type) and pa_mod.types.is_large_binary(dst_type):
        return True
    dst_is_text = pa_mod.types.is_string(dst_type) or pa_mod.types.is_large_string(
        dst_type
    )
    return bool(_is_arrow_json(src_type, pa_mod) and dst_is_text)


def _is_timestamp_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    if not (
        pa_mod.types.is_timestamp(src_type) and pa_mod.types.is_timestamp(dst_type)
    ):
        return False
    if src_type.tz != dst_type.tz:
        return False
    src_rank = _TIMESTAMP_UNIT_ORDER.get(src_type.unit)
    dst_rank = _TIMESTAMP_UNIT_ORDER.get(dst_type.unit)
    return src_rank is not None and dst_rank is not None and dst_rank > src_rank


def _is_temporal_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    if pa_mod.types.is_date32(src_type) and pa_mod.types.is_date64(dst_type):
        return True
    if (
        pa_mod.types.is_date32(src_type)
        and pa_mod.types.is_timestamp(dst_type)
        and dst_type.tz is None
    ):
        return True
    return _is_timestamp_widening(src_type, dst_type, pa_mod)


def _is_int_to_float_or_decimal_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    if not pa_mod.types.is_signed_integer(src_type):
        return False
    width = int(src_type.bit_width)
    if pa_mod.types.is_float32(dst_type) and width <= 16:  # noqa: PLR2004
        return True
    if pa_mod.types.is_float64(dst_type) and width <= 32:  # noqa: PLR2004
        return True
    if pa_mod.types.is_decimal(dst_type):
        min_digits = _INT_MIN_DECIMAL_DIGITS.get(width)
        if min_digits is not None:
            return (dst_type.precision - dst_type.scale) >= min_digits
    return False


def _is_lossless_widening(
    src_type: pa.DataType,
    dst_type: pa.DataType,
    pa_mod: ModuleType,
) -> bool:
    return bool(
        _is_integer_widening(src_type, dst_type, pa_mod)
        or _is_float_widening(src_type, dst_type, pa_mod)
        or _is_int_to_float_or_decimal_widening(src_type, dst_type, pa_mod)
        or _is_decimal_widening(src_type, dst_type, pa_mod)
        or _is_text_or_binary_widening(src_type, dst_type, pa_mod)
        or _is_temporal_widening(src_type, dst_type, pa_mod)
    )


def _arrow_cast_errors(pa_mod: ModuleType) -> tuple[type[Exception], ...]:
    names = ('ArrowInvalid', 'ArrowNotImplementedError', 'ArrowTypeError')
    candidates = [getattr(pa_mod, name, None) for name in names]
    return tuple(
        candidate
        for candidate in candidates
        if isinstance(candidate, type) and issubclass(candidate, Exception)
    )


def _convert_column(
    name: str,
    source_array: pa.Array[Any],
    target_type: pa.DataType,
    pa_mod: ModuleType,
    pc_mod: ModuleType,
) -> pa.Array[Any]:
    source_type = source_array.type
    if source_type == target_type or pa_mod.types.is_null(target_type):
        return source_array
    if pa_mod.types.is_null(source_type):
        return cast(
            'pa.Array[Any]',
            pa_mod.nulls(len(source_array), type=target_type),
        )
    if not _is_lossless_widening(source_type, target_type, pa_mod):
        raise ArrowSchemaDriftError(
            f"Unsafe Arrow type conversion for column '{name}': "
            f'{source_type} -> {target_type}'
        )
    try:
        return cast(
            'pa.Array[Any]',
            pc_mod.cast(source_array, target_type=target_type, safe=True),
        )
    except (*_arrow_cast_errors(pa_mod), ValueError, TypeError) as exc:
        raise ArrowSchemaDriftError(
            f"Failed to cast Arrow column '{name}' from {source_type} "
            f'to {target_type}: {exc}'
        ) from exc


def _reconcile_column(
    name: str,
    batch: pa.RecordBatch,
    batch_index: Mapping[str, int],
    expected_field: pa.Field,
    *,
    cast_spec: ColumnSpec | None,
    allow_missing_nullable: bool,
    pa_mod: ModuleType,
    pc_mod: ModuleType,
) -> pa.Array[Any]:
    index = batch_index.get(name)
    if index is None:
        if not allow_missing_nullable or not expected_field.nullable:
            raise ArrowSchemaDriftError(
                f"Arrow batch is missing expected column '{name}'"
            )
        target_type = _target_type_for(
            expected_field.type, cast_spec, expected_field.type, pa_mod
        )
        return cast('pa.Array[Any]', pa_mod.nulls(batch.num_rows, type=target_type))
    source_array = batch.column(index)
    target_type = _target_type_for(
        expected_field.type, cast_spec, source_array.type, pa_mod
    )
    array = _convert_column(name, source_array, target_type, pa_mod, pc_mod)
    if not expected_field.nullable and array.null_count > 0:
        raise ArrowSchemaDriftError(
            f"Non-nullable column '{name}' contains null values"
        )
    return array


def _target_field(
    expected_field: pa.Field,
    target_type: pa.DataType,
    pa_mod: ModuleType,
) -> pa.Field:
    if target_type == expected_field.type:
        return expected_field
    return pa_mod.field(
        expected_field.name,
        target_type,
        nullable=expected_field.nullable,
        metadata=expected_field.metadata,
    )


def reconcile_arrow_batch(
    batch: pa.RecordBatch,
    expected_schema: pa.Schema,
    *,
    output_columns: Sequence[str] | None = None,
    cast_columns: Mapping[str, ColumnSpec] | None = None,
    allow_column_reordering: bool = True,
    allow_extra_columns: bool = False,
    allow_missing_nullable: bool = False,
) -> pa.RecordBatch:
    """Validate and reconcile one Arrow record batch against a schema."""
    pa_mod = _load_pyarrow()
    pc_mod = _load_compute()
    expected_names = _expected_names(expected_schema)
    batch_names = _expected_names(batch.schema)
    _check_extra_columns(
        batch_names, expected_names, allow_extra_columns=allow_extra_columns
    )
    _check_column_order(
        batch_names,
        expected_names,
        allow_column_reordering=allow_column_reordering,
    )
    target_names = _resolve_output_names(output_columns, expected_schema)
    batch_index = _batch_index(batch.schema)
    casts = cast_columns or {}
    arrays: list[pa.Array[Any]] = []
    fields: list[pa.Field] = []
    for name in target_names:
        expected_field = expected_schema.field(name)
        array = _reconcile_column(
            name,
            batch,
            batch_index,
            expected_field,
            cast_spec=casts.get(name),
            allow_missing_nullable=allow_missing_nullable,
            pa_mod=pa_mod,
            pc_mod=pc_mod,
        )
        arrays.append(array)
        fields.append(_target_field(expected_field, array.type, pa_mod))
    schema = pa_mod.schema(fields, metadata=expected_schema.metadata)
    return cast(
        'pa.RecordBatch',
        pa_mod.RecordBatch.from_arrays(arrays, schema=schema),
    )


def _invoke_quietly(callback: Callable[[], object], message: str) -> None:
    try:
        callback()
    except Exception as exc:  # noqa: BLE001
        _logger.warning('%s: %s', message, exc)


def _abort_writer_quietly(
    writer: ArrowBatchWriter,
    error: BaseException,
) -> None:
    def _abort() -> None:
        writer.abort(error)

    _invoke_quietly(_abort, 'Arrow writer abort failed')


def _run_stream_worker(
    factory: Callable[[], Iterator[pa.RecordBatch]],
    queue: BoundedArrowBatchQueue,
    cancel_event: threading.Event | None,
) -> None:
    try:
        for batch in factory():
            if cancel_event is not None and cancel_event.is_set():
                break
            if not queue.put(batch):
                break
        queue.finish_producer()
    except BaseException as exc:  # noqa: BLE001
        queue.finish_producer(exc)


def _start_stream_worker(
    factory: Callable[[], Iterator[pa.RecordBatch]],
    queue: BoundedArrowBatchQueue,
    cancel_event: threading.Event | None,
    index: int,
) -> threading.Thread:
    thread = threading.Thread(
        target=_run_stream_worker,
        args=(factory, queue, cancel_event),
        name=f'airsql-arrow-stream-{index}',
        daemon=True,
    )
    thread.start()
    return thread


def _cleanup_streams(
    queue: BoundedArrowBatchQueue,
    threads: Sequence[threading.Thread],
    cancel_event: threading.Event | None,
    on_cancel: Callable[[], None] | None,
) -> None:
    if cancel_event is not None:
        cancel_event.set()
    queue.cancel()
    if on_cancel is not None:
        _invoke_quietly(on_cancel, 'Arrow stream cancel callback failed')
    for thread in threads:
        thread.join(timeout=_THREAD_JOIN_TIMEOUT_SECONDS)


def iter_bounded_arrow_batches(
    streams: Sequence[Callable[[], Iterator[pa.RecordBatch]]],
    *,
    config: ArrowTransportConfig | None = None,
    cancel_event: threading.Event | None = None,
    on_cancel: Callable[[], None] | None = None,
) -> Iterator[pa.RecordBatch]:
    """Merge multiple Arrow batch streams through one bounded queue."""
    resolved_config = config or ArrowTransportConfig()
    if not streams:
        return
    queue = BoundedArrowBatchQueue(
        max_batches=resolved_config.max_queue_batches,
        max_bytes=resolved_config.max_queue_bytes,
        put_timeout_seconds=resolved_config.put_timeout_seconds,
        producer_count=len(streams),
    )
    threads = [
        _start_stream_worker(factory, queue, cancel_event, index)
        for index, factory in enumerate(streams)
    ]
    try:
        yield from queue.iter_batches()
    finally:
        _cleanup_streams(queue, threads, cancel_event, on_cancel)


def _run_reader_worker(
    reader: ArrowBatchReader,
    queue: BoundedArrowBatchQueue,
    stop_event: threading.Event,
) -> None:
    try:
        for batch in reader.iter_batches():
            if stop_event.is_set():
                break
            if not queue.put(batch):
                break
        queue.finish_producer()
    except BaseException as exc:  # noqa: BLE001
        queue.finish_producer(exc)


def _start_reader_worker(
    reader: ArrowBatchReader,
    queue: BoundedArrowBatchQueue,
    stop_event: threading.Event,
) -> threading.Thread:
    thread = threading.Thread(
        target=_run_reader_worker,
        args=(reader, queue, stop_event),
        name='airsql-arrow-reader',
        daemon=True,
    )
    thread.start()
    return thread


def _reader_schema(reader: ArrowBatchReader) -> pa.Schema | None:
    schema = reader.schema
    if schema is None or len(schema) == 0:
        return None
    return schema


def _chained_batches(
    first_batch: pa.RecordBatch | None,
    iterator: Iterator[pa.RecordBatch],
) -> Iterator[pa.RecordBatch]:
    if first_batch is not None:
        yield first_batch
    yield from iterator


def _reconcile_for_stream(
    batch: pa.RecordBatch,
    source_schema: pa.Schema | None,
    config: ArrowTransportConfig,
    output_columns: Sequence[str] | None,
    cast_columns: Mapping[str, ColumnSpec] | None,
) -> pa.RecordBatch:
    if not config.validate_batch_schema or source_schema is None:
        return batch
    return reconcile_arrow_batch(
        batch,
        source_schema,
        output_columns=output_columns,
        cast_columns=cast_columns,
        allow_column_reordering=config.allow_column_reordering,
        allow_extra_columns=config.allow_extra_columns,
        allow_missing_nullable=config.allow_missing_nullable,
    )


def _adopt_null_field_types(
    active_schema: pa.Schema | None,
    reconciled_batch: pa.RecordBatch,
    pa_mod: ModuleType,
) -> pa.Schema | None:
    if active_schema is None:
        return None
    updated = False
    new_fields: list[pa.Field] = []
    for field in active_schema:
        idx = reconciled_batch.schema.get_field_index(field.name)
        if idx != -1 and pa_mod.types.is_null(field.type):
            candidate_type = reconciled_batch.schema.field(idx).type
            if not pa_mod.types.is_null(candidate_type):
                new_fields.append(
                    pa_mod.field(
                        field.name,
                        candidate_type,
                        nullable=field.nullable,
                        metadata=field.metadata,
                    )
                )
                updated = True
                continue
        new_fields.append(field)
    if not updated:
        return active_schema
    return pa_mod.schema(new_fields, metadata=active_schema.metadata)


def _write_reconciled_batches(
    iterator: Iterator[pa.RecordBatch],
    writer: ArrowBatchWriter,
    config: ArrowTransportConfig,
    *,
    source_schema: pa.Schema | None,
    first_batch: pa.RecordBatch | None,
    output_columns: Sequence[str] | None,
    cast_columns: Mapping[str, ColumnSpec] | None,
) -> tuple[int, int, int]:
    pa_mod = _load_pyarrow()
    active_schema = source_schema
    batches = 0
    rows = 0
    nbytes = 0
    for batch in _chained_batches(first_batch, iterator):
        reconciled = _reconcile_for_stream(
            batch, active_schema, config, output_columns, cast_columns
        )
        active_schema = _adopt_null_field_types(active_schema, reconciled, pa_mod)
        rows += int(writer.write_batch(reconciled))
        batches += 1
        nbytes += int(reconciled.nbytes)
    writer.finalize()
    return batches, rows, nbytes


def _open_reader_if_supported(reader: ArrowBatchReader) -> None:
    open_fn = getattr(reader, 'open', None)
    if callable(open_fn):
        open_fn()


def _close_reader_writer(
    reader: ArrowBatchReader,
    writer: ArrowBatchWriter,
    *,
    suppress_errors: bool = False,
) -> None:
    if suppress_errors:
        _invoke_quietly(reader.close, 'Arrow reader close failed')
        _invoke_quietly(writer.close, 'Arrow writer close failed')
        return
    try:
        reader.close()
    finally:
        writer.close()


def _consume_arrow_stream(
    reader: ArrowBatchReader,
    writer: ArrowBatchWriter,
    queue: BoundedArrowBatchQueue,
    config: ArrowTransportConfig,
    *,
    target_spec: SchemaSpec | None,
    contract: SchemaContract | None,
    source_schema_hints: Mapping[str, str] | None,
    type_overrides: Mapping[str, str] | None,
    target_name: str,
    allow_target_ddl: bool,
) -> tuple[int, int, int, tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    iterator = queue.iter_batches()
    try:
        source_schema = _reader_schema(reader)
        first_batch = None
        if source_schema is None:
            first_batch = next(iterator, None)
            if first_batch is not None:
                source_schema = first_batch.schema
        output_columns = None
        cast_columns = None
        reconciled_columns: tuple[str, ...] = ()
        ignored_columns: tuple[str, ...] = ()
        if (
            source_schema is not None
            and contract is not None
            and target_spec is not None
        ):
            diff, output_columns = reconcile_arrow_schema(
                source_schema,
                target_spec,
                contract,
                source_schema_hints=source_schema_hints,
                type_overrides=type_overrides,
                target_name=target_name,
                allow_target_ddl=allow_target_ddl,
            )
            cast_columns = diff.cast_columns
            reconciled_columns = output_columns
            ignored_columns = tuple(diff.ignored_source_columns)
        batches, rows, nbytes = _write_reconciled_batches(
            iterator,
            writer,
            config,
            source_schema=source_schema,
            first_batch=first_batch,
            output_columns=output_columns,
            cast_columns=cast_columns,
        )
    finally:
        iterator.close()
    cast_column_names = tuple(cast_columns) if cast_columns is not None else ()
    return (
        batches,
        rows,
        nbytes,
        reconciled_columns,
        ignored_columns,
        cast_column_names,
    )


def stream_arrow_batches(
    reader: ArrowBatchReader,
    writer: ArrowBatchWriter,
    *,
    target_spec: SchemaSpec | None = None,
    contract: SchemaContract | None = None,
    source_schema_hints: Mapping[str, str] | None = None,
    type_overrides: Mapping[str, str] | None = None,
    target_name: str = 'target',
    allow_target_ddl: bool = False,
    config: ArrowTransportConfig | None = None,
) -> ArrowStreamStats:
    """Stream Arrow batches from a reader to a writer with schema contracts."""
    if contract is not None and target_spec is None:
        raise ValueError('target_spec is required when contract is provided')
    _load_pyarrow()
    resolved_config = config or ArrowTransportConfig()
    if contract is not None and not resolved_config.validate_batch_schema:
        raise ValueError(
            'validate_batch_schema=False cannot be combined with a schema contract'
        )
    queue = BoundedArrowBatchQueue(
        max_batches=resolved_config.max_queue_batches,
        max_bytes=resolved_config.max_queue_bytes,
        put_timeout_seconds=resolved_config.put_timeout_seconds,
        producer_count=1,
    )
    stop_event = threading.Event()
    producer: threading.Thread | None = None
    failed = False
    started = time.monotonic()
    try:
        _open_reader_if_supported(reader)
        producer = _start_reader_worker(reader, queue, stop_event)
        (
            batches,
            rows,
            nbytes,
            reconciled_columns,
            ignored_columns,
            cast_column_names,
        ) = _consume_arrow_stream(
            reader,
            writer,
            queue,
            resolved_config,
            target_spec=target_spec,
            contract=contract,
            source_schema_hints=source_schema_hints,
            type_overrides=type_overrides,
            target_name=target_name,
            allow_target_ddl=allow_target_ddl,
        )
    except BaseException as exc:
        failed = True
        queue.cancel(exc)
        _invoke_quietly(reader.cancel, 'Arrow reader cancel failed')
        if producer is not None:
            producer.join(timeout=_THREAD_JOIN_TIMEOUT_SECONDS)
        _abort_writer_quietly(writer, exc)
        raise
    finally:
        stop_event.set()
        queue.cancel()
        if producer is not None and producer.is_alive():
            producer.join(timeout=_THREAD_JOIN_TIMEOUT_SECONDS)
        _close_reader_writer(reader, writer, suppress_errors=failed)
    return ArrowStreamStats(
        batches_transferred=batches,
        rows_transferred=rows,
        bytes_transferred=nbytes,
        max_queue_depth=queue.max_depth,
        peak_queued_bytes=queue.peak_bytes,
        duration_seconds=time.monotonic() - started,
        reconciled_columns=reconciled_columns,
        ignored_columns=ignored_columns,
        cast_columns=cast_column_names,
        cancelled=False,
    )
