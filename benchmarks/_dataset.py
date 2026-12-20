"""Deterministic multi-file Parquet dataset generator for local engine benchmarks."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

SCALES: dict[str, tuple[int, int]] = {
    'small': (100_000, 10_000),
    'medium': (500_000, 50_000),
    'large': (2_000_000, 200_000),
}

ORDERS_FILE_COUNT = 4
CUSTOMERS_FILE_COUNT = 2
DEFAULT_CHUNK_SIZE = 100_000

_DQ_START_ROW = 150
_DUP_KEY_STRIDE = 1_000
_DUP_TARGET_MOD = 100
_ORPHAN_FK_STRIDE = 200
_NEG_AMOUNT_STRIDE = 1_000
_NEG_AMOUNT_OFFSET = 152
_NULL_AMOUNT_MOD = 20
_NULL_DISCOUNT_MOD = 4
_NULL_DISCOUNT_REM = 1
_NULL_REGION_MOD = 50
_NULL_REGION_REM = 7
_NULL_NOTE_MOD = 10
_NULL_NOTE_REM = 3
_NULL_SEGMENT_MOD = 33
_NULL_SEGMENT_REM = 5

_HASH_MULT = 2_654_435_761
_AMOUNT_MULT = 1_103_515_245
_AMOUNT_INC = 12_345
_AMOUNT_MASK = 0x7FFF_FFFF
_AMOUNT_MOD_CENTS = 500_000
_AMOUNT_BASE_CENTS = 100
_NEG_AMOUNT_MOD_CENTS = 50_000
_NEG_AMOUNT_BASE_CENTS = 100
_DISCOUNT_MULT = 48_271
_DISCOUNT_MOD_CENTS = 5_000
_CREDIT_MULT = 733
_CREDIT_MOD = 500_000
_CREDIT_BASE_CENTS = 50_000
_CENTS_FACTOR = Decimal('0.01')

_ORDERS_EPOCH_US = int(datetime(2024, 1, 1, tzinfo=UTC).timestamp() * 1_000_000)
_CUSTOMERS_EPOCH_US = int(datetime(2022, 1, 1, tzinfo=UTC).timestamp() * 1_000_000)
_ORDERS_SPAN_US = 365 * 86_400 * 1_000_000
_CUSTOMERS_SPAN_US = 730 * 86_400 * 1_000_000
_ORDERS_STEP_US = 61_000_000
_CUSTOMERS_STEP_US = 97_000_000

_REGIONS = ('us-east', 'us-west', 'eu-west', 'sa-east', 'ap-south')
_STATUSES = ('completed', 'pending', 'refunded', 'cancelled')
_SEGMENTS = ('enterprise', 'midmarket', 'smb')
_COUNTRIES = ('US', 'BR', 'DE', 'GB', 'JP')
_NOTE_TEMPLATES = (
    'Pedido São Paulo #123 — café',
    'Order München; item=42',
    'Commande Montréal / été',
    '注文 東京 #88 — 割引',
    'Pedido Curitiba: nota=OK',
    'Order London & Co.',
)
_NOTE_SUFFIX_MOD = 97
_ORPHAN_OFFSET_MOD = 1_000
_DEC19_0 = pa.decimal128(19, 0)
_DEC3_2 = pa.decimal128(3, 2)
_DEC18_2 = pa.decimal128(18, 2)
_DEC10_2 = pa.decimal128(10, 2)
_SCALE_FACTOR_SCALAR = pa.scalar(_CENTS_FACTOR, type=_DEC3_2)

ORDERS_SCHEMA = pa.schema([
    pa.field('order_id', pa.int64()),
    pa.field('customer_id', pa.int64()),
    pa.field('amount', _DEC18_2),
    pa.field('discount', _DEC10_2),
    pa.field('region', pa.utf8()),
    pa.field('status', pa.utf8()),
    pa.field('created_at_utc', pa.timestamp('us', tz='UTC')),
    pa.field('created_at_naive', pa.timestamp('us')),
    pa.field('payload_note', pa.utf8()),
])

CUSTOMERS_SCHEMA = pa.schema([
    pa.field('customer_id', pa.int64()),
    pa.field('segment', pa.utf8()),
    pa.field('country', pa.utf8()),
    pa.field('signup_ts_utc', pa.timestamp('us', tz='UTC')),
    pa.field('credit_limit', _DEC18_2),
])


@dataclass(slots=True)
class ExpectedDQ:
    """Exact ground-truth data quality counts emitted during generation."""

    total_rows: int
    null_amount_rows: int
    negative_amount_rows: int
    orphan_fk_rows: int
    duplicate_key_groups: int

    def to_dict(self) -> dict[str, int]:
        """Serialize DQ counts to plain Python ints."""
        return asdict(self)


@dataclass(slots=True)
class DatasetManifest:
    """Metadata and ground-truth summary for a generated Parquet dataset."""

    scale: str
    dataset_dir: Path
    orders_dir: Path
    customers_dir: Path
    orders_files: tuple[Path, ...]
    customers_files: tuple[Path, ...]
    orders_rows: int
    customers_rows: int
    total_bytes: int
    expected_dq: ExpectedDQ

    def to_dict(self) -> dict[str, object]:
        """Serialize manifest to a JSON-compatible dictionary."""
        return {
            'scale': self.scale,
            'dataset_dir': str(self.dataset_dir),
            'orders_dir': str(self.orders_dir),
            'customers_dir': str(self.customers_dir),
            'orders_files': [str(path) for path in self.orders_files],
            'customers_files': [str(path) for path in self.customers_files],
            'orders_rows': self.orders_rows,
            'customers_rows': self.customers_rows,
            'total_bytes': self.total_bytes,
            'expected_dq': self.expected_dq.to_dict(),
        }


def _cents_to_decimal(
    cents: Sequence[int | None],
    target_type: pa.DataType,
) -> pa.Array:
    """Convert integer cents (with optional nulls) to exact Arrow decimal128."""
    int_arr = pa.array(cents, type=pa.int64())
    scaled = pc.call_function(
        'multiply',
        [pc.cast(int_arr, _DEC19_0), _SCALE_FACTOR_SCALAR],
    )
    return pc.cast(scaled, target_type)


def _split_ranges(total_rows: int, parts: int) -> list[tuple[int, int]]:
    """Partition [0, total_rows) into contiguous ranges across parts."""
    base = total_rows // parts
    rem = total_rows % parts
    ranges: list[tuple[int, int]] = []
    start = 0
    for idx in range(parts):
        size = base + (1 if idx < rem else 0)
        ranges.append((start, start + size))
        start += size
    return ranges


def _clear_existing_parquets(directory: Path) -> None:
    """Ensure target directory exists and remove stale part files."""
    directory.mkdir(parents=True, exist_ok=True)
    for entry in directory.glob('*.parquet'):
        entry.unlink()


def _order_amount_cents(row_idx: int) -> int | None:
    """Return deterministic order amount in cents (None, negative, or positive)."""
    if row_idx % _NULL_AMOUNT_MOD == 0:
        return None
    if (
        row_idx > _DQ_START_ROW
        and (row_idx - _NEG_AMOUNT_OFFSET) % _NEG_AMOUNT_STRIDE == 0
    ):
        return -(
            (row_idx * _AMOUNT_MULT) % _NEG_AMOUNT_MOD_CENTS + _NEG_AMOUNT_BASE_CENTS
        )
    return (
        (row_idx * _AMOUNT_MULT + _AMOUNT_INC) & _AMOUNT_MASK
    ) % _AMOUNT_MOD_CENTS + _AMOUNT_BASE_CENTS


def _order_row_id(row_idx: int, dup_targets: set[int]) -> int:
    """Return deterministic order_id and track duplicated earlier keys."""
    if (
        row_idx > _DQ_START_ROW
        and (row_idx - (_DQ_START_ROW + 1)) % _DUP_KEY_STRIDE == 0
    ):
        target = (
            (row_idx - (_DQ_START_ROW + 1)) // _DUP_KEY_STRIDE
        ) % _DUP_TARGET_MOD + 1
        dup_targets.add(target)
        return target
    return row_idx + 1


def _order_customer_id(row_idx: int, customers_rows: int) -> tuple[int, bool]:
    """Return deterministic customer_id and whether it is an orphan FK."""
    if (
        row_idx > _DQ_START_ROW
        and (row_idx - (_DQ_START_ROW + 1)) % _ORPHAN_FK_STRIDE == 0
    ):
        return customers_rows + (row_idx % _ORPHAN_OFFSET_MOD), True
    return (row_idx * _HASH_MULT) % customers_rows, False


def _build_orders_batch(
    start: int,
    stop: int,
    customers_rows: int,
    dup_targets: set[int],
) -> tuple[pa.RecordBatch, int, int, int]:
    """Build one chunked Arrow RecordBatch for orders plus incremental DQ counts."""
    order_ids: list[int] = []
    customer_ids: list[int] = []
    amounts: list[int | None] = []
    discounts: list[int | None] = []
    regions: list[str | None] = []
    statuses: list[str] = []
    created_us: list[int] = []
    notes: list[str | None] = []
    null_amounts = 0
    neg_amounts = 0
    orphans = 0

    for idx in range(start, stop):
        order_ids.append(_order_row_id(idx, dup_targets))
        cust_id, is_orphan = _order_customer_id(idx, customers_rows)
        customer_ids.append(cust_id)
        orphans += int(is_orphan)

        amt = _order_amount_cents(idx)
        amounts.append(amt)
        if amt is None:
            null_amounts += 1
        elif amt < 0:
            neg_amounts += 1

        discounts.append(
            None
            if idx % _NULL_DISCOUNT_MOD == _NULL_DISCOUNT_REM
            else (idx * _DISCOUNT_MULT) % _DISCOUNT_MOD_CENTS
        )
        regions.append(
            None
            if idx % _NULL_REGION_MOD == _NULL_REGION_REM
            else _REGIONS[(idx * 7 + (idx // 5)) % len(_REGIONS)]
        )
        statuses.append(_STATUSES[(idx * 13 + (idx // 3)) % len(_STATUSES)])
        created_us.append(_ORDERS_EPOCH_US + (idx * _ORDERS_STEP_US) % _ORDERS_SPAN_US)
        notes.append(
            None
            if idx % _NULL_NOTE_MOD == _NULL_NOTE_REM
            else f'{_NOTE_TEMPLATES[idx % len(_NOTE_TEMPLATES)]} [{idx % _NOTE_SUFFIX_MOD}]'
        )

    ts_naive = pa.array(created_us, type=pa.timestamp('us'))
    ts_utc = pc.cast(ts_naive, pa.timestamp('us', tz='UTC'))
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array(order_ids, type=pa.int64()),
            pa.array(customer_ids, type=pa.int64()),
            _cents_to_decimal(amounts, _DEC18_2),
            _cents_to_decimal(discounts, _DEC10_2),
            pa.array(regions, type=pa.utf8()),
            pa.array(statuses, type=pa.utf8()),
            ts_utc,
            ts_naive,
            pa.array(notes, type=pa.utf8()),
        ],
        schema=ORDERS_SCHEMA,
    )
    return batch, null_amounts, neg_amounts, orphans


def _build_customers_batch(start: int, stop: int) -> pa.RecordBatch:
    """Build one chunked Arrow RecordBatch for customers."""
    customer_ids = list(range(start, stop))
    segments = [
        None
        if idx % _NULL_SEGMENT_MOD == _NULL_SEGMENT_REM
        else _SEGMENTS[idx % len(_SEGMENTS)]
        for idx in customer_ids
    ]
    countries = [_COUNTRIES[idx % len(_COUNTRIES)] for idx in customer_ids]
    signup_us = [
        _CUSTOMERS_EPOCH_US + (idx * _CUSTOMERS_STEP_US) % _CUSTOMERS_SPAN_US
        for idx in customer_ids
    ]
    credits = [
        ((idx * _CREDIT_MULT + 1_000) % _CREDIT_MOD) * 100 + _CREDIT_BASE_CENTS
        for idx in customer_ids
    ]
    signup_naive = pa.array(signup_us, type=pa.timestamp('us'))
    return pa.RecordBatch.from_arrays(
        [
            pa.array(customer_ids, type=pa.int64()),
            pa.array(segments, type=pa.utf8()),
            pa.array(countries, type=pa.utf8()),
            pc.cast(signup_naive, pa.timestamp('us', tz='UTC')),
            _cents_to_decimal(credits, _DEC18_2),
        ],
        schema=CUSTOMERS_SCHEMA,
    )


def _write_orders_parts(
    orders_dir: Path,
    orders_rows: int,
    customers_rows: int,
    chunk_size: int,
) -> tuple[tuple[Path, ...], ExpectedDQ]:
    """Write 4 Parquet part files for orders and return exact DQ ground truth."""
    _clear_existing_parquets(orders_dir)
    files: list[Path] = []
    null_amounts = 0
    neg_amounts = 0
    orphans = 0
    dup_targets: set[int] = set()

    for part_idx, (part_start, part_stop) in enumerate(
        _split_ranges(orders_rows, ORDERS_FILE_COUNT)
    ):
        part_path = orders_dir / f'orders_part_{part_idx:02d}.parquet'
        with pq.ParquetWriter(part_path, ORDERS_SCHEMA, compression='zstd') as writer:
            for chunk_start in range(part_start, part_stop, chunk_size):
                chunk_stop = min(chunk_start + chunk_size, part_stop)
                batch, c_null, c_neg, c_orphan = _build_orders_batch(
                    chunk_start,
                    chunk_stop,
                    customers_rows,
                    dup_targets,
                )
                writer.write_batch(batch)
                null_amounts += c_null
                neg_amounts += c_neg
                orphans += c_orphan
        files.append(part_path)

    expected = ExpectedDQ(
        total_rows=orders_rows,
        null_amount_rows=null_amounts,
        negative_amount_rows=neg_amounts,
        orphan_fk_rows=orphans,
        duplicate_key_groups=len(dup_targets),
    )
    return tuple(files), expected


def _write_customers_parts(
    customers_dir: Path,
    customers_rows: int,
    chunk_size: int,
) -> tuple[Path, ...]:
    """Write 2 Parquet part files for customers."""
    _clear_existing_parquets(customers_dir)
    files: list[Path] = []
    for part_idx, (part_start, part_stop) in enumerate(
        _split_ranges(customers_rows, CUSTOMERS_FILE_COUNT)
    ):
        part_path = customers_dir / f'customers_part_{part_idx:02d}.parquet'
        with pq.ParquetWriter(
            part_path, CUSTOMERS_SCHEMA, compression='zstd'
        ) as writer:
            for chunk_start in range(part_start, part_stop, chunk_size):
                chunk_stop = min(chunk_start + chunk_size, part_stop)
                writer.write_batch(_build_customers_batch(chunk_start, chunk_stop))
        files.append(part_path)
    return tuple(files)


def _resolve_dimensions(
    scale: str,
    orders_rows: int | None,
    customers_rows: int | None,
) -> tuple[int, int]:
    """Resolve and validate target row counts for orders and customers."""
    if orders_rows is None or customers_rows is None:
        if scale not in SCALES:
            msg = f'Unknown scale {scale!r}; expected one of {tuple(SCALES)}'
            raise ValueError(msg)
        default_orders, default_customers = SCALES[scale]
        resolved_orders = default_orders if orders_rows is None else orders_rows
        resolved_customers = (
            default_customers if customers_rows is None else customers_rows
        )
    else:
        resolved_orders = orders_rows
        resolved_customers = customers_rows

    if resolved_orders < 1 or resolved_customers < 1 or resolved_orders < 0:
        msg = 'orders_rows and customers_rows must be positive integers'
        raise ValueError(msg)
    return resolved_orders, resolved_customers


def generate_dataset(
    dataset_dir: Path,
    scale: str = 'small',
    *,
    orders_rows: int | None = None,
    customers_rows: int | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> DatasetManifest:
    """Generate deterministic multi-file Parquet orders/customers datasets."""
    if chunk_size < 1:
        msg = 'chunk_size must be >= 1'
        raise ValueError(msg)
    resolved_orders, resolved_customers = _resolve_dimensions(
        scale,
        orders_rows,
        customers_rows,
    )
    orders_dir = dataset_dir / 'orders'
    customers_dir = dataset_dir / 'customers'
    orders_files, expected_dq = _write_orders_parts(
        orders_dir,
        resolved_orders,
        resolved_customers,
        chunk_size,
    )
    customers_files = _write_customers_parts(
        customers_dir,
        resolved_customers,
        chunk_size,
    )
    total_bytes = sum(path.stat().st_size for path in (*orders_files, *customers_files))
    return DatasetManifest(
        scale=scale,
        dataset_dir=dataset_dir,
        orders_dir=orders_dir,
        customers_dir=customers_dir,
        orders_files=orders_files,
        customers_files=customers_files,
        orders_rows=resolved_orders,
        customers_rows=resolved_customers,
        total_bytes=total_bytes,
        expected_dq=expected_dq,
    )
