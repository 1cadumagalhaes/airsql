"""PostgreSQL 16 integration tests for dialect guards, pushdown, and explain cost."""

from __future__ import annotations

import json
import logging
import math
from collections import Counter
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk.bases.hook import BaseHook
from sqlalchemy import text

from airsql.planner import (
    CrossEnginePlanRequest,
    PushdownRejectionCode,
    RemoteCostEstimate,
    TableStatistics,
    TranslationStatus,
    estimate_plan_cost,
    explain,
    guard_dialect_translation,
    optimize_query_pushdown,
    plan_execution,
)
from airsql.table import Table
from tests.fixtures.differential_sql import DIFFERENTIAL_SQL_CASES, DifferentialSQLCase

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

    from airsql.analysis.types import SchemaCatalogInput
    from airsql.planner import SQLExecutionPlan

pytestmark = pytest.mark.integration

logger = logging.getLogger(__name__)

_WIDE_SCHEMA: dict[str, dict[str, str]] = {
    'public.orders': {
        'order_id': 'integer',
        'customer_id': 'integer',
        'region_id': 'integer',
        'status': 'text',
        'amount': 'numeric',
        'discount': 'numeric',
        'currency': 'text',
        'channel': 'text',
        'notes': 'text',
        'created_at': 'timestamp',
    },
    'public.order_items': {
        'item_id': 'integer',
        'order_id': 'integer',
        'sku': 'text',
        'category': 'text',
        'qty': 'integer',
        'val': 'integer',
        'unit_price': 'numeric',
        'tax_rate': 'numeric',
        'warehouse': 'text',
        'remarks': 'text',
    },
    'public.regions': {
        'region_id': 'integer',
        'region_code': 'text',
        'region_name': 'text',
        'country': 'text',
        'active': 'boolean',
    },
}

_WIDE_STATS: dict[str, TableStatistics] = {
    'public.orders': TableStatistics(
        row_count=8,
        total_bytes=8000,
        column_bytes={
            'order_id': 40,
            'customer_id': 40,
            'region_id': 40,
            'status': 120,
            'amount': 80,
            'discount': 80,
            'currency': 60,
            'channel': 120,
            'notes': 320,
            'created_at': 100,
        },
    ),
    'public.order_items': TableStatistics(
        row_count=8,
        total_bytes=6400,
        column_bytes={
            'item_id': 40,
            'order_id': 40,
            'sku': 100,
            'category': 120,
            'qty': 40,
            'val': 40,
            'unit_price': 80,
            'tax_rate': 80,
            'warehouse': 100,
            'remarks': 160,
        },
    ),
    'public.regions': TableStatistics(
        row_count=3,
        total_bytes=900,
        column_bytes={
            'region_id': 30,
            'region_code': 60,
            'region_name': 90,
            'country': 60,
            'active': 10,
        },
    ),
}

_ORDERS_DDL = """
CREATE TABLE public.orders (
    order_id INTEGER,
    customer_id INTEGER,
    region_id INTEGER,
    status TEXT,
    amount NUMERIC(10, 2),
    discount NUMERIC(10, 2),
    currency TEXT,
    channel TEXT,
    notes TEXT,
    created_at TIMESTAMP
)
"""

_ORDER_ITEMS_DDL = """
CREATE TABLE public.order_items (
    item_id INTEGER,
    order_id INTEGER,
    sku TEXT,
    category TEXT,
    qty INTEGER,
    val INTEGER,
    unit_price NUMERIC(10, 2),
    tax_rate NUMERIC(5, 4),
    warehouse TEXT,
    remarks TEXT
)
"""

_REGIONS_DDL = """
CREATE TABLE public.regions (
    region_id INTEGER,
    region_code TEXT,
    region_name TEXT,
    country TEXT,
    active BOOLEAN
)
"""

# Deterministic rows with:
# - duplicate keys/values (order_id=101 appears twice; customer_id=1 repeats; item val=10 repeats)
# - NULL join keys (order_id=NULL in orders and order_items; region_id=NULL in orders)
# - NULL filter values (status=NULL in orders; val=NULL in order_items)
# - unmatched left rows (order_id=103, 104 have no items)
# - unmatched right rows (order_id=999 has no matching order)
_ORDERS_SEED: tuple[tuple[Any, ...], ...] = (
    (
        101,
        1,
        1,
        'paid',
        Decimal('100.00'),
        Decimal('5.00'),
        'USD',
        'web',
        'first',
        '2026-01-01 10:00:00',
    ),
    (
        101,
        1,
        1,
        'paid',
        Decimal('100.00'),
        Decimal('5.00'),
        'USD',
        'web',
        'first',
        '2026-01-01 10:00:00',
    ),
    (
        102,
        2,
        1,
        'paid',
        Decimal('250.00'),
        Decimal('0.00'),
        'USD',
        'app',
        'second',
        '2026-01-02 11:00:00',
    ),
    (
        103,
        1,
        2,
        'pending',
        Decimal('75.00'),
        Decimal('10.00'),
        'BRL',
        'web',
        'unmatched-left',
        '2026-01-03 12:00:00',
    ),
    (
        104,
        3,
        2,
        'paid',
        Decimal('50.00'),
        None,
        'BRL',
        'store',
        'unmatched-left-paid',
        '2026-01-04 13:00:00',
    ),
    (
        105,
        2,
        3,
        None,
        Decimal('30.00'),
        Decimal('0.00'),
        'EUR',
        'web',
        'null-status',
        '2026-01-05 14:00:00',
    ),
    (
        None,
        4,
        1,
        'paid',
        Decimal('40.00'),
        Decimal('0.00'),
        'USD',
        'app',
        'null-order-key',
        '2026-01-06 15:00:00',
    ),
    (
        106,
        4,
        None,
        'cancelled',
        Decimal('15.00'),
        Decimal('0.00'),
        'USD',
        'web',
        'null-region-key',
        '2026-01-07 16:00:00',
    ),
)

_ORDER_ITEMS_SEED: tuple[tuple[Any, ...], ...] = (
    (
        1,
        101,
        'SKU-A',
        'books',
        2,
        10,
        Decimal('20.00'),
        Decimal('0.0500'),
        'w1',
        'match-101-a',
    ),
    (
        2,
        101,
        'SKU-A',
        'books',
        2,
        10,
        Decimal('20.00'),
        Decimal('0.0500'),
        'w1',
        'match-101-a-dup',
    ),
    (
        3,
        102,
        'SKU-B',
        'games',
        1,
        20,
        Decimal('250.00'),
        Decimal('0.1000'),
        'w2',
        'match-102',
    ),
    (
        4,
        102,
        'SKU-C',
        'games',
        1,
        None,
        Decimal('15.00'),
        Decimal('0.1000'),
        'w2',
        'null-val-102',
    ),
    (
        5,
        105,
        'SKU-D',
        'music',
        3,
        10,
        Decimal('10.00'),
        Decimal('0.0000'),
        'w1',
        'match-105',
    ),
    (
        6,
        999,
        'SKU-E',
        'books',
        1,
        10,
        Decimal('99.00'),
        Decimal('0.0500'),
        'w3',
        'unmatched-right-10',
    ),
    (
        7,
        999,
        'SKU-F',
        'music',
        2,
        30,
        Decimal('45.00'),
        Decimal('0.0500'),
        'w3',
        'unmatched-right-30',
    ),
    (
        8,
        None,
        'SKU-G',
        'games',
        1,
        10,
        Decimal('5.00'),
        Decimal('0.0000'),
        'w1',
        'null-order-key',
    ),
)

_REGIONS_SEED: tuple[tuple[Any, ...], ...] = (
    (1, 'US', 'United States', 'USA', True),
    (2, 'BR', 'Brazil', 'BRA', True),
    (3, 'EU', 'Europe', 'DEU', False),
)


def _normalize_numeric(value: Decimal | float | int) -> tuple[str, Any]:
    """Normalize finite/special numeric values without collapsing bool or precision."""
    if isinstance(value, Decimal):
        return ('nan', 'nan') if value.is_nan() else ('num', value.normalize())
    if isinstance(value, float):
        if math.isnan(value):
            return ('nan', 'nan')
        if math.isinf(value):
            return ('inf', value > 0)
        return ('num', Decimal(str(value)).normalize())
    return ('num', Decimal(value).normalize())


def _normalize_value(value: Any) -> Any:
    """Normalize PostgreSQL and fixture values for strict type-safe equality."""
    result: Any
    if value is None:
        result = ('none', None)
    elif isinstance(value, bool):
        result = ('bool', value)
    elif isinstance(value, (Decimal, float, int)):
        result = _normalize_numeric(value)
    elif isinstance(value, datetime):
        result = ('datetime', value.replace(tzinfo=None).isoformat())
    elif isinstance(value, dict):
        result = (
            'dict',
            tuple(sorted((str(k), _normalize_value(v)) for k, v in value.items())),
        )
    elif isinstance(value, (list, tuple)):
        result = ('seq', tuple(_normalize_value(v) for v in value))
    else:
        result = ('str', str(value))
    return result


def _normalize_rows(
    rows: list[tuple[Any, ...]] | tuple[tuple[Any, ...], ...],
) -> list[tuple[Any, ...]]:
    return [tuple(_normalize_value(cell) for cell in row) for row in rows]


def _run_pg_query(engine: Engine, sql: str) -> list[tuple[Any, ...]]:
    with engine.begin() as conn:
        conn.execute(text("SET LOCAL TIME ZONE 'UTC'"))
        conn.execute(text('SET LOCAL transaction_read_only = on'))
        rows = conn.execute(text(sql)).fetchall()
    return [tuple(row) for row in rows]


def _create_and_seed_wide_tables(
    engine: Engine,
    reset: Callable[[], None],
    *,
    seed_orders: bool = True,
    seed_items: bool = True,
    seed_regions: bool = True,
) -> None:
    reset()
    with engine.begin() as conn:
        conn.execute(text(_ORDERS_DDL))
        conn.execute(text(_ORDER_ITEMS_DDL))
        conn.execute(text(_REGIONS_DDL))
        if seed_orders:
            conn.execute(
                text(
                    'INSERT INTO public.orders VALUES '
                    '(:c0, :c1, :c2, :c3, :c4, :c5, :c6, :c7, :c8, :c9)'
                ),
                [
                    dict(zip((f'c{i}' for i in range(10)), row, strict=True))
                    for row in _ORDERS_SEED
                ],
            )
        if seed_items:
            conn.execute(
                text(
                    'INSERT INTO public.order_items VALUES '
                    '(:c0, :c1, :c2, :c3, :c4, :c5, :c6, :c7, :c8, :c9)'
                ),
                [
                    dict(zip((f'c{i}' for i in range(10)), row, strict=True))
                    for row in _ORDER_ITEMS_SEED
                ],
            )
        if seed_regions:
            conn.execute(
                text('INSERT INTO public.regions VALUES (:c0, :c1, :c2, :c3, :c4)'),
                [
                    dict(zip((f'c{i}' for i in range(5)), row, strict=True))
                    for row in _REGIONS_SEED
                ],
            )
        conn.execute(text('ANALYZE public.orders, public.order_items, public.regions'))


def _assert_pushdown_equiv(
    engine: Engine,
    sql: str,
    *,
    ordered: bool = False,
) -> tuple[Any, list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    plan = optimize_query_pushdown(
        sql,
        dialect='postgres',
        schema=cast('SchemaCatalogInput', _WIDE_SCHEMA),
        source_stats=_WIDE_STATS,
    )
    ref_rows = _normalize_rows(_run_pg_query(engine, sql))
    opt_rows = _normalize_rows(_run_pg_query(engine, plan.optimized_sql))
    if ordered:
        assert opt_rows == ref_rows, (
            f'Ordered mismatch!\nORIG: {sql}\nOPT:  {plan.optimized_sql}\n'
            f'REF:  {ref_rows}\nOPT_R:{opt_rows}'
        )
    else:
        assert Counter(opt_rows) == Counter(ref_rows), (
            f'Multiset mismatch!\nORIG: {sql}\nOPT:  {plan.optimized_sql}\n'
            f'REF:  {Counter(ref_rows)}\nOPT_R:{Counter(opt_rows)}'
        )
    return plan, ref_rows, opt_rows


@pytest.fixture
def wide_tables(pg_engine: Engine, pg_reset: Callable[[], None]) -> Engine:
    _create_and_seed_wide_tables(pg_engine, pg_reset)
    return pg_engine


# ---------------------------------------------------------------------------
# 1. Differential SQL live PG16 execution & dialect guard contract
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'case',
    DIFFERENTIAL_SQL_CASES,
    ids=[case.case_id for case in DIFFERENTIAL_SQL_CASES],
)
def test_differential_sql_live_pg16_and_dialect_guard(
    pg_engine: Engine, case: DifferentialSQLCase
) -> None:
    actual = _normalize_rows(_run_pg_query(pg_engine, case.postgres_sql))
    expected_pg = _normalize_rows(case.postgres_expected)
    expected_bq = _normalize_rows(case.bigquery_expected)

    assert actual == expected_pg, (
        f'{case.case_id}: PG16 returned {actual!r}, expected {expected_pg!r}'
    )
    # The pair is the contract: every fixture must be a genuine divergence, so
    # the live PG16 rows have to differ from what BigQuery would return.
    assert case.diverges_across_engines is True, (
        f'{case.case_id}: fixture is not a genuine cross-engine divergence'
    )
    assert actual != expected_bq, (
        f'{case.case_id}: expected PG16 result to diverge from BigQuery '
        f'expected {expected_bq!r}'
    )

    native = guard_dialect_translation(
        case.postgres_sql,
        authored_dialect='postgres',
        execution_dialect='postgres',
        schema=cast('SchemaCatalogInput | None', case.schema),
    )
    assert native.status is TranslationStatus.PRESERVED_NATIVE
    assert native.preserved_verbatim is True
    assert native.sql == case.postgres_sql

    cross = guard_dialect_translation(
        case.postgres_sql,
        authored_dialect='postgres',
        execution_dialect='bigquery',
        schema=cast('SchemaCatalogInput | None', case.schema),
    )
    assert cross.status is TranslationStatus.REFUSED
    assert case.category in {div.category for div in cross.divergences}


# ---------------------------------------------------------------------------
# 2. Pushdown & projection pruning live PG16 equivalence
# ---------------------------------------------------------------------------


def test_left_join_nullable_and_preserved_filters(wide_tables: Engine) -> None:
    # Nullable-side equality: must NOT be pushed and must keep exact row count
    sql_eq = (
        'SELECT a.order_id, b.item_id, b.val '
        'FROM public.orders a '
        'LEFT JOIN public.order_items b ON a.order_id = b.order_id '
        'WHERE b.val = 10'
    )
    plan_eq, ref_eq, _ = _assert_pushdown_equiv(wide_tables, sql_eq)
    # 2 duplicate order 101 rows x 2 item 101 rows (val=10) + 1 order 105 row x 1 item 105 row = 5 rows
    assert len(ref_eq) == 5
    eq_decisions = [
        d for d in plan_eq.predicate_decisions if 'val = 10' in d.predicate_sql
    ]
    assert len(eq_decisions) == 1
    assert eq_decisions[0].pushed is False
    assert (
        eq_decisions[0].rejection_code is PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
    )
    assert plan_eq.metrics.total_pruned_columns == 16
    assert plan_eq.metrics.estimated_bytes_avoided == 1640

    # Nullable-side IS NULL: must return unmatched left rows + matched NULL-val rows, NOT pushed
    sql_null = (
        'SELECT a.order_id, b.item_id, b.val '
        'FROM public.orders a '
        'LEFT JOIN public.order_items b ON a.order_id = b.order_id '
        'WHERE b.val IS NULL'
    )
    plan_null, ref_null, _ = _assert_pushdown_equiv(wide_tables, sql_null)
    # order 102 matched item 4 (val IS NULL) + unmatched 103, 104, NULL, 106 = 5 rows
    assert len(ref_null) == 5
    null_decisions = [
        d for d in plan_null.predicate_decisions if 'IS NULL' in d.predicate_sql
    ]
    assert len(null_decisions) == 1
    assert null_decisions[0].pushed is False
    assert (
        null_decisions[0].rejection_code
        is PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
    )

    # Preserved-side filter: MUST be pushed & pruned with concrete byte avoidance
    sql_pres = (
        'SELECT a.order_id, b.sku '
        'FROM public.orders a '
        'LEFT JOIN public.order_items b ON a.order_id = b.order_id '
        "WHERE a.status = 'paid'"
    )
    plan_pres, ref_pres, _ = _assert_pushdown_equiv(wide_tables, sql_pres)
    # 2x2 (101) + 1x2 (102) + 1 unmatched (104) + 1 unmatched (NULL) = 8 rows
    assert len(ref_pres) == 8
    pres_decisions = [
        d for d in plan_pres.predicate_decisions if 'paid' in d.predicate_sql
    ]
    assert len(pres_decisions) == 1
    assert pres_decisions[0].pushed is True
    assert plan_pres.metrics.total_pruned_columns == 16
    assert plan_pres.metrics.estimated_bytes_avoided == 1500
    logger.info(
        '[pg16-metrics] left-join preserved: pruned_cols=%s bytes_avoided=%s',
        plan_pres.metrics.total_pruned_columns,
        plan_pres.metrics.estimated_bytes_avoided,
    )


def test_right_full_and_chained_joins(wide_tables: Engine) -> None:
    # RIGHT JOIN: left (a) is nullable -> refused; right (b) is preserved -> pushed
    sql_right = (
        'SELECT a.order_id, b.item_id, b.category '
        'FROM public.orders a '
        'RIGHT JOIN public.order_items b ON a.order_id = b.order_id '
        "WHERE a.status = 'paid' AND b.category = 'books'"
    )
    plan_right, ref_right, _ = _assert_pushdown_equiv(wide_tables, sql_right)
    # 2x2 matched (101, books) = 4 rows
    assert len(ref_right) == 4
    by_pred = {d.predicate_sql: d for d in plan_right.predicate_decisions}
    left_dec = next(d for k, d in by_pred.items() if 'status' in k)
    right_dec = next(d for k, d in by_pred.items() if 'category' in k)
    assert left_dec.pushed is False
    assert left_dec.rejection_code is PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
    assert right_dec.pushed is True
    assert plan_right.metrics.total_pruned_columns == 15
    assert plan_right.metrics.estimated_bytes_avoided == 1440

    # FULL OUTER JOIN: both sides are nullable -> both refused
    sql_full = (
        'SELECT a.order_id, b.item_id '
        'FROM public.orders a '
        'FULL OUTER JOIN public.order_items b ON a.order_id = b.order_id '
        "WHERE a.status = 'paid' AND b.val = 10"
    )
    plan_full, ref_full, _ = _assert_pushdown_equiv(wide_tables, sql_full)
    assert len(ref_full) == 4
    assert len(plan_full.predicate_decisions) == 2
    assert all(
        not d.pushed
        and d.rejection_code is PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
        for d in plan_full.predicate_decisions
    )

    # Chained (a LEFT JOIN b) INNER JOIN c
    sql_chained = (
        'SELECT a.order_id, b.sku, c.region_code '
        'FROM public.orders a '
        'LEFT JOIN public.order_items b ON a.order_id = b.order_id '
        'INNER JOIN public.regions c ON a.region_id = c.region_id '
        "WHERE a.status = 'paid' AND b.val = 10 AND c.country = 'USA'"
    )
    plan_chained, ref_chained, _ = _assert_pushdown_equiv(wide_tables, sql_chained)
    assert len(ref_chained) == 4
    chained_by_col = {d.predicate_sql: d for d in plan_chained.predicate_decisions}
    assert next(d for k, d in chained_by_col.items() if 'status' in k).pushed is True
    assert next(d for k, d in chained_by_col.items() if 'val' in k).pushed is False
    assert (
        next(d for k, d in chained_by_col.items() if 'val' in k).rejection_code
        is PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
    )
    assert next(d for k, d in chained_by_col.items() if 'country' in k).pushed is True
    assert plan_chained.metrics.total_pruned_columns == 16
    assert plan_chained.metrics.estimated_bytes_avoided == 1520


@pytest.mark.parametrize(
    ('seed_orders', 'seed_items'),
    [
        pytest.param(False, True, id='empty-left'),
        pytest.param(True, False, id='empty-right'),
        pytest.param(False, False, id='both-empty'),
    ],
)
def test_empty_table_joins_and_count_star(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    seed_orders: bool,
    seed_items: bool,
) -> None:
    _create_and_seed_wide_tables(
        pg_engine,
        pg_reset,
        seed_orders=seed_orders,
        seed_items=seed_items,
    )
    join_queries = (
        'SELECT a.order_id, b.item_id FROM public.orders a LEFT JOIN public.order_items b ON a.order_id = b.order_id',
        'SELECT a.order_id, b.item_id FROM public.orders a RIGHT JOIN public.order_items b ON a.order_id = b.order_id',
        'SELECT a.order_id, b.item_id FROM public.orders a FULL OUTER JOIN public.order_items b ON a.order_id = b.order_id',
        'SELECT a.order_id, b.item_id FROM public.orders a INNER JOIN public.order_items b ON a.order_id = b.order_id',
    )
    for sql in join_queries:
        _assert_pushdown_equiv(pg_engine, sql)

    count_sql = 'SELECT COUNT(*) FROM public.orders'
    plan_count, ref_count, _ = _assert_pushdown_equiv(pg_engine, count_sql)
    expected_count = len(_ORDERS_SEED) if seed_orders else 0
    assert ref_count == _normalize_rows([(expected_count,)])
    assert '__airsql_row' in plan_count.optimized_sql
    assert plan_count.metrics.total_pruned_columns == 10
    assert plan_count.metrics.estimated_bytes_avoided == 1000


def test_group_by_having_window_limit_distinct_and_barriers(
    wide_tables: Engine,
) -> None:
    # GROUP BY + HAVING
    sql_agg = (
        'SELECT a.status, COUNT(*) AS cnt, SUM(a.amount) AS total_amt '
        'FROM public.orders a '
        "WHERE a.channel IN ('web', 'app') "
        'GROUP BY a.status '
        'HAVING COUNT(*) >= 1'
    )
    plan_agg, _, _ = _assert_pushdown_equiv(wide_tables, sql_agg)
    assert plan_agg.metrics.total_pruned_columns == 7

    # WINDOW functions (deterministic ORDER BY)
    sql_win = (
        'SELECT a.order_id, a.customer_id, a.amount, '
        'ROW_NUMBER() OVER (PARTITION BY a.customer_id ORDER BY a.amount DESC NULLS LAST, a.order_id ASC NULLS LAST, a.created_at ASC NULLS LAST) AS rn, '
        'SUM(a.amount) OVER (PARTITION BY a.customer_id) AS cust_total '
        'FROM public.orders a '
        'ORDER BY a.customer_id ASC NULLS LAST, rn ASC'
    )
    plan_win, _, _ = _assert_pushdown_equiv(wide_tables, sql_win, ordered=True)
    assert plan_win.metrics.total_pruned_columns == 6

    # LIMIT with deterministic ORDER BY
    sql_limit = (
        'SELECT a.order_id, a.amount '
        'FROM public.orders a '
        "WHERE a.status = 'paid' "
        'ORDER BY a.amount DESC NULLS LAST, a.order_id ASC NULLS LAST '
        'LIMIT 3'
    )
    plan_limit, ref_limit, _ = _assert_pushdown_equiv(
        wide_tables, sql_limit, ordered=True
    )
    assert len(ref_limit) == 3
    assert plan_limit.metrics.total_pruned_columns == 7

    # DISTINCT
    sql_distinct = (
        'SELECT DISTINCT a.order_id, a.customer_id, a.status FROM public.orders a'
    )
    plan_distinct, ref_distinct, _ = _assert_pushdown_equiv(wide_tables, sql_distinct)
    assert len(ref_distinct) == 7
    assert plan_distinct.metrics.total_pruned_columns == 7

    # Derived-table LIMIT barrier
    sql_sub_limit = (
        'SELECT sub.order_id, sub.status '
        'FROM ('
        'SELECT order_id, status, amount FROM public.orders '
        'ORDER BY amount DESC NULLS LAST, order_id ASC NULLS LAST LIMIT 2'
        ') sub '
        "WHERE sub.status = 'paid'"
    )
    _assert_pushdown_equiv(wide_tables, sql_sub_limit)

    # Derived-table ROW_NUMBER barrier
    sql_sub_rn = (
        'SELECT sub.order_id, sub.customer_id '
        'FROM ('
        'SELECT order_id, customer_id, '
        'ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY amount DESC NULLS LAST, order_id ASC NULLS LAST, created_at ASC NULLS LAST) AS rn '
        'FROM public.orders'
        ') sub '
        'WHERE sub.rn = 1'
    )
    _assert_pushdown_equiv(wide_tables, sql_sub_rn)


def test_self_join_and_count_star_zero_column_pruning(wide_tables: Engine) -> None:
    sql_self = (
        'SELECT o1.order_id, o2.order_id '
        'FROM public.orders o1 '
        'JOIN public.orders o2 ON o1.customer_id = o2.customer_id '
        "WHERE o1.status = 'paid'"
    )
    plan_self, ref_self, _ = _assert_pushdown_equiv(wide_tables, sql_self)
    # customer 1: 2 paid * 3 total = 6; customer 2: 1 paid * 2 total = 2; customer 3: 1*1=1; customer 4: 1 paid * 2 total = 2 -> 11
    assert len(ref_self) == 11
    self_decs = [d for d in plan_self.predicate_decisions if 'paid' in d.predicate_sql]
    assert len(self_decs) == 1
    assert self_decs[0].pushed is True
    assert plan_self.metrics.total_pruned_columns == 15
    assert plan_self.metrics.estimated_bytes_avoided == 1720

    # COUNT(*) on populated table with duplicates
    sql_count = 'SELECT COUNT(*) FROM public.orders'
    plan_count, ref_count, _ = _assert_pushdown_equiv(wide_tables, sql_count)
    assert ref_count == _normalize_rows([(len(_ORDERS_SEED),)])
    assert 'SELECT 1 AS __airsql_row' in plan_count.optimized_sql
    assert plan_count.metrics.total_pruned_columns == 10
    assert plan_count.metrics.estimated_bytes_avoided == 1000
    logger.info(
        '[pg16-metrics] count-star: pruned_cols=%s bytes_avoided=%s',
        plan_count.metrics.total_pruned_columns,
        plan_count.metrics.estimated_bytes_avoided,
    )


# ---------------------------------------------------------------------------
# 3. Optional Remote Cost Estimator live PG16 EXPLAIN (FORMAT JSON)
# ---------------------------------------------------------------------------


class _PgExplainCostEstimator:
    """Minimal RemoteCostEstimator backed by live PostgreSQL EXPLAIN (FORMAT JSON)."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine
        self.query_count = 0

    def estimate(self, plan: SQLExecutionPlan) -> RemoteCostEstimate:
        assert plan.executable_sql is not None
        self.query_count += 1
        with self._engine.begin() as conn:
            conn.execute(text('SET LOCAL transaction_read_only = on'))
            raw = conn.execute(
                text(f'EXPLAIN (FORMAT JSON) {plan.executable_sql}')
            ).scalar_one()
        payload = raw if isinstance(raw, list) else json.loads(raw)
        top_plan = payload[0]['Plan']
        plan_rows = round(float(top_plan['Plan Rows']))
        total_cost = float(top_plan['Total Cost'])
        return RemoteCostEstimate(
            plan_digest=plan.fingerprint.digest,
            provider='postgres_explain',
            total_estimated_rows=max(0, plan_rows),
            notes=(f'postgres_total_cost={total_cost}',),
            raw_explain=json.dumps(payload),
        )


def test_offline_plan_zero_queries_and_live_pg_explain_estimator(
    wide_tables: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _forbid_connection(cls: type[BaseHook], conn_id: str) -> Any:
        raise AssertionError(
            f'Offline planning must not call get_connection({conn_id!r})'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_forbid_connection))

    orders_tbl = Table(
        conn_id='postgres_default', table_name='public.orders', db_type='postgres'
    )
    items_tbl = Table(
        conn_id='postgres_default', table_name='public.order_items', db_type='postgres'
    )
    request = CrossEnginePlanRequest(
        sql=(
            'SELECT a.order_id, b.sku '
            'FROM orders a '
            'LEFT JOIN order_items b ON a.order_id = b.order_id '
            "WHERE a.status = 'paid'"
        ),
        sources={'orders': orders_tbl, 'order_items': items_tbl},
        execution_engine='postgres',
        schemas={
            'orders': _WIDE_SCHEMA['public.orders'],
            'order_items': _WIDE_SCHEMA['public.order_items'],
        },
        source_stats={
            'orders': _WIDE_STATS['public.orders'],
            'order_items': _WIDE_STATS['public.order_items'],
        },
    )

    estimator = _PgExplainCostEstimator(wide_tables)
    plan = plan_execution(request)
    explained = explain(request)

    assert estimator.query_count == 0
    assert plan.remote_facts_used is False
    assert plan.remote_cost_estimated is False
    assert explained.fingerprint.digest == plan.fingerprint.digest
    assert plan.is_allowed is True
    assert plan.executable_sql is not None

    # Execute the planned SQL against live PG16 via EXPLAIN (FORMAT JSON)
    estimate = estimate_plan_cost(plan, estimator=estimator)
    assert estimator.query_count == 1
    assert estimate.plan_digest == plan.fingerprint.digest
    assert estimate.provider == 'postgres_explain'
    assert estimate.total_estimated_rows is not None
    assert estimate.total_estimated_rows > 0
    assert estimate.raw_explain is not None
    parsed_explain = json.loads(estimate.raw_explain)
    assert 'Plan Rows' in parsed_explain[0]['Plan']
    assert 'Total Cost' in parsed_explain[0]['Plan']
